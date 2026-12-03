"""Payload compression (spec section 4.2).

* ``lz4-block`` portable container (4.2.1): ULEB128 uncompressed length + raw LZ4 block.
* K4os ``LZ4Pickler`` container (4.2) used by 1.x masters. Decoding is always available; encoding
  is provided for tests and tooling only (a node never needs to send it).
"""
from __future__ import annotations

import lz4.block

MAX_PAYLOAD = 4 * 1024 * 1024
THRESHOLD = 256


class DecompressError(ValueError):
    pass


def uleb128_encode(n: int) -> bytes:
    out = bytearray()
    while True:
        b = n & 0x7F
        n >>= 7
        if n:
            out.append(b | 0x80)
        else:
            out.append(b)
            return bytes(out)


def uleb128_decode(data: bytes) -> "tuple[int, int]":
    n = shift = 0
    for i, b in enumerate(data):
        n |= (b & 0x7F) << shift
        if not b & 0x80:
            return n, i + 1
        shift += 7
        if shift > 35:
            break
    raise DecompressError("bad ULEB128 length")


def block_compress(payload: bytes) -> bytes:
    """Portable container. Returns the container (caller decides whether it is smaller)."""
    raw = lz4.block.compress(payload, store_size=False)
    return uleb128_encode(len(payload)) + raw


def block_decompress(data: bytes, max_len: int = MAX_PAYLOAD) -> bytes:
    n, used = uleb128_decode(data)
    if not 1 <= n <= max_len:
        raise DecompressError("uncompressed length out of range")
    try:
        out = lz4.block.decompress(data[used:], uncompressed_size=n)
    except Exception as e:
        raise DecompressError(f"lz4 block: {e}") from e
    if len(out) != n:
        raise DecompressError("block did not decompress to the announced length")
    return out


_WIDTH = {0: 0, 1: 1, 2: 2, 3: 4}


def k4os_decompress(data: bytes, max_len: int = MAX_PAYLOAD) -> bytes:
    if not data:
        raise DecompressError("empty container")
    hdr = data[0]
    if hdr & 0x07 != 0:
        raise DecompressError("unsupported container version")
    w = _WIDTH[hdr >> 6]
    if len(data) < 1 + w:
        raise DecompressError("truncated container")
    diff = int.from_bytes(data[1 : 1 + w], "little")
    body = data[1 + w :]
    if diff == 0:
        return bytes(body)
    n = len(body) + diff
    if n > max_len:
        raise DecompressError("uncompressed length out of range")
    try:
        out = lz4.block.decompress(body, uncompressed_size=n)
    except Exception as e:
        raise DecompressError(f"lz4 block: {e}") from e
    if len(out) != n:
        raise DecompressError("length mismatch")
    return out


def k4os_compress(payload: bytes) -> bytes:
    raw = lz4.block.compress(payload, store_size=False)
    diff = len(payload) - len(raw)
    if diff <= 0:
        return b"\x00" + payload
    if diff <= 0xFF:
        code, width = 1, 1
    elif diff <= 0xFFFF:
        code, width = 2, 2
    else:
        code, width = 3, 4
    return bytes((code << 6,)) + diff.to_bytes(width, "little") + raw


def maybe_compress_block(payload: bytes) -> "tuple[bytes, bool]":
    """Apply the sender rules: >= 256 bytes and strictly smaller."""
    if len(payload) < THRESHOLD:
        return payload, False
    c = block_compress(payload)
    return (c, True) if len(c) < len(payload) else (payload, False)
