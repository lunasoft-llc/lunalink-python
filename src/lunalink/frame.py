"""Frame codec (spec section 3)."""
from __future__ import annotations

import struct
from dataclasses import dataclass

from .crc import crc16

MAGIC = 0x4C4C4E4B
VERSION = 1
HEADER_LEN = 15
MAX_PAYLOAD_LEN = 4 * 1024 * 1024

FLAG_COMPRESSED = 0x01
FLAG_REQUIRES_ACK = 0x02

_HDR = struct.Struct(">IBBBII")


class MsgType:
    HELLO = 0x01
    HELLO_ACK = 0x02
    TAG_DELTA = 0x03
    TAG_WRITE_CMD = 0x04
    TAG_WRITE_ACK = 0x05
    HEARTBEAT = 0x06
    HEARTBEAT_ACK = 0x07
    SNAPSHOT_REQ = 0x08
    SNAPSHOT_RESP = 0x09
    SUBSCRIBE = 0x0A
    ERROR = 0x0B
    PING = 0x0C
    PONG = 0x0D
    ACK = 0x0E
    TAG_DELTA_ACK = 0x0F
    HISTORY_BATCH = 0x10
    HISTORY_BATCH_ACK = 0x11
    GOODBYE = 0x12
    BROWSE_REQ = 0x13
    BROWSE_RESP = 0x14
    EVENT_ACK = 0x15


class FrameError(Exception):
    """Unrecoverable framing problem. ``code`` is the LunaLink Error code to send (1 bad-magic, 2 too large)."""

    def __init__(self, code: int, message: str):
        super().__init__(message)
        self.code = code


@dataclass
class Frame:
    msg_type: int
    payload: bytes
    flags: int = 0
    sequence: int = 0
    version: int = VERSION
    crc_ok: bool = True

    @property
    def compressed(self) -> bool:
        return bool(self.flags & FLAG_COMPRESSED)

    @property
    def requires_ack(self) -> bool:
        return bool(self.flags & FLAG_REQUIRES_ACK)


def encode_frame(msg_type: int, payload: bytes, sequence: int, flags: int = 0, with_crc: bool = True) -> bytes:
    if len(payload) > MAX_PAYLOAD_LEN:
        raise ValueError("payload too large")
    head = _HDR.pack(MAGIC, VERSION, msg_type, flags & 0xFF, sequence & 0xFFFFFFFF, len(payload))
    body = head + payload
    return body + struct.pack(">H", crc16(body) if with_crc else 0)


def parse_header(head: bytes, max_payload: int = MAX_PAYLOAD_LEN):
    """Validate a 15 byte header. Returns (version, type, flags, seq, payload_len)."""
    magic, ver, mtype, flags, seq, plen = _HDR.unpack(head)
    if magic != MAGIC:
        raise FrameError(1, "bad magic")
    if plen > max_payload:
        raise FrameError(2, f"payload length {plen} exceeds limit {max_payload}")
    return ver, mtype, flags, seq, plen


def finish_frame(head: bytes, payload: bytes, crc_bytes: bytes, check_crc: bool = True) -> Frame:
    _, ver, mtype, flags, seq, _ = _HDR.unpack(head)
    ok = True
    if check_crc:
        ok = struct.unpack(">H", crc_bytes)[0] == crc16(head + payload)
    return Frame(mtype, payload, flags, seq, ver, ok)


class FrameDecoder:
    """Incremental decoder for byte streams (tests and tooling)."""

    def __init__(self, max_payload: int = MAX_PAYLOAD_LEN, check_crc: bool = True):
        self._buf = bytearray()
        self.max_payload = max_payload
        self.check_crc = check_crc

    def feed(self, data: bytes) -> "list[Frame]":
        self._buf += data
        frames = []
        while len(self._buf) >= HEADER_LEN:
            _, _, _, _, plen = parse_header(bytes(self._buf[:HEADER_LEN]), self.max_payload)
            total = HEADER_LEN + plen + 2
            if len(self._buf) < total:
                break
            raw = bytes(self._buf[:total])
            del self._buf[:total]
            frames.append(finish_frame(raw[:HEADER_LEN], raw[HEADER_LEN:-2], raw[-2:], self.check_crc))
        return frames


async def read_frame(reader, max_payload: int = MAX_PAYLOAD_LEN, check_crc: bool = True) -> Frame:
    """Read one frame from an ``asyncio.StreamReader``. May return a frame with ``crc_ok == False``."""
    head = await reader.readexactly(HEADER_LEN)
    _, _, _, _, plen = parse_header(head, max_payload)
    rest = await reader.readexactly(plen + 2)
    return finish_frame(head, rest[:-2], rest[-2:], check_crc)
