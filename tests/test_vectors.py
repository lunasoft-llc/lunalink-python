"""Protocol Appendix A test vectors and codec unit tests."""
import struct
import uuid

import lz4.block
import pytest

from lunalink import compression, messages as m, mp
from lunalink.crc import crc16
from lunalink.frame import (FLAG_COMPRESSED, FrameDecoder, FrameError, MsgType, encode_frame)
from lunalink.guid import guid_from_wire, guid_to_wire
from lunalink.values import DataType, decode_value, encode_value

TS = 1767225600000
GUID = uuid.UUID("00112233-4455-6677-8899-aabbccddeeff")


def h(s: str) -> bytes:
    return bytes.fromhex(s.replace(" ", ""))


def test_a1_crc16():
    assert crc16(b"123456789") == 0x29B1


def test_a2_guid_net_order():
    wire = h("33 22 11 00 55 44 77 66 88 99 aa bb cc dd ee ff")
    assert guid_to_wire(GUID) == wire
    assert guid_to_wire("00112233-4455-6677-8899-aabbccddeeff") == wire
    assert guid_from_wire(wire) == GUID


def test_a3_float32_value():
    assert encode_value(21.5, DataType.FLOAT32) == h("41 ac 00 00")
    assert decode_value(h("41 ac 00 00"), DataType.FLOAT32) == 21.5


def test_a4_ping_frame():
    payload = mp.pack([TS])
    assert payload == h("91 cf 00 00 01 9b 76 da a8 00")
    frame = encode_frame(MsgType.PING, payload, 1)
    expected = h("4c 4c 4e 4b 01 0c 00 00 00 00 01 00 00 00 0a 91 cf 00 00 01 9b 76 da a8 00 84 d2")
    assert frame == expected
    (f,) = FrameDecoder().feed(frame)
    assert f.msg_type == MsgType.PING and f.sequence == 1 and f.crc_ok and f.payload == payload


def test_a5_hello_payload():
    hello = m.Hello("node-1", "Line 1", "1.0.0", ["tag-delta"], TS, "secret")
    expected = h(
        "96 a6 6e 6f 64 65 2d 31 a6 4c 69 6e 65 20 31 a5 31 2e 30 2e 30 "
        "91 a9 74 61 67 2d 64 65 6c 74 61 cf 00 00 01 9b 76 da a8 00 a6 73 65 63 72 65 74")
    assert hello.to_payload() == expected


def test_a6_tagdelta_payload():
    item = m.TagDeltaItem(GUID, h("41 ac 00 00"), 1, TS, 5, "T1")
    payload = m.TagDelta([item], TS, 42, False).to_payload()
    expected = h(
        "94 91 96 c4 10 33 22 11 00 55 44 77 66 88 99 aa bb cc dd ee ff c4 04 41 ac 00 00 01 "
        "cf 00 00 01 9b 76 da a8 00 05 a2 54 31 cf 00 00 01 9b 76 da a8 00 2a c2")
    assert payload == expected
    back = m.TagDelta.from_payload(payload)
    assert back.node_sequence == 42 and back.deltas[0].tag_name == "T1" and back.deltas[0].guid == GUID


def test_a7_ack_and_tagwriteack():
    assert mp.pack([7]) == h("91 07")
    assert m.ack_payload(7) == h("91 07")
    ack = m.TagWriteAck(1, True, None, "c1", m.WriteStatus.SUCCEEDED)
    assert ack.to_payload() == h("95 01 c3 c0 a2 63 31 01")


def test_a8_k4os_container_vectors():
    zeros = bytes(300)
    c = compression.k4os_compress(zeros)
    assert c[:3] == h("80 20 01")          # diff width 2, diff 0x0120 = 288
    assert len(c) == 15                     # container of 15 bytes, LZ4 block of 12
    assert compression.k4os_decompress(c) == zeros

    big = bytes(70000)
    c = compression.k4os_compress(big)
    assert c[:5] == h("c0 53 10 01 00")    # diff width 4, diff 69715
    assert compression.k4os_decompress(c) == big

    rnd = bytes((i * 167 + 13) % 256 for i in range(300))
    # incompressible data: stored with diff width 0 and header 00
    import os
    rnd = os.urandom(300)
    c = compression.k4os_compress(rnd)
    assert c[0] == 0x00 and len(c) == 301
    assert compression.k4os_decompress(c) == rnd


def test_k4os_decodes_hand_built_container():
    # 300 zero bytes as a 1.x master sends it: header 0x80, diff 0x0120 LE, then a raw LZ4 block.
    block = lz4.block.compress(bytes(300), store_size=False)
    container = bytes([0x80]) + struct.pack("<H", 300 - len(block)) + block
    assert compression.k4os_decompress(container) == bytes(300)


def test_lz4_block_portable_container():
    data = b"LunaLink " * 100
    c = compression.block_compress(data)
    assert c[:2] == compression.uleb128_encode(len(data)) == bytes([0x84, 0x07])  # 900 as varint
    assert compression.block_decompress(c) == data
    # stock reference decompressor sees a plain LZ4 block after the varint
    assert lz4.block.decompress(c[2:], uncompressed_size=len(data)) == data


def test_lz4_block_rejects_wrong_length():
    data = b"A" * 400
    raw = lz4.block.compress(data, store_size=False)
    bad = compression.uleb128_encode(399) + raw
    with pytest.raises(compression.DecompressError):
        compression.block_decompress(bad)
    with pytest.raises(compression.DecompressError):
        compression.block_decompress(compression.uleb128_encode(0) + raw)


def test_compression_threshold_and_strictly_smaller():
    p, did = compression.maybe_compress_block(bytes(255))
    assert not did and len(p) == 255
    p, did = compression.maybe_compress_block(bytes(300))
    assert did and compression.block_decompress(p) == bytes(300)
    import os
    p, did = compression.maybe_compress_block(os.urandom(400))
    assert not did


def test_uleb128_roundtrip():
    for n in (1, 127, 128, 300, 16384, 4194304):
        assert compression.uleb128_decode(compression.uleb128_encode(n)) == (n, len(compression.uleb128_encode(n)))


# ------------------------------------------------------------------ msgpack and values

@pytest.mark.parametrize("value,expected", [
    (0, "00"), (127, "7f"), (128, "cc80"), (255, "ccff"), (256, "cd0100"), (65535, "cdffff"),
    (65536, "ce00010000"), (2**32, "cf0000000100000000"), (-1, "ff"), (-32, "e0"), (-33, "d0df"),
    (-128, "d080"), (-129, "d1ff7f"), (-32769, "d2ffff7fff"), (-(2**31) - 1, "d3ffffffff7fffffff"),
])
def test_msgpack_smallest_integers(value, expected):
    assert mp.pack(value) == h(expected)
    assert mp.unpack(h(expected)) == value


def test_msgpack_types():
    assert mp.pack(None) == b"\xc0" and mp.pack(True) == b"\xc3" and mp.pack(False) == b"\xc2"
    assert mp.pack(b"ab") == h("c4 02 61 62")
    assert mp.pack("x" * 40)[:2] == h("d9 28")
    assert mp.pack(mp.Float32(21.5)) == h("ca 41 ac 00 00")
    assert mp.pack(1.5) == h("cb 3ff8000000000000")
    assert mp.pack(list(range(16)))[:3] == h("dc 00 10")
    assert mp.pack(b"x" * 300)[:3] == h("c5 01 2c")


@pytest.mark.parametrize("dt,value", [
    (DataType.BOOL, True), (DataType.BOOL, False), (DataType.INT16, -1234), (DataType.UINT16, 65000),
    (DataType.INT32, -123456), (DataType.UINT32, 4000000000), (DataType.FLOAT32, 0.5),
    (DataType.FLOAT64, 3.141592653589793), (DataType.STRING, "žluťoučký"), (DataType.ENUM, "RUNNING"),
    (DataType.JSON, {"a": [1, 2]}), (DataType.INT64_ARRAY, [1, -2, 2**40]),
    (DataType.FLOAT64_ARRAY, [1.5, 2.5]), (DataType.STRING_ARRAY, ["a", "bc"]), (DataType.BLOB, b"\x00\x01\xff"),
])
def test_value_roundtrip_all_types(dt, value):
    assert decode_value(encode_value(value, dt), dt) == value


def test_value_wire_formats():
    assert encode_value(True, DataType.BOOL) == b"\x01"
    assert encode_value(-2, DataType.INT16) == h("ff fe")
    assert encode_value(1, DataType.UINT16) == h("00 01")
    assert encode_value(-2, DataType.INT32) == h("ff ff ff fe")
    assert encode_value(1, DataType.UINT32) == h("00 00 00 01")
    assert encode_value(1.0, DataType.FLOAT64) == h("3ff0000000000000")
    assert encode_value("hi", DataType.STRING) == b"hi"
    assert encode_value([1, 2], DataType.INT64_ARRAY) == h("92 01 02")
    assert encode_value(None, DataType.INT32) == b""
    assert decode_value(b"", DataType.FLOAT64) is None
    assert decode_value(b"txt", 99) == "txt"          # unknown type decodes as text


def test_missing_trailing_fields_take_defaults_and_extra_ignored():
    ack = m.TagDeltaAck.from_payload(h("91 05"))
    assert ack.node_sequence == 5 and ack.accepted is False and ack.expected_sequence == 0
    ha = m.HelloAck.from_payload(mp.pack(["n", 1, 5, True, None, ["caps-v1"], [1], "extra", 7]))
    assert ha.accepted and ha.capabilities == ["caps-v1"]
    old = m.HelloAck.from_payload(mp.pack(["n", 1, 5, True, None]))
    assert old.capabilities == [] and old.supported_versions == []


def test_frame_decoder_split_and_bad_crc_and_bad_magic():
    f1 = encode_frame(MsgType.PING, mp.pack([1]), 1)
    f2 = encode_frame(MsgType.PING, mp.pack([2]), 2)
    dec = FrameDecoder()
    out = []
    for b in f1 + f2:
        out += dec.feed(bytes([b]))
    assert [x.sequence for x in out] == [1, 2]
    bad = bytearray(f1)
    bad[-1] ^= 0xFF
    (f,) = FrameDecoder().feed(bytes(bad))
    assert not f.crc_ok
    with pytest.raises(FrameError) as e:
        FrameDecoder().feed(b"XXXX" + bytes(30))
    assert e.value.code == 1


def test_frame_too_large_rejected():
    head = struct.pack(">IBBBII", 0x4C4C4E4B, 1, 3, 0, 1, 5 * 1024 * 1024)
    with pytest.raises(FrameError) as e:
        FrameDecoder().feed(head)
    assert e.value.code == 2


def test_no_crc_frame_has_zero_crc():
    f = encode_frame(MsgType.PING, mp.pack([1]), 1, with_crc=False)
    assert f[-2:] == b"\x00\x00"


def test_event_item_encoding():
    ev = m.EventItem(GUID, None, 500, "Door open", TS, "alarm", True, True)
    arr = mp.unpack(mp.pack(ev.to_list()))
    assert arr[0] == guid_to_wire(GUID) and arr[1] is None and arr[2] == 500 and arr[6] is True
    td = m.TagDelta([], TS, 3, False, [ev])
    back = m.TagDelta.from_payload(td.to_payload())
    assert back.events[0].message == "Door open" and back.events[0].category == "alarm"


def test_flag_constant():
    f = encode_frame(MsgType.PING, b"\x91\x01", 1, FLAG_COMPRESSED)
    assert f[6] == 0x01
