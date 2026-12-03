"""Tag value encoding for DataTypes 0..13 (spec section 5.3)."""
from __future__ import annotations

import enum
import json
import struct
from typing import Any

from . import mp


class DataType(enum.IntEnum):
    BOOL = 0
    INT16 = 1
    UINT16 = 2
    INT32 = 3
    UINT32 = 4
    FLOAT32 = 5
    FLOAT64 = 6
    STRING = 7
    ENUM = 8
    JSON = 9
    INT64_ARRAY = 10
    FLOAT64_ARRAY = 11
    STRING_ARRAY = 12
    BLOB = 13


class Quality(enum.IntEnum):
    GOOD = 1
    BAD = 2
    UNCERTAIN = 3
    NOT_CONNECTED = 4


ARRAY_TYPES = (DataType.INT64_ARRAY, DataType.FLOAT64_ARRAY, DataType.STRING_ARRAY, DataType.BLOB)
MAX_ARRAY_VALUE_BYTES = 1024 * 1024


def infer_type(value: Any) -> DataType:
    if isinstance(value, bool):
        return DataType.BOOL
    if isinstance(value, int):
        if -(2**31) <= value < 2**31:
            return DataType.INT32
        if 0 <= value < 2**32:
            return DataType.UINT32
        return DataType.FLOAT64
    if isinstance(value, float):
        return DataType.FLOAT64
    if isinstance(value, str):
        return DataType.STRING
    if isinstance(value, (bytes, bytearray)):
        return DataType.BLOB
    if isinstance(value, (list, tuple)):
        if all(isinstance(x, str) for x in value) and value:
            return DataType.STRING_ARRAY
        if all(isinstance(x, float) for x in value) and value:
            return DataType.FLOAT64_ARRAY
        return DataType.INT64_ARRAY
    return DataType.JSON


def encode_value(value: Any, data_type: DataType) -> bytes:
    """Encode ``value``. ``None`` encodes as the empty byte string (null)."""
    if value is None:
        return b""
    dt = DataType(data_type)
    if dt == DataType.BOOL:
        return b"\x01" if value else b"\x00"
    if dt == DataType.INT16:
        return struct.pack(">h", int(value))
    if dt == DataType.UINT16:
        return struct.pack(">H", int(value))
    if dt == DataType.INT32:
        return struct.pack(">i", int(value))
    if dt == DataType.UINT32:
        return struct.pack(">I", int(value))
    if dt == DataType.FLOAT32:
        return struct.pack(">f", float(value))
    if dt == DataType.FLOAT64:
        return struct.pack(">d", float(value))
    if dt in (DataType.STRING, DataType.ENUM):
        return str(value).encode("utf-8")
    if dt == DataType.JSON:
        text = value if isinstance(value, str) else json.dumps(value, separators=(",", ":"))
        return text.encode("utf-8")
    if dt == DataType.INT64_ARRAY:
        out = mp.pack([int(x) for x in value])
    elif dt == DataType.FLOAT64_ARRAY:
        out = mp.pack([float(x) for x in value])
    elif dt == DataType.STRING_ARRAY:
        out = mp.pack([str(x) for x in value])
    else:
        out = bytes(value)
    if len(out) > MAX_ARRAY_VALUE_BYTES:
        raise ValueError("array or blob value exceeds 1 MiB")
    return out


def decode_value(data: bytes, data_type: int) -> Any:
    """Decode ``ValueBytes``. Empty means null. Unknown types decode as UTF-8 text."""
    if len(data) == 0:
        return None
    try:
        dt = DataType(data_type)
    except ValueError:
        return data.decode("utf-8", "replace")
    if dt == DataType.BOOL:
        return data[0] != 0
    if dt == DataType.INT16:
        return struct.unpack(">h", data)[0]
    if dt == DataType.UINT16:
        return struct.unpack(">H", data)[0]
    if dt == DataType.INT32:
        return struct.unpack(">i", data)[0]
    if dt == DataType.UINT32:
        return struct.unpack(">I", data)[0]
    if dt == DataType.FLOAT32:
        return struct.unpack(">f", data)[0]
    if dt == DataType.FLOAT64:
        return struct.unpack(">d", data)[0]
    if dt in (DataType.STRING, DataType.ENUM):
        return data.decode("utf-8")
    if dt == DataType.JSON:
        return json.loads(data.decode("utf-8"))
    if dt == DataType.BLOB:
        return bytes(data)
    return mp.unpack(data)
