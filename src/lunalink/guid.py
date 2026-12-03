"""Tag GUIDs on the wire use .NET ``Guid.ToByteArray()`` order (spec section 5.2).

Python's ``uuid.UUID.bytes_le`` is exactly that order.
"""
from __future__ import annotations

import uuid
from typing import Union

GuidLike = Union[uuid.UUID, str, bytes]
EMPTY_GUID_BYTES = bytes(16)


def guid_to_wire(g: GuidLike) -> bytes:
    if isinstance(g, uuid.UUID):
        return g.bytes_le
    if isinstance(g, str):
        return uuid.UUID(g).bytes_le
    if isinstance(g, (bytes, bytearray)):
        if len(g) != 16:
            raise ValueError("GUID bytes must be 16 bytes (wire order)")
        return bytes(g)
    raise TypeError(type(g).__name__)


def guid_from_wire(b: bytes) -> uuid.UUID:
    return uuid.UUID(bytes_le=bytes(b))
