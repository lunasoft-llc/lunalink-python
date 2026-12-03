"""Message payloads (spec sections 5.5, 5.6 and 7). Every message is a MessagePack array."""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, List, Optional

from . import mp
from .frame import MsgType
from .guid import EMPTY_GUID_BYTES, guid_from_wire, guid_to_wire


def _g(lst: list, i: int, default: Any = None) -> Any:
    """Field ``i`` of a decoded array. Missing trailing elements take the default (section 4.1)."""
    if i < len(lst) and lst[i] is not None:
        return lst[i]
    return default


def _arr(data: bytes) -> list:
    obj = mp.unpack(data)
    if not isinstance(obj, list):
        raise ValueError("payload is not an array")
    return obj


# ---------------------------------------------------------------- Hello / HelloAck

@dataclass
class Hello:
    node_id: str = ""
    node_name: str = ""
    version: str = ""
    capabilities: List[str] = field(default_factory=list)
    timestamp_ms: int = 0
    auth_token: Optional[str] = None

    def to_payload(self) -> bytes:
        return mp.pack([self.node_id, self.node_name, self.version, list(self.capabilities),
                        self.timestamp_ms, self.auth_token])


@dataclass
class HelloAck:
    assigned_node_id: str = ""
    server_time_ms: int = 0
    heartbeat_interval_seconds: int = 5
    accepted: bool = False
    reject_reason: Optional[str] = None
    capabilities: List[str] = field(default_factory=list)
    supported_versions: List[int] = field(default_factory=list)

    @classmethod
    def from_payload(cls, data: bytes) -> "HelloAck":
        a = _arr(data)
        return cls(_g(a, 0, ""), _g(a, 1, 0), _g(a, 2, 5), bool(_g(a, 3, False)), _g(a, 4),
                   list(_g(a, 5, [])), list(_g(a, 6, [])))

    def to_payload(self) -> bytes:  # used by tests
        return mp.pack([self.assigned_node_id, self.server_time_ms, self.heartbeat_interval_seconds,
                        self.accepted, self.reject_reason, self.capabilities, self.supported_versions])


# ---------------------------------------------------------------- TagDelta

@dataclass
class TagDeltaItem:
    tag_id: bytes = EMPTY_GUID_BYTES
    value_bytes: bytes = b""
    quality: int = 0
    timestamp_ms: int = 0
    data_type: int = 0
    tag_name: Optional[str] = None

    def to_list(self) -> list:
        return [guid_to_wire(self.tag_id), self.value_bytes, self.quality, self.timestamp_ms,
                self.data_type, self.tag_name]

    @classmethod
    def from_list(cls, a: list) -> "TagDeltaItem":
        return cls(bytes(_g(a, 0, EMPTY_GUID_BYTES)), bytes(_g(a, 1, b"")), _g(a, 2, 0), _g(a, 3, 0),
                   _g(a, 4, 0), _g(a, 5))

    @property
    def guid(self):
        return guid_from_wire(self.tag_id)


@dataclass
class EventItem:
    """A discrete event (section 5.6). ``event_id`` and ``source_tag_id`` accept UUID, str or wire bytes."""
    event_id: Any = EMPTY_GUID_BYTES
    source_tag_id: Any = None
    severity: int = 0
    message: str = ""
    timestamp_ms: int = 0
    category: Optional[str] = None
    requires_ack: bool = False
    active: bool = True

    def to_list(self) -> list:
        return [guid_to_wire(self.event_id),
                None if self.source_tag_id is None else guid_to_wire(self.source_tag_id),
                self.severity, self.message, self.timestamp_ms, self.category,
                self.requires_ack, self.active]

    @classmethod
    def from_list(cls, a: list) -> "EventItem":
        src = _g(a, 1)
        return cls(bytes(_g(a, 0, EMPTY_GUID_BYTES)), None if src is None else bytes(src), _g(a, 2, 0),
                   _g(a, 3, ""), _g(a, 4, 0), _g(a, 5), bool(_g(a, 6, False)), bool(_g(a, 7, True)))


@dataclass
class TagDelta:
    deltas: List[TagDeltaItem] = field(default_factory=list)
    batch_timestamp_ms: int = 0
    node_sequence: int = 0
    is_resync_baseline: bool = False
    events: Optional[List[EventItem]] = None

    def to_payload(self) -> bytes:
        arr: list = [[d.to_list() for d in self.deltas], self.batch_timestamp_ms, self.node_sequence,
                     self.is_resync_baseline]
        if self.events is not None:
            arr.append([e.to_list() for e in self.events])
        return mp.pack(arr)

    @classmethod
    def from_payload(cls, data: bytes) -> "TagDelta":
        a = _arr(data)
        ev = _g(a, 4)
        return cls([TagDeltaItem.from_list(x) for x in _g(a, 0, [])], _g(a, 1, 0), _g(a, 2, 0),
                   bool(_g(a, 3, False)), None if ev is None else [EventItem.from_list(x) for x in ev])


@dataclass
class TagDeltaAck:
    node_sequence: int = 0
    accepted: bool = False
    expected_sequence: int = 0
    duplicate: bool = False
    error: Optional[str] = None

    @classmethod
    def from_payload(cls, data: bytes) -> "TagDeltaAck":
        a = _arr(data)
        return cls(_g(a, 0, 0), bool(_g(a, 1, False)), _g(a, 2, 0), bool(_g(a, 3, False)), _g(a, 4))

    def to_payload(self) -> bytes:  # used by tests
        return mp.pack([self.node_sequence, self.accepted, self.expected_sequence, self.duplicate, self.error])


# ---------------------------------------------------------------- Writes

class WriteStatus:
    UNKNOWN = 0
    SUCCEEDED = 1
    FAILED = 2
    EXPIRED = 3
    NAMES = {0: "Unknown", 1: "Succeeded", 2: "Failed", 3: "Expired"}


@dataclass
class TagWriteCmd:
    seq_ref: int = 0
    tag_id: bytes = EMPTY_GUID_BYTES
    value_bytes: bytes = b""
    data_type: int = 0
    tag_name: Optional[str] = None
    command_id: Optional[str] = None
    expires_at_ms: int = 0
    query_only: bool = False

    @classmethod
    def from_payload(cls, data: bytes) -> "TagWriteCmd":
        a = _arr(data)
        return cls(_g(a, 0, 0), bytes(_g(a, 1, EMPTY_GUID_BYTES)), bytes(_g(a, 2, b"")), _g(a, 3, 0),
                   _g(a, 4), _g(a, 5), _g(a, 6, 0), bool(_g(a, 7, False)))

    def to_payload(self) -> bytes:  # used by tests
        return mp.pack([self.seq_ref, self.tag_id, self.value_bytes, self.data_type, self.tag_name,
                        self.command_id, self.expires_at_ms, self.query_only])


@dataclass
class TagWriteAck:
    seq_ref: int = 0
    success: bool = False
    error_message: Optional[str] = None
    command_id: Optional[str] = None
    status: int = 0

    def to_payload(self) -> bytes:
        return mp.pack([self.seq_ref, self.success, self.error_message, self.command_id, self.status])


# ---------------------------------------------------------------- Heartbeat

@dataclass
class Heartbeat:
    timestamp_ms: int = 0
    connected_device_count: int = 0
    cpu_percent: float = 0.0
    available_memory_bytes: int = 0
    pending_outbox_batches: int = 0
    pending_outbox_tag_values: int = 0
    pending_outbox_bytes: int = 0
    oldest_outbox_age_seconds: float = 0.0
    last_successful_sync_ms: Optional[int] = None
    connected_at_ms: int = 0
    reconnect_count: int = 0
    history_sync_mode: str = "parallel"

    def to_payload(self) -> bytes:
        return mp.pack([
            self.timestamp_ms, self.connected_device_count, mp.Float32(self.cpu_percent),
            self.available_memory_bytes, self.pending_outbox_batches, self.pending_outbox_tag_values,
            self.pending_outbox_bytes, float(self.oldest_outbox_age_seconds), self.last_successful_sync_ms,
            self.connected_at_ms, self.reconnect_count, [], [], self.history_sync_mode,
            False, 0, 0, 0, 0.0, None,
        ])


# ---------------------------------------------------------------- Snapshot / Subscribe

@dataclass
class SnapshotReq:
    tag_ids: Optional[list] = None

    def to_payload(self) -> bytes:
        return mp.pack([None if self.tag_ids is None else [guid_to_wire(t) for t in self.tag_ids]])


@dataclass
class SnapshotResp:
    tags: List[TagDeltaItem] = field(default_factory=list)
    server_time_ms: int = 0

    @classmethod
    def from_payload(cls, data: bytes) -> "SnapshotResp":
        a = _arr(data)
        return cls([TagDeltaItem.from_list(x) for x in _g(a, 0, [])], _g(a, 1, 0))


@dataclass
class Subscribe:
    tag_ids: list = field(default_factory=list)

    def to_payload(self) -> bytes:
        return mp.pack([[guid_to_wire(t) for t in self.tag_ids]])


# ---------------------------------------------------------------- Error / Ping / Ack / Goodbye

ERROR_NAMES = {
    1: "bad-magic", 2: "frame-too-large", 3: "not-authenticated", 4: "unsupported-version",
    5: "decode-failed", 6: "rate-limited", 7: "heartbeat-timeout", 8: "shutting-down", 9: "unauthorized-tag",
}


@dataclass
class ErrorMsg:
    code: int = 0
    message: str = ""

    @property
    def name(self) -> str:
        return ERROR_NAMES.get(self.code, f"unknown-{self.code}")

    def to_payload(self) -> bytes:
        return mp.pack([self.code, self.message[:200]])

    @classmethod
    def from_payload(cls, data: bytes) -> "ErrorMsg":
        a = _arr(data)
        return cls(_g(a, 0, 0), _g(a, 1, ""))


def ping_payload(ts_ms: int) -> bytes:
    return mp.pack([ts_ms])


def ack_payload(acked_seq: int) -> bytes:
    return mp.pack([acked_seq])


def goodbye_payload(reason: Optional[str]) -> bytes:
    return mp.pack([None if reason is None else reason[:200]])


# ---------------------------------------------------------------- Browse

@dataclass
class BrowseReq:
    request_id: str = ""
    offset: int = 0
    max_items: int = 0
    path_prefix: Optional[str] = None

    @classmethod
    def from_payload(cls, data: bytes) -> "BrowseReq":
        a = _arr(data)
        return cls(_g(a, 0, ""), _g(a, 1, 0), _g(a, 2, 0), _g(a, 3))


@dataclass
class TagInventory:
    """Tag metadata for ``BrowseResp`` (section 7.7)."""
    id: str = ""
    name: str = ""
    description: str = ""
    unit: str = ""
    current_value: Optional[str] = None
    quality: int = 0
    data_type: str = ""
    timestamp_ms: int = 0
    path: Optional[str] = None
    range_low: Optional[float] = None
    range_high: Optional[float] = None
    writable: bool = False
    deadband: Optional[float] = None

    def to_list(self) -> list:
        return [self.id, self.name, self.description, self.unit, self.current_value, self.quality,
                self.data_type, self.timestamp_ms, self.path,
                None if self.range_low is None else float(self.range_low),
                None if self.range_high is None else float(self.range_high),
                self.writable, None if self.deadband is None else float(self.deadband)]


@dataclass
class BrowseResp:
    request_id: str = ""
    tags: List[TagInventory] = field(default_factory=list)
    has_more: bool = False
    next_offset: int = 0
    error: Optional[str] = None

    def to_payload(self) -> bytes:
        return mp.pack([self.request_id, [t.to_list() for t in self.tags], self.has_more,
                        self.next_offset, self.error])


@dataclass
class EventAck:
    event_id: bytes = EMPTY_GUID_BYTES
    acked_by: Optional[str] = None
    acked_at_ms: int = 0
    comment: Optional[str] = None

    @classmethod
    def from_payload(cls, data: bytes) -> "EventAck":
        a = _arr(data)
        return cls(bytes(_g(a, 0, EMPTY_GUID_BYTES)), _g(a, 1), _g(a, 2, 0), _g(a, 3))

    @property
    def guid(self):
        return guid_from_wire(self.event_id)


