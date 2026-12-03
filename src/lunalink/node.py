"""Asyncio LunaLink node (spec sections 6 to 9).

Typical use::

    node = LunaLinkNode("master.example", 7788, node_id="pi-1", db_path="lunalink.db", auth_token="...")
    await node.start()
    node.publish(tag_id, 21.5)          # durable immediately, delivered in order, retried until acked
    await node.wait_delivered(30)
    await node.close()                  # sends Goodbye when negotiated
"""
from __future__ import annotations

import asyncio
import inspect
import logging
import ssl
import time
import uuid
from dataclasses import dataclass, field
from typing import Any, Awaitable, Callable, Dict, Iterable, List, Optional, Sequence, Tuple, Union

from . import compression, messages as m, mp
from .frame import (FLAG_COMPRESSED, FLAG_REQUIRES_ACK, Frame, FrameError, MsgType, encode_frame,
                    finish_frame, parse_header, HEADER_LEN, MAX_PAYLOAD_LEN, VERSION)
from .guid import GuidLike, guid_to_wire, guid_from_wire
from .store import Store
from .values import ARRAY_TYPES, DataType, Quality, decode_value, encode_value, infer_type

log = logging.getLogger("lunalink")

SOFTWARE_VERSION = "lunalink-python 0.1.0"


def _now_ms() -> int:
    return int(time.time() * 1000)


@dataclass
class TlsConfig:
    """TLS 1.3 settings. ``ca_file`` pins the trust anchor; ``verify=False`` is for testing only."""
    ca_file: Optional[str] = None
    cert_file: Optional[str] = None      # client certificate (mutual TLS), optional
    key_file: Optional[str] = None
    key_password: Optional[str] = None
    verify: bool = True
    server_hostname: Optional[str] = None

    def build_context(self) -> ssl.SSLContext:
        ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        ctx.minimum_version = ssl.TLSVersion.TLSv1_3
        if self.ca_file:
            ctx.load_verify_locations(self.ca_file)
        elif self.verify:
            ctx.load_default_certs()
        if not self.verify:
            ctx.check_hostname = False
            ctx.verify_mode = ssl.CERT_NONE
        if self.cert_file:
            ctx.load_cert_chain(self.cert_file, self.key_file, self.key_password)
        return ctx


@dataclass
class Features:
    """What the node offers in ``Hello.Capabilities`` (section 6.4)."""
    compression: str = "lz4-block"        # "lz4-block", "none" (offers no-compression) or "k4os" (offers nothing)
    max_payload: Optional[int] = 1_048_576  # receive limit announced to the master; None to omit
    goodbye: bool = True
    window: int = 16                      # offered window, 1 disables
    events: bool = True
    browse: bool = True
    arrays: bool = True
    master_delta: bool = True
    no_crc: bool = False                  # only honoured on TLS connections

    def tokens(self, tls: bool) -> List[str]:
        t = ["tag-delta", "heartbeat", "snapshot", "write"]
        if self.compression == "none":
            t.append("no-compression")
        elif self.compression == "lz4-block":
            t.append("lz4-block")
        if self.max_payload:
            t.append(f"max-payload={self.max_payload}")
        if self.goodbye:
            t.append("goodbye")
        if self.window > 1:
            t.append(f"window={self.window}")
        if self.events:
            t.append("events-v1")
        if self.browse:
            t.append("browse-v1")
        if self.arrays:
            t.append("arrays-v1")
        if self.master_delta:
            t.append("master-delta")
        if self.no_crc and tls:
            t.append("no-crc")
        return t


@dataclass
class TagValue:
    """One tag sample. ``tag_id`` may be a UUID, its text form or the 16 wire bytes."""
    tag_id: GuidLike
    value: Any
    data_type: Optional[DataType] = None
    quality: int = Quality.GOOD
    timestamp_ms: Optional[int] = None
    tag_name: Optional[str] = None

    def to_item(self) -> m.TagDeltaItem:
        dt = self.data_type if self.data_type is not None else infer_type(self.value)
        return m.TagDeltaItem(guid_to_wire(self.tag_id), encode_value(self.value, dt), int(self.quality),
                              self.timestamp_ms if self.timestamp_ms is not None else _now_ms(), int(dt),
                              self.tag_name)

    @classmethod
    def from_item(cls, it: m.TagDeltaItem) -> "TagValue":
        return cls(it.guid, decode_value(it.value_bytes, it.data_type), DataType(it.data_type)
                   if it.data_type in DataType._value2member_map_ else None, it.quality, it.timestamp_ms,
                   it.tag_name)


@dataclass
class WriteRequest:
    tag_id: uuid.UUID
    value: Any
    data_type: int
    tag_name: Optional[str]
    command_id: Optional[str]


class WriteOutcomeUnknown(Exception):
    """Raise from a write handler when the outcome cannot be determined (the status stays Unknown)."""


WriteHandler = Callable[[WriteRequest], Union[bool, None, Awaitable[Optional[bool]]]]


@dataclass
class Negotiated:
    lz4_block: bool = False
    goodbye: bool = False
    window: int = 1
    events: bool = False
    browse: bool = False
    arrays: bool = False
    master_delta: bool = False
    no_crc: bool = False
    caps_v1: bool = False
    heartbeat_interval: float = 5.0


class LunaLinkNode:
    """A LunaLink node. All public coroutines run on the event loop that called :meth:`start`.

    ``publish`` and ``publish_event`` are plain functions and safe to call from any thread.
    """

    def __init__(
        self,
        host: Optional[str] = None,
        port: int = 7788,
        *,
        node_id: str,
        db_path: str,
        node_name: str = "",
        auth_token: Optional[str] = None,
        endpoints: Optional[Sequence[Tuple[str, int]]] = None,
        tls: Optional[TlsConfig] = None,
        features: Optional[Features] = None,
        on_write: Optional[WriteHandler] = None,
        on_remote_values: Optional[Callable[[List[TagValue]], Any]] = None,
        on_event_ack: Optional[Callable[[m.EventAck], Any]] = None,
        on_error: Optional[Callable[[m.ErrorMsg], Any]] = None,
        browse_tags: Optional[Callable[[], Iterable[m.TagInventory]]] = None,
        reconnect_delay: float = 5.0,
        ack_timeout: float = 5.0,
        handshake_timeout: float = 10.0,
        collapse_threshold: Optional[int] = 1024,
        heartbeat_interval: Optional[float] = None,
        subscribe_ids: Optional[Sequence[GuidLike]] = None,
    ):
        if not node_id or not node_id.strip():
            raise ValueError("node_id must not be empty")
        self.endpoints: List[Tuple[str, int]] = list(endpoints) if endpoints else [(host or "127.0.0.1", port)]
        self.node_id = node_id
        self.node_name = node_name or node_id
        self.auth_token = auth_token
        self.tls = tls
        self.features = features or Features()
        self.on_write = on_write
        self.on_remote_values = on_remote_values
        self.on_event_ack = on_event_ack
        self.on_error = on_error
        self.browse_tags = browse_tags
        self.reconnect_delay = reconnect_delay
        self.ack_timeout = ack_timeout
        self.handshake_timeout = handshake_timeout
        self.collapse_threshold = collapse_threshold
        self.heartbeat_override = heartbeat_interval
        self.subscribe_ids = list(subscribe_ids) if subscribe_ids else None

        self.store = Store(db_path)
        self.negotiated = Negotiated()
        self.connected = False
        self.last_reject_reason: Optional[str] = None
        self.last_error: Optional[m.ErrorMsg] = None
        self.reconnect_count = 0
        self._established_once = False
        self.last_sync_ms: Optional[int] = None

        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self._task: Optional[asyncio.Task] = None
        self._wake: Optional[asyncio.Event] = None
        self._closing = False
        self._writer: Optional[asyncio.StreamWriter] = None
        self._send_lock: Optional[asyncio.Lock] = None
        self._tx_seq = 0
        self._connected_at_ms = 0
        self._endpoint_index = 0
        self._inflight: Dict[int, float] = {}
        self._last_sent = 0
        self._bg: set = set()
        self._max_rx = MAX_PAYLOAD_LEN

    # ------------------------------------------------------------------ public API

    async def start(self) -> None:
        """Start the background connection task. Returns immediately."""
        if self._task is not None:
            return
        self._loop = asyncio.get_running_loop()
        self._wake = asyncio.Event()
        self._send_lock = asyncio.Lock()
        self._closing = False
        self._task = asyncio.create_task(self._run(), name="lunalink-node")
        self._wake.set()

    def publish(self, tag_id: GuidLike, value: Any, data_type: Optional[DataType] = None, *,
                quality: int = Quality.GOOD, timestamp_ms: Optional[int] = None,
                tag_name: Optional[str] = None) -> int:
        """Persist one value as its own batch. Returns its NodeSequence."""
        return self.publish_batch([TagValue(tag_id, value, data_type, quality, timestamp_ms, tag_name)])

    def publish_batch(self, values: Sequence[TagValue]) -> int:
        """Persist several values as one batch (one NodeSequence). Returns the sequence."""
        items = [v.to_item() for v in values]
        seq = self.store.add_batch(items, None, _now_ms(), any(i.data_type >= 10 for i in items))
        self._poke()
        return seq

    def publish_event(self, message: str, *, severity: int = 500, source_tag_id: Optional[GuidLike] = None,
                      category: Optional[str] = None, requires_ack: bool = False, active: bool = True,
                      event_id: Optional[GuidLike] = None, timestamp_ms: Optional[int] = None) -> uuid.UUID:
        """Queue an event. It is moved into the outbox once a master with ``events-v1`` accepted the
        session (spec 8.7) and from then on delivered like values. Returns the event GUID."""
        eid = uuid.uuid4() if event_id is None else (event_id if isinstance(event_id, uuid.UUID)
                                                     else guid_from_wire(guid_to_wire(event_id)))
        self.store.add_event(m.EventItem(eid, source_tag_id, severity, message,
                                         timestamp_ms if timestamp_ms is not None else _now_ms(),
                                         category, requires_ack, active))
        self._poke()
        return eid

    async def subscribe(self, tag_ids: Sequence[GuidLike]) -> None:
        """Replace the subscription set (master to node deltas, section 7.11)."""
        self.subscribe_ids = list(tag_ids)
        if self.connected:
            await self._send(MsgType.SUBSCRIBE, m.Subscribe(self.subscribe_ids).to_payload())

    async def request_snapshot(self, tag_ids: Optional[Sequence[GuidLike]] = None) -> None:
        if self.connected:
            await self._send(MsgType.SNAPSHOT_REQ, m.SnapshotReq(None if tag_ids is None else list(tag_ids)).to_payload())

    def pending_batches(self) -> int:
        return self.store.count() + (1 if self.store.pending_event_count() else 0)

    async def wait_delivered(self, timeout: Optional[float] = None) -> bool:
        """Wait until every batch in the outbox was acknowledged. Returns False on timeout."""
        deadline = None if timeout is None else time.monotonic() + timeout
        while self.pending_batches() > 0:
            if deadline is not None and time.monotonic() >= deadline:
                return False
            await asyncio.sleep(0.02)
        return True

    async def close(self, reason: str = "service-stop") -> None:
        """Send ``Goodbye`` when negotiated, close the connection and release the database."""
        self._closing = True
        if self.connected and self.negotiated.goodbye:
            try:
                await asyncio.wait_for(self._send(MsgType.GOODBYE, m.goodbye_payload(reason)), 2)
            except Exception:
                pass
        w = self._writer
        if w is not None:
            try:
                w.close()
            except Exception:
                pass
        if self._task is not None:
            self._task.cancel()
            try:
                await asyncio.wait([self._task], timeout=5)
            except (asyncio.CancelledError, Exception):
                pass
            self._task = None
        for t in list(self._bg):
            t.cancel()
        self.store.close()

    def drop_connection(self) -> None:
        """Abruptly close the TCP connection without Goodbye (test hook to force a reconnect)."""
        w = self._writer
        if w is not None:
            tr = w.transport
            tr.abort()

    # ------------------------------------------------------------------ internals

    def _poke(self) -> None:
        if self._loop is None or self._wake is None:
            return
        try:
            running = asyncio.get_running_loop()
        except RuntimeError:
            running = None
        if running is self._loop:
            self._wake.set()
        else:
            self._loop.call_soon_threadsafe(self._wake.set)

    async def _run(self) -> None:
        first = True
        while not self._closing:
            host, port = self.endpoints[self._endpoint_index % len(self.endpoints)]
            try:
                await self._session(host, port, first)
                first = False
            except asyncio.CancelledError:
                raise
            except Exception as e:
                log.warning("lunalink: connection to %s:%s ended: %s: %s", host, port, type(e).__name__, e)
            self.connected = False
            self._writer = None
            if self._closing:
                break
            self._endpoint_index += 1 if len(self.endpoints) > 1 else 0
            await asyncio.sleep(self.reconnect_delay)

    async def _session(self, host: str, port: int, first: bool) -> None:
        ctx = self.tls.build_context() if self.tls else None
        reader, writer = await asyncio.wait_for(
            asyncio.open_connection(host, port, ssl=ctx,
                                    server_hostname=(self.tls.server_hostname or host) if self.tls else None),
            self.handshake_timeout)
        self._writer = writer
        self._tx_seq = 0
        self.negotiated = Negotiated()
        self._inflight.clear()
        try:
            hello = m.Hello(self.node_id, self.node_name, SOFTWARE_VERSION,
                            self.features.tokens(self.tls is not None), _now_ms(), self.auth_token)
            await self._send(MsgType.HELLO, hello.to_payload(), compress=False, force_crc=True)

            ack = None
            deadline = time.monotonic() + self.handshake_timeout
            while ack is None:
                f = await asyncio.wait_for(self._read(reader, False), max(0.1, deadline - time.monotonic()))
                if f is None:
                    continue
                if f.msg_type == MsgType.HELLO_ACK:
                    ack = m.HelloAck.from_payload(f.payload)
                elif f.msg_type == MsgType.ERROR:
                    self._handle_error(m.ErrorMsg.from_payload(f.payload))
            if not ack.accepted:
                self.last_reject_reason = ack.reject_reason
                log.warning("lunalink: master rejected Hello: %s", ack.reject_reason)
                if (ack.reject_reason or "").startswith("leased-by-other-master") and len(self.endpoints) > 1:
                    self._endpoint_index += 1
                return
            self.last_reject_reason = None
            self._negotiate(ack)
            self.connected = True
            self._connected_at_ms = _now_ms()
            if self._established_once:
                self.reconnect_count += 1
            self._established_once = True
            log.info("lunalink: session established with %s:%s (window=%d)", host, port, self.negotiated.window)

            self._last_sent = max(0, self.store.baseline_seq() - 1)
            if (self.collapse_threshold and self.store.count() >= self.collapse_threshold):
                self._resync()
            if self.subscribe_ids is not None:
                await self._send(MsgType.SUBSCRIBE, m.Subscribe(self.subscribe_ids).to_payload())

            tasks = [asyncio.create_task(self._sender()), asyncio.create_task(self._heartbeats())]
            reader_task = asyncio.create_task(self._reader(reader))
            try:
                done, _ = await asyncio.wait([reader_task, *tasks], return_when=asyncio.FIRST_COMPLETED)
                for d in done:
                    d.result()
            finally:
                for t in (reader_task, *tasks):
                    t.cancel()
                await asyncio.gather(reader_task, *tasks, return_exceptions=True)
        finally:
            self.connected = False
            try:
                writer.close()
            except Exception:
                pass

    def _negotiate(self, ack: m.HelloAck) -> None:
        caps = {c.lower() for c in ack.capabilities}
        f = self.features
        n = Negotiated()
        n.caps_v1 = "caps-v1" in caps
        n.lz4_block = f.compression == "lz4-block" and "lz4-block" in caps
        n.goodbye = f.goodbye and "goodbye" in caps
        n.events = f.events and "events-v1" in caps
        n.browse = f.browse and "browse-v1" in caps
        n.arrays = f.arrays and "arrays-v1" in caps
        n.master_delta = f.master_delta and "master-delta" in caps
        n.no_crc = f.no_crc and self.tls is not None and "no-crc" in caps
        n.window = 1
        for c in caps:
            if c.startswith("window="):
                try:
                    n.window = max(1, min(int(c[7:]), f.window, 256))
                except ValueError:
                    pass
        hb = self.heartbeat_override if self.heartbeat_override else max(1, ack.heartbeat_interval_seconds)
        n.heartbeat_interval = float(hb)
        self.negotiated = n
        # A master without caps-v1 ignores max-payload and may send up to 4 MiB (spec 6.4 rule 4).
        self._max_rx = min(f.max_payload or MAX_PAYLOAD_LEN, MAX_PAYLOAD_LEN) if n.caps_v1 else MAX_PAYLOAD_LEN

    # -------------------------------------------------------------- transport

    async def _send(self, msg_type: int, payload: bytes, *, compress: bool = True, flags: int = 0,
                    force_crc: bool = False) -> None:
        assert self._send_lock is not None
        async with self._send_lock:
            w = self._writer
            if w is None:
                raise ConnectionError("not connected")
            if compress and self.negotiated.lz4_block and msg_type not in (MsgType.HELLO, MsgType.HELLO_ACK):
                payload, did = compression.maybe_compress_block(payload)
                if did:
                    flags |= FLAG_COMPRESSED
            self._tx_seq = (self._tx_seq + 1) & 0xFFFFFFFF
            seq = self._tx_seq
            use_crc = force_crc or not self.negotiated.no_crc
            w.write(encode_frame(msg_type, payload, seq, flags, with_crc=use_crc))
            await w.drain()

    async def _read(self, reader: asyncio.StreamReader, established: bool) -> Optional[Frame]:
        """Read one frame. Returns None for frames that must be ignored (bad CRC, undecodable)."""
        head = await reader.readexactly(HEADER_LEN)
        try:
            ver, mtype, flags, seq, plen = parse_header(head, self._max_rx if established else MAX_PAYLOAD_LEN)
        except FrameError as e:
            await self._send_error(e.code, str(e))
            raise ConnectionError(f"framing error: {e}") from e
        rest = await reader.readexactly(plen + 2)
        check = not (established and self.negotiated.no_crc)
        f = finish_frame(head, rest[:-2], rest[-2:], check)
        if not f.crc_ok:
            log.warning("lunalink: dropped frame with bad CRC (type 0x%02x)", mtype)
            return None
        if ver != VERSION:
            await self._send_error(4, "unsupported frame version")
            raise ConnectionError(f"unsupported frame version {ver}")
        if f.requires_ack:
            try:
                await self._send(MsgType.ACK, m.ack_payload(f.sequence), compress=False)
            except Exception:
                pass
        if f.compressed:
            try:
                f.payload = self._decompress(f.payload)
            except compression.DecompressError as e:
                log.warning("lunalink: undecodable compressed payload ignored: %s", e)
                return None
        return f

    def _decompress(self, data: bytes) -> bytes:
        """Use the negotiated container first, the other one as fallback (1.x masters send K4os)."""
        order = (compression.block_decompress, compression.k4os_decompress)
        if not self.negotiated.lz4_block:
            order = order[::-1]
        err: Optional[Exception] = None
        for fn in order:
            try:
                return fn(data)
            except compression.DecompressError as e:
                err = e
        raise compression.DecompressError(str(err))

    async def _send_error(self, code: int, text: str) -> None:
        try:
            await self._send(MsgType.ERROR, m.ErrorMsg(code, text).to_payload(), compress=False)
        except Exception:
            pass

    # -------------------------------------------------------------- reader

    async def _reader(self, reader: asyncio.StreamReader) -> None:
        while True:
            f = await self._read(reader, True)
            if f is None:
                continue
            try:
                await self._dispatch(f)
            except (ValueError, KeyError, IndexError, TypeError) as e:
                log.warning("lunalink: ignored undecodable message 0x%02x: %s", f.msg_type, e)

    async def _dispatch(self, f: Frame) -> None:
        t = f.msg_type
        if t == MsgType.TAG_DELTA_ACK:
            self._on_delta_ack(m.TagDeltaAck.from_payload(f.payload))
        elif t == MsgType.TAG_WRITE_CMD:
            cmd = m.TagWriteCmd.from_payload(f.payload)
            task = asyncio.create_task(self._handle_write(cmd))
            self._bg.add(task)
            task.add_done_callback(self._bg.discard)
        elif t == MsgType.BROWSE_REQ:
            if self.negotiated.browse:
                await self._handle_browse(m.BrowseReq.from_payload(f.payload))
        elif t == MsgType.ERROR:
            self._handle_error(m.ErrorMsg.from_payload(f.payload))
        elif t == MsgType.SNAPSHOT_RESP:
            await self._remote_values(m.SnapshotResp.from_payload(f.payload).tags)
        elif t == MsgType.TAG_DELTA:
            td = m.TagDelta.from_payload(f.payload)
            if self.negotiated.master_delta:
                await self._remote_values(td.deltas)
        elif t == MsgType.EVENT_ACK:
            ea = m.EventAck.from_payload(f.payload)
            if self.on_event_ack:
                await self._maybe_await(self.on_event_ack(ea))
        # HeartbeatAck, Pong, Ack, HistoryBatchAck and unknown types need no action.

    async def _remote_values(self, items: List[m.TagDeltaItem]) -> None:
        if self.on_remote_values and items:
            await self._maybe_await(self.on_remote_values([TagValue.from_item(i) for i in items]))

    @staticmethod
    async def _maybe_await(r: Any) -> Any:
        if inspect.isawaitable(r):
            return await r
        return r

    def _handle_error(self, err: m.ErrorMsg) -> None:
        self.last_error = err
        log.warning("lunalink: master sent Error %d (%s): %s", err.code, err.name, err.message)
        if self.on_error:
            try:
                r = self.on_error(err)
                if inspect.isawaitable(r):
                    t = asyncio.ensure_future(r)
                    self._bg.add(t)
                    t.add_done_callback(self._bg.discard)
            except Exception:
                log.exception("lunalink: on_error callback failed")

    # -------------------------------------------------------------- delivery (section 8)

    def _resync(self) -> None:
        seq = self.store.make_baseline(_now_ms())
        self._inflight.clear()
        self._last_sent = seq - 1
        log.warning("lunalink: resync baseline prepared at sequence %d", seq)

    def _on_delta_ack(self, ack: m.TagDeltaAck) -> None:
        if ack.accepted:
            if ack.node_sequence not in self._inflight:
                return  # stale answer from before a go-back-N, ignore (section 8.1 rule 4)
            self.store.ack(ack.node_sequence)
            for s in [s for s in self._inflight if s <= ack.node_sequence]:
                del self._inflight[s]
            self.last_sync_ms = _now_ms()
        else:
            if not self._inflight or ack.node_sequence != min(self._inflight):
                return  # later acks of the same window are discarded
            log.warning("lunalink: batch %d rejected (%s), master expects %d", ack.node_sequence, ack.error,
                        ack.expected_sequence)
            self._inflight.clear()
            if ack.expected_sequence > 0 and self.store.has_seq(ack.expected_sequence) \
                    and ack.expected_sequence >= self.store.baseline_seq():
                self._last_sent = ack.expected_sequence - 1   # go-back-N
            else:
                self._resync()
        self._poke()

    async def _sender(self) -> None:
        assert self._wake is not None
        while True:
            self._pump_events()
            while len(self._inflight) < self.negotiated.window:
                row = self.store.next_after(max(self._last_sent, self.store.baseline_seq() - 1))
                if row is None:
                    break
                seq, payload, has_events, has_arrays = row
                payload = self._adapt(seq, payload, has_events, has_arrays)
                await self._send(MsgType.TAG_DELTA, payload)
                self._inflight[seq] = time.monotonic()
                self._last_sent = seq
            if self._inflight:
                if time.monotonic() - min(self._inflight.values()) > self.ack_timeout:
                    raise TimeoutError("TagDeltaAck timeout")
            waiter = asyncio.ensure_future(self._wake.wait())
            try:
                await asyncio.wait([waiter], timeout=0.5 if self._inflight else 5.0)
            finally:
                waiter.cancel()
            self._wake.clear()

    def _pump_events(self) -> None:
        if self.negotiated.events and self.store.pending_event_count():
            self.store.move_events_to_batch(_now_ms())

    def _adapt(self, seq: int, payload: bytes, has_events: int, has_arrays: int) -> bytes:
        """Keep a stored batch within what the current master negotiated (sections 5.3 and 8.7)."""
        if has_events and not self.negotiated.events:
            stripped = self.store.strip_events(seq, _now_ms())
            if stripped is not None:
                payload = stripped
        if has_arrays and not self.negotiated.arrays:
            arr = mp.unpack(payload)
            kept = [d for d in arr[0] if d[4] < 10]
            if len(kept) != len(arr[0]):
                log.warning("lunalink: dropped %d array/blob value(s): master lacks arrays-v1",
                            len(arr[0]) - len(kept))
                arr[0] = kept
                payload = mp.pack(arr)
                self.store.replace_payload(seq, payload, bool(has_events and self.negotiated.events), False)
        return payload

    # -------------------------------------------------------------- heartbeat

    async def _heartbeats(self) -> None:
        while True:
            batches, values, size, oldest = self.store.stats()
            age = 0.0 if oldest is None else max(0.0, (_now_ms() - oldest) / 1000.0)
            hb = m.Heartbeat(
                timestamp_ms=_now_ms(), pending_outbox_batches=batches, pending_outbox_tag_values=values,
                pending_outbox_bytes=size, oldest_outbox_age_seconds=age,
                last_successful_sync_ms=self.last_sync_ms, connected_at_ms=self._connected_at_ms,
                reconnect_count=self.reconnect_count)
            await self._send(MsgType.HEARTBEAT, hb.to_payload())
            await asyncio.sleep(self.negotiated.heartbeat_interval)

    # -------------------------------------------------------------- writes (section 9)

    async def _handle_write(self, cmd: m.TagWriteCmd) -> None:
        cid = cmd.command_id
        status = m.WriteStatus.UNKNOWN
        try:
            if cmd.query_only:
                stored = self.store.write_status(cid) if cid else None
                status = m.WriteStatus.UNKNOWN if stored is None else stored
            else:
                stored = self.store.write_status(cid) if cid else None
                if stored is not None:
                    status = stored                        # never execute twice
                elif cmd.expires_at_ms and _now_ms() > cmd.expires_at_ms:
                    status = m.WriteStatus.EXPIRED
                    if cid:
                        self.store.set_write_status(cid, status, _now_ms())
                else:
                    if cid:
                        self.store.set_write_status(cid, m.WriteStatus.UNKNOWN, _now_ms())
                    status = await self._execute_write(cmd)
                    if cid:
                        self.store.set_write_status(cid, status, _now_ms())
        except Exception:
            log.exception("lunalink: write command failed")
            status = m.WriteStatus.FAILED
        ok = status == m.WriteStatus.SUCCEEDED
        ack = m.TagWriteAck(cmd.seq_ref, ok, None if ok else m.WriteStatus.NAMES.get(status, "Unknown"), cid, status)
        try:
            await self._send(MsgType.TAG_WRITE_ACK, ack.to_payload())
        except Exception:
            pass  # the master asks again with QueryOnly after reconnecting

    async def _execute_write(self, cmd: m.TagWriteCmd) -> int:
        if self.on_write is None:
            return m.WriteStatus.FAILED
        req = WriteRequest(guid_from_wire(cmd.tag_id), decode_value(cmd.value_bytes, cmd.data_type),
                           cmd.data_type, cmd.tag_name, cmd.command_id)
        try:
            r = await self._maybe_await(self.on_write(req))
        except WriteOutcomeUnknown:
            return m.WriteStatus.UNKNOWN
        except Exception:
            log.exception("lunalink: write handler raised")
            return m.WriteStatus.FAILED
        return m.WriteStatus.SUCCEEDED if r is None or r else m.WriteStatus.FAILED

    # -------------------------------------------------------------- browse (section 7.18)

    async def _handle_browse(self, req: m.BrowseReq) -> None:
        resp = m.BrowseResp(req.request_id)
        try:
            tags = list(self.browse_tags()) if self.browse_tags else []
            if req.path_prefix:
                tags = [t for t in tags if (t.path or "").startswith(req.path_prefix)]
            limit = req.max_items if req.max_items > 0 else 500
            page = tags[req.offset: req.offset + limit]
            # keep each response well within the peer's limit (4 MiB, or max-payload we announced is for rx only)
            while page and len(m.BrowseResp(req.request_id, page).to_payload()) > 3 * 1024 * 1024:
                page = page[: len(page) // 2]
            resp.tags = page
            resp.next_offset = req.offset + len(page)
            resp.has_more = resp.next_offset < len(tags)
        except Exception as e:
            resp.error = str(e)[:200]
        await self._send(MsgType.BROWSE_RESP, resp.to_payload())
