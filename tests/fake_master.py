"""A tiny scriptable in-process master used to test the node's 2.0 behaviour without a 2.0 master."""
import asyncio
from typing import Callable, List, Optional

from lunalink import compression, messages as m
from lunalink.frame import HEADER_LEN, MsgType, encode_frame, finish_frame, parse_header


class FakeMaster:
    def __init__(self, grant: Optional[List[str]] = None, window: int = 16, accept: bool = True,
                 reject_reason: Optional[str] = None):
        self.grant = grant if grant is not None else ["caps-v1", "goodbye", "events-v1", "browse-v1",
                                                      "arrays-v1", "master-delta", "lz4-block"]
        self.window = window
        self.accept = accept
        self.reject_reason = reject_reason
        self.last = 0                      # highest processed sequence
        self.processed: List[m.TagDelta] = []     # in processing order, no duplicates
        self.received_seqs: List[int] = []        # every TagDelta frame received
        self.hellos: List[m.Hello] = []
        self.goodbyes = 0
        self.heartbeats = 0
        self.frames: List = []
        self.writes_acks: List[m.TagWriteAck] = []
        self.browse_resps = []
        self.errors: List[m.ErrorMsg] = []
        self.nack_next: Optional[Callable[[int], bool]] = None   # return True to reject the batch as a gap
        self.server: Optional[asyncio.AbstractServer] = None
        self._writers: list = []
        self._seq = 0
        self.port = 0

    async def start(self, port: int = 0):
        self.server = await asyncio.start_server(self._client, "127.0.0.1", port)
        self.port = self.server.sockets[0].getsockname()[1]
        return self

    async def stop(self):
        self.drop_all()
        self.server.close()
        await self.server.wait_closed()

    def drop_all(self):
        for w in self._writers:
            try:
                w.transport.abort()
            except Exception:
                pass
        self._writers.clear()

    def _send(self, w, t, payload, compress=False):
        self._seq += 1
        flags = 0
        if compress:
            payload, did = compression.maybe_compress_block(payload)
            flags = 1 if did else 0
        w.write(encode_frame(t, payload, self._seq, flags))

    async def send_to_node(self, t, payload, compress=False):
        for w in list(self._writers):
            self._send(w, t, payload, compress)
            await w.drain()

    async def _client(self, reader, writer):
        self._writers.append(writer)
        lz4 = False
        try:
            while True:
                head = await reader.readexactly(HEADER_LEN)
                _, t, flags, seq, plen = parse_header(head)
                rest = await reader.readexactly(plen + 2)
                f = finish_frame(head, rest[:-2], rest[-2:])
                assert f.crc_ok, "node sent a frame with a bad CRC"
                payload = f.payload
                if f.compressed:
                    assert lz4, "node compressed without lz4-block negotiated"
                    payload = compression.block_decompress(payload)
                self.frames.append((t, payload))
                if t == MsgType.HELLO:
                    h = m.Hello()
                    arr = m.mp.unpack(payload)
                    h = m.Hello(arr[0], arr[1], arr[2], arr[3], arr[4], arr[5])
                    self.hellos.append(h)
                    offered = {c.lower() for c in h.capabilities}
                    caps = [c for c in self.grant if c == "caps-v1" or c in offered]
                    if "window" in "".join(offered) and self.window > 1:
                        caps.append(f"window={self.window}")
                    lz4 = "lz4-block" in caps
                    ack = m.HelloAck(h.node_id, 0, 1, self.accept, self.reject_reason, caps, [1])
                    self._send(writer, MsgType.HELLO_ACK, ack.to_payload())
                    await writer.drain()
                    if not self.accept:
                        return
                elif t == MsgType.TAG_DELTA:
                    td = m.TagDelta.from_payload(payload)
                    s = td.node_sequence
                    self.received_seqs.append(s)
                    if self.nack_next and self.nack_next(s) and not td.is_resync_baseline:
                        ack = m.TagDeltaAck(s, False, self.last + 1, False, "gap")
                    elif s <= self.last:
                        ack = m.TagDeltaAck(s, True, self.last + 1, True)
                    elif s == self.last + 1 or td.is_resync_baseline or self.last == 0:
                        self.last = s
                        self.processed.append(td)
                        ack = m.TagDeltaAck(s, True, s + 1)
                    else:
                        ack = m.TagDeltaAck(s, False, self.last + 1, False, "gap")
                    self._send(writer, MsgType.TAG_DELTA_ACK, ack.to_payload(), compress=True)
                    await writer.drain()
                elif t == MsgType.HEARTBEAT:
                    self.heartbeats += 1
                elif t == MsgType.GOODBYE:
                    self.goodbyes += 1
                elif t == MsgType.TAG_WRITE_ACK:
                    a = m.mp.unpack(payload)
                    self.writes_acks.append(m.TagWriteAck(a[0], a[1], a[2], a[3], a[4]))
                elif t == MsgType.BROWSE_RESP:
                    self.browse_resps.append(m.mp.unpack(payload))
                elif t == MsgType.ERROR:
                    self.errors.append(m.ErrorMsg.from_payload(payload))
        except (asyncio.IncompleteReadError, ConnectionError):
            pass
        finally:
            if writer in self._writers:
                self._writers.remove(writer)
            try:
                writer.close()
            except Exception:
                pass
