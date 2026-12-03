"""Node behaviour against an in-process scripted master (covers 2.0 features that the released
1.2.0 master does not implement yet)."""
import asyncio
import uuid

import pytest

from lunalink import (DataType, Features, LunaLinkNode, TagValue, WriteOutcomeUnknown, compression,
                      messages as m, mp)
from lunalink.frame import MsgType
from tests.fake_master import FakeMaster

TAG = uuid.UUID("00112233-4455-6677-8899-aabbccddeeff")


def run(coro):
    return asyncio.run(asyncio.wait_for(coro, 60))


def mk(master, db, **kw):
    kw.setdefault("reconnect_delay", 0.05)
    kw.setdefault("ack_timeout", 2)
    kw.setdefault("heartbeat_interval", 0.2)
    return LunaLinkNode("127.0.0.1", master.port, node_id="n1", db_path=str(db), **kw)


def values_of(master):
    out = []
    for td in master.processed:
        for d in td.deltas:
            out.append(m.decode_value(d.value_bytes, d.data_type) if hasattr(m, "decode_value") else d.value_bytes)
    return out


def ints(master):
    from lunalink.values import decode_value
    return [decode_value(d.value_bytes, d.data_type) for td in master.processed for d in td.deltas
            if not td.is_resync_baseline]


def test_window_delivery_in_order_across_forced_reconnect(tmp_path):
    async def go():
        master = await FakeMaster().start()
        node = mk(master, tmp_path / "n.db")
        await node.start()
        for i in range(200):
            node.publish(TAG, i, DataType.INT32)
            if i == 80:
                node.drop_connection()
            if i == 140:
                master.drop_all()
            await asyncio.sleep(0.001)
        assert await node.wait_delivered(30)
        assert node.negotiated.window == 16
        assert ints(master) == list(range(200))
        assert len(master.hellos) >= 3
        await node.close()
        await master.stop()
    run(go())


def test_stop_and_wait_when_window_not_granted(tmp_path):
    async def go():
        master = await FakeMaster(window=1).start()
        node = mk(master, tmp_path / "n.db")
        await node.start()
        for i in range(30):
            node.publish(TAG, i, DataType.INT32)
        assert await node.wait_delivered(20)
        assert node.negotiated.window == 1
        assert ints(master) == list(range(30))
        await node.close()
        await master.stop()
    run(go())


def test_go_back_n_after_nack(tmp_path):
    async def go():
        master = await FakeMaster().start()
        dropped = {"done": False}

        def nack(seq):
            if seq == 5 and not dropped["done"]:
                dropped["done"] = True
                master.last = 4
                return True
            return False
        master.nack_next = nack
        node = mk(master, tmp_path / "n.db")
        # publish before connecting so that the whole window is sent at once
        for i in range(12):
            node.publish(TAG, i, DataType.INT32)
        await node.start()
        assert await node.wait_delivered(20)
        assert ints(master) == list(range(12))
        # batches 5.. were sent again after the nack
        assert master.received_seqs.count(5) >= 2
        await node.close()
        await master.stop()
    run(go())


def test_resync_baseline_when_master_expects_a_sequence_the_outbox_lacks(tmp_path):
    async def go():
        master = await FakeMaster().start()
        master.last = 3
        node = mk(master, tmp_path / "n.db")
        t2 = uuid.uuid4()
        for i in range(8):
            node.publish(TAG, i, DataType.INT32)
        node.publish(t2, "latest", DataType.STRING)
        node.store.ack(8)   # sequences 1..8 are gone (retention), outbox starts at 9
        node.publish(TAG, 99, DataType.INT32)
        await node.start()
        assert await node.wait_delivered(20)
        base = [td for td in master.processed if td.is_resync_baseline]
        assert len(base) == 1
        by_tag = {d.guid: m.TagDeltaItem for d in base[0].deltas}
        assert TAG in by_tag and t2 in by_tag
        from lunalink.values import decode_value
        vals = {d.guid: decode_value(d.value_bytes, d.data_type) for d in base[0].deltas}
        assert vals[TAG] == 99 and vals[t2] == "latest"
        assert base[0].node_sequence == 10
        await node.close()
        await master.stop()
    run(go())


def test_sequence_survives_restart(tmp_path):
    async def go():
        master = await FakeMaster().start()
        db = tmp_path / "n.db"
        node = mk(master, db)
        s1 = [node.publish(TAG, i, DataType.INT32) for i in range(3)]
        await node.start()
        assert await node.wait_delivered(10)
        await node.close()
        node = mk(master, db)
        s2 = node.publish(TAG, 3, DataType.INT32)
        assert s1 == [1, 2, 3] and s2 == 4
        await node.start()
        assert await node.wait_delivered(10)
        assert ints(master) == [0, 1, 2, 3]
        await node.close()
        await master.stop()
    run(go())


def test_unacked_batches_survive_restart_and_are_resent(tmp_path):
    async def go():
        db = tmp_path / "n.db"
        node = LunaLinkNode("127.0.0.1", 9, node_id="n1", db_path=str(db))   # nothing listens
        for i in range(5):
            node.publish(TAG, i, DataType.INT32)
        node.store.close()
        master = await FakeMaster().start()
        node = mk(master, db)
        await node.start()
        assert await node.wait_delivered(10)
        assert ints(master) == list(range(5))
        await node.close()
        await master.stop()
    run(go())


def test_goodbye_sent_on_close_when_negotiated(tmp_path):
    async def go():
        master = await FakeMaster().start()
        node = mk(master, tmp_path / "n.db")
        await node.start()
        for _ in range(100):
            if node.connected:
                break
            await asyncio.sleep(0.02)
        await node.close()
        await asyncio.sleep(0.1)
        assert master.goodbyes == 1
        await master.stop()
        # not negotiated: no Goodbye
        master = await FakeMaster(grant=["caps-v1"]).start()
        node = mk(master, tmp_path / "n2.db")
        await node.start()
        for _ in range(100):
            if node.connected:
                break
            await asyncio.sleep(0.02)
        await node.close()
        await asyncio.sleep(0.1)
        assert master.goodbyes == 0
        await master.stop()
    run(go())


def test_hello_capabilities_offered(tmp_path):
    async def go():
        master = await FakeMaster().start()
        node = mk(master, tmp_path / "n.db", node_name="Line 1", auth_token="secret",
                  features=Features(max_payload=2048, window=8))
        await node.start()
        await node.wait_delivered(0.2)
        for _ in range(100):
            if master.hellos:
                break
            await asyncio.sleep(0.02)
        h = master.hellos[0]
        assert h.node_id == "n1" and h.node_name == "Line 1" and h.auth_token == "secret"
        for tok in ("lz4-block", "max-payload=2048", "goodbye", "window=8", "events-v1", "browse-v1",
                    "arrays-v1", "master-delta"):
            assert tok in h.capabilities, tok
        assert "no-compression" not in h.capabilities and h.timestamp_ms > 0
        await node.close()
        await master.stop()
        node2 = LunaLinkNode("127.0.0.1", 1, node_id="x", db_path=str(tmp_path / "x.db"),
                             features=Features(compression="none", window=1))
        assert "no-compression" in node2.features.tokens(False)
        assert not any(t.startswith("window=") for t in node2.features.tokens(False))
        node2.store.close()
    run(go())


def test_heartbeat_with_timestamp(tmp_path):
    async def go():
        master = await FakeMaster().start()
        node = mk(master, tmp_path / "n.db")
        await node.start()
        for _ in range(100):
            if master.heartbeats >= 2:
                break
            await asyncio.sleep(0.05)
        assert master.heartbeats >= 2
        hb = [mp.unpack(p) for t, p in master.frames if t == MsgType.HEARTBEAT][0]
        assert len(hb) == 20 and hb[0] > 1_700_000_000_000 and hb[13] == "parallel"
        await node.close()
        await master.stop()
    run(go())


def test_large_batches_compressed_with_lz4_block(tmp_path):
    async def go():
        master = await FakeMaster().start()
        node = mk(master, tmp_path / "n.db")
        await node.start()
        node.publish_batch([TagValue(uuid.uuid4(), 21.5, DataType.FLOAT32, tag_name="Temperature") for _ in range(40)])
        assert await node.wait_delivered(10)
        assert len(master.processed[0].deltas) == 40
        # the fake master asserts that a compressed frame implies negotiated lz4-block
        await node.close()
        await master.stop()
    run(go())


def test_decompress_both_containers():
    n = LunaLinkNode.__new__(LunaLinkNode)
    from lunalink.node import Negotiated
    data = mp.pack([[1] * 400])
    k4 = compression.k4os_compress(data)
    pb = compression.block_compress(data)
    n.negotiated = Negotiated(lz4_block=True)
    assert n._decompress(pb) == data and n._decompress(k4) == data     # fallback to the 1.x container
    n.negotiated = Negotiated(lz4_block=False)
    assert n._decompress(k4) == data and n._decompress(pb) == data


def test_arrays_dropped_without_arrays_v1(tmp_path):
    async def go():
        master = await FakeMaster(grant=["caps-v1"]).start()
        node = mk(master, tmp_path / "n.db")
        node.publish_batch([TagValue(TAG, 1, DataType.INT32), TagValue(uuid.uuid4(), [1, 2, 3], DataType.INT64_ARRAY),
                            TagValue(uuid.uuid4(), b"\x00", DataType.BLOB)])
        await node.start()
        assert await node.wait_delivered(10)
        assert [d.data_type for d in master.processed[0].deltas] == [3]
        await node.close()
        await master.stop()
        # with arrays-v1 they are delivered
        master = await FakeMaster().start()
        node = mk(master, tmp_path / "n2.db")
        node.publish_batch([TagValue(TAG, 1, DataType.INT32), TagValue(uuid.uuid4(), [1, 2, 3], DataType.INT64_ARRAY)])
        await node.start()
        assert await node.wait_delivered(10)
        assert [d.data_type for d in master.processed[0].deltas] == [3, 10]
        await node.close()
        await master.stop()
    run(go())


def test_events_go_through_outbox_only_with_events_v1(tmp_path):
    async def go():
        master = await FakeMaster(grant=["caps-v1"]).start()
        node = mk(master, tmp_path / "n.db")
        eid = node.publish_event("Door open", severity=500, category="alarm", requires_ack=True)
        node.publish(TAG, 1, DataType.INT32)
        await node.start()
        await asyncio.sleep(0.5)
        assert all(td.events is None for td in master.processed)     # held back in the durable queue
        assert node.store.pending_event_count() == 1
        await node.close()
        await master.stop()

        master = await FakeMaster().start()
        node = mk(master, tmp_path / "n.db")                         # same database
        await node.start()
        assert await node.wait_delivered(10)
        evs = [e for td in master.processed if td.events for e in td.events]
        assert len(evs) == 1 and evs[0].message == "Door open" and evs[0].guid if hasattr(evs[0], "guid") else True
        assert evs[0].event_id == eid.bytes_le and evs[0].requires_ack and evs[0].category == "alarm"
        await node.close()
        await master.stop()
    run(go())


def test_resync_baseline_keeps_events_of_replaced_batches(tmp_path):
    async def go():
        master = await FakeMaster().start()
        master.last = 1
        node = mk(master, tmp_path / "n.db")
        node.publish(TAG, 1, DataType.INT32)         # seq 1
        node.publish(TAG, 2, DataType.INT32)         # seq 2
        node.store.ack(2)                            # retention removed 1 and 2, master expects 2
        node.publish_event("E1")
        node.store.move_events_to_batch(0)           # seq 3 holds an event
        node.publish(TAG, 5, DataType.INT32)         # seq 4
        await node.start()
        assert await node.wait_delivered(10)
        base = [td for td in master.processed if td.is_resync_baseline]
        assert base and base[0].events and base[0].events[0].message == "E1"
        await node.close()
        await master.stop()
    run(go())


def _write_cmd(seq, cid, value=7, expires=0, query=False):
    from lunalink.values import encode_value
    return m.TagWriteCmd(seq, TAG.bytes_le, encode_value(value, DataType.INT32), 3, "T", cid, expires, query)


def test_write_idempotency_expiry_query_and_persistence(tmp_path):
    async def go():
        master = await FakeMaster().start()
        calls = []

        def handler(req):
            calls.append((req.tag_id, req.value, req.command_id))
            return True
        db = tmp_path / "n.db"
        node = mk(master, db, on_write=handler)
        await node.start()
        for _ in range(100):
            if node.connected:
                break
            await asyncio.sleep(0.02)
        send = lambda cmd: master.send_to_node(MsgType.TAG_WRITE_CMD, cmd.to_payload())
        await send(_write_cmd(1, "c1"))
        await send(_write_cmd(2, "c1"))                      # duplicate CommandId
        await send(_write_cmd(3, "c2", expires=1))           # already expired
        await send(_write_cmd(4, "c3", query=True))          # never seen
        await send(_write_cmd(5, "c1", query=True))
        for _ in range(100):
            if len(master.writes_acks) >= 5:
                break
            await asyncio.sleep(0.02)
        acks = {a.seq_ref: a for a in master.writes_acks}
        assert len(calls) == 1 and calls[0][1] == 7
        assert acks[1].status == 1 and acks[1].success and acks[1].command_id == "c1"
        assert acks[2].status == 1                           # stored status answered, not executed again
        assert acks[3].status == 3 and not acks[3].success and acks[3].error_message == "Expired"
        assert acks[4].status == 0
        assert acks[5].status == 1
        await node.close()
        # persistence across restart: command already executed is not executed again
        node = mk(master, db, on_write=handler)
        await node.start()
        for _ in range(100):
            if node.connected:
                break
            await asyncio.sleep(0.02)
        master.writes_acks.clear()
        await send(_write_cmd(6, "c1"))
        for _ in range(100):
            if master.writes_acks:
                break
            await asyncio.sleep(0.02)
        assert len(calls) == 1 and master.writes_acks[0].status == 1
        await node.close()
        await master.stop()
    run(go())


def test_write_failure_unknown_and_no_handler(tmp_path):
    async def go():
        master = await FakeMaster().start()

        def handler(req):
            if req.value == 1:
                return False
            if req.value == 2:
                raise WriteOutcomeUnknown()
            raise RuntimeError("boom")
        node = mk(master, tmp_path / "n.db", on_write=handler)
        await node.start()
        for _ in range(100):
            if node.connected:
                break
            await asyncio.sleep(0.02)
        for i, v in enumerate((1, 2, 3), start=1):
            await master.send_to_node(MsgType.TAG_WRITE_CMD, _write_cmd(i, f"k{i}", v).to_payload())
        for _ in range(100):
            if len(master.writes_acks) >= 3:
                break
            await asyncio.sleep(0.02)
        st = {a.seq_ref: a.status for a in master.writes_acks}
        assert st == {1: 2, 2: 0, 3: 2}
        await node.close()
        await master.stop()
    run(go())


def test_browse_request_answered(tmp_path):
    async def go():
        master = await FakeMaster().start()
        tags = [m.TagInventory(str(uuid.uuid4()), f"T{i}", "", "C", None, 1, "Float64", 0, f"Site/A/T{i}") for i in range(5)]
        node = mk(master, tmp_path / "n.db", browse_tags=lambda: tags)
        await node.start()
        for _ in range(100):
            if node.connected:
                break
            await asyncio.sleep(0.02)
        req = mp.pack(["r1", 2, 2, "Site/"])
        await master.send_to_node(MsgType.BROWSE_REQ, req)
        for _ in range(100):
            if master.browse_resps:
                break
            await asyncio.sleep(0.02)
        r = master.browse_resps[0]
        assert r[0] == "r1" and [t[1] for t in r[1]] == ["T2", "T3"] and r[2] is True and r[3] == 4
        await node.close()
        await master.stop()
    run(go())


def test_error_message_is_reported(tmp_path):
    async def go():
        master = await FakeMaster().start()
        seen = []
        node = mk(master, tmp_path / "n.db", on_error=seen.append)
        await node.start()
        for _ in range(100):
            if node.connected:
                break
            await asyncio.sleep(0.02)
        await master.send_to_node(MsgType.ERROR, m.ErrorMsg(9, "unauthorized-tag").to_payload())
        for _ in range(100):
            if seen:
                break
            await asyncio.sleep(0.02)
        assert seen[0].code == 9 and seen[0].name == "unauthorized-tag" and node.last_error.code == 9
        await node.close()
        await master.stop()
    run(go())


def test_rejected_hello_is_reported_and_retried(tmp_path):
    async def go():
        master = await FakeMaster(accept=False, reject_reason="invalid-credentials: no").start()
        node = mk(master, tmp_path / "n.db")
        await node.start()
        for _ in range(100):
            if len(master.hellos) >= 2:
                break
            await asyncio.sleep(0.05)
        assert len(master.hellos) >= 2 and node.last_reject_reason.startswith("invalid-credentials")
        assert not node.connected
        await node.close()
        await master.stop()
    run(go())


def test_master_delta_and_snapshot_values_applied(tmp_path):
    async def go():
        master = await FakeMaster().start()
        got = []
        node = mk(master, tmp_path / "n.db", on_remote_values=got.extend)
        await node.start()
        for _ in range(100):
            if node.connected:
                break
            await asyncio.sleep(0.02)
        from lunalink.values import encode_value
        item = m.TagDeltaItem(TAG, encode_value(2.5, DataType.FLOAT64), 1, 5, 6, "X")
        await master.send_to_node(MsgType.TAG_DELTA, m.TagDelta([item], 0, 0, False).to_payload())
        await master.send_to_node(MsgType.SNAPSHOT_RESP, mp.pack([[item.to_list()], 0]))
        for _ in range(100):
            if len(got) >= 2:
                break
            await asyncio.sleep(0.02)
        assert [g.value for g in got] == [2.5, 2.5] and got[0].tag_id == TAG
        await node.close()
        await master.stop()
    run(go())


def test_bad_frame_magic_from_master_closes_with_error(tmp_path):
    async def go():
        got = {}

        async def evil(reader, writer):
            await reader.read(200)
            writer.write(b"XXXX" + bytes(40))
            await writer.drain()
            data = await asyncio.wait_for(reader.read(200), 5)
            got["data"] = data
            writer.close()
        srv = await asyncio.start_server(evil, "127.0.0.1", 0)
        port = srv.sockets[0].getsockname()[1]
        node = LunaLinkNode("127.0.0.1", port, node_id="n1", db_path=str(tmp_path / "n.db"), reconnect_delay=0.2)
        await node.start()
        for _ in range(100):
            if "data" in got:
                break
            await asyncio.sleep(0.05)
        d = got["data"]
        assert d[:4] == b"LLNK" and d[5] == MsgType.ERROR
        assert m.ErrorMsg.from_payload(d[15:-2]).code == 1
        await node.close()
        srv.close()
    run(go())
