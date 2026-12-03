"""Integration tests against a real .NET master (NuGet package LunaLink 1.2.0) through
``interop/Harness``. Build the harness once::

    dotnet build interop/Harness -c Release -o interop/Harness/bin

Tests are skipped when ``dotnet`` or the built harness is missing.
"""
import asyncio
import os
import shutil
import socket
import subprocess
import time
import uuid
from pathlib import Path

import pytest

from lunalink import DataType, Features, LunaLinkNode, TagValue

ROOT = Path(__file__).resolve().parent.parent
DLL = ROOT / "interop" / "Harness" / "bin" / "LunaLinkHarness.dll"

pytestmark = [
    pytest.mark.interop,
    pytest.mark.skipif(shutil.which("dotnet") is None or not DLL.exists(),
                       reason="dotnet or interop harness (interop/Harness/bin) not available"),
]


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class Master:
    def __init__(self, tmp, port=None):
        self.port = port or free_port()
        self.data = tmp / "master-data"
        self.log = tmp / "master.log"
        self.proc = None

    def start(self):
        self.data.mkdir(exist_ok=True)
        self.proc = subprocess.Popen(
            ["dotnet", str(DLL), "--port", str(self.port), "--data-dir", str(self.data), "--log", str(self.log)],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        deadline = time.time() + 30
        while time.time() < deadline:
            try:
                with socket.create_connection(("127.0.0.1", self.port), timeout=0.2):
                    return self
            except OSError:
                time.sleep(0.1)
        raise RuntimeError("harness did not start")

    def stop(self):
        if self.proc:
            self.proc.kill()
            self.proc.wait()
            self.proc = None

    def lines(self, prefix=None):
        if not self.log.exists():
            return []
        ls = self.log.read_text().splitlines()
        return [l for l in ls if prefix is None or l.startswith(prefix)]

    def dps(self):
        out = []
        for l in self.lines("DP "):
            _, tag, dt, q, ts, val = l.split(" ", 5)
            out.append((tag, dt, int(q), int(ts), val))
        return out


@pytest.fixture
def master(tmp_path):
    m = Master(tmp_path).start()
    yield m
    m.stop()


def wait_for(pred, timeout=30):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if pred():
            return True
        time.sleep(0.05)
    return False


def make_node(master, tmp_path, name="py.db", **kw):
    kw.setdefault("reconnect_delay", 0.2)
    kw.setdefault("heartbeat_interval", 1)
    return LunaLinkNode("127.0.0.1", master.port, node_id="py-node-1", db_path=str(tmp_path / name), **kw)


def test_values_arrive_in_order_across_forced_reconnects(master, tmp_path):
    tag = uuid.UUID("00112233-4455-6677-8899-aabbccddeeff")
    N = 300

    async def go():
        node = make_node(master, tmp_path)
        await node.start()
        for i in range(N):
            node.publish(tag, float(i), DataType.FLOAT64, timestamp_ms=1_800_000_000_000 + i)
            if i in (100, 200):
                node.drop_connection()       # forced reconnect, mid stream
            await asyncio.sleep(0.002)
        ok = await node.wait_delivered(60)
        window = node.negotiated.window
        reconnects = node.reconnect_count
        await node.close()
        return ok, window, reconnects

    ok, window, reconnects = asyncio.run(go())
    assert ok
    assert reconnects >= 2
    assert window == 1                     # the 1.2.0 master does not grant window (2.0 feature)
    assert wait_for(lambda: len(master.dps()) >= N)
    dps = master.dps()
    assert len(dps) == N, f"expected exactly {N} values, got {len(dps)}"
    assert [float(d[4]) for d in dps] == [float(i) for i in range(N)]
    assert [d[3] for d in dps] == [1_800_000_000_000 + i for i in range(N)]
    assert all(d[0] == str(tag) and d[1] == "Float64" and d[2] == 1 for d in dps)
    assert master.lines("HELLO")[0].startswith("HELLO py-node-1")


def test_all_scalar_types_through_real_master(master, tmp_path):
    t = {n: uuid.uuid4() for n in "bsuifdtem"}
    async def go():
        node = make_node(master, tmp_path)
        await node.start()
        node.publish_batch([
            TagValue(t["b"], True, DataType.BOOL, timestamp_ms=1),
            TagValue(t["s"], -1234, DataType.INT16, timestamp_ms=2),
            TagValue(t["u"], 65000, DataType.UINT16, timestamp_ms=3),
            TagValue(t["i"], -70000, DataType.INT32, timestamp_ms=4),
            TagValue(t["f"], 21.5, DataType.FLOAT32, timestamp_ms=5),
            TagValue(t["d"], 3.25, DataType.FLOAT64, timestamp_ms=6, tag_name="D"),
            TagValue(t["t"], "hello", DataType.STRING, timestamp_ms=7),
            TagValue(t["e"], "RUNNING", DataType.ENUM, timestamp_ms=8),
            TagValue(t["m"], 4000000000, DataType.UINT32, timestamp_ms=9),
        ])
        assert await node.wait_delivered(30)
        await node.close()
    asyncio.run(go())
    assert wait_for(lambda: len(master.dps()) >= 9)
    got = {d[0]: d for d in master.dps()}
    assert got[str(t["b"])][4] in ("True", "true", "1")
    assert float(got[str(t["f"])][4]) == 21.5 and got[str(t["f"])][1] == "Float32"
    assert got[str(t["i"])][4] == "-70000"
    assert got[str(t["t"])][4] == "hello" and got[str(t["e"])][4] == "RUNNING"
    assert got[str(t["m"])][4] == "4000000000"
    assert got[str(t["s"])][4] == "-1234" and got[str(t["u"])][4] == "65000"


def test_no_loss_when_master_restarts(master, tmp_path):
    """The master process is killed and restarted on the same data directory (persistent inbox)."""
    tag = uuid.uuid4()

    async def go():
        node = make_node(master, tmp_path, "restart.db", ack_timeout=2)
        await node.start()
        for i in range(60):
            node.publish(tag, i, DataType.INT32)
            await asyncio.sleep(0.002)
        await asyncio.sleep(0.5)
        master.stop()
        for i in range(60, 120):
            node.publish(tag, i, DataType.INT32)   # queued in the durable outbox while the master is down
        await asyncio.sleep(0.5)
        master.start()
        ok = await node.wait_delivered(60)
        await node.close()
        return ok
    assert asyncio.run(go())
    vals = [int(d[4]) for d in master.dps() if d[0] == str(tag)]
    # at-least-once delivery (spec 8.3): nothing missing, order preserved, a retry may repeat a batch
    assert sorted(set(vals)) == list(range(120))
    dedup = [v for i, v in enumerate(vals) if i == 0 or v != vals[i - 1]]
    assert dedup == sorted(dedup)


def test_compression_negotiation_against_old_master_is_harmless(master, tmp_path):
    """A 1.2.0 master ignores lz4-block: the node must keep sending uncompressed and still decode replies."""
    async def go():
        node = make_node(master, tmp_path, "big.db", features=Features(compression="lz4-block"))
        await node.start()
        node.publish_batch([TagValue(uuid.uuid4(), float(i), DataType.FLOAT64, tag_name="Temperature") for i in range(60)])
        ok = await node.wait_delivered(30)
        lz4 = node.negotiated.lz4_block
        await node.close()
        return ok, lz4
    ok, lz4 = asyncio.run(go())
    assert ok and lz4 is False
    assert wait_for(lambda: len(master.dps()) >= 60)
