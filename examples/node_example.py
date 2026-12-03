"""Publish a simulated temperature to a LunaLink master and accept remote writes.

    python examples/node_example.py --host 127.0.0.1 --port 7788 --node-id pi-1 --token secret
"""
import argparse
import asyncio
import logging
import math
import uuid

from lunalink import DataType, LunaLinkNode, WriteRequest

TEMPERATURE = uuid.UUID("00112233-4455-6677-8899-aabbccddeeff")
SETPOINT = uuid.UUID("00112233-4455-6677-8899-aabbccddee00")


async def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=7788)
    ap.add_argument("--node-id", default="python-demo")
    ap.add_argument("--token", default=None)
    ap.add_argument("--db", default="lunalink-node.db")
    args = ap.parse_args()
    logging.basicConfig(level=logging.INFO)

    def on_write(req: WriteRequest) -> bool:
        # Called at most once per CommandId, even if the master retries after a reconnect.
        print(f"write {req.tag_id} = {req.value!r}")
        return req.tag_id == SETPOINT

    node = LunaLinkNode(args.host, args.port, node_id=args.node_id, db_path=args.db,
                        auth_token=args.token, on_write=on_write)
    await node.start()
    try:
        t = 0.0
        while True:
            # Durable as soon as publish() returns; delivered in order, retried until acknowledged.
            node.publish(TEMPERATURE, 21.5 + 2 * math.sin(t), DataType.FLOAT32, tag_name="Temperature")
            t += 0.2
            await asyncio.sleep(1)
    finally:
        await node.close()   # sends Goodbye when the master supports it


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
