"""
双客户端协议测试（真实 WebSocket 服务端 + 两个客户端）。

覆盖：插入、删除、断线重连、乱序、重复/重放、旧连接顶替、
      快照与 tombstone 压缩、压缩安全条件、过期向量重连。
"""

import asyncio
import json
import os
import socket
import sys
import threading
import time
import urllib.request

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from crdt_engine import RgaEngine
from tx_manager import TxManager

ENV_FIELDS = ("documentId", "actorId", "seq", "opId", "deps", "payload")


def free_port() -> int:
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


@pytest.fixture(scope="module")
def server(tmp_path_factory):
    db = tmp_path_factory.mktemp("db") / "protocol_test.db"
    os.environ["CRDT_DB_PATH"] = str(db)

    import doc_state
    doc_state.reset_states()

    import uvicorn
    from main import app

    port = free_port()
    config = uvicorn.Config(app, host="127.0.0.1", port=port, log_level="warning")
    srv = uvicorn.Server(config)
    thread = threading.Thread(target=srv.run, daemon=True)
    thread.start()
    for _ in range(200):
        if srv.started:
            break
        time.sleep(0.05)
    assert srv.started, "server failed to start"
    yield {"ws": f"ws://127.0.0.1:{port}", "http": f"http://127.0.0.1:{port}"}
    srv.should_exit = True
    thread.join(timeout=5)


def http_get(base: str, path: str) -> dict:
    with urllib.request.urlopen(base + path, timeout=5) as resp:
        return json.loads(resp.read())


def http_post(base: str, path: str) -> dict:
    req = urllib.request.Request(base + path, method="POST")
    with urllib.request.urlopen(req, timeout=5) as resp:
        return json.loads(resp.read())


class Client:
    """测试客户端：TxManager（多文档引擎）+ 协议处理（与前端同一信封语义）。"""

    def __init__(self, server, doc: str, actor: str):
        self.server = server
        self.doc = doc
        self.actor = actor
        self.txm = TxManager(actor, lambda d: RgaEngine(actor, d))
        self.sockets: dict[str, object] = {}
        self.welcomes: dict[str, dict] = {}
        self.acks: list[dict] = []

    @property
    def engine(self) -> RgaEngine:
        return self.txm.get_engine(self.doc)

    @property
    def ws(self):
        return self.sockets.get(self.doc)

    @property
    def welcome(self):
        return self.welcomes.get(self.doc)

    async def connect(self, version: dict | None = None):
        await self.connect_doc(self.doc, version)

    async def connect_doc(self, doc: str, version: dict | None = None):
        import websockets

        ws = await websockets.connect(f"{self.server['ws']}/ws/{doc}")
        self.sockets[doc] = ws
        engine = self.txm.get_engine(doc)
        v = engine.get_version() if version is None else version
        await ws.send(json.dumps({
            "type": "hello", "actorId": self.actor, "userName": self.actor, "version": v,
        }))
        welcome = await self.recv_type("welcome", doc=doc)
        self.welcomes[doc] = welcome
        if welcome.get("snapshot"):
            engine.import_snapshot(welcome["snapshot"])
        for op in welcome.get("ops", []):
            self.txm.route(op)
        await self.send_sync(doc)

    async def close(self):
        for ws in self.sockets.values():
            await ws.close()
        self.sockets.clear()

    async def handle(self, msg: dict):
        if msg["type"] == "op":
            env = {k: msg[k] for k in ENV_FIELDS}
            if msg.get("tx"):
                env["tx"] = msg["tx"]
            self.txm.route(env)
        elif msg["type"] == "op_ack":
            self.acks.append(msg)

    async def recv_type(self, msg_type: str, timeout: float = 5.0, doc: str | None = None) -> dict:
        ws = self.sockets[doc or self.doc]

        async def loop():
            while True:
                raw = await ws.recv()
                msg = json.loads(raw)
                await self.handle(msg)
                if msg["type"] == msg_type:
                    return msg

        return await asyncio.wait_for(loop(), timeout)

    async def pump_until(self, pred, timeout: float = 5.0):
        """轮询所有 socket，直到谓词满足（处理多文档消息的交错到达）。"""
        loop = asyncio.get_event_loop()
        end = loop.time() + timeout
        pending = {}
        try:
            for doc, ws in self.sockets.items():
                pending[asyncio.ensure_future(ws.recv())] = doc
            while not pred():
                remaining = end - loop.time()
                if remaining <= 0:
                    raise AssertionError("pump_until timeout")
                done, _ = await asyncio.wait(
                    pending.keys(), timeout=remaining, return_when=asyncio.FIRST_COMPLETED
                )
                if not done:
                    continue
                for task in done:
                    doc = pending.pop(task)
                    try:
                        msg = json.loads(task.result())
                    except Exception:
                        return
                    await self.handle(msg)
                    pending[asyncio.ensure_future(self.sockets[doc].recv())] = doc
        finally:
            for task in pending:
                task.cancel()

    async def send_raw(self, msg: dict, doc: str | None = None):
        await self.sockets[doc or self.doc].send(json.dumps(msg))

    async def send_op(self, op: dict):
        # 按信封 documentId 路由到对应 socket（跨文档事务成员可经默认 socket）
        await self.send_raw({"type": "op", **op})

    async def send_ops(self, ops: list[dict]):
        for op in ops:
            await self.send_op(op)

    async def local_insert(self, ch: str, pos: int) -> dict:
        op = self.engine.local_insert(ch, pos)
        await self.send_op(op)
        return op

    async def local_delete(self, pos: int) -> dict:
        op = self.engine.local_delete(pos)
        await self.send_op(op)
        return op

    async def send_sync(self, doc: str | None = None):
        doc = doc or self.doc
        await self.send_raw({"type": "sync", "version": self.txm.get_engine(doc).get_version()}, doc=doc)


def run(coro):
    return asyncio.run(coro)


# ---------------------------------------------------------------------- 用例

def test_insert_delete_convergence(server):
    async def scenario():
        doc = "proto-basic"
        a = Client(server, doc, "A")
        b = Client(server, doc, "B")
        await a.connect()
        await b.connect()

        for i, ch in enumerate("hello"):
            await a.local_insert(ch, i)
        await b.pump_until(lambda: b.engine.get_text() == "hello")
        await a.pump_until(lambda: len(a.acks) >= 5)
        assert all(ack["status"] == "ok" for ack in a.acks[:5])
        assert [ack["watermark"] for ack in a.acks[:5]] == [1, 2, 3, 4, 5]

        await b.local_delete(1)
        await a.pump_until(lambda: a.engine.get_text() == "hllo")

        assert a.engine.get_text() == b.engine.get_text() == "hllo"
        assert a.engine.get_state_hash() == b.engine.get_state_hash()

        state = http_get(server["http"], f"/api/docs/{doc}")
        assert state["text"] == "hllo"
        assert state["hash"] == a.engine.get_state_hash()
        assert state["watermarks"] == {"A": 5, "B": 1}

        await a.close()
        await b.close()

    run(scenario())


def test_disconnect_reconnect_incremental_catchup(server):
    async def scenario():
        doc = "proto-reconnect"
        a = Client(server, doc, "A")
        b = Client(server, doc, "B")
        await a.connect()
        await b.connect()

        await a.local_insert("a", 0)
        await a.local_insert("b", 1)
        await b.pump_until(lambda: b.engine.get_text() == "ab")

        # B 断线；A 继续编辑（等 ack 确保全部入库后再重连）
        await b.close()
        await a.local_insert("c", 2)
        await a.local_insert("d", 3)
        await a.local_insert("e", 4)
        await a.pump_until(lambda: len(a.acks) >= 5)

        # B 重连：向量未过期 → 增量补齐（无快照）
        await b.connect()
        assert b.welcome["snapshot"] is None
        assert len(b.welcome["ops"]) == 3
        assert b.engine.get_text() == "abcde"
        assert b.engine.get_state_hash() == a.engine.get_state_hash()

        await a.close()
        await b.close()

    run(scenario())


def test_duplicate_out_of_order_and_replay(server):
    async def scenario():
        doc = "proto-dup"
        a = Client(server, doc, "A")
        await a.connect()

        op1 = await a.local_insert("x", 0)
        await a.pump_until(lambda: len(a.acks) == 1)
        assert a.acks[-1]["status"] == "ok"

        # 重复投递同一信封 → duplicate，不再广播/入库
        await a.send_op(op1)
        await a.pump_until(lambda: len(a.acks) == 2)
        assert a.acks[-1]["status"] == "duplicate"
        assert a.acks[-1]["watermark"] == 1

        # 制造 seq 缺口：先发 seq3 → out_of_order（不入库）
        op2 = a.engine.local_insert("y", 1)
        op3 = a.engine.local_insert("z", 2)
        await a.send_op(op3)
        await a.pump_until(lambda: len(a.acks) == 3)
        assert a.acks[-1]["status"] == "out_of_order"
        assert a.acks[-1]["watermark"] == 1

        state = http_get(server["http"], f"/api/docs/{doc}")
        assert state["text"] == "x"  # seq3 未入库

        # 补齐 seq2 后重发 seq3 → 连续推进
        await a.send_op(op2)
        await a.pump_until(lambda: len(a.acks) == 4)
        assert a.acks[-1]["status"] == "ok" and a.acks[-1]["watermark"] == 2
        await a.send_op(op3)
        await a.pump_until(lambda: len(a.acks) == 5)
        assert a.acks[-1]["status"] == "ok" and a.acks[-1]["watermark"] == 3

        # 重连重放整批 → 全部 duplicate，不产生重复字符
        for op in (op1, op2, op3):
            await a.send_op(op)
        await a.pump_until(lambda: len(a.acks) == 8)
        assert all(ack["status"] == "duplicate" for ack in a.acks[-3:])

        b = Client(server, doc, "B")
        await b.connect()
        assert b.engine.get_text() == "xyz"
        assert len(b.engine.get_all_nodes()) == 3

        await a.close()
        await b.close()

    run(scenario())


def test_single_active_socket_replaces_old(server):
    async def scenario():
        import websockets

        doc = "proto-single"
        a1 = Client(server, doc, "A")
        await a1.connect()

        # 同一 actor 第二个连接顶替旧连接
        a2 = Client(server, doc, "A")
        await a2.connect()

        # 旧连接被服务端关闭
        try:
            await asyncio.wait_for(a1.ws.recv(), timeout=5)
            raise AssertionError("old socket should be closed")
        except websockets.exceptions.ConnectionClosed as e:
            assert e.code == 4000

        await a2.local_insert("x", 0)
        await a2.pump_until(lambda: len(a2.acks) == 1)
        assert a2.acks[-1]["status"] == "ok"

        state = http_get(server["http"], f"/api/docs/{doc}")
        assert state["text"] == "x"

        await a2.close()

    run(scenario())


def test_compaction_stale_snapshot_and_no_reinjection(server):
    async def scenario():
        doc = "proto-compact"
        a = Client(server, doc, "A")
        b = Client(server, doc, "B")
        await a.connect()
        await b.connect()

        insert_ops = []
        for i, ch in enumerate("abc"):
            insert_ops.append(await a.local_insert(ch, i))
        await b.pump_until(lambda: b.engine.get_text() == "abc")

        delete_op = await b.local_delete(0)
        await a.pump_until(lambda: a.engine.get_text() == "bc")
        await a.send_sync()
        await b.send_sync()
        await asyncio.sleep(0.2)

        # 压缩：所有已知 actor 的确认水位都越过 tombstone
        report = http_post(server["http"], f"/api/docs/{doc}/compact")
        assert report["horizon"] == {"A": 3, "B": 1}
        assert report["removedOps"] == 4
        assert report["removedTombstones"] == [insert_ops[0]["opId"]]
        assert report["text"] == "bc"
        assert report["snapshot"]["hash"] == report["hash"]

        state = http_get(server["http"], f"/api/docs/{doc}")
        assert state["opCount"] == 0  # 已压缩操作从日志清除
        assert state["horizon"] == {"A": 3, "B": 1}

        # 过期向量重连：必须取得新快照
        a_stale = Client(server, doc, "A")
        a_stale.engine.apply(insert_ops[0])  # 旧客户端只有 {A:1}
        await a_stale.connect()
        assert a_stale.welcome["snapshot"] is not None
        assert a_stale.welcome["snapshot"]["hash"] == report["hash"]
        assert a_stale.engine.get_text() == "bc"

        # 已压缩操作重新注入 → duplicate，状态不变
        await a_stale.send_op(insert_ops[1])
        await a_stale.pump_until(lambda: len(a_stale.acks) == 1)
        assert a_stale.acks[-1]["status"] == "duplicate"

        # 过期客户端基于快照继续编辑：seq 从快照版本之后连续
        new_op = await a_stale.local_insert("X", 2)
        assert new_op["seq"] == 4
        await a_stale.pump_until(lambda: any(ack["status"] == "ok" for ack in a_stale.acks))
        state = http_get(server["http"], f"/api/docs/{doc}")
        assert state["text"] == "bcX"

        # 新客户端取得快照 + 增量后与过期客户端收敛
        c = Client(server, doc, "C")
        await c.connect()
        assert c.engine.get_text() == "bcX"
        assert c.engine.get_state_hash() == a_stale.engine.get_state_hash()

        await a.close()
        await b.close()
        await a_stale.close()
        await c.close()

    run(scenario())


def test_compaction_blocked_until_all_actors_acknowledge(server):
    async def scenario():
        doc = "proto-blocked"
        a = Client(server, doc, "A")
        b = Client(server, doc, "B")
        await a.connect()
        # B 以空向量接入，之后故意不上报 sync
        await b.connect(version={})

        await a.local_insert("x", 0)
        await a.local_insert("y", 1)
        await b.pump_until(lambda: b.engine.get_text() == "xy")
        delete_op = await a.local_delete(0)
        await b.pump_until(lambda: b.engine.get_text() == "y")
        await a.send_sync()
        await asyncio.sleep(0.2)

        # B 从未上报 → 压缩被安全条件阻止
        report = http_post(server["http"], f"/api/docs/{doc}/compact")
        assert report["removedOps"] == 0
        assert report["removedTombstones"] == []

        # B 上报确认水位后 → 压缩放行
        await b.send_sync()
        await asyncio.sleep(0.2)
        report = http_post(server["http"], f"/api/docs/{doc}/compact")
        assert report["removedOps"] == 3
        assert report["removedTombstones"] == [delete_op["payload"]["targetId"]]
        assert report["text"] == "y"

        await a.close()
        await b.close()

    run(scenario())


def test_delete_before_insert_over_wire(server):
    """删除先于插入到达（服务端按序广播，但客户端重放乱序时仍最终生效）。"""
    async def scenario():
        doc = "proto-del-first"
        a = Client(server, doc, "A")
        b = Client(server, doc, "B")
        await a.connect()
        await b.connect()

        i1 = await a.local_insert("m", 0)
        i2 = await a.local_insert("n", 1)
        dele = await a.local_delete(0)
        await b.pump_until(lambda: b.engine.get_text() == "n")

        # 新客户端 C 以乱序方式本地重放同一操作集（模拟消息乱序）
        c_engine = RgaEngine("C", doc)
        status, _ = c_engine.apply(dele)
        assert status == "pending"
        c_engine.apply(i2)
        c_engine.apply(i1)
        assert c_engine.get_text() == "n"
        assert c_engine.get_state_hash() == b.engine.get_state_hash()

        await a.close()
        await b.close()

    run(scenario())
