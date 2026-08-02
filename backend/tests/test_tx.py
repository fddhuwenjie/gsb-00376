"""
Python 多文档原子事务测试（与 frontend/test/tx.test.ts 对应）。

覆盖：部分投递原子性、事务内乱序/重复/重放、两文档交叉引用、
取消（标记先到 + 泄露成员 no-op + 版本向量连续）、
固定种子多事务随机轨迹 ≥3 种排列下 文档集合哈希 + 事务哈希 收敛。
"""

import os
import random
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from crdt_engine import RgaEngine
from tx_manager import TxManager

CHARS = "abcXYZ01"
SEEDS = [11, 20260802]


def make_mgr(actor: str) -> TxManager:
    return TxManager(actor, lambda d: RgaEngine(actor, d))


def cross_doc_tx(mgr: TxManager, text: str, title: str, ref_id: str):
    tx = mgr.begin_tx()
    tx.insert("doc1", text, 0).set_title("doc1", title).set_ref("doc1", ref_id, "doc2").insert(
        "doc2", f"<<{title}>>", 0
    )
    return tx


def deliver(mgr: TxManager, envs, times=1):
    for _ in range(times):
        for env in envs:
            mgr.route(env)


def test_partial_delivery_no_half_state():
    a, b = make_mgr("A"), make_mgr("B")
    envs = a.commit_local(cross_doc_tx(a, "hi", "标题", "r1"))
    assert len(envs) == 10

    deliver(b, envs[:9])
    assert b.get_engine("doc1").get_text() == ""
    assert b.get_engine("doc1").get_title() == ""
    assert b.get_engine("doc1").get_refs() == {}
    assert b.get_engine("doc2").get_text() == ""
    assert b.get_tx_status(envs[0]["tx"]["id"]) == "unresolved"

    status, _ = b.route(envs[9])
    assert status == "tx_applied"
    assert b.get_engine("doc1").get_text() == "hi"
    assert b.get_engine("doc1").get_title() == "标题"
    assert b.get_engine("doc1").get_refs() == {"r1": "doc2"}
    assert b.get_engine("doc2").get_text() == "<<标题>>"
    assert b.get_doc_set_hash() == a.get_doc_set_hash()
    assert b.get_tx_hash() == a.get_tx_hash()


def test_intra_tx_reorder_duplicate_replay():
    a, b, c = make_mgr("A"), make_mgr("B"), make_mgr("C")
    envs = a.commit_local(cross_doc_tx(a, "abc", "T", "r1"))

    rand = random.Random(5)
    shuffled = list(envs)
    rand.shuffle(shuffled)
    for env in shuffled:
        b.route(env)
        b.route(env)
    deliver(c, envs, times=2)

    for replica in (b, c):
        assert replica.get_engine("doc1").get_text() == "abc"
        assert len(replica.get_engine("doc1").get_all_nodes()) == 3
        assert replica.get_engine("doc2").get_text() == "<<T>>"
        assert replica.get_doc_set_hash() == a.get_doc_set_hash()
        assert replica.get_tx_hash() == a.get_tx_hash()


def test_two_doc_cross_reference():
    a, b = make_mgr("A"), make_mgr("B")
    tx = (
        a.begin_tx()
        .insert("doc1", "main", 0)
        .set_ref("doc1", "see", "doc2")
        .insert("doc2", "backup", 0)
        .set_ref("doc2", "back", "doc1")
    )
    deliver(b, a.commit_local(tx))
    assert b.get_engine("doc1").get_refs() == {"see": "doc2"}
    assert b.get_engine("doc2").get_refs() == {"back": "doc1"}
    assert b.get_doc_set_hash() == a.get_doc_set_hash()
    assert b.get_tx_hash() == a.get_tx_hash()


def test_tx_cancel_marker_first_and_leaked_members():
    a, b, c = make_mgr("A"), make_mgr("B"), make_mgr("C")
    builder = a.begin_tx().insert("doc1", "xyz", 0).set_title("doc1", "cancelled")
    marker = a.commit_cancel_local(builder, "doc1")
    assert marker["seq"] == 1  # 标记占作者下一个连续 seq

    for replica in (b, c):
        replica.route(marker)
        replica.route(marker)  # 重放
        assert replica.get_tx_status(builder.id) == "cancelled"
        assert replica.get_engine("doc1").get_text() == ""
        assert replica.get_engine("doc1").get_title() == ""
        assert len(replica.get_engine("doc1").get_all_nodes()) == 0
        # 版本向量与作者一致（标记占位推进）
        assert replica.get_engine("doc1").get_version() == a.get_engine("doc1").get_version()

    # 取消后作者继续新事务，副本照常收敛
    envs2 = a.commit_local(a.begin_tx().insert("doc1", "ok", 0))
    deliver(b, envs2)
    deliver(c, envs2)
    assert b.get_engine("doc1").get_text() == "ok"
    assert c.get_engine("doc1").get_text() == "ok"
    assert b.get_doc_set_hash() == a.get_doc_set_hash()
    assert c.get_doc_set_hash() == a.get_doc_set_hash()
    assert b.get_tx_hash() == c.get_tx_hash()


def test_cross_doc_same_opid_deps_not_confused():
    """跨文档相同 opId 不得互相满足依赖（回归）。"""
    a = make_mgr("A")
    base = a.get_engine("doc2").local_insert("y", 0)  # doc2/A:1
    tx = a.begin_tx().insert("doc1", "x", 0).insert("doc2", "z", 1)
    envs = a.commit_local(tx)
    assert envs[0]["opId"] == "A:1"   # doc1/A:1
    assert envs[1]["opId"] == "A:2"   # doc2/A:2
    assert "A:1" in envs[1]["deps"]   # 指 doc2 的 A:1，不是 doc1 的

    b = make_mgr("B")
    deliver(b, envs)  # 只投递 tx 成员：doc1/A:1 不得被误认为 doc2/A:1 的依赖
    assert b.get_tx_status(tx.id) == "unresolved"
    assert b.get_engine("doc2").get_text() == ""

    b.route(base)  # 补齐 doc2/A:1 → 解析且顺序正确
    assert b.get_tx_status(tx.id) == "applied"
    assert b.get_engine("doc2").get_text() == "yz"
    assert b.get_engine("doc1").get_text() == "x"
    assert b.get_doc_set_hash() == a.get_doc_set_hash()


def test_seeded_multi_tx_traces_converge():
    for seed in SEEDS:
        rand = random.Random(seed)
        actors = ["A", "B", "C"]
        docs = ["doc1", "doc2"]
        mgrs = {a: make_mgr(a) for a in actors}
        delivered = {a: set() for a in actors}
        all_envs = []

        for step in range(90):
            actor = actors[rand.randrange(3)]
            mgr = mgrs[actor]
            undelivered = [e for e in all_envs if e["actorId"] != actor and f"{e['documentId']}/{e['opId']}" not in delivered[actor]]
            rand.shuffle(undelivered)
            for e in undelivered[: rand.randrange(3)]:
                mgr.route(e)
                delivered[actor].add(f"{e['documentId']}/{e['opId']}")

            doc = docs[rand.randrange(2)]
            engine = mgr.get_engine(doc)
            length = len(engine.get_visible_nodes())
            roll = rand.random()
            new_envs = []
            if roll < 0.35:
                tx = mgr.begin_tx()
                tx.insert(doc, CHARS[rand.randrange(len(CHARS))], length)
                tx.set_title(doc, f"T{step}")
                tx.set_ref(doc, f"r{step % 3}", docs[1 - docs.index(doc)])
                new_envs = mgr.commit_local(tx)
            elif roll < 0.5 and length > 0:
                tx = mgr.begin_tx()
                pos = rand.randrange(length)
                tx.delete_range(doc, pos, pos + 1)
                tx.insert(docs[1 - docs.index(doc)], CHARS[rand.randrange(len(CHARS))], 0)
                new_envs = mgr.commit_local(tx)
            elif roll < 0.8:
                new_envs = [engine.local_insert(CHARS[rand.randrange(len(CHARS))], rand.randrange(length + 1))]
            elif length > 0:
                op = engine.local_delete(rand.randrange(length))
                new_envs = [op] if op else []
            for e in new_envs:
                delivered[actor].add(f"{e['documentId']}/{e['opId']}")
                all_envs.append(e)

        assert len(all_envs) > 60

        perms = [sorted(all_envs, key=lambda e: (e["documentId"], e["actorId"], e["seq"]))]
        for _ in range(3):
            shuffled = list(all_envs)
            rand.shuffle(shuffled)
            perms.append(shuffled)

        replicas = []
        for order in perms:
            replica = make_mgr("R")
            for e in order:
                replica.route(e)
                replica.route(e)  # 重放去重
            replicas.append(replica)

        base = replicas[0]
        for replica in replicas[1:]:
            assert replica.get_doc_set_hash() == base.get_doc_set_hash()
            assert replica.get_tx_hash() == base.get_tx_hash()
            for d in docs:
                assert replica.get_engine(d).get_text() == base.get_engine(d).get_text()
                assert replica.get_engine(d).get_title() == base.get_engine(d).get_title()
                assert replica.get_engine(d).get_refs() == base.get_engine(d).get_refs()
