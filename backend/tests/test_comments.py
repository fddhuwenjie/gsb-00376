"""
Python 评论与建议修改测试（与 frontend/test/comments.test.ts 对应）。

覆盖：锚点并发定位、orphaned、接受=普通事务、并发/重复/旧客户端接受、
重叠建议、快照恢复、tombstone 压缩、三客户端固定种子轨迹 ≥3 排列收敛。
"""

import os
import random
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from crdt_engine import RgaEngine
from tx_manager import TxManager

CHARS = "abcdef"
SEEDS = [31, 20260802]


def make_mgr(actor: str) -> TxManager:
    return TxManager(actor, lambda d: RgaEngine(actor, d))


def deliver(mgr: TxManager, envs, times=1):
    for _ in range(times):
        for e in envs:
            mgr.route(e)


def anchors(engine: RgaEngine, start: int, end: int):
    visible = engine.get_visible_nodes()
    if not visible:
        return None, None
    s = max(0, min(start, len(visible) - 1))
    e = max(s, min(end - 1, len(visible) - 1))
    return visible[s]["id"], visible[e]["id"]


def test_anchor_concurrent_positioning():
    a, b = make_mgr("A"), make_mgr("B")
    inserts = [a.get_engine("doc").local_insert(ch, i) for i, ch in enumerate("hello world")]
    deliver(b, inserts)
    s, e = anchors(a.get_engine("doc"), 3, 8)
    comment = a.get_engine("doc").local_add_comment(s, e, "注意")
    deliver(b, [comment])

    head_ins = a.get_engine("doc").local_insert("H", 0)
    dele = b.get_engine("doc").local_delete(3)
    deliver(b, [head_ins])
    deliver(a, [dele])

    cid = comment["payload"]["commentId"]
    ca = a.get_engine("doc").get_comment_state(cid)
    cb = b.get_engine("doc").get_comment_state(cid)
    assert ca["status"] == cb["status"] == "open"
    assert (ca["startPos"], ca["endPos"]) == (cb["startPos"], cb["endPos"])
    assert ca["quote"] == cb["quote"]
    assert a.get_engine("doc").get_state_hash() == b.get_engine("doc").get_state_hash()


def test_orphaned_on_full_range_delete_and_resolve():
    a, b = make_mgr("A"), make_mgr("B")
    inserts = [a.get_engine("doc").local_insert(ch, i) for i, ch in enumerate("abcdef")]
    deliver(b, inserts)
    s, e = anchors(a.get_engine("doc"), 1, 4)
    comment = a.get_engine("doc").local_add_comment(s, e, "c")
    deliver(b, [comment])
    dels = [a.get_engine("doc").local_delete(1) for _ in range(3)]
    deliver(b, dels)

    cid = comment["payload"]["commentId"]
    assert a.get_engine("doc").get_comment_state(cid)["status"] == "orphaned"
    assert b.get_engine("doc").get_comment_state(cid)["status"] == "orphaned"
    resolve = a.get_engine("doc").local_resolve_comment(cid)
    deliver(b, [resolve])
    assert b.get_engine("doc").get_comment_state(cid)["status"] == "resolved"


def test_accept_is_plain_transaction_reject_only_state():
    a, b = make_mgr("A"), make_mgr("B")
    inserts = [a.get_engine("doc").local_insert(ch, i) for i, ch in enumerate("the quick brown fox")]
    deliver(b, inserts)
    s, e = anchors(a.get_engine("doc"), 4, 9)
    sug = a.get_engine("doc").local_propose(s, e, "slow")
    deliver(b, [sug])
    sid = sug["payload"]["suggestionId"]

    acc = a.accept_suggestion_local("doc", sid)
    assert acc is not None and all("tx" in x for x in acc)
    deliver(b, acc)
    assert a.get_engine("doc").get_text() == "the slow brown fox"
    assert b.get_engine("doc").get_text() == "the slow brown fox"
    assert b.get_engine("doc").get_suggestion_state(sid)["status"] == "accepted"

    s2, e2 = anchors(a.get_engine("doc"), 10, 15)
    sug2 = a.get_engine("doc").local_propose(s2, e2, "red")
    deliver(b, [sug2])
    sid2 = sug2["payload"]["suggestionId"]
    rej = b.get_engine("doc").local_reject(sid2)
    before = b.get_engine("doc").get_text()
    deliver(a, [rej])
    assert b.get_engine("doc").get_text() == before
    assert a.get_engine("doc").get_suggestion_state(sid2)["status"] == "rejected"
    assert a.get_engine("doc").get_state_hash() == b.get_engine("doc").get_state_hash()


def test_concurrent_duplicate_and_stale_accept():
    a, b, c = make_mgr("A"), make_mgr("B"), make_mgr("C")
    inserts = [a.get_engine("doc").local_insert(ch, i) for i, ch in enumerate("the quick brown fox")]
    deliver(b, inserts)
    deliver(c, inserts)
    s, e = anchors(a.get_engine("doc"), 4, 9)
    sug = a.get_engine("doc").local_propose(s, e, "slow")
    deliver(b, [sug])
    deliver(c, [sug])
    sid = sug["payload"]["suggestionId"]

    acc_a = a.accept_suggestion_local("doc", sid)
    acc_b = b.accept_suggestion_local("doc", sid)
    deliver(a, acc_b)
    deliver(b, acc_a)
    deliver(c, acc_a)
    deliver(c, acc_b)

    # C（旧客户端视角，已见双方接受）与 A 重复接受 → 守卫拒绝
    assert c.accept_suggestion_local("doc", sid) is None
    assert a.accept_suggestion_local("doc", sid) is None

    for replica in (a, b, c):
        assert replica.get_engine("doc").get_text() == "the slow brown fox"
        assert replica.get_engine("doc").get_suggestion_state(sid)["status"] == "accepted"
    assert a.get_engine("doc").get_state_hash() == b.get_engine("doc").get_state_hash()
    assert b.get_engine("doc").get_state_hash() == c.get_engine("doc").get_state_hash()

    # 重放两次接受事务：仍无重复字符
    deliver(c, acc_a, times=2)
    deliver(c, acc_b, times=2)
    assert c.get_engine("doc").get_text() == "the slow brown fox"


def test_overlapping_suggestions_converge():
    a, b, c = make_mgr("A"), make_mgr("B"), make_mgr("C")
    inserts = [a.get_engine("doc").local_insert(ch, i) for i, ch in enumerate("the quick brown fox")]
    deliver(b, inserts)
    deliver(c, inserts)
    s1, e1 = anchors(a.get_engine("doc"), 4, 9)
    sug1 = a.get_engine("doc").local_propose(s1, e1, "slow")
    s2, e2 = anchors(a.get_engine("doc"), 8, 14)
    sug2 = a.get_engine("doc").local_propose(s2, e2, "XX")
    id1 = sug1["payload"]["suggestionId"]
    id2 = sug2["payload"]["suggestionId"]
    deliver(b, [sug1, sug2])
    deliver(c, [sug2, sug1])

    acc1 = a.accept_suggestion_local("doc", id1)
    acc2 = b.accept_suggestion_local("doc", id2)
    deliver(a, acc2)
    deliver(b, acc1)
    deliver(c, acc1)
    deliver(c, acc2)

    texts = {r.get_engine("doc").get_text() for r in (a, b, c)}
    assert len(texts) == 1
    hashes = {r.get_engine("doc").get_state_hash() for r in (a, b, c)}
    assert len(hashes) == 1
    for r in (a, b, c):
        assert r.get_engine("doc").get_suggestion_state(id1)["status"] == "accepted"
        assert r.get_engine("doc").get_suggestion_state(id2)["status"] == "accepted"


def test_snapshot_recovery_and_compaction_orphaned():
    a = make_mgr("A")
    inserts = [a.get_engine("doc").local_insert(ch, i) for i, ch in enumerate("abcdef")]
    s, e = anchors(a.get_engine("doc"), 1, 4)
    comment = a.get_engine("doc").local_add_comment(s, e, "c")
    dels = [a.get_engine("doc").local_delete(1) for _ in range(3)]
    ops = inserts + [comment] + dels

    compact = make_mgr("X")
    deliver(compact, ops)
    cid = comment["payload"]["commentId"]
    assert compact.get_engine("doc").get_comment_state(cid)["status"] == "orphaned"

    engine = compact.get_engine("doc")
    tomb_ids = [n["id"] for n in engine.get_all_nodes() if not n["visible"]]
    engine.remove_tombstones(tomb_ids)
    snap = engine.export_snapshot()

    restored = RgaEngine("R", "doc")
    restored.import_snapshot(snap)
    assert restored.get_text() == engine.get_text()
    assert restored.get_comment_state(cid)["status"] == "orphaned"
    assert restored.get_state_hash() == engine.get_state_hash()


def test_seeded_three_client_traces_converge():
    for seed in SEEDS:
        rand = random.Random(seed)
        actors = ["A", "B", "C"]
        doc = "doc"
        mgrs = {x: make_mgr(x) for x in actors}
        delivered = {x: set() for x in actors}
        all_envs = []

        def push(actor, envs):
            for e in envs:
                if e is None:
                    continue
                all_envs.append(e)
                delivered[actor].add(e["opId"])

        for step in range(120):
            actor = actors[rand.randrange(3)]
            mgr = mgrs[actor]
            engine = mgr.get_engine(doc)
            undelivered = [e for e in all_envs if e["actorId"] != actor and e["opId"] not in delivered[actor]]
            rand.shuffle(undelivered)
            for e in undelivered[: rand.randrange(4)]:
                mgr.route(e)
                delivered[actor].add(e["opId"])

            length = len(engine.get_visible_nodes())
            roll = rand.random()
            if roll < 0.45 or length == 0:
                push(actor, [engine.local_insert(CHARS[rand.randrange(len(CHARS))], rand.randrange(length + 1))])
            elif roll < 0.6:
                push(actor, [engine.local_delete(rand.randrange(length))])
            elif roll < 0.72:
                s, e = anchors(engine, rand.randrange(length), rand.randrange(length) + 1 + rand.randrange(2))
                push(actor, [engine.local_add_comment(s, e, f"c{step}")])
            elif roll < 0.84:
                s, e = anchors(engine, rand.randrange(length), rand.randrange(length) + 1)
                push(actor, [engine.local_propose(s, e, f"R{step}")])
            elif roll < 0.93:
                pending = [x for x in engine.list_suggestions() if x["status"] == "pending"]
                if pending:
                    push(actor, mgr.accept_suggestion_local(doc, pending[rand.randrange(len(pending))]["suggestionId"]) or [])
            else:
                pending = [x for x in engine.list_suggestions() if x["status"] == "pending"]
                if pending:
                    push(actor, [engine.local_reject(pending[rand.randrange(len(pending))]["suggestionId"])])
                else:
                    open_c = [x for x in engine.list_comments() if x["status"] == "open"]
                    if open_c:
                        push(actor, [engine.local_resolve_comment(open_c[rand.randrange(len(open_c))]["commentId"])])

        assert len(all_envs) > 80

        perms = [sorted(all_envs, key=lambda e: e["opId"])]
        for _ in range(3):
            shuffled = list(all_envs)
            rand.shuffle(shuffled)
            perms.append(shuffled)

        def summarize(r):
            e = r.get_engine(doc)
            return (
                e.get_text(),
                e.get_state_hash(),
                [(c["commentId"], c["status"], c["startPos"], c["endPos"]) for c in e.list_comments()],
                [(s["suggestionId"], s["status"], s["startPos"], s["endPos"]) for s in e.list_suggestions()],
                r.get_tx_hash(),
            )

        replicas = []
        for order in perms:
            r = make_mgr("R")
            for e in order:
                r.route(e)
                r.route(e)
            replicas.append(r)

        base = summarize(replicas[0])
        for r in replicas[1:]:
            assert summarize(r) == base
