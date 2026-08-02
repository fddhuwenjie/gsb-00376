"""
Python 引擎收敛测试：固定种子随机轨迹 + ≥3 种排列。
与 frontend/test/convergence.test.ts 对应，并含跨语言规范化哈希校验。
"""

import os
import random
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from crdt_engine import RgaEngine, state_hash, canonical_string

CHARS = "abcdefghijXYZ0123\n"
SEEDS = [7, 1234, 20260802]


def generate_trace(seed: int, actor_count: int, steps: int):
    rand = random.Random(seed)
    actors = [f"actor-{i}" for i in range(actor_count)]
    engines = {a: RgaEngine(a, "doc") for a in actors}
    delivered = {a: set() for a in actors}
    all_ops: list[dict] = []
    partition = (int(steps * 0.3), int(steps * 0.6))
    buffered: list[dict] = []

    for step in range(steps):
        actor = actors[rand.randrange(actor_count)]
        engine = engines[actor]
        in_partition = partition[0] <= step < partition[1]

        if not in_partition:
            all_ops.extend(buffered)
            buffered.clear()
            pending = [op for op in all_ops if op["actorId"] != actor and op["opId"] not in delivered[actor]]
            rand.shuffle(pending)
            for op in pending[: rand.randrange(4)]:
                engine.apply(op)
                delivered[actor].add(op["opId"])

        length = len(engine.get_visible_nodes())
        if rand.random() < 0.65 or length == 0:
            pos = rand.randrange(length + 1)
            ch = CHARS[rand.randrange(len(CHARS))]
            op = engine.local_insert(ch, pos)
        else:
            op = engine.local_delete(rand.randrange(length))
        if op:
            delivered[actor].add(op["opId"])
            if in_partition:
                buffered.append(op)
            else:
                all_ops.append(op)

    return all_ops + buffered, actors


def fingerprint(engine: RgaEngine):
    return engine.get_text(), engine.get_version(), engine.get_state_hash(), len(engine.pending)


def test_seeded_traces_converge_across_permutations():
    for seed in SEEDS:
        ops, actors = generate_trace(seed, 3, 150)
        assert len(ops) > 50

        rand = random.Random(seed ^ 0x9E3779B9)
        orderings = [sorted(ops, key=lambda o: (o["actorId"], o["seq"]))]
        for _ in range(3):
            shuffled = list(ops)
            rand.shuffle(shuffled)
            orderings.append(shuffled)

        base = None
        for order in orderings:
            for actor in actors:
                engine = RgaEngine(actor, "doc")
                for op in order:
                    engine.apply(op)
                    engine.apply(op)  # 重放：必须去重
                fp = fingerprint(engine)
                if base is None:
                    base = fp
                else:
                    assert fp == base, f"seed={seed} 排列间不一致: {fp} != {base}"


def test_pending_release_and_delete_before_insert():
    a = RgaEngine("a", "doc")
    i1 = a.local_insert("a", 0)
    i2 = a.local_insert("b", 1)
    dele = a.local_delete(0)

    b = RgaEngine("b", "doc")
    status, _ = b.apply(dele)
    assert status == "pending"  # 删除目标未到
    status, _ = b.apply(i2)
    assert status == "pending"  # i2 依赖 i1
    status, released = b.apply(i1)
    assert status == "applied"
    assert released == [i1["opId"], i2["opId"], dele["opId"]]
    assert b.get_text() == "b"
    assert b.get_state_hash() == a.get_state_hash()


def test_duplicate_replay_no_double_chars():
    a = RgaEngine("a", "doc")
    ops = [a.local_insert(c, i) for i, c in enumerate("hello")]

    b = RgaEngine("b", "doc")
    rand = random.Random(42)
    shuffled = list(ops)
    rand.shuffle(shuffled)
    for op in shuffled:
        b.apply(op)
    for op in shuffled:
        status, _ = b.apply(op)
        assert status == "duplicate"
    assert b.get_text() == "hello"
    assert len(b.get_all_nodes()) == 5


def test_snapshot_roundtrip_and_tamper_rejection():
    ops, actors = generate_trace(99, 2, 80)
    full = RgaEngine(actors[0], "doc")
    for op in ops:
        full.apply(op)

    half = len(ops) // 2
    via = RgaEngine(actors[1], "doc")
    for op in ops[:half]:
        via.apply(op)

    snapshot = via.export_snapshot()
    restored = RgaEngine(actors[1], "doc")
    restored.import_snapshot(snapshot)
    assert restored.get_state_hash() == snapshot["hash"]
    for op in ops[half:]:
        restored.apply(op)
    assert fingerprint(restored) == fingerprint(full)

    bad = dict(snapshot)
    bad["nodes"] = [list(n) for n in snapshot["nodes"]]
    bad["nodes"][0][1] = "X"
    try:
        RgaEngine("c", "doc").import_snapshot(bad)
        assert False, "should raise"
    except ValueError:
        pass


def test_cursor_anchor_moves_left_deterministically():
    a = RgaEngine("a", "doc")
    a.local_insert("a", 0)
    a.local_insert("b", 1)
    a.local_insert("c", 2)
    anchor = a.anchor_for_position(2)
    a.local_delete(1)
    assert a.get_text() == "ac"
    assert a.cursor_position(anchor) == 1
    a.local_delete(0)
    assert a.cursor_position(anchor) == 0


def test_cross_language_canonical_hash():
    """规范化串与哈希必须与 TS 实现逐字节一致（值与 convergence.test.ts 相同）。"""
    version = {"b": 2, "a": 1}
    nodes = [("a:1", "x", True, None), ("b:2", "y", False, "a:1")]
    redirects = {"a:9": None, "b:7": "a:1"}
    registers = {"__title__": ("hi", "a", 1), "ref:r1": (None, "b", 2)}
    comments = {"c1": ["n1", "n2", "hi", "A", "B", 3]}
    suggestions = {"s1": ["a", "b", "l", "xy", "A", "B", 4, "accepted"]}
    assert canonical_string(version, nodes, redirects, registers, comments, suggestions) == (
        "a:1,b:2\na:1,120,1,;b:2,121,0,a:1\na:9>,b:7>a:1\n"
        "__title__>104.105@a:1,ref:r1>@b:2\nc1>n1,n2,104.105,A,B:3\n"
        "s1>a,b,l,120.121,A,B:4,accepted"
    )
    assert (
        state_hash(version, nodes, redirects, registers, comments, suggestions)
        == "ed3a2adcdc008faf9be787a403279a1f877b8eece473d2fb9ac3cc596ab177a0"
    )
