"""Seeded random-trace convergence tests for the RGA engine.

A *trace* is a set of operation envelopes produced by simulating several actors
that concurrently insert and delete characters.  Convergence is proven by
applying the same trace in many different delivery orders (permutations /
shuffles) to fresh replicas and asserting every replica ends with identical
text, version vector and state hash.

Fixed seeds keep the traces reproducible; the seeds and the observed converged
text are recorded in the README.
"""

import itertools
import random

import pytest

from envelope import Envelope
from rga import RGA


# --------------------------------------------------------------------------- #
# Trace generation
# --------------------------------------------------------------------------- #

def build_random_trace(seed: int, actors, n_ops: int):
    """Simulate ``actors`` editing a shared document, returning the full list of
    envelopes in causal (per-actor) order.

    Each actor keeps its own replica so that generated ops have valid deps.
    Actors periodically merge a random subset of already-generated ops from the
    global pool, modelling concurrency and out-of-order awareness.
    """
    rng = random.Random(seed)
    replicas = {a: RGA() for a in actors}
    seqs = {a: 0 for a in actors}
    pool = []  # all envelopes generated so far

    for _ in range(n_ops):
        actor = rng.choice(actors)
        rga = replicas[actor]

        # Occasionally sync this actor with a random slice of the pool so its
        # future ops depend on others' ops (real concurrency).
        if pool and rng.random() < 0.5:
            for env in rng.sample(pool, k=rng.randint(1, len(pool))):
                rga.apply(env)

        visible = rga.visible_ids()
        do_delete = visible and rng.random() < 0.3

        seqs[actor] += 1
        seq = seqs[actor]
        if do_delete:
            target = rng.choice(visible)
            env = Envelope.delete("doc", actor, seq, target)
        else:
            ch = rng.choice("abcdefghij")
            if visible and rng.random() < 0.7:
                idx = rng.randint(0, len(visible) - 1)
                origin_left = visible[idx]
            else:
                origin_left = None  # insert at head
            env = Envelope.insert("doc", actor, seq, ch, origin_left)

        rga.apply(env)
        pool.append(env)

    return pool


def converge(trace, order):
    rga = RGA()
    for env in order:
        rga.apply(env)
    return rga


# --------------------------------------------------------------------------- #
# Tests
# --------------------------------------------------------------------------- #

SEEDS = [1, 7, 42, 1337, 2024]


@pytest.mark.parametrize("seed", SEEDS)
def test_random_trace_converges_under_shuffles(seed):
    """Every shuffle of a seeded trace converges to the same text/vv/hash."""
    actors = ["A", "B", "C"]
    trace = build_random_trace(seed, actors, n_ops=40)

    rng = random.Random(seed)
    baseline = converge(trace, trace)
    results = {(baseline.text(), baseline.state_hash())}
    vvs = [baseline.version_vector]

    # At least a dozen random permutations plus the causal order.
    for _ in range(15):
        order = trace[:]
        rng.shuffle(order)
        r = converge(trace, order)
        results.add((r.text(), r.state_hash()))
        vvs.append(r.version_vector)

    assert len(results) == 1, f"seed {seed} diverged: {results}"
    # Version vectors must all match too.
    assert all(vv == vvs[0] for vv in vvs)


def test_three_explicit_permutations_converge():
    """Explicitly prove convergence over >= 3 permutations of a hand trace.

    Trace: A inserts 'H','I'; B concurrently inserts 'X' after H and deletes I;
    C inserts 'Z' at head.  Delete may be reordered before/after siblings.
    """
    e = [
        Envelope.insert("doc", "A", 1, "H", None),
        Envelope.insert("doc", "A", 2, "I", "A:1"),
        Envelope.insert("doc", "B", 1, "X", "A:1"),
        Envelope.delete("doc", "B", 2, "A:2"),
        Envelope.insert("doc", "C", 1, "Z", None),
    ]

    perms = [
        [e[0], e[1], e[2], e[3], e[4]],
        [e[4], e[3], e[2], e[1], e[0]],  # fully reversed (delete before insert)
        [e[2], e[0], e[4], e[1], e[3]],  # interleaved
    ]

    outcomes = {(converge(e, p).text(), converge(e, p).state_hash()) for p in perms}
    assert len(outcomes) == 1, outcomes


def test_full_permutation_space_small_trace():
    """Exhaustively permute a small trace: all N! orders must converge."""
    e = [
        Envelope.insert("doc", "A", 1, "a", None),
        Envelope.insert("doc", "B", 1, "b", None),
        Envelope.insert("doc", "A", 2, "c", "A:1"),
        Envelope.delete("doc", "A", 3, "A:1"),
    ]
    outcomes = set()
    for perm in itertools.permutations(e):
        r = converge(e, perm)
        outcomes.add((r.text(), r.state_hash()))
    assert len(outcomes) == 1, outcomes


def test_duplicates_and_replays_do_not_duplicate_chars():
    e1 = Envelope.insert("doc", "A", 1, "H", None)
    e2 = Envelope.insert("doc", "A", 2, "i", "A:1")
    rga = RGA()
    for env in [e1, e2, e1, e2, e1]:  # replays / duplicates
        rga.apply(env)
    assert rga.text() == "Hi"
    assert rga.version_vector == {"A": 2}


def test_delete_before_insert_eventually_applies():
    ins = Envelope.insert("doc", "A", 1, "Q", None)
    dele = Envelope.delete("doc", "B", 1, "A:1")
    rga = RGA()
    rga.apply(dele)  # arrives first, buffered as orphan delete
    assert rga.text() == ""
    rga.apply(ins)  # now the insert lands but is immediately tombstoned
    assert rga.text() == ""
    assert rga.version_vector == {"A": 1, "B": 1}


def test_pending_buffer_releases_in_dependency_order():
    a1 = Envelope.insert("doc", "A", 1, "1", None)
    a2 = Envelope.insert("doc", "A", 2, "2", "A:1")
    a3 = Envelope.insert("doc", "A", 3, "3", "A:2")
    rga = RGA()
    # deliver out of order: a3, a2, a1
    rga.apply(a3)
    assert rga.pending_count() == 1
    rga.apply(a2)
    assert rga.pending_count() == 2
    rga.apply(a1)
    assert rga.pending_count() == 0
    assert rga.text() == "123"


def test_cursor_moves_to_nearest_visible_after_delete():
    rga = RGA()
    rga.apply(Envelope.insert("doc", "A", 1, "a", None))
    rga.apply(Envelope.insert("doc", "A", 2, "b", "A:1"))
    rga.apply(Envelope.insert("doc", "A", 3, "c", "A:2"))
    # anchor on 'b' (index 1)
    anchor = rga.anchor_for_index(1)
    assert anchor == "A:2"
    # delete 'b'
    rga.apply(Envelope.delete("doc", "A", 4, "A:2"))
    # cursor should move deterministically to next visible ('c' at index 1)
    assert rga.resolve_cursor(anchor) == 1
