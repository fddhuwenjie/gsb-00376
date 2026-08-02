"""Convergence tests for the review layer (comments & suggested edits).

Three simulated clients receive the same op set in *different* permutations
(with duplicates / replays / offline batches) and must converge to the same
body text, comment/suggestion states and review hash.  Scenarios covered:
overlapping suggestions, anchor deletion (orphaned), offline comment, accept
concurrent with body editing, duplicate/stale/concurrent accept (no double
edit), plus snapshot recovery and tombstone compaction invariance.
"""

import itertools
import random

import pytest

from envelope import Envelope
from review import ReviewWorkspace


def body_ops(text, actor="A"):
    """Chained inserts spelling ``text``; returns (ops, ids)."""
    ops = []
    origin = None
    for i, ch in enumerate(text, start=1):
        e = Envelope.insert("body", actor, i, ch, origin)
        ops.append(e)
        origin = e.op_id
    return ops, [o.op_id for o in ops]


def replay(ops):
    rw = ReviewWorkspace("body")
    for o in ops:
        rw.add(o)
    return rw


def outcome(rw):
    return (
        rw.body_text(),
        rw.review_hash(),
        tuple((c["commentId"], c["status"], c["anchorState"]) for c in rw.comments()),
        tuple(
            (s["suggestionId"], s["status"], s["anchorState"]) for s in rw.suggestions()
        ),
    )


def three_client_permutations(ops, seed=0, rounds=18):
    """Yield permutations modelling 3 clients receiving ops in different orders,
    including a fully-reversed order and duplicate/replay noise."""
    perms = [list(ops), list(reversed(ops))]
    rng = random.Random(seed)
    for _ in range(rounds):
        p = ops[:]
        rng.shuffle(p)
        # simulate an offline batch: move a random slice to the end
        k = rng.randint(1, max(1, len(p) // 3))
        p = p[k:] + p[:k]
        # duplicate confirmations / replays
        p = p + rng.sample(ops, k=min(len(ops), 4))
        perms.append(p)
    return perms


def assert_converges(ops, seed=0):
    outcomes = {outcome(replay(p)) for p in three_client_permutations(ops, seed)}
    assert len(outcomes) == 1, f"diverged: {outcomes}"
    return next(iter(outcomes))


# --------------------------------------------------------------------------- #

def test_basic_comment_and_suggestion_converge():
    ops, ids = body_ops("Hello")
    cm = Envelope.comment("body", "B", 1, "c1", ids[1], ids[3], "note")
    sg = Envelope.suggestion("body", "C", 1, "s1", ids[1], ids[3], "ELL")
    acc = Envelope.suggestion_status("body", "A", 6, "s1", "accepted")
    text, *_ = assert_converges(ops + [cm, sg, acc])
    assert text == "HELLo"


def test_overlapping_suggestions_converge():
    ops, ids = body_ops("Hello")
    s1 = Envelope.suggestion("body", "C", 1, "s1", ids[1], ids[3], "ELL")  # ell
    s2 = Envelope.suggestion("body", "D", 1, "s2", ids[2], ids[4], "XYZ")  # llo
    a1 = Envelope.suggestion_status("body", "A", 6, "s1", "accepted")
    a2 = Envelope.suggestion_status("body", "A", 7, "s2", "accepted")
    text, *_ = assert_converges(ops + [s1, s2, a1, a2], seed=1)
    # Both accepts materialise deterministically; overlapping deletes are
    # idempotent by element id, so no character is doubled.
    assert text == "HELLXYZ"


def test_anchor_deletion_becomes_orphaned():
    ops, ids = body_ops("Hello")
    cm = Envelope.comment("body", "B", 1, "c1", ids[1], ids[3], "note")  # ell
    d1 = Envelope.delete("body", "A", 10, ids[1])
    d2 = Envelope.delete("body", "A", 11, ids[2])
    d3 = Envelope.delete("body", "A", 12, ids[3])
    text, _, comments, _ = assert_converges(ops + [cm, d1, d2, d3], seed=2)
    assert text == "Ho"
    assert comments[0][2] == "orphaned"


def test_offline_comment_merges():
    """A comment authored 'offline' (delivered late, in a batch) still lands and
    converges regardless of when it arrives relative to body edits."""
    ops, ids = body_ops("Hello")
    # body edit: delete 'H'
    d = Envelope.delete("body", "A", 10, ids[0])
    # offline comment on 'llo'
    cm = Envelope.comment("body", "E", 1, "c1", ids[2], ids[4], "late note")
    text, _, comments, _ = assert_converges(ops + [d, cm], seed=3)
    assert text == "ello"
    assert comments[0][2] == "anchored"


def test_accept_concurrent_with_body_edit():
    ops, ids = body_ops("Hello")
    sg = Envelope.suggestion("body", "C", 1, "s1", ids[1], ids[3], "ELL")
    acc = Envelope.suggestion_status("body", "A", 6, "s1", "accepted")
    # concurrent body edit by another actor: insert '!' at end
    ins = Envelope.insert("body", "F", 1, "!", ids[4])
    text, *_ = assert_converges(ops + [sg, acc, ins], seed=4)
    assert text == "HELLo!"


def test_duplicate_and_stale_and_concurrent_accept_no_double_edit():
    ops, ids = body_ops("Hello")
    sg = Envelope.suggestion("body", "C", 1, "s1", ids[1], ids[3], "ELL")
    # three different actors accept the SAME suggestion (concurrent + stale),
    # and each accept is also replayed — materialisation must happen once.
    a_a = Envelope.suggestion_status("body", "A", 6, "s1", "accepted")
    a_b = Envelope.suggestion_status("body", "B", 1, "s1", "accepted")
    a_d = Envelope.suggestion_status("body", "D", 1, "s1", "accepted")
    all_ops = ops + [sg, a_a, a_b, a_d, a_a, a_b]  # explicit replays
    text, *_ = assert_converges(all_ops, seed=5)
    # exactly one replacement, not three:
    assert text == "HELLo"
    assert text.count("ELL") == 1


def test_reject_only_changes_state_no_body_change():
    ops, ids = body_ops("Hello")
    sg = Envelope.suggestion("body", "C", 1, "s1", ids[1], ids[3], "ELL")
    rej = Envelope.suggestion_status("body", "A", 6, "s1", "rejected")
    text, _, _, suggestions = assert_converges(ops + [sg, rej], seed=6)
    assert text == "Hello"  # body untouched
    assert suggestions[0][1] == "rejected"


def test_accept_wins_over_concurrent_reject():
    ops, ids = body_ops("Hello")
    sg = Envelope.suggestion("body", "C", 1, "s1", ids[1], ids[3], "ELL")
    acc = Envelope.suggestion_status("body", "A", 6, "s1", "accepted")
    rej = Envelope.suggestion_status("body", "B", 1, "s1", "rejected")
    text, _, _, suggestions = assert_converges(ops + [sg, acc, rej], seed=7)
    assert text == "HELLo"
    assert suggestions[0][1] == "accepted"


def test_snapshot_recovery_roundtrip():
    ops, ids = body_ops("Hello")
    sg = Envelope.suggestion("body", "C", 1, "s1", ids[1], ids[3], "ELL")
    acc = Envelope.suggestion_status("body", "A", 6, "s1", "accepted")
    cm = Envelope.comment("body", "B", 1, "c1", ids[0], ids[0], "hi")
    rw = replay(ops + [sg, acc, cm])
    snap = rw.snapshot()
    rebuilt = ReviewWorkspace.from_snapshot(snap)
    assert rebuilt.body_text() == rw.body_text()
    assert rebuilt.review_hash() == rw.review_hash()


def test_tombstone_compaction_is_hash_invariant():
    ops, ids = body_ops("Hello")
    cm = Envelope.comment("body", "B", 1, "c1", ids[1], ids[3], "note")
    d1 = Envelope.delete("body", "A", 10, ids[1])
    d2 = Envelope.delete("body", "A", 11, ids[2])
    d3 = Envelope.delete("body", "A", 12, ids[3])
    rw = replay(ops + [cm, d1, d2, d3])
    before = rw.review_hash()
    before_state = rw.comment_state("c1")["anchorState"]
    rw.compact({"A": 1000, "B": 1000})
    assert rw.review_hash() == before  # text + states preserved
    assert rw.comment_state("c1")["anchorState"] == before_state == "orphaned"


def test_small_full_permutation_space():
    ops, ids = body_ops("Hi")
    sg = Envelope.suggestion("body", "C", 1, "s1", ids[0], ids[1], "yo")
    acc = Envelope.suggestion_status("body", "A", 3, "s1", "accepted")
    all_ops = ops + [sg, acc]
    outcomes = {outcome(replay(list(p))) for p in itertools.permutations(all_ops)}
    assert len(outcomes) == 1, outcomes
