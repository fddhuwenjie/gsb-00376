"""Fixed-seed random-trajectory convergence tests.

A single deterministic pseudo-random trajectory of inserts and deletes is
generated once.  The SAME set of envelopes is then delivered to several
``Document`` replicas in different permutations (in-order, reverse, and a
deterministic shuffle).  Regardless of delivery order every replica must
converge to identical visible text, version vector, visible hash and
structure hash.  Duplicates and replayed operations must not change state.

This directly exercises: out-of-order delivery, gap buffering, pending
dependency release, delete-before-insert, idempotent de-duplication and the
deterministic actor/seq tie-breaker in the RGA chain.
"""
import random
from typing import Dict, List, Tuple

import pytest

from crdt_core import Document, Envelope


ACTORS = ["alice", "bob", "carol"]
ALPHABET = "abcdefghijklmnopqrstuvwxyz"
SEED = 20240517


def _gen_trajectory(seed: int, steps: int) -> List[Envelope]:
    """Generate a deterministic multi-actor operation trace.

    Each actor picks random characters and either inserts them after a node
    it has already seen (or at the head) or deletes a node it has seen.
    Deletes are recorded even when the target was created by another actor,
    which exercises the delete-before-insert path when delivery is reordered.
    """
    rng = random.Random(seed)
    seqs = {a: 0 for a in ACTORS}
    known: Dict[str, List[str]] = {a: [] for a in ACTORS}
    all_node_ids: List[str] = []
    envelopes: List[Envelope] = []
    doc_id = "trajectory"

    for _ in range(steps):
        actor = rng.choice(ACTORS)
        seqs[actor] += 1
        seq = seqs[actor]
        op_id = f"{actor}:{seq}"

        # Delete an existing node ~35% of the time, but only once we have
        # produced some nodes and the actor has something it could target.
        can_delete = bool(all_node_ids) and rng.random() < 0.35
        if can_delete:
            target = rng.choice(list(all_node_ids))
            env = Envelope.make(
                doc_id, actor, seq,
                {"type": "delete", "targetId": target},
                deps=[target],
            )
        else:
            char = rng.choice(ALPHABET)
            if known[actor] and rng.random() < 0.8:
                after = rng.choice(known[actor])
            else:
                after = None  # head insert
            env = Envelope.make(
                doc_id, actor, seq,
                {"type": "insert", "afterId": after, "char": char},
                deps=[after] if after else [],
            )
            known[actor].append(op_id)
            all_node_ids.append(op_id)
        envelopes.append(env)

    return envelopes


def _deliver(doc: Document, envelopes: List[Envelope]) -> None:
    for env in envelopes:
        doc.receive(env)
    # Re-deliver every envelope once more: duplicates must be a no-op and
    # must never produce duplicate characters.
    for env in envelopes:
        doc.receive(env)


def _snapshot_state(doc: Document) -> Tuple[str, Dict[str, int], str, str]:
    return (
        doc.rga.visible_text(),
        doc.vv.to_dict(),
        doc.rga.visible_hash(),
        doc.rga.structure_hash(),
    )


@pytest.mark.parametrize("steps", [40, 80, 150])
def test_trajectory_converges_across_permutations(steps):
    envelopes = _gen_trajectory(SEED, steps)
    assert len(envelopes) == steps

    # Permutation 1: original generation order.
    in_order = list(envelopes)

    # Permutation 2: reversed.
    reverse = list(reversed(envelopes))

    # Permutation 3: deterministic interleaved shuffle (fixed seed).
    shuffled = list(envelopes)
    rng = random.Random(SEED + 1)
    rng.shuffle(shuffled)

    replicas = {
        "in-order": in_order,
        "reverse": reverse,
        "shuffled": shuffled,
    }

    results = {}
    for name, order in replicas.items():
        doc = Document("trajectory")
        _deliver(doc, order)
        results[name] = _snapshot_state(doc)

    text, vv, vhash, shash = results["in-order"]

    # The version vector must account for every generated op.
    expected_vv = {a: 0 for a in ACTORS}
    for env in envelopes:
        expected_vv[env.actorId] = max(expected_vv[env.actorId], env.seq)
    assert vv == expected_vv

    # Every permutation must produce byte-identical state and hashes.
    for name, state in results.items():
        assert state[0] == text, f"text mismatch in {name}: {state[0]!r} != {text!r}"
        assert state[1] == vv, f"vv mismatch in {name}"
        assert state[2] == vhash, f"visible hash mismatch in {name}"
        assert state[3] == shash, f"structure hash mismatch in {name}"

    # No replica should still have buffered/pending ops: every generated op
    # had its dependencies present somewhere in the full set, so draining
    # after duplicate replay must integrate all of them.
    for name, order in replicas.items():
        doc = Document("trajectory")
        _deliver(doc, order)
        assert doc.pending == {}, f"{name} left pending ops"
        assert sum(len(b) for b in doc.buffer.values()) == 0, f"{name} left buffered ops"


def test_delete_before_insert_takes_effect():
    """A delete that arrives before its target insert must still win.

    At the Document level the delete carries the target insert in ``deps``,
    so while the insert is missing it is held in ``pending`` (its contiguous
    seq is reserved). Once the insert arrives both drain in deterministic
    actor/seq order and the node is born tombstoned.
    """
    doc = Document("dbi")
    insert = Envelope.make("dbi", "a", 1, {"type": "insert", "afterId": None, "char": "X"})
    delete = Envelope.make(
        "dbi", "b", 1, {"type": "delete", "targetId": "a:1"}, deps=["a:1"],
    )
    # Delete arrives first. Its dep (a:1) is not integrated, so it is parked
    # in pending and b's watermark stays at 0.
    status, _ = doc.receive(delete)
    assert status == "buffered"
    assert "b:1" in doc.pending
    assert doc.vv.get("b") == 0

    # Now the insert arrives. It drains a's queue, which satisfies the
    # delete's dep; the delete is then released and tombstones the node.
    doc.receive(insert)
    assert doc.rga.visible_text() == ""
    node = doc.rga.nodes["a:1"]
    assert node.visible is False
    assert doc.pending == {}
    assert doc.vv.to_dict() == {"a": 1, "b": 1}


def test_duplicate_replay_is_idempotent():
    doc = Document("dup")
    env = Envelope.make("dup", "a", 1, {"type": "insert", "afterId": None, "char": "a"})
    for _ in range(5):
        doc.receive(env)
    assert doc.rga.visible_text() == "a"
    assert doc.vv.to_dict() == {"a": 1}
    assert len(doc.log) == 1


def test_gap_buffers_then_releases_in_order():
    doc = Document("gap")
    e1 = Envelope.make("gap", "a", 1, {"type": "insert", "afterId": None, "char": "a"})
    e3 = Envelope.make("gap", "a", 3, {"type": "insert", "afterId": "a:1", "char": "c"})
    e2 = Envelope.make("gap", "a", 2, {"type": "insert", "afterId": "a:1", "char": "b"})
    # e3 arrives before e2: it must buffer behind the gap, never integrate.
    status, integrated = doc.receive(e1)
    assert status == "integrated"
    status, integrated = doc.receive(e3)
    assert status == "buffered"
    assert "a:3" not in doc.log_by_id
    status, integrated = doc.receive(e2)
    assert status == "integrated"
    # e2 closed the gap; e3 must now have been released too.
    assert "a:3" in doc.log_by_id
    assert doc.rga.visible_text() == "abc"
    assert doc.vv.to_dict() == {"a": 3}
