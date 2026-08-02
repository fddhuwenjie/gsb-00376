"""Convergence tests for multi-document atomic transactions (pure Workspace).

Proves, without any I/O, that:

* a transaction becomes visible only when *all* members have arrived (no
  half-state during partial delivery);
* different clients that receive the same op set in different orders — with
  duplicates and replays mixed in — converge to the same document set and the
  same transaction hashes;
* cancellation retracts a transaction on every replica;
* transactions internally never produce extra characters under reorder/replay.
"""

import itertools
import random

import pytest

from envelope import Envelope, link_transaction
from workspace import Workspace


def make_edit_command(actor, base_seq, body_doc, title_doc, body, title, txid):
    """Build one atomic command: body inserts + title inserts + a cross ref."""
    members = []
    seq = base_seq
    origin = None
    for ch in body:
        e = Envelope.insert(body_doc, actor, seq, ch, origin)
        members.append(e)
        origin = e.op_id
        seq += 1
    title_origin = None
    title_anchor = None
    for ch in title:
        e = Envelope.insert(title_doc, actor, seq, ch, title_origin)
        members.append(e)
        if title_anchor is None:
            title_anchor = e.op_id
        title_origin = e.op_id
        seq += 1
    ref = Envelope.reference(body_doc, actor, seq, title_doc, title_anchor, "title-of")
    members.append(ref)
    link_transaction(txid, members)
    return members


def apply_all(ops):
    ws = Workspace()
    for op in ops:
        ws.add(op)
    return ws


def test_cross_document_transaction_commits_atomically():
    ops = make_edit_command("A", 1, "body", "title", "Hi", "T", "A:tx1")
    ws = apply_all(ops)
    assert ws.document_texts() == {"body": "Hi", "title": "T"}
    assert len(ws.references()) == 1
    assert "A:tx1" in ws.committed_transactions()
    assert ws.transaction_hash("A:tx1") is not None


def test_partial_delivery_hides_half_state():
    ops = make_edit_command("A", 1, "body", "title", "Hi", "T", "A:tx1")
    ws = Workspace()
    # Deliver every member except the last one, in every position.
    for i in range(len(ops) - 1):
        ws.add(ops[i])
        # Nothing may be visible until the full set arrives.
        assert ws.document_texts() == {}
        assert ws.committed_transactions() == set()
        assert "A:tx1" in ws.pending_transactions()
    # Final member unlocks the whole command atomically.
    ws.add(ops[-1])
    assert ws.document_texts() == {"body": "Hi", "title": "T"}
    assert "A:tx1" in ws.committed_transactions()


def test_two_transactions_cross_referencing_two_documents_converge():
    """Two commands from two actors, each touching body+title, plus a second
    command whose reference depends on the first command's title element."""
    cmd1 = make_edit_command("A", 1, "body", "title", "Ha", "T1", "A:tx1")
    title_anchor = next(
        e.op_id for e in cmd1 if e.document_id == "title"
    )
    # cmd2 (actor B) edits both docs and references cmd1's title anchor.
    cmd2_members = []
    seq = 1
    e1 = Envelope.insert("body", "B", seq, "!", None); seq += 1
    e2 = Envelope.insert("title", "B", seq, "2", None); seq += 1
    e3 = Envelope.reference("title", "B", seq, "title", title_anchor, "sibling")
    cmd2_members = [e1, e2, e3]
    link_transaction("B:tx1", cmd2_members)

    all_ops = cmd1 + cmd2_members

    outcomes = set()
    rng = random.Random(2024)
    for _ in range(20):
        order = all_ops[:]
        rng.shuffle(order)
        # sprinkle duplicates / replays
        order = order + rng.sample(all_ops, k=3)
        ws = apply_all(order)
        outcomes.add(
            (
                tuple(sorted(ws.document_texts().items())),
                ws.document_set_hash(),
                tuple(sorted(ws.all_transaction_hashes().items())),
            )
        )
    assert len(outcomes) == 1, outcomes


def test_three_explicit_permutations_converge():
    ops = make_edit_command("A", 1, "body", "title", "Go", "T", "A:tx1")
    perms = [
        ops,
        list(reversed(ops)),
        [ops[2], ops[0], ops[-1], ops[1]] + ops[3:-1],
    ]
    outcomes = {
        (
            tuple(sorted(apply_all(p).document_texts().items())),
            apply_all(p).document_set_hash(),
            apply_all(p).transaction_hash("A:tx1"),
        )
        for p in perms
    }
    assert len(outcomes) == 1, outcomes


def test_duplicates_and_replays_do_not_add_characters():
    ops = make_edit_command("A", 1, "body", "title", "Hi", "T", "A:tx1")
    ws = Workspace()
    # apply everything three times in shuffled order
    rng = random.Random(7)
    stream = ops * 3
    rng.shuffle(stream)
    for op in stream:
        ws.add(op)
    assert ws.document_texts() == {"body": "Hi", "title": "T"}


def test_cancellation_retracts_transaction_everywhere():
    ops = make_edit_command("A", 1, "body", "title", "Hi", "T", "A:tx1")
    # Client 1 commits then cancels.
    ws1 = apply_all(ops)
    assert ws1.document_texts() == {"body": "Hi", "title": "T"}
    ws1.cancel("A:tx1")
    assert ws1.document_texts() == {}
    assert "A:tx1" not in ws1.committed_transactions()

    # Client 2 learns cancel *before* it has all members: still no half-state.
    ws2 = Workspace()
    ws2.cancel("A:tx1")
    for op in ops:
        ws2.add(op)
    assert ws2.document_texts() == {}
    # Both replicas agree on the empty document set hash.
    assert ws1.document_set_hash() == ws2.document_set_hash()


def test_full_permutation_space_small_transaction():
    ops = make_edit_command("A", 1, "body", "title", "Hi", "T", "A:tx1")
    outcomes = set()
    for perm in itertools.permutations(ops):
        ws = apply_all(perm)
        outcomes.add((tuple(sorted(ws.document_texts().items())), ws.document_set_hash()))
    assert len(outcomes) == 1, outcomes


def test_solo_ops_still_work_alongside_transactions():
    """A solo (non-transaction) op commits independently of any transaction."""
    solo = Envelope.insert("notes", "C", 1, "x", None)
    txn = make_edit_command("A", 1, "body", "title", "Hi", "T", "A:tx1")
    ws = apply_all([solo] + txn)
    assert ws.document_text("notes") == "x"
    assert ws.document_text("body") == "Hi"
