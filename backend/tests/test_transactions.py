"""Unit tests for atomic multi-document transactions at the Document layer."""
import pytest

from crdt_core import Document, Envelope, transaction_hash


def _member_insert(doc_id, actor, seq, tx_id, char, after=None):
    return Envelope.make(
        doc_id, actor, seq,
        {"type": "insert", "afterId": after, "char": char},
        deps=[after] if after else [],
        transaction_id=tx_id,
    )


def _member_delete(doc_id, actor, seq, tx_id, target):
    return Envelope.make(
        doc_id, actor, seq,
        {"type": "delete", "targetId": target},
        deps=[target],
        transaction_id=tx_id,
    )


def _member_title(doc_id, actor, seq, tx_id, title):
    return Envelope.make(
        doc_id, actor, seq,
        {"type": "set_title", "title": title},
        transaction_id=tx_id,
    )


def _member_add_ref(doc_id, actor, seq, tx_id, ref):
    return Envelope.make(
        doc_id, actor, seq,
        {"type": "add_ref", "ref": ref},
        transaction_id=tx_id,
    )


def _barrier(actor, seq, tx_id, members, doc_ids, cancel=False):
    ptype = "tx_cancel" if cancel else "tx_commit"
    return Envelope.make(
        doc_ids[0], actor, seq,
        {
            "type": ptype,
            "transactionId": tx_id,
            "members": [
                {"documentId": m.documentId, "opId": m.opId} for m in members
            ],
            "docIds": list(doc_ids),
        },
        deps=[m.opId for m in members],
    )


def test_transaction_not_visible_until_commit():
    """Member ops must stay invisible while the tx is open, appear atomically
    on commit, and a half-delivered transaction must never leak text."""
    doc = Document("d1")
    tx = "a:1"
    m1 = _member_insert("d1", "a", 1, tx, "H")
    m2 = _member_insert("d1", "a", 2, tx, "i", after="a:1")
    # Members delivered but not the commit barrier -> invisible.
    doc.receive(m1)
    doc.receive(m2)
    assert doc.rga.visible_text() == ""
    assert "a:3" not in doc.log_by_id  # later op blocked
    assert doc.actor_blocked_by.get("a") == tx

    commit = _barrier("a", 3, tx, [m1, m2], ["d1"])
    doc.receive(commit)
    assert doc.rga.visible_text() == "Hi"
    assert doc.actor_blocked_by.get("a") is None
    assert doc.resolved_tx[tx] == "committed"


def test_partial_delivery_blocks_and_releases():
    """If the commit barrier arrives before a member, it must park in pending
    and only resolve once the missing member arrives (no half state)."""
    doc = Document("d1")
    tx = "a:1"
    m1 = _member_insert("d1", "a", 1, tx, "A")
    m2 = _member_insert("d1", "a", 2, tx, "B", after="a:1")
    commit = _barrier("a", 3, tx, [m1, m2], ["d1"])

    # Commit arrives first (members missing). Because it carries deps on the
    # not-yet-seen members it is buffered behind the seq gap and does not leak
    # any state.
    doc.receive(commit)
    assert doc.rga.visible_text() == ""
    assert commit.opId not in doc.log_by_id
    # Members arrive; once the gap closes and deps are satisfied the barrier
    # releases and the tx commits atomically.
    doc.receive(m1)
    doc.receive(m2)
    assert doc.rga.visible_text() == "AB"
    assert doc.pending == {}


def test_transaction_members_are_idempotent():
    """Replaying members and the barrier must not duplicate characters or
    change state."""
    doc = Document("d1")
    tx = "a:1"
    m1 = _member_insert("d1", "a", 1, tx, "X")
    m2 = _member_insert("d1", "a", 2, tx, "Y", after="a:1")
    commit = _barrier("a", 3, tx, [m1, m2], ["d1"])
    for env in [m1, m2, commit]:
        doc.receive(env)
    for _ in range(3):
        for env in [m1, m2, commit]:
            doc.receive(env)
    assert doc.rga.visible_text() == "XY"
    assert len(doc.log) == 3
    assert doc.resolved_tx[tx] == "committed"


def test_cancelled_transaction_never_shows_text():
    doc = Document("d1")
    tx = "a:1"
    m1 = _member_insert("d1", "a", 1, tx, "Z")
    m2 = _member_insert("d1", "a", 2, tx, "W", after="a:1")
    cancel = _barrier("a", 3, tx, [m1, m2], ["d1"], cancel=True)
    doc.receive(m1)
    doc.receive(m2)
    doc.receive(cancel)
    assert doc.rga.visible_text() == ""
    assert doc.resolved_tx[tx] == "cancelled"


def test_transactional_delete_reverts_on_cancel():
    doc = Document("d1")
    # Pre-existing committed text.
    base = Envelope.make("d1", "a", 1, {"type": "insert", "afterId": None, "char": "K"})
    doc.receive(base)
    assert doc.rga.visible_text() == "K"
    # Transaction deletes K, then is cancelled.
    tx = "a:2"
    d = _member_delete("d1", "a", 2, tx, "a:1")
    cancel = _barrier("a", 3, tx, [d], ["d1"], cancel=True)
    doc.receive(d)
    # While open the text is still there.
    assert doc.rga.visible_text() == "K"
    doc.receive(cancel)
    assert doc.rga.visible_text() == "K"


def test_cross_document_transaction_routes_members_and_barrier():
    """A commit barrier is delivered to two documents; each applies only its
    own members and converges on its subset, while sharing the same tx hash."""
    d1 = Document("d1")
    d2 = Document("d2")
    tx = "a:1"
    m1 = _member_insert("d1", "a", 1, tx, "P")
    m2 = _member_insert("d1", "a", 2, tx, "Q", after="a:1")
    m3 = _member_add_ref("d2", "a", 3, tx, "doc://d1")
    # seq 4 is the barrier; it references d1 as the envelope document but is
    # fanned out to both documents by the server's ingest_tx.
    commit = _barrier("a", 4, tx, [m1, m2, m3], ["d1", "d2"])

    for env in (m1, m2, m3, commit):
        # Simulate server routing: each envelope is received by its own doc;
        # the barrier is received by every doc in docIds.
        if env.payload["type"] in ("tx_commit", "tx_cancel"):
            d1.receive(env)
            d2.receive(env)
        else:
            target = d1 if env.documentId == "d1" else d2
            target.receive(env)

    assert d1.rga.visible_text() == "PQ"
    assert "doc://d1" in d2.refs
    assert d1.resolved_tx[tx] == "committed"
    assert d2.resolved_tx[tx] == "committed"

    members = [
        {"documentId": m.documentId, "opId": m.opId, "payload": m.payload}
        for m in (m1, m2, m3)
    ]
    h1 = transaction_hash(tx, "a", members, ["d1", "d2"])
    h2 = transaction_hash(tx, "a", list(reversed(members)), ["d2", "d1"])
    assert h1 == h2  # order-independent


def test_transaction_with_title_and_refs():
    doc = Document("d1")
    tx = "a:1"
    t = _member_title("d1", "a", 1, tx, "My Title")
    r = _member_add_ref("d1", "a", 2, tx, "doc://other")
    commit = _barrier("a", 3, tx, [t, r], ["d1"])
    # Before commit registers are staged but not applied.
    doc.receive(t)
    doc.receive(r)
    assert doc.title == ""
    assert doc.refs == {}
    doc.receive(commit)
    assert doc.title == "My Title"
    assert "doc://other" in doc.refs


def test_converges_across_three_permutations():
    """Three replicas receive the same transactional op set in different
    orders and must converge on identical text, registers and tx state."""
    tx = "a:1"
    m1 = _member_insert("doc", "a", 1, tx, "H")
    m2 = _member_insert("doc", "a", 2, tx, "i", after="a:1")
    t = _member_title("doc", "a", 3, tx, "T")
    commit = _barrier("a", 4, tx, [m1, m2, t], ["doc"])
    ops = [m1, m2, t, commit]

    orders = {
        "in-order": ops,
        "barrier-first": [commit, t, m2, m1],
        "shuffled": [m2, commit, m1, t],
    }
    results = []
    for order in orders.values():
        doc = Document("doc")
        for env in order:
            doc.receive(env)
        # Replay to prove idempotence.
        for env in order:
            doc.receive(env)
        results.append((
            doc.rga.visible_text(),
            doc.title,
            sorted(doc.refs.keys()),
            doc.rga.visible_hash(),
            doc.rga.structure_hash(),
            doc.state_hash(),
        ))
    assert all(r == results[0] for r in results)
    assert results[0][0] == "Hi"
    assert results[0][1] == "T"
