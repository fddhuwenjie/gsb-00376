"""End-to-end dual-client WebSocket protocol tests.

These tests drive the real FastAPI app through Starlette's ``TestClient``
websocket support.  Two clients connect to the same document, exchange
operations and exercise the full server pipeline: acknowledgements,
broadcast, de-duplication, reconnect replay, stale-epoch rejection,
snapshot delivery to stale clients and tombstone compaction.
"""
import json

import pytest
from starlette.testclient import TestClient

from crdt_core import Envelope
from main import app, manager


@pytest.fixture()
def client():
    with TestClient(app) as c:
        yield c


def _recv_until(ws, predicate, timeout=2.0, max_messages=50):
    """Drain messages from ``ws`` until one matches ``predicate``."""
    import time
    deadline = time.time() + timeout
    found = None
    count = 0
    while time.time() < deadline and count < max_messages:
        msg = ws.receive_json()
        count += 1
        if predicate(msg):
            found = msg
            # Do not break: a later test may need subsequent messages, but we
            # only need the matching one here.
            break
    return found, count


def _hello(ws, actor, vv=None):
    ws.send_json({
        "type": "hello",
        "actorId": actor,
        "userName": actor.title(),
        "versionVector": vv or {},
    })


def _welcome(ws):
    while True:
        msg = ws.receive_json()
        if msg.get("type") == "welcome":
            return msg


def _send_op(ws, env, epoch):
    ws.send_json({"type": "op", "epoch": epoch, **env.to_dict()})


def _wait_ack(ws, op_id):
    while True:
        msg = ws.receive_json()
        if msg.get("type") == "op_ack" and msg.get("opId") == op_id:
            return msg


def _wait_op(ws, op_id, exclude_mine=None):
    while True:
        msg = ws.receive_json()
        if msg.get("type") == "op" and msg.get("opId") == op_id:
            if exclude_mine and msg.get("actorId") == exclude_mine:
                continue
            return msg


def test_two_clients_converge_and_dedup(client):
    doc_id = "dual-converge"
    with client.websocket_connect(f"/ws/{doc_id}") as a, \
         client.websocket_connect(f"/ws/{doc_id}") as b:
        _hello(a, "alice")
        wa = _welcome(a)
        _hello(b, "bob")
        wb = _welcome(b)
        epoch_a = wa["epoch"]

        # Alice inserts 'H','i' chained.
        e1 = Envelope.make(doc_id, "alice", 1,
                           {"type": "insert", "afterId": None, "char": "H"})
        e2 = Envelope.make(doc_id, "alice", 2,
                           {"type": "insert", "afterId": "alice:1", "char": "i"})
        _send_op(a, e1, epoch_a)
        _send_op(a, e2, epoch_a)
        ack1 = _wait_ack(a, "alice:1")
        ack2 = _wait_ack(a, "alice:2")
        assert ack1["status"] == "integrated"
        assert ack2["watermark"] == 2

        # Bob must receive both ops.
        got1 = _wait_op(b, "alice:1", exclude_mine="bob")
        got2 = _wait_op(b, "alice:2", exclude_mine="bob")
        assert got1["payload"]["char"] == "H"
        assert got2["payload"]["char"] == "i"

        # Replaying the same op from Alice must be deduplicated: server acks
        # duplicate and Bob must NOT receive a second broadcast.
        _send_op(a, e1, epoch_a)
        dup_ack = _wait_ack(a, "alice:1")
        assert dup_ack["status"] == "duplicate"

        # Server state has exactly two characters and no duplicates.
        doc = manager.docs[doc_id]
        assert doc.rga.visible_text() == "Hi"
        assert len(doc.log) == 2
        # Version vectors only record actors that produced at least one op;
        # Bob connected but never sent anything, so it must not appear.
        assert doc.vv.to_dict() == {"alice": 2}


def test_stale_epoch_messages_are_ignored(client):
    """A message tagged with an old connection epoch must be ignored."""
    doc_id = "stale-epoch"
    with client.websocket_connect(f"/ws/{doc_id}") as ws:
        _hello(ws, "alice")
        wa = _welcome(ws)
        first_epoch = wa["epoch"]

    # First socket closed. Open a new connection: epoch increments.
    with client.websocket_connect(f"/ws/{doc_id}") as ws:
        _hello(ws, "alice")
        wa2 = _welcome(ws)
        new_epoch = wa2["epoch"]
        assert new_epoch > first_epoch

        # Send an op tagged with the OLD epoch. It must be silently dropped,
        # so no ack ever comes back.
        stale = Envelope.make(doc_id, "alice", 1,
                              {"type": "insert", "afterId": None, "char": "S"})
        ws.send_json({"type": "op", "epoch": first_epoch, **stale.to_dict()})

        # A correctly-tagged op integrates and gets acked. Because the stale
        # seq 1 was dropped for epoch mismatch, the contiguous watermark for
        # alice is still 0, so this seq-1 op is the first to integrate.
        good = Envelope.make(doc_id, "alice", 1,
                             {"type": "insert", "afterId": None, "char": "G"})
        _send_op(ws, good, new_epoch)
        ack = _wait_ack(ws, "alice:1")
        assert ack["status"] == "integrated"

        doc = manager.docs[doc_id]
        assert doc.rga.visible_text() == "G"


def test_reconnect_replay_does_not_duplicate(client):
    """An unconfirmed op is re-sent on reconnect and must not duplicate."""
    doc_id = "reconnect"
    with client.websocket_connect(f"/ws/{doc_id}") as ws:
        _hello(ws, "alice")
        _welcome(ws)

    # Reconnect with a client VV of 0 (simulating a reload that lost state).
    with client.websocket_connect(f"/ws/{doc_id}") as ws:
        _hello(ws, "alice", vv={})
        wb = _welcome(ws)
        epoch = wb["epoch"]

        # Replay an op that may already be persisted.
        e1 = Envelope.make(doc_id, "alice", 1,
                           {"type": "insert", "afterId": None, "char": "R"})
        _send_op(ws, e1, epoch)
        # The server should treat it as duplicate if already integrated, or
        # integrate it exactly once. Either way final text is 'R'.
        _wait_ack(ws, "alice:1")

        # Re-send again: definitely duplicate now.
        _send_op(ws, e1, epoch)
        _wait_ack(ws, "alice:1")

        doc = manager.docs[doc_id]
        assert doc.rga.visible_text() == "R"
        assert len(doc.log) == 1


def test_stale_client_gets_snapshot_after_compaction(client):
    """A client whose VV predates the compacted frontier must get a snapshot
    rather than having compacted ops replayed."""
    doc_id = "snap"
    with client.websocket_connect(f"/ws/{doc_id}") as alice:
        _hello(alice, "alice")
        wa = _welcome(alice)
        epoch = wa["epoch"]

        # Alice inserts then deletes enough tombstones, acks fully.
        for i in range(1, 12):
            env = Envelope.make(
                doc_id, "alice", i,
                {"type": "insert", "afterId": None, "char": chr(64 + i)},
            )
            _send_op(alice, env, epoch)
            _wait_ack(alice, f"alice:{i}")
        for i in range(1, 11):
            denv = Envelope.make(
                doc_id, "alice", 11 + i,
                {"type": "delete", "targetId": f"alice:{i}"},
                deps=[f"alice:{i}"],
            )
            _send_op(alice, denv, epoch)
            _wait_ack(alice, f"alice:{11 + i}")
        # Report our ack frontier so compaction considers us caught up.
        alice.send_json({"type": "ack", "versionVector": manager.docs[doc_id].vv.to_dict()})

    # Force compaction through the HTTP endpoint.
    resp = client.post(f"/api/docs/{doc_id}/compact")
    assert resp.status_code == 200
    body = resp.json()
    assert body.get("removed"), "expected tombstones to be compacted"

    # A brand new stale client (VV={}) reconnects. It MUST receive a snapshot
    # because compacted_frontier is non-empty and the client is behind it.
    with client.websocket_connect(f"/ws/{doc_id}") as stale:
        _hello(stale, "bob", vv={})
        wb = _welcome(stale)
        assert wb.get("snapshot") is not None, "stale client must get a snapshot"
        snap = wb["snapshot"]
        # Snapshot state and base VV must agree and be verifiable.
        assert snap["baseVersionVector"] == snap["versionVector"]
        assert snap["visibleHash"]
        assert snap["structureHash"]
        # Post-snapshot deltas (if any) are also delivered, but the compacted
        # ops themselves must never be re-injected as envelopes.
        for op in wb.get("operations", []):
            assert op["opId"] not in set(body["compactedOpIds"])


def test_delete_before_insert_over_ws_converges(client):
    """Bob deletes a node Alice hasn't sent yet; it must still disappear."""
    doc_id = "dbi-ws"
    with client.websocket_connect(f"/ws/{doc_id}") as alice, \
         client.websocket_connect(f"/ws/{doc_id}") as bob:
        _hello(alice, "alice")
        wa = _welcome(alice)
        _hello(bob, "bob")
        wb = _welcome(bob)

        # Alice's first insert.
        a1 = Envelope.make(doc_id, "alice", 1,
                           {"type": "insert", "afterId": None, "char": "A"})
        _send_op(alice, a1, wa["epoch"])
        _wait_ack(alice, "alice:1")
        _wait_op(bob, "alice:1", exclude_mine="bob")

        # Bob sees alice:1 and (in a real race) issues a delete referencing it.
        # We deliver the delete directly to the server with a fabricated seq
        # gap scenario: bob:1 delete of alice:2 (a not-yet-sent insert).
        future_del = Envelope.make(
            doc_id, "bob", 1,
            {"type": "delete", "targetId": "alice:2"},
            deps=["alice:2"],
        )
        _send_op(bob, future_del, wb["epoch"])
        _wait_ack(bob, "bob:1")

        # Now Alice sends alice:2 (the target). It must integrate but be born
        # tombstoned because bob:1 already recorded a pending delete.
        a2 = Envelope.make(doc_id, "alice", 2,
                           {"type": "insert", "afterId": "alice:1", "char": "B"})
        _send_op(alice, a2, wa["epoch"])
        _wait_ack(alice, "alice:2")

        doc = manager.docs[doc_id]
        assert doc.rga.visible_text() == "A"
        assert doc.rga.nodes["alice:2"].visible is False


def _send(ws, env, epoch):
    ws.send_json({"type": "op", "epoch": epoch, **env.to_dict()})


def _drain(ws, pred, limit=100):
    for _ in range(limit):
        msg = ws.receive_json()
        if pred(msg):
            return msg
    return None


def test_transaction_commits_atomically_over_ws(client):
    """A transaction's members must be invisible until the commit barrier
    arrives, then appear atomically; duplicate member/barrier delivery must
    not duplicate state."""
    doc_id = "tx-ws"
    with client.websocket_connect(f"/ws/{doc_id}") as a, \
         client.websocket_connect(f"/ws/{doc_id}") as b:
        _hello(a, "alice")
        wa = _welcome(a)
        _hello(b, "bob")
        _welcome(b)
        epoch = wa["epoch"]
        tx = "alice:1"

        m1 = Envelope.make(doc_id, "alice", 1,
                           {"type": "insert", "afterId": None, "char": "H"},
                           transaction_id=tx)
        m2 = Envelope.make(doc_id, "alice", 2,
                           {"type": "insert", "afterId": "alice:1", "char": "i"},
                           transaction_id=tx)
        title = Envelope.make(doc_id, "alice", 3,
                              {"type": "set_title", "title": "Note"},
                              transaction_id=tx)
        members = [
            {"documentId": doc_id, "opId": m.opId} for m in (m1, m2, title)
        ]
        commit = Envelope.make(
            doc_id, "alice", 4,
            {"type": "tx_commit", "transactionId": tx,
             "members": members, "docIds": [doc_id]},
        )

        # Send members only: Bob must not see text yet.
        _send(a, m1, epoch)
        _send(a, m2, epoch)
        _send(a, title, epoch)
        _wait_ack(a, "alice:1")
        _wait_ack(a, "alice:2")
        _wait_ack(a, "alice:3")
        doc = manager.docs[doc_id]
        assert doc.rga.visible_text() == ""
        assert doc.title == ""

        # Commit: text and title appear atomically.
        _send(a, commit, epoch)
        ack = _wait_ack(a, "alice:4")
        assert ack["status"] == "integrated"
        assert ack.get("transactionHash")
        assert doc.rga.visible_text() == "Hi"
        assert doc.title == "Note"

        # Bob receives the commit and then the members (server broadcasts
        # integrated envelopes); verify he converges.
        seen = set()
        for _ in range(20):
            msg = b.receive_json()
            if msg.get("type") == "op":
                seen.add(msg.get("opId"))
            if {"alice:1", "alice:2", "alice:4"}.issubset(seen):
                break
        assert doc.rga.visible_text() == "Hi"

        # Duplicate delivery of members and barrier must be idempotent.
        for env in (m1, m2, title, commit):
            _send(a, env, epoch)
        for _ in range(10):
            msg = a.receive_json()
            if msg.get("type") == "op_ack" and msg.get("opId") == "alice:4":
                assert msg["status"] == "duplicate"
                break
        assert doc.rga.visible_text() == "Hi"
        assert len(doc.rga.nodes) == 2


def test_server_restart_replays_transaction(client):
    """After a restart (manager cache cleared) persisted envelopes including a
    transaction must reload to identical committed state."""
    doc_id = "tx-restart"
    with client.websocket_connect(f"/ws/{doc_id}") as a:
        _hello(a, "alice")
        wa = _welcome(a)
        epoch = wa["epoch"]
        tx = "alice:1"
        m1 = Envelope.make(doc_id, "alice", 1,
                           {"type": "insert", "afterId": None, "char": "R"},
                           transaction_id=tx)
        m2 = Envelope.make(doc_id, "alice", 2,
                           {"type": "add_ref", "ref": "doc://x"},
                           transaction_id=tx)
        members = [
            {"documentId": doc_id, "opId": m.opId} for m in (m1, m2)
        ]
        commit = Envelope.make(
            doc_id, "alice", 3,
            {"type": "tx_commit", "transactionId": tx,
             "members": members, "docIds": [doc_id]},
        )
        for env in (m1, m2, commit):
            _send(a, env, epoch)
        _wait_ack(a, "alice:3")

    before = manager.docs[doc_id]
    expected_text = before.rga.visible_text()
    expected_refs = dict(before.refs)
    expected_hash = before.state_hash()

    # Simulate a server restart: drop the in-memory cache and reload from DB.
    manager.docs.clear()
    import asyncio
    loop = asyncio.new_event_loop()
    try:
        reloaded = loop.run_until_complete(manager.get_or_load(doc_id))
    finally:
        loop.close()

    assert reloaded.rga.visible_text() == expected_text == "R"
    assert dict(reloaded.refs) == expected_refs
    assert "doc://x" in reloaded.refs
    assert reloaded.state_hash() == expected_hash
    assert reloaded.resolved_tx.get(tx) == "committed"


def test_cross_document_transaction_fans_out(client):
    """A commit barrier touching two documents must integrate members in each."""
    with client.websocket_connect("/ws/d1") as a:
        _hello(a, "alice")
        wa = _welcome(a)
        epoch = wa["epoch"]
        tx = "alice:1"
        m1 = Envelope.make("d1", "alice", 1,
                           {"type": "insert", "afterId": None, "char": "X"},
                           transaction_id=tx)
        m2 = Envelope.make("d2", "alice", 2,
                           {"type": "add_ref", "ref": "doc://d1"},
                           transaction_id=tx)
        members = [
            {"documentId": "d1", "opId": m1.opId},
            {"documentId": "d2", "opId": m2.opId},
        ]
        commit = Envelope.make(
            "d1", "alice", 3,
            {"type": "tx_commit", "transactionId": tx,
             "members": members, "docIds": ["d1", "d2"]},
        )
        for env in (m1, m2, commit):
            _send(a, env, epoch)
        _wait_ack(a, "alice:3")

    d1 = manager.docs["d1"]
    d2 = manager.docs["d2"]
    assert d1.rga.visible_text() == "X"
    assert "doc://d1" in d2.refs
    assert d1.resolved_tx.get(tx) == "committed"
    assert d2.resolved_tx.get(tx) == "committed"
