"""Protocol / persistence tests for the WorkspaceService.

Drives the service directly against a temp SQLite file, covering the parts that
the pure-Workspace tests do not: durable persistence, duplicate confirmation
acks, contiguous confirmation watermark, service restart recovery, partial
delivery across the wire, and cancellation.
"""

import os
import tempfile

import pytest

import database as db
from envelope import Envelope, link_transaction
from workspace_service import WorkspaceService


@pytest.fixture()
def db_path():
    fd, path = tempfile.mkstemp(suffix=".db")
    os.close(fd)
    yield path
    try:
        os.remove(path)
    except OSError:
        pass


async def _svc(db_path):
    await db.init_db(db_path)
    return WorkspaceService(db_path=db_path)


def _command(actor, base_seq, txid, body="Hi", title="T"):
    members = []
    seq = base_seq
    origin = None
    for ch in body:
        e = Envelope.insert("body", actor, seq, ch, origin)
        members.append(e)
        origin = e.op_id
        seq += 1
    tanchor = None
    torigin = None
    for ch in title:
        e = Envelope.insert("title", actor, seq, ch, torigin)
        members.append(e)
        if tanchor is None:
            tanchor = e.op_id
        torigin = e.op_id
        seq += 1
    members.append(Envelope.reference("body", actor, seq, "title", tanchor, "title-of"))
    link_transaction(txid, members)
    return members


@pytest.mark.asyncio
async def test_transaction_ingest_and_state(db_path):
    svc = await _svc(db_path)
    ws_id = "w1"
    result = await svc.ingest_transaction(ws_id, _command("A", 1, "A:tx1"))
    assert result["committed"] is True
    assert result["transactionHash"] is not None
    st = await svc.state(ws_id)
    assert st["documents"] == {"body": "Hi", "title": "T"}


@pytest.mark.asyncio
async def test_partial_delivery_over_service_hides_half_state(db_path):
    svc = await _svc(db_path)
    ws_id = "w2"
    cmd = _command("A", 1, "A:tx1")
    # Send all but the last member.
    await svc.ingest_transaction(ws_id, cmd[:-1])
    st = await svc.state(ws_id)
    assert st["documents"] == {}
    assert "A:tx1" in st["pendingTransactions"]
    # Send the last member: now it commits.
    await svc.ingest_transaction(ws_id, [cmd[-1]])
    st = await svc.state(ws_id)
    assert st["documents"] == {"body": "Hi", "title": "T"}


@pytest.mark.asyncio
async def test_duplicate_confirmation(db_path):
    svc = await _svc(db_path)
    ws_id = "w3"
    cmd = _command("A", 1, "A:tx1")
    r1 = await svc.ingest_transaction(ws_id, cmd)
    assert all(x["status"] == "applied" for x in r1["results"])
    # Re-send the identical command (duplicate confirmation).
    r2 = await svc.ingest_transaction(ws_id, cmd)
    assert all(x["status"] == "duplicate" for x in r2["results"])
    st = await svc.state(ws_id)
    assert st["documents"] == {"body": "Hi", "title": "T"}
    # transaction hash is stable across the duplicate.
    assert r1["transactionHash"] == r2["transactionHash"]


@pytest.mark.asyncio
async def test_contiguous_watermark(db_path):
    svc = await _svc(db_path)
    ws_id = "w4"
    # Send a command whose seqs are 1..N contiguous.
    cmd = _command("A", 1, "A:tx1")
    result = await svc.ingest_transaction(ws_id, cmd)
    assert result["watermark"]["A"] == len(cmd)


@pytest.mark.asyncio
async def test_service_restart_recovers_committed_set(db_path):
    ws_id = "w5"
    svc = await _svc(db_path)
    await svc.ingest_transaction(ws_id, _command("A", 1, "A:tx1", body="Ha", title="X"))
    before = await svc.state(ws_id)

    # Simulate a full process restart: brand-new service, same DB file.
    svc2 = WorkspaceService(db_path=db_path)
    after = await svc2.state(ws_id)
    assert after["documents"] == before["documents"]
    assert after["documentSetHash"] == before["documentSetHash"]
    assert after["transactionHashes"] == before["transactionHashes"]


@pytest.mark.asyncio
async def test_restart_with_partial_transaction_stays_hidden(db_path):
    ws_id = "w6"
    svc = await _svc(db_path)
    cmd = _command("A", 1, "A:tx1")
    await svc.ingest_transaction(ws_id, cmd[:-1])  # persist only partial members

    # Restart: the partial transaction must remain invisible after recovery.
    svc2 = WorkspaceService(db_path=db_path)
    st = await svc2.state(ws_id)
    assert st["documents"] == {}
    assert "A:tx1" in st["pendingTransactions"]

    # Completing it after restart commits it.
    await svc2.ingest_transaction(ws_id, [cmd[-1]])
    st = await svc2.state(ws_id)
    assert st["documents"] == {"body": "Hi", "title": "T"}


@pytest.mark.asyncio
async def test_cancellation_persists_across_restart(db_path):
    ws_id = "w7"
    svc = await _svc(db_path)
    await svc.ingest_transaction(ws_id, _command("A", 1, "A:tx1"))
    await svc.cancel_transaction(ws_id, "A:tx1")
    st = await svc.state(ws_id)
    assert st["documents"] == {}

    # Restart: cancellation is durable, transaction stays retracted.
    svc2 = WorkspaceService(db_path=db_path)
    st2 = await svc2.state(ws_id)
    assert st2["documents"] == {}
    assert "A:tx1" not in st2["transactionHashes"]


@pytest.mark.asyncio
async def test_sync_payload_gives_missing_ops_and_cancellations(db_path):
    ws_id = "w8"
    svc = await _svc(db_path)
    cmd = _command("A", 1, "A:tx1")
    await svc.ingest_transaction(ws_id, cmd)
    await svc.cancel_transaction(ws_id, "A:tx1")

    # A fresh client (empty vv) receives every op + the cancellation, so it
    # reconstructs the identical (empty) committed set.
    payload = await svc.sync_payload(ws_id, {})
    assert len(payload["operations"]) == len(cmd)
    assert "A:tx1" in payload["cancellations"]
    assert payload["documents"] == {}
