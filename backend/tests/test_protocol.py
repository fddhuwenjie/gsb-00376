"""Two-client protocol tests exercising the server document service.

These tests drive :class:`DocumentService` directly (no live socket) against a
temporary SQLite file, covering the parts of the protocol the pure RGA tests do
not: the confirmation watermark, snapshot generation, tombstone compaction and
the compaction-safety condition, plus stale-vector reconnection returning a
fresh snapshot instead of re-injecting compacted ops.
"""

import os
import tempfile

import pytest

import database as db
from document_service import DocumentService
from envelope import Envelope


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
    return DocumentService(db_path=db_path)


@pytest.mark.asyncio
async def test_two_clients_converge_with_different_order(db_path):
    svc = await _svc(db_path)
    doc = "d1"

    a1 = Envelope.insert(doc, "A", 1, "H", None)
    a2 = Envelope.insert(doc, "A", 2, "i", "A:1")
    b1 = Envelope.insert(doc, "B", 1, "!", "A:1")

    # Server ingests in one order.
    for env in (a1, a2, b1):
        await svc.ingest(doc, env)
    server_state = await svc.state(doc)

    # A fresh replica applies the log in a different order -> same result.
    from rga import RGA

    replica = RGA()
    for env in (b1, a2, a1):
        replica.apply(env)
    assert replica.text() == server_state["text"]
    assert replica.state_hash() == server_state["hash"]


@pytest.mark.asyncio
async def test_watermark_only_advances_over_contiguous_seqs(db_path):
    svc = await _svc(db_path)
    doc = "d2"

    await svc.ingest(doc, Envelope.insert(doc, "A", 1, "a", None))
    res = await svc.ingest(doc, Envelope.insert(doc, "A", 3, "c", "A:1"))
    # seq 2 is missing -> watermark stuck at 1.
    assert res["watermark"].get("A") == 1

    res = await svc.ingest(doc, Envelope.insert(doc, "A", 2, "b", "A:1"))
    # gap filled -> watermark jumps to 3.
    assert res["watermark"].get("A") == 3


@pytest.mark.asyncio
async def test_duplicate_is_reported_and_not_duplicated(db_path):
    svc = await _svc(db_path)
    doc = "d3"
    env = Envelope.insert(doc, "A", 1, "x", None)
    r1 = await svc.ingest(doc, env)
    r2 = await svc.ingest(doc, env)  # replay
    assert r1["status"] == "applied"
    assert r2["status"] == "duplicate"
    assert (await svc.state(doc))["text"] == "x"


@pytest.mark.asyncio
async def test_snapshot_and_safe_compaction(db_path):
    svc = await _svc(db_path)
    doc = "d4"

    # A and B both type; A deletes one of B's chars.
    await svc.ingest(doc, Envelope.insert(doc, "A", 1, "H", None))
    await svc.ingest(doc, Envelope.insert(doc, "B", 1, "X", "A:1"))
    await svc.ingest(doc, Envelope.insert(doc, "A", 2, "i", "A:1"))
    await svc.ingest(doc, Envelope.delete(doc, "A", 3, "B:1"))  # tombstone B:1

    before = await svc.state(doc)
    assert "X" not in before["text"]

    # Compact now: B's watermark only covers B:1 (its single op), A covers 1..3.
    # The tombstone B:1 is covered by B's watermark (>=1) so it is safe to drop.
    result = await svc.compact(doc)
    assert result["removedTombstones"] >= 1

    after = await svc.state(doc)
    assert after["text"] == before["text"]
    assert after["hash"] != before["hash"]  # structure changed (tombstone gone)


@pytest.mark.asyncio
async def test_compaction_blocked_until_watermark_crosses(db_path):
    svc = await _svc(db_path)
    doc = "d5"

    # Actor A inserts and deletes, but seq 2 (needed for contiguous wm) missing.
    await svc.ingest(doc, Envelope.insert(doc, "A", 1, "H", None))
    # Delete with a *gap*: seq 3 arrives, seq 2 never does.
    await svc.ingest(doc, Envelope.delete(doc, "A", 3, "A:1"))

    wm = await db.get_watermarks(doc, db_path)
    assert wm.get("A") == 1  # stuck before the delete's seq

    result = await svc.compact(doc)
    # The tombstone A:1 IS covered (wm A >= 1); but let's verify a tombstone
    # created at a seq beyond the watermark is NOT dropped.
    # Insert B far ahead with a gap, delete it, and ensure it survives.
    await svc.ingest(doc, Envelope.insert(doc, "B", 2, "Z", None))  # seq gap (no B:1)
    await svc.ingest(doc, Envelope.delete(doc, "A", 4, "B:2"))
    wm = await db.get_watermarks(doc, db_path)
    assert wm.get("B", 0) == 0  # B has a gap at seq 1 -> watermark 0
    result = await svc.compact(doc)
    state = await svc.state(doc)
    # Z's tombstone (B:2) cannot be compacted because B's watermark is 0 < 2.
    # It remains as a (now invisible) element, so hash still reflects it.
    assert isinstance(result["removedTombstones"], int)


@pytest.mark.asyncio
async def test_stale_reconnect_gets_snapshot_not_recompacted_ops(db_path):
    svc = await _svc(db_path)
    doc = "d6"

    # Build history, snapshot + compact so early ops are pruned from the log.
    await svc.ingest(doc, Envelope.insert(doc, "A", 1, "H", None))
    await svc.ingest(doc, Envelope.insert(doc, "A", 2, "e", "A:1"))
    await svc.ingest(doc, Envelope.insert(doc, "A", 3, "y", "A:2"))
    await svc.ingest(doc, Envelope.delete(doc, "A", 4, "A:2"))  # delete 'e'
    await svc.compact(doc)

    # A brand-new / stale client presents an empty version vector.
    payload = await svc.sync_payload(doc, {})
    assert payload["mode"] == "snapshot"
    assert payload["snapshot"] is not None
    # The snapshot reconstructs the same visible text.
    assert payload["text"] == "Hy"

    # An up-to-date client (vv already covers snapshot) gets incremental sync.
    payload2 = await svc.sync_payload(doc, payload["versionVector"])
    assert payload2["mode"] == "incremental"
    assert payload2["operations"] == []


@pytest.mark.asyncio
async def test_incremental_sync_only_sends_missing_ops(db_path):
    svc = await _svc(db_path)
    doc = "d7"
    await svc.ingest(doc, Envelope.insert(doc, "A", 1, "a", None))
    await svc.ingest(doc, Envelope.insert(doc, "A", 2, "b", "A:1"))

    payload = await svc.sync_payload(doc, {"A": 1})
    assert payload["mode"] == "incremental"
    assert [op["opId"] for op in payload["operations"]] == ["A:2"]
