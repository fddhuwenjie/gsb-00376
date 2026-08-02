"""Protocol / persistence tests for the ReviewService (comments & suggestions).

Covers durable persistence, duplicate confirmation acks, contiguous confirmation
watermark, service-restart recovery of body text + comment/suggestion states +
review hash, tombstone compaction and stale-vector sync.
"""

import os
import tempfile

import pytest

import database as db
from envelope import Envelope
from review_service import ReviewService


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
    return ReviewService(db_path=db_path)


def body_ops(text, actor="A"):
    ops = []
    origin = None
    for i, ch in enumerate(text, start=1):
        e = Envelope.insert("body", actor, i, ch, origin)
        ops.append(e)
        origin = e.op_id
    return ops, [o.op_id for o in ops]


@pytest.mark.asyncio
async def test_ingest_and_state(db_path):
    svc = await _svc(db_path)
    ops, ids = body_ops("Hello")
    await svc.ingest("r1", ops)
    sg = Envelope.suggestion("body", "C", 1, "s1", ids[1], ids[3], "ELL")
    acc = Envelope.suggestion_status("body", "A", 6, "s1", "accepted")
    await svc.ingest("r1", [sg, acc])
    st = await svc.state("r1")
    assert st["bodyText"] == "HELLo"
    assert st["suggestions"][0]["status"] == "accepted"


@pytest.mark.asyncio
async def test_duplicate_confirmation(db_path):
    svc = await _svc(db_path)
    ops, ids = body_ops("Hi")
    r1 = await svc.ingest("r1", ops)
    assert all(x["status"] == "applied" for x in r1["results"])
    r2 = await svc.ingest("r1", ops)
    assert all(x["status"] == "duplicate" for x in r2["results"])
    st = await svc.state("r1")
    assert st["bodyText"] == "Hi"


@pytest.mark.asyncio
async def test_contiguous_watermark(db_path):
    svc = await _svc(db_path)
    ops, _ = body_ops("abc")  # seqs 1,2,3 for actor A
    res = await svc.ingest("r1", ops)
    assert res["watermark"]["A"] == 3


@pytest.mark.asyncio
async def test_duplicate_accept_no_double_edit_over_service(db_path):
    svc = await _svc(db_path)
    ops, ids = body_ops("Hello")
    await svc.ingest("r1", ops)
    sg = Envelope.suggestion("body", "C", 1, "s1", ids[1], ids[3], "ELL")
    await svc.ingest("r1", [sg])
    a1 = Envelope.suggestion_status("body", "A", 6, "s1", "accepted")
    a2 = Envelope.suggestion_status("body", "B", 1, "s1", "accepted")
    await svc.ingest("r1", [a1])
    await svc.ingest("r1", [a2])  # concurrent second accept
    await svc.ingest("r1", [a1])  # replay
    st = await svc.state("r1")
    assert st["bodyText"] == "HELLo"
    assert st["bodyText"].count("ELL") == 1


@pytest.mark.asyncio
async def test_service_restart_recovers_state(db_path):
    svc = await _svc(db_path)
    ops, ids = body_ops("Hello")
    await svc.ingest("r1", ops)
    sg = Envelope.suggestion("body", "C", 1, "s1", ids[1], ids[3], "ELL")
    acc = Envelope.suggestion_status("body", "A", 6, "s1", "accepted")
    cm = Envelope.comment("body", "B", 1, "c1", ids[0], ids[0], "hi")
    await svc.ingest("r1", [sg, acc, cm])
    before = await svc.state("r1")

    # brand-new service, same DB file = restart
    svc2 = ReviewService(db_path=db_path)
    after = await svc2.state("r1")
    assert after["bodyText"] == before["bodyText"]
    assert after["reviewHash"] == before["reviewHash"]
    assert after["comments"] == before["comments"]
    assert after["suggestions"] == before["suggestions"]


@pytest.mark.asyncio
async def test_compaction_preserves_orphaned_and_hash(db_path):
    svc = await _svc(db_path)
    ops, ids = body_ops("Hello")
    await svc.ingest("r1", ops)
    cm = Envelope.comment("body", "B", 1, "c1", ids[1], ids[3], "note")
    d1 = Envelope.delete("body", "A", 10, ids[1])
    d2 = Envelope.delete("body", "A", 11, ids[2])
    d3 = Envelope.delete("body", "A", 12, ids[3])
    await svc.ingest("r1", [cm, d1, d2, d3])
    before = await svc.state("r1")
    result = await svc.compact("r1")
    after = await svc.state("r1")
    assert after["reviewHash"] == before["reviewHash"]
    assert after["comments"][0]["anchorState"] == "orphaned"


@pytest.mark.asyncio
async def test_sync_payload_incremental(db_path):
    svc = await _svc(db_path)
    ops, _ = body_ops("Hi")
    await svc.ingest("r1", ops)
    payload = await svc.sync_payload("r1", {"A": 1})
    assert [op["opId"] for op in payload["operations"]] == ["A:2"]
    assert payload["bodyText"] == "Hi"
