"""FastAPI/WebSocket server for the CRDT editor."""
import asyncio
import json
import logging
import os
from typing import Dict, Any, Optional, Tuple, List

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware

from crdt_core import Document, Envelope, split_id, transaction_hash
from database import (
    init_db,
    get_or_create_doc,
    store_envelope,
    load_envelopes,
    save_snapshot,
    load_snapshot,
    mark_envelopes_compacted,
    store_cursor,
    get_active_cursors,
    DB_PATH,
)

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

app = FastAPI(title="CRDT Collaborative Editor")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


class Connection:
    """A live WebSocket session, tagged with an epoch for stale-message safety."""

    def __init__(self, doc_id: str, actor_id: str, user_name: str, ws: WebSocket):
        self.doc_id = doc_id
        self.actor_id = actor_id
        self.user_name = user_name
        self.ws = ws
        self.epoch = 0


class DocumentManager:
    def __init__(self) -> None:
        self.docs: Dict[str, Document] = {}
        self.connections: Dict[str, Dict[str, Connection]] = {}
        self.actor_epochs: Dict[str, int] = {}  # actor -> latest epoch
        self.ack_frontier: Dict[str, Dict[str, Dict[str, int]]] = {}  # doc -> actor -> vv
        self.lock = asyncio.Lock()

    async def get_or_load(self, doc_id: str) -> Document:
        if doc_id in self.docs:
            return self.docs[doc_id]
        doc = Document(doc_id)
        snap = await load_snapshot(doc_id)
        if snap is not None:
            rga_snap = dict(snap["rga"])
            rga_snap.setdefault("visibleHash", snap.get("visibleHash"))
            rga_snap.setdefault("structureHash", snap.get("structureHash"))
            check = doc.rga.load_snapshot(rga_snap)
            if not check["visible"] or not check["structure"]:
                logger.warning(
                    "Snapshot hash mismatch for %s: visible=%s structure=%s",
                    doc_id, check["visible"], check["structure"],
                )
            doc.vv.v = dict(snap["versionVector"])
            doc.compacted_frontier = dict(snap["compactedFrontier"])
            doc.snapshot_base_vv = dict(snap["baseVersionVector"])
            doc.snapshot = snap["rga"]
            doc.snapshot_visible_hash = snap.get("visibleHash")
            doc.snapshot_structure_hash = snap.get("structureHash")
            doc.load_registers_from_snapshot(
                snap.get("title"),
                snap.get("refs"),
                snap.get("resolvedTx"),
                comments=snap.get("comments"),
                suggestions=snap.get("suggestions"),
                accepted_winner=snap.get("acceptedWinner"),
            )
        envs = await load_envelopes(doc_id)
        for raw in envs:
            doc.receive(Envelope.from_dict(raw))
        self.docs[doc_id] = doc
        return doc

    async def ingest(self, doc: Document, env: Envelope) -> Tuple[str, List[Envelope]]:
        """Ingest one envelope.

        Returns ``(status, newly_integrated)``.  Every envelope in
        ``newly_integrated`` is persisted exactly once; buffered/pending
        envelopes that only become integrated when this envelope closes a gap
        or satisfies a dependency are included so they are stored and
        broadcast exactly once.
        """
        status, integrated_now = doc.receive(env)
        for integrated in integrated_now:
            # store_envelope is an upsert keyed by (doc, opId) so even an
            # envelope integrated via the recovery path after a crash/restart
            # is written idempotently.
            await store_envelope(integrated.to_dict())
        if integrated_now:
            doc.dirty = False
        return status, integrated_now

    async def ingest_tx(self, env: Envelope) -> Tuple[str, Dict[str, List[Envelope]]]:
        """Ingest an envelope that may belong to a cross-document transaction.

        Member envelopes carry their own ``documentId``; commit/cancel
        barriers list all affected documents in ``payload.docIds``. The
        envelope is routed to every document it touches, each of which
        applies only its own members. Returns the primary status plus a map
        ``documentId -> newly_integrated`` so the caller can persist and
        broadcast each document's integrated envelopes to the right clients.
        """
        ptype = env.payload.get("type")
        target_docs: List[str] = []
        if ptype in ("tx_commit", "tx_cancel"):
            target_docs = list(env.payload.get("docIds") or [env.documentId])
        else:
            target_docs = [env.documentId]

        per_doc: Dict[str, List[Envelope]] = {}
        primary_status = "duplicate"
        for doc_id in target_docs:
            await get_or_create_doc(doc_id)
            doc = await self.get_or_load(doc_id)
            status, integrated = await self.ingest(doc, env)
            per_doc[doc_id] = integrated
            if doc_id == env.documentId:
                primary_status = status
        return primary_status, per_doc

    def conn_epoch(self, actor_id: str) -> int:
        return self.actor_epochs.get(actor_id, 0)

    def register_conn(self, conn: Connection) -> None:
        new_epoch = self.actor_epochs.get(conn.actor_id, 0) + 1
        self.actor_epochs[conn.actor_id] = new_epoch
        conn.epoch = new_epoch
        self.connections.setdefault(conn.doc_id, {})[conn.actor_id] = conn

    def unregister_conn(self, conn: Connection) -> None:
        bucket = self.connections.get(conn.doc_id, {})
        current = bucket.get(conn.actor_id)
        if current is conn:
            bucket.pop(conn.actor_id, None)

    def update_ack(self, doc_id: str, actor_id: str, vv: Dict[str, int]) -> None:
        d = self.ack_frontier.setdefault(doc_id, {})
        cur = d.setdefault(actor_id, {})
        for a, s in vv.items():
            if s > cur.get(a, 0):
                cur[a] = s


manager = DocumentManager()


@app.on_event("startup")
async def startup():
    await init_db()
    logger.info("Database initialized at %s", DB_PATH)


@app.get("/")
async def root():
    return {"status": "ok", "message": "CRDT Collaborative Editor Server"}


@app.get("/api/docs/{doc_id}/state")
async def get_state(doc_id: str):
    await get_or_create_doc(doc_id)
    doc = await manager.get_or_load(doc_id)
    return {
        "docId": doc_id,
        "versionVector": doc.vv.to_dict(),
        "visibleHash": doc.rga.visible_hash(),
        "structureHash": doc.rga.structure_hash(),
        "stateHash": doc.state_hash(),
        "title": doc.title,
        "refs": dict(doc.refs),
        "compactedFrontier": dict(doc.compacted_frontier),
        "pending": len(doc.pending),
        "buffered": sum(len(b) for b in doc.buffer.values()),
        "nodeCount": len(doc.rga.nodes),
        "logCount": len(doc.log),
    }


@app.post("/api/docs/{doc_id}/compact")
async def compact(doc_id: str):
    doc = await manager.get_or_load(doc_id)
    async with manager.lock:
        result = doc.maybe_compact(manager.ack_frontier.get(doc_id, {}))
        if result is not None:
            await save_snapshot(
                doc_id,
                dict(doc.snapshot_base_vv),
                dict(doc.snapshot_base_vv),
                doc.snapshot,
                doc.snapshot_visible_hash,
                doc.snapshot_structure_hash,
                dict(doc.compacted_frontier),
                title=doc.title,
                refs=dict(doc.refs),
                resolved_tx=dict(doc.resolved_tx),
                comments={cid: dict(c) for cid, c in doc.comments.items()},
                suggestions={sid: dict(s) for sid, s in doc.suggestions.items()},
                accepted_winner=dict(doc.rga.accepted_winner),
            )
            await mark_envelopes_compacted(
                doc_id, result["compactedOpIds"]
            )
    return result or {"removed": [], "note": "nothing to compact"}


@app.websocket("/ws/{doc_id}")
async def websocket_endpoint(websocket: WebSocket, doc_id: str):
    await websocket.accept()
    conn: Optional[Connection] = None
    try:
        while True:
            raw = await websocket.receive_text()
            try:
                msg = json.loads(raw)
            except json.JSONDecodeError:
                continue
            mtype = msg.get("type")

            if mtype == "hello":
                actor_id = msg.get("actorId") or msg.get("siteId")
                user_name = msg.get("userName", "Anonymous")
                client_vv = msg.get("versionVector") or {}
                if not actor_id:
                    continue
                await get_or_create_doc(doc_id)
                doc = await manager.get_or_load(doc_id)
                conn = Connection(doc_id, actor_id, user_name, websocket)
                manager.register_conn(conn)

                manager.update_ack(doc_id, actor_id, client_vv)

                welcome: Dict[str, Any] = {
                    "type": "welcome",
                    "documentId": doc_id,
                    "actorId": actor_id,
                    "epoch": conn.epoch,
                    "versionVector": doc.vv.to_dict(),
                    "visibleHash": doc.rga.visible_hash(),
                    "structureHash": doc.rga.structure_hash(),
                    "title": doc.title,
                    "refs": dict(doc.refs),
                    "stateHash": doc.state_hash(),
                    "connectedSites": {
                        a: c.user_name for a, c in
                        manager.connections.get(doc_id, {}).items()
                        if a != actor_id
                    },
                }

                snap = doc.snapshot_for_client(client_vv)
                if snap is not None:
                    welcome["snapshot"] = snap
                    # After loading the snapshot the client's VV equals the
                    # snapshot base VV; send every envelope integrated after
                    # that point so it never misses operations.
                    base_vv = snap.get("baseVersionVector") or snap.get("versionVector") or {}
                    welcome["operations"] = doc.delta_for_client(base_vv)
                else:
                    welcome["operations"] = doc.delta_for_client(client_vv)

                cursors = await get_active_cursors(doc_id, exclude_site_id=actor_id)
                welcome["cursors"] = cursors
                await websocket.send_text(json.dumps(welcome))

                await broadcast(doc_id, {
                    "type": "site_joined",
                    "actorId": actor_id,
                    "userName": user_name,
                }, exclude=actor_id)

            elif mtype == "op":
                if conn is None:
                    continue
                if msg.get("epoch") is not None and msg.get("epoch") != conn.epoch:
                    continue  # stale connection message
                try:
                    env = Envelope.from_dict(msg)
                except Exception:
                    continue
                # The connecting document is either the op's own document or
                # one of the documents touched by a cross-document transaction
                # barrier. We still require the actor to match the connection.
                if env.actorId != conn.actor_id:
                    continue
                ptype = env.payload.get("type")
                if ptype in ("tx_commit", "tx_cancel"):
                    affected = set(env.payload.get("docIds") or [env.documentId])
                    if doc_id not in affected:
                        continue
                else:
                    # A transactional member may target another document
                    # (cross-document transaction). Plain ops must match the
                    # document of the connection that submitted them.
                    if env.transactionId is None and env.documentId != doc_id:
                        continue
                async with manager.lock:
                    status, per_doc = await manager.ingest_tx(env)
                # Ack the origin using the watermark of the op's own document.
                origin_doc = manager.docs.get(env.documentId)
                watermark = origin_doc.vv.get(env.actorId) if origin_doc else 0
                tx_hash = None
                if ptype == "tx_commit":
                    members = [
                        m for m in (env.payload.get("members") or [])
                        if isinstance(m, dict)
                    ]
                    tx_hash = transaction_hash(
                        env.payload.get("transactionId") or env.opId,
                        env.actorId,
                        members,
                        env.payload.get("docIds") or [env.documentId],
                    )
                await websocket.send_text(json.dumps({
                    "type": "op_ack",
                    "opId": env.opId,
                    "actorId": env.actorId,
                    "seq": env.seq,
                    "watermark": watermark,
                    "status": status,
                    "epoch": conn.epoch,
                    "transactionId": env.payload.get("transactionId"),
                    "transactionHash": tx_hash,
                }))
                # Broadcast integrated envelopes to every affected document.
                # The origin actor is excluded: it applied the op optimistically,
                # except for its own previously-buffered envelopes which need a
                # definitive integrated ack (handled below).
                for affected_doc_id, integrated_list in per_doc.items():
                    if not integrated_list:
                        continue
                    origin_late: List[Envelope] = []
                    for integrated in integrated_list:
                        if integrated.actorId == conn.actor_id and integrated.opId != env.opId:
                            origin_late.append(integrated)
                        await broadcast(affected_doc_id, {
                            "type": "op",
                            **integrated.to_dict(),
                        }, exclude=conn.actor_id)
                    for integrated in origin_late:
                        await websocket.send_text(json.dumps({
                            "type": "op_ack",
                            "opId": integrated.opId,
                            "actorId": integrated.actorId,
                            "seq": integrated.seq,
                            "watermark": watermark,
                            "status": "integrated",
                            "epoch": conn.epoch,
                        }))
                    # auto-compact cheaply if enough tombstones exist
                    adoc = manager.docs.get(affected_doc_id)
                    if adoc is not None and _compaction_worthwhile(adoc):
                        async with manager.lock:
                            result = adoc.maybe_compact(
                                manager.ack_frontier.get(affected_doc_id, {})
                            )
                            if result is not None:
                                await save_snapshot(
                                    affected_doc_id,
                                    dict(adoc.snapshot_base_vv),
                                    dict(adoc.snapshot_base_vv),
                                    adoc.snapshot,
                                    adoc.snapshot_visible_hash,
                                    adoc.snapshot_structure_hash,
                                    dict(adoc.compacted_frontier),
                                    title=adoc.title,
                                    refs=dict(adoc.refs),
                                    resolved_tx=dict(adoc.resolved_tx),
                                    comments={cid: dict(c) for cid, c in adoc.comments.items()},
                                    suggestions={sid: dict(s) for sid, s in adoc.suggestions.items()},
                                    accepted_winner=dict(adoc.rga.accepted_winner),
                                )
                                await mark_envelopes_compacted(
                                    affected_doc_id, result["compactedOpIds"]
                                )

            elif mtype == "ack":
                if conn is None:
                    continue
                manager.update_ack(
                    doc_id, conn.actor_id, msg.get("versionVector") or {}
                )

            elif mtype == "cursor":
                if conn is None:
                    continue
                await store_cursor(
                    doc_id,
                    conn.actor_id,
                    conn.user_name,
                    msg.get("anchor"),
                    int(msg.get("anchorDir", 1)),
                    msg.get("selAnchor"),
                    int(msg.get("selAnchorDir", 1)),
                )
                await broadcast(doc_id, {
                    "type": "cursor",
                    "actorId": conn.actor_id,
                    "userName": conn.user_name,
                    "anchor": msg.get("anchor"),
                    "anchorDir": int(msg.get("anchorDir", 1)),
                    "selAnchor": msg.get("selAnchor"),
                    "selAnchorDir": int(msg.get("selAnchorDir", 1)),
                }, exclude=conn.actor_id)

            elif mtype == "ping":
                await websocket.send_text(json.dumps({
                    "type": "pong", "timestamp": msg.get("timestamp")
                }))
    except WebSocketDisconnect:
        pass
    except Exception as exc:  # pragma: no cover - defensive
        logger.exception("WebSocket error: %s", exc)
    finally:
        if conn is not None:
            manager.unregister_conn(conn)
            await broadcast(doc_id, {
                "type": "site_left",
                "actorId": conn.actor_id,
            })


def _compaction_worthwhile(doc: Document) -> bool:
    tombstones = sum(1 for n in doc.rga.nodes.values() if not n.visible)
    return tombstones >= 10


async def broadcast(doc_id: str, message: dict, exclude: Optional[str] = None):
    payload = json.dumps(message)
    for actor_id, conn in list(manager.connections.get(doc_id, {}).items()):
        if actor_id == exclude:
            continue
        try:
            await conn.ws.send_text(payload)
        except Exception as exc:
            logger.error("send to %s failed: %s", actor_id, exc)


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(
        "main:app",
        host=os.environ.get("HOST", "0.0.0.0"),
        port=int(os.environ.get("PORT", "8000")),
        reload=False,
    )
