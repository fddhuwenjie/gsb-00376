"""FastAPI application: REST + WebSocket entry points for the CRDT editor.

WebSocket protocol (all messages are JSON objects with a ``type`` field):

Client -> Server
    hello   {actorId, userName, versionVector}   join / rejoin
    op      {envelope}                            submit one operation envelope
    batch   {operations: [envelope, ...]}         submit many (offline flush)
    cursor  {anchor}                              move caret (anchored to opId)
    compact {}                                    request tombstone compaction
    ping    {t}

Server -> Client
    sync    {mode, snapshot?, operations, versionVector, hash, watermark, epoch}
    op      {envelope}                            relay a peer op
    ack     {opId, status, watermark}             confirm an op (status applied|duplicate)
    cursor  {actorId, userName, anchor}
    presence{actors}                              connected actor map
    compacted {removedTombstones, prunedOps, versionVector, hash}
    pong    {t}
"""

from __future__ import annotations

import json
import logging

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware

import database as db
from connection_manager import manager
from document_service import service
from envelope import Envelope
from workspace_service import workspace_service
from review_service import review_service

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


@app.on_event("startup")
async def _startup() -> None:
    await db.init_db()
    logger.info("database initialised")


@app.get("/")
async def root():
    return {"status": "ok", "message": "CRDT Collaborative Editor Server"}


@app.get("/api/docs/{doc_id}")
async def get_document(doc_id: str):
    st = await service.state(doc_id)
    return {"docId": doc_id, **st}


@app.get("/api/docs/{doc_id}/snapshot")
async def get_snapshot(doc_id: str):
    await service.load(doc_id)
    snap = await db.get_latest_snapshot(doc_id)
    return {"docId": doc_id, "snapshot": snap}


@app.post("/api/docs/{doc_id}/compact")
async def compact_document(doc_id: str):
    result = await service.compact(doc_id)
    await manager.broadcast(doc_id, {"type": "compacted", **result})
    return {"docId": doc_id, **result}


async def _send_sync(doc_id: str, actor_id: str, epoch: int, client_vv) -> None:
    payload = await service.sync_payload(doc_id, client_vv)
    payload["type"] = "sync"
    payload["epoch"] = epoch
    await manager.send(doc_id, actor_id, payload)


@app.websocket("/ws/{doc_id}")
async def websocket_endpoint(websocket: WebSocket, doc_id: str):
    await websocket.accept()
    actor_id: str | None = None
    epoch = 0

    try:
        while True:
            raw = await websocket.receive_text()
            try:
                msg = json.loads(raw)
            except json.JSONDecodeError:
                logger.warning("invalid JSON: %s", raw[:200])
                continue

            mtype = msg.get("type")

            if mtype == "hello":
                actor_id = msg.get("actorId")
                user_name = msg.get("userName", "Anonymous")
                if not actor_id:
                    continue
                epoch = manager.next_epoch(doc_id, actor_id)
                manager.register(doc_id, actor_id, epoch, user_name, websocket)

                await _send_sync(doc_id, actor_id, epoch, msg.get("versionVector"))

                await manager.broadcast(
                    doc_id,
                    {"type": "presence", "actors": manager.connected_actors(doc_id)},
                )
                continue

            # Everything below requires an active, current registration.
            if not actor_id or not manager.is_current(doc_id, actor_id, epoch):
                continue

            if mtype == "op":
                await _handle_ops(doc_id, actor_id, [msg.get("envelope") or msg])

            elif mtype == "batch":
                await _handle_ops(doc_id, actor_id, msg.get("operations", []))

            elif mtype == "cursor":
                anchor = msg.get("anchor")
                user_name = manager.connected_actors(doc_id).get(actor_id, "Anonymous")
                await db.store_cursor(doc_id, actor_id, user_name, anchor)
                await manager.broadcast(
                    doc_id,
                    {
                        "type": "cursor",
                        "actorId": actor_id,
                        "userName": user_name,
                        "anchor": anchor,
                    },
                    exclude_actor_id=actor_id,
                )

            elif mtype == "compact":
                result = await service.compact(doc_id)
                await manager.broadcast(doc_id, {"type": "compacted", **result})

            elif mtype == "ping":
                await manager.send(doc_id, actor_id, {"type": "pong", "t": msg.get("t")})

            else:
                logger.warning("unknown message type: %s", mtype)

    except WebSocketDisconnect:
        pass
    except Exception as e:  # pragma: no cover
        logger.error("websocket error: %s", e)
    finally:
        if actor_id:
            manager.unregister(doc_id, actor_id, epoch)
            await manager.broadcast(
                doc_id,
                {"type": "presence", "actors": manager.connected_actors(doc_id)},
            )


async def _handle_ops(doc_id: str, actor_id: str, raw_ops: list) -> None:
    """Ingest a list of envelope dicts from ``actor_id`` and relay/ack them."""
    for raw in raw_ops:
        try:
            env = Envelope.from_dict(raw)
        except (ValueError, KeyError) as e:
            logger.warning("rejecting malformed envelope: %s", e)
            continue

        result = await service.ingest(doc_id, env)

        await manager.send(
            doc_id,
            actor_id,
            {
                "type": "ack",
                "opId": env.op_id,
                "status": result["status"],
                "watermark": result["watermark"],
            },
        )

        if result["status"] == "applied":
            await manager.broadcast(
                doc_id,
                {"type": "op", "envelope": env.to_dict()},
                exclude_actor_id=actor_id,
            )


# ============================================================================
# Multi-document atomic transactions (workspace)
# ============================================================================


@app.get("/api/workspaces/{workspace_id}")
async def get_workspace(workspace_id: str):
    st = await workspace_service.state(workspace_id)
    return {"workspaceId": workspace_id, **st}


@app.websocket("/ws/workspace/{workspace_id}")
async def workspace_websocket(websocket: WebSocket, workspace_id: str):
    """WebSocket for multi-document atomic transactions.

    Client -> Server: hello{actorId,userName,versionVector}, txn{operations},
                       txn_cancel{transactionId}, ping{t}
    Server -> Client: sync{...}, txn{operations}, txn_cancelled{transactionId},
                      ack{results,watermark,...}, presence{actors}, pong
    """
    await websocket.accept()
    actor_id: str | None = None
    epoch = 0

    try:
        while True:
            raw = await websocket.receive_text()
            try:
                msg = json.loads(raw)
            except json.JSONDecodeError:
                logger.warning("invalid JSON: %s", raw[:200])
                continue

            mtype = msg.get("type")

            if mtype == "hello":
                actor_id = msg.get("actorId")
                user_name = msg.get("userName", "Anonymous")
                if not actor_id:
                    continue
                epoch = manager.next_epoch(workspace_id, actor_id)
                manager.register(workspace_id, actor_id, epoch, user_name, websocket)

                payload = await workspace_service.sync_payload(
                    workspace_id, msg.get("versionVector")
                )
                payload["type"] = "sync"
                payload["epoch"] = epoch
                await manager.send(workspace_id, actor_id, payload)

                await manager.broadcast(
                    workspace_id,
                    {"type": "presence", "actors": manager.connected_actors(workspace_id)},
                )
                continue

            if not actor_id or not manager.is_current(workspace_id, actor_id, epoch):
                continue

            if mtype == "txn":
                await _handle_transaction(workspace_id, actor_id, msg.get("operations", []))

            elif mtype == "txn_cancel":
                txid = msg.get("transactionId")
                if not txid:
                    continue
                result = await workspace_service.cancel_transaction(workspace_id, txid)
                await manager.broadcast(
                    workspace_id, {"type": "txn_cancelled", **result}
                )

            elif mtype == "ping":
                await manager.send(
                    workspace_id, actor_id, {"type": "pong", "t": msg.get("t")}
                )
            else:
                logger.warning("unknown workspace message type: %s", mtype)

    except WebSocketDisconnect:
        pass
    except Exception as e:  # pragma: no cover
        logger.error("workspace websocket error: %s", e)
    finally:
        if actor_id:
            manager.unregister(workspace_id, actor_id, epoch)
            await manager.broadcast(
                workspace_id,
                {"type": "presence", "actors": manager.connected_actors(workspace_id)},
            )


async def _handle_transaction(workspace_id: str, actor_id: str, raw_ops: list) -> None:
    """Ingest one atomic command (a set of member envelopes) and relay it."""
    envs = []
    for raw in raw_ops:
        try:
            envs.append(Envelope.from_dict(raw))
        except (ValueError, KeyError) as e:
            logger.warning("rejecting malformed workspace envelope: %s", e)
    if not envs:
        return

    result = await workspace_service.ingest_transaction(workspace_id, envs)

    await manager.send(
        workspace_id,
        actor_id,
        {
            "type": "ack",
            "results": result["results"],
            "watermark": result["watermark"],
            "transactionId": result["transactionId"],
            "committed": result["committed"],
            "transactionHash": result["transactionHash"],
        },
    )

    # Relay the whole set to peers so they run the identical commit fixpoint.
    applied = [
        env.to_dict()
        for env, r in zip(envs, result["results"])
        if r["status"] == "applied"
    ]
    if applied:
        await manager.broadcast(
            workspace_id,
            {"type": "txn", "operations": applied},
            exclude_actor_id=actor_id,
        )


# ============================================================================
# Review layer: comments & suggested edits
# ============================================================================


@app.get("/api/reviews/{review_id}")
async def get_review(review_id: str):
    st = await review_service.state(review_id)
    return {"reviewId": review_id, **st}


@app.post("/api/reviews/{review_id}/compact")
async def compact_review(review_id: str):
    result = await review_service.compact(review_id)
    await manager.broadcast(review_id, {"type": "compacted", **result})
    return {"reviewId": review_id, **result}


@app.websocket("/ws/review/{review_id}")
async def review_websocket(websocket: WebSocket, review_id: str):
    """WebSocket for comments & suggested edits.

    Client -> Server: hello{actorId,userName,versionVector}, review{operations},
                       ping{t}
    Server -> Client: sync{...}, review{operations}, ack{results,watermark,
                      reviewHash}, presence{actors}, compacted{...}, pong
    """
    await websocket.accept()
    actor_id: str | None = None
    epoch = 0

    try:
        while True:
            raw = await websocket.receive_text()
            try:
                msg = json.loads(raw)
            except json.JSONDecodeError:
                logger.warning("invalid JSON: %s", raw[:200])
                continue

            mtype = msg.get("type")

            if mtype == "hello":
                actor_id = msg.get("actorId")
                user_name = msg.get("userName", "Anonymous")
                if not actor_id:
                    continue
                epoch = manager.next_epoch(review_id, actor_id)
                manager.register(review_id, actor_id, epoch, user_name, websocket)

                payload = await review_service.sync_payload(
                    review_id, msg.get("versionVector")
                )
                payload["type"] = "sync"
                payload["epoch"] = epoch
                await manager.send(review_id, actor_id, payload)

                await manager.broadcast(
                    review_id,
                    {"type": "presence", "actors": manager.connected_actors(review_id)},
                )
                continue

            if not actor_id or not manager.is_current(review_id, actor_id, epoch):
                continue

            if mtype == "review":
                await _handle_review(review_id, actor_id, msg.get("operations", []))

            elif mtype == "compact":
                result = await review_service.compact(review_id)
                await manager.broadcast(review_id, {"type": "compacted", **result})

            elif mtype == "ping":
                await manager.send(
                    review_id, actor_id, {"type": "pong", "t": msg.get("t")}
                )
            else:
                logger.warning("unknown review message type: %s", mtype)

    except WebSocketDisconnect:
        pass
    except Exception as e:  # pragma: no cover
        logger.error("review websocket error: %s", e)
    finally:
        if actor_id:
            manager.unregister(review_id, actor_id, epoch)
            await manager.broadcast(
                review_id,
                {"type": "presence", "actors": manager.connected_actors(review_id)},
            )


async def _handle_review(review_id: str, actor_id: str, raw_ops: list) -> None:
    envs = []
    for raw in raw_ops:
        try:
            envs.append(Envelope.from_dict(raw))
        except (ValueError, KeyError) as e:
            logger.warning("rejecting malformed review envelope: %s", e)
    if not envs:
        return

    result = await review_service.ingest(review_id, envs)

    await manager.send(
        review_id,
        actor_id,
        {
            "type": "ack",
            "results": result["results"],
            "watermark": result["watermark"],
            "reviewHash": result["reviewHash"],
        },
    )

    applied = [
        env.to_dict()
        for env, r in zip(envs, result["results"])
        if r["status"] == "applied"
    ]
    if applied:
        await manager.broadcast(
            review_id,
            {"type": "review", "operations": applied},
            exclude_actor_id=actor_id,
        )
