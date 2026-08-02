"""
CRDT 协同编辑器服务端。

协议（WebSocket, JSON）：
- C→S hello   {type, actorId, userName, version}          版本向量用于增量/快照判断
- S→C welcome {type, docId, siteId, version, snapshot?, ops, cursors, connectedSites, horizon}
- C→S op      {type, documentId, actorId, seq, opId, deps, payload}   统一操作信封
- S→C op_ack  {type, opId, seq, status, watermark}  status ∈ ok|duplicate|out_of_order
- S→* op      广播已确认信封
- C→S sync    {type, version}        上报版本向量（压缩安全依据）
- C→S cursor  {type, userName, anchorId}   锚定元素 ID 的光标
- HTTP  GET  /api/docs/{id}          状态（文本/版本/哈希/地平线）
- HTTP  GET  /api/docs/{id}/snapshot 最新快照
- HTTP  POST /api/docs/{id}/compact  触发一次快照与 tombstone 压缩

确认语义：服务端对每个 actor 只确认连续序号（watermark）。
seq <= watermark → duplicate；seq > watermark+1 → out_of_order（不入库）；
seq == watermark+1 → 入库、推进水位、广播。
"""

import json
import logging
from typing import Optional

import aiosqlite
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware

from database import (
    init_db,
    get_or_create_doc,
    store_operation,
    get_all_operations,
    get_operations_above,
    get_watermark,
    set_watermark,
    get_all_watermarks,
    set_actor_vector,
    get_horizon,
    get_latest_snapshot,
    store_cursor,
    get_active_cursors,
    get_doc_timeline,
    _db_path,
)
from connection_manager import manager
from doc_state import get_state, route_op, compact_doc, is_stale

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
async def startup():
    await init_db()
    logger.info("Database initialized")


@app.get("/")
async def root():
    return {"status": "ok", "message": "CRDT Collaborative Editor Server"}


@app.get("/api/docs/{doc_id}")
async def get_document(doc_id: str):
    await get_or_create_doc(doc_id)
    state = await get_state(doc_id)
    return {
        "docId": doc_id,
        "text": state.engine.get_text(),
        "title": state.engine.get_title(),
        "refs": state.engine.get_refs(),
        "comments": state.engine.list_comments(),
        "suggestions": state.engine.list_suggestions(),
        "version": state.engine.get_version(),
        "hash": state.engine.get_state_hash(),
        "watermarks": await get_all_watermarks(doc_id),
        "horizon": await get_horizon(doc_id),
        "snapshot": await get_latest_snapshot(doc_id),
        "opCount": len(await get_all_operations(doc_id)),
    }


@app.get("/api/docs/{doc_id}/snapshot")
async def get_snapshot(doc_id: str):
    snapshot = await get_latest_snapshot(doc_id)
    if snapshot is None:
        state = await get_state(doc_id)
        snapshot = state.engine.export_snapshot()
    return snapshot


@app.get("/api/docs/{doc_id}/ops")
async def get_ops(doc_id: str):
    return {"docId": doc_id, "operations": await get_all_operations(doc_id)}


@app.get("/api/docs/{doc_id}/timeline")
async def get_timeline(doc_id: str):
    return {"docId": doc_id, "timeline": await get_doc_timeline(doc_id)}


@app.post("/api/docs/{doc_id}/compact")
async def compact(doc_id: str):
    await get_or_create_doc(doc_id)
    return await compact_doc(doc_id)


REQUIRED_ENV_FIELDS = ("documentId", "actorId", "seq", "opId", "deps", "payload")


def _validate_envelope(message: dict) -> Optional[str]:
    for f in REQUIRED_ENV_FIELDS:
        if f not in message:
            return f"missing field {f}"
    if message["opId"] != f"{message['actorId']}:{message['seq']}":
        return "opId must be `${actorId}:${seq}`"
    if not isinstance(message["seq"], int) or message["seq"] < 1:
        return "seq must be a positive integer"
    payload = message["payload"]
    ptype = payload.get("type")
    if ptype == "insert":
        # nodeId 通常为 opId；接受建议等场景使用共享确定性 nodeId（只要求非空）
        if not payload.get("nodeId") or "char" not in payload:
            return "invalid insert payload"
    elif ptype == "delete":
        if not payload.get("targetId"):
            return "invalid delete payload"
    elif ptype == "set_title":
        if "title" not in payload:
            return "invalid set_title payload"
    elif ptype == "set_ref":
        if not payload.get("refId"):
            return "invalid set_ref payload"
    elif ptype == "tx_cancel":
        if not payload.get("txId"):
            return "invalid tx_cancel payload"
    elif ptype == "add_comment":
        if not payload.get("commentId") or "text" not in payload:
            return "invalid add_comment payload"
    elif ptype == "resolve_comment":
        if not payload.get("commentId"):
            return "invalid resolve_comment payload"
    elif ptype == "propose_suggestion":
        if not payload.get("suggestionId") or "replacement" not in payload:
            return "invalid propose_suggestion payload"
    elif ptype in ("accept_suggestion", "reject_suggestion"):
        if not payload.get("suggestionId"):
            return f"invalid {ptype} payload"
    else:
        return "unknown payload type"
    tx = message.get("tx")
    if tx is not None:
        if not tx.get("id") or not isinstance(tx.get("count"), int) or tx["count"] < 1:
            return "invalid tx info"
    return None


@app.websocket("/ws/{doc_id}")
async def websocket_endpoint(websocket: WebSocket, doc_id: str):
    site_id: Optional[str] = None
    user_name: Optional[str] = None

    try:
        await websocket.accept()
        while True:
            data = await websocket.receive_text()
            try:
                message = json.loads(data)
            except json.JSONDecodeError:
                logger.error(f"Invalid JSON: {data}")
                continue

            msg_type = message.get("type")

            if msg_type == "hello":
                site_id = message.get("actorId") or message.get("siteId")
                user_name = message.get("userName", "Anonymous")
                client_version = message.get("version") or {}

                await get_or_create_doc(doc_id)
                await manager.connect(doc_id, site_id, user_name, websocket)
                await set_actor_vector(doc_id, site_id, client_version)

                state = await get_state(doc_id)
                horizon = await get_horizon(doc_id)
                cursors = await get_active_cursors(doc_id, exclude_site_id=site_id)

                welcome = {
                    "type": "welcome",
                    "docId": doc_id,
                    "siteId": site_id,
                    "version": state.engine.get_version(),
                    "horizon": horizon,
                    "cursors": cursors,
                    "connectedSites": manager.get_connected_sites(doc_id),
                }

                if is_stale(client_version, horizon):
                    # 过期向量：必须下发新快照（含其后增量），禁止重放已压缩操作
                    snapshot = await get_latest_snapshot(doc_id)
                    if snapshot is None:
                        snapshot = state.engine.export_snapshot()
                    welcome["snapshot"] = snapshot
                    welcome["ops"] = await get_operations_above(doc_id, snapshot["version"])
                else:
                    welcome["snapshot"] = None
                    welcome["ops"] = await get_operations_above(doc_id, client_version)

                await manager.send_to_site(doc_id, site_id, welcome)
                await manager.broadcast(doc_id, {
                    "type": "site_joined",
                    "siteId": site_id,
                    "userName": user_name,
                    "connectedSites": manager.get_connected_sites(doc_id),
                }, exclude_site_id=site_id)

            elif msg_type == "op":
                if not site_id:
                    continue

                error = _validate_envelope(message)
                if error:
                    await manager.send_to_site(doc_id, site_id, {
                        "type": "op_ack",
                        "opId": message.get("opId"),
                        "seq": message.get("seq"),
                        "status": "invalid",
                        "reason": error,
                    })
                    continue

                if message["actorId"] != site_id:
                    await manager.send_to_site(doc_id, site_id, {
                        "type": "op_ack",
                        "opId": message["opId"],
                        "seq": message["seq"],
                        "status": "invalid",
                        "reason": "actorId mismatch",
                    })
                    continue

                env = {k: message[k] for k in REQUIRED_ENV_FIELDS}
                if message.get("tx"):
                    env["tx"] = message["tx"]
                # 跨文档事务成员可经任一 socket 到达：按信封 documentId 路由
                target_doc = env["documentId"]
                await get_or_create_doc(target_doc)
                actor = env["actorId"]
                seq = env["seq"]
                watermark = await get_watermark(target_doc, actor)

                if seq <= watermark:
                    # 全局去重：重连重放 / 重复投递
                    await manager.send_to_site(doc_id, site_id, {
                        "type": "op_ack", "opId": env["opId"], "seq": seq,
                        "status": "duplicate", "watermark": watermark,
                    })
                    continue

                if seq != watermark + 1:
                    # 确认只能推进连续序号：缺序号不入库，要求客户端按序重发
                    await manager.send_to_site(doc_id, site_id, {
                        "type": "op_ack", "opId": env["opId"], "seq": seq,
                        "status": "out_of_order", "watermark": watermark,
                    })
                    continue

                try:
                    await store_operation(target_doc, env)
                except aiosqlite.IntegrityError:
                    await manager.send_to_site(doc_id, site_id, {
                        "type": "op_ack", "opId": env["opId"], "seq": seq,
                        "status": "duplicate", "watermark": watermark,
                    })
                    continue

                await set_watermark(target_doc, actor, seq)
                # 事务成员在解析前不进入引擎（服务端状态不暴露半完成事务）
                await route_op(target_doc, env)

                await manager.send_to_site(doc_id, site_id, {
                    "type": "op_ack", "opId": env["opId"], "seq": seq,
                    "status": "ok", "watermark": seq,
                })

                broadcast_msg = {"type": "op", **env}
                await manager.broadcast(target_doc, broadcast_msg, exclude_site_id=site_id)

            elif msg_type == "sync":
                if not site_id:
                    continue
                await set_actor_vector(doc_id, site_id, message.get("version") or {})

            elif msg_type == "cursor":
                if not site_id:
                    continue
                await store_cursor(
                    doc_id=doc_id,
                    site_id=site_id,
                    user_name=message.get("userName", "Anonymous"),
                    anchor_id=message.get("anchorId"),
                )
                await manager.broadcast(doc_id, {
                    "type": "cursor",
                    "siteId": site_id,
                    "userName": message.get("userName", "Anonymous"),
                    "anchorId": message.get("anchorId"),
                }, exclude_site_id=site_id)

            elif msg_type == "ping":
                await manager.send_to_site(doc_id, site_id, {"type": "pong", "timestamp": message.get("timestamp")})

            else:
                logger.warning(f"Unknown message type: {msg_type}")

    except WebSocketDisconnect:
        if site_id:
            manager.disconnect(doc_id, site_id, websocket)
            await manager.broadcast(doc_id, {
                "type": "site_left",
                "siteId": site_id,
                "connectedSites": manager.get_connected_sites(doc_id),
            })
    except Exception as e:
        logger.error(f"WebSocket error: {e}")
        if site_id:
            manager.disconnect(doc_id, site_id, websocket)
