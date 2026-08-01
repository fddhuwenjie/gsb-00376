import json
import logging
from typing import Optional
from fastapi import FastAPI, WebSocket, WebSocketDisconnect, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel

from database import (
    init_db,
    get_or_create_doc,
    store_operation,
    get_operations_since,
    get_operations_until,
    store_cursor,
    get_active_cursors,
    get_doc_timeline
)
from connection_manager import manager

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


class HelloMessage(BaseModel):
    type: str = "hello"
    siteId: str
    userName: str
    docId: str
    lastSyncTime: Optional[str] = None


class OperationMessage(BaseModel):
    type: str = "op"
    siteId: str
    docId: str
    clock: int
    opType: str
    nodeId: str
    char: Optional[str] = None
    visible: bool = True
    leftId: Optional[str] = None
    rightId: Optional[str] = None
    position: Optional[int] = None


class CursorMessage(BaseModel):
    type: str = "cursor"
    siteId: str
    docId: str
    userName: str
    cursorPosition: int
    selectionStart: Optional[int] = None
    selectionEnd: Optional[int] = None


class BatchOperationMessage(BaseModel):
    type: str = "batch_ops"
    siteId: str
    docId: str
    operations: list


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
    ops = await get_operations_since(doc_id)
    cursors = await get_active_cursors(doc_id)
    timeline = await get_doc_timeline(doc_id)
    return {
        "docId": doc_id,
        "operations": ops,
        "cursors": cursors,
        "timeline": timeline
    }


@app.get("/api/docs/{doc_id}/history")
async def get_document_history(doc_id: str, until: str):
    ops = await get_operations_until(doc_id, until)
    return {
        "docId": doc_id,
        "until": until,
        "operations": ops
    }


@app.get("/api/docs/{doc_id}/timeline")
async def get_timeline(doc_id: str):
    timeline = await get_doc_timeline(doc_id)
    return {
        "docId": doc_id,
        "timeline": timeline
    }


@app.websocket("/ws/{doc_id}")
async def websocket_endpoint(websocket: WebSocket, doc_id: str):
    site_id = None
    user_name = None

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
                site_id = message.get("siteId")
                user_name = message.get("userName", "Anonymous")
                last_sync_time = message.get("lastSyncTime")

                await get_or_create_doc(doc_id)
                await manager.connect(doc_id, site_id, user_name, websocket)

                ops = await get_operations_since(doc_id, last_sync_time)
                cursors = await get_active_cursors(doc_id, exclude_site_id=site_id)

                welcome_msg = {
                    "type": "welcome",
                    "docId": doc_id,
                    "siteId": site_id,
                    "operations": ops,
                    "cursors": cursors,
                    "connectedSites": manager.get_connected_sites(doc_id)
                }
                await manager.send_to_site(doc_id, site_id, welcome_msg)

                await manager.broadcast(doc_id, {
                    "type": "site_joined",
                    "siteId": site_id,
                    "userName": user_name,
                    "connectedSites": manager.get_connected_sites(doc_id)
                }, exclude_site_id=site_id)

            elif msg_type == "op":
                if not site_id:
                    continue

                try:
                    await store_operation(
                        doc_id=doc_id,
                        site_id=message["siteId"],
                        clock=message["clock"],
                        op_type=message["opType"],
                        node_id=message["nodeId"],
                        char=message.get("char"),
                        visible=message.get("visible", True),
                        left_id=message.get("leftId"),
                        right_id=message.get("rightId"),
                        position=message.get("position")
                    )

                    await manager.broadcast(doc_id, message, exclude_site_id=message["siteId"])

                except Exception as e:
                    logger.error(f"Error storing operation: {e}")
                    if "UNIQUE constraint failed" in str(e):
                        await manager.send_to_site(doc_id, message["siteId"], {
                            "type": "op_ack",
                            "clock": message["clock"],
                            "status": "duplicate",
                            "nodeId": message["nodeId"]
                        })
                    else:
                        raise

            elif msg_type == "batch_ops":
                if not site_id:
                    continue

                operations = message.get("operations", [])
                results = []

                for op in operations:
                    try:
                        await store_operation(
                            doc_id=doc_id,
                            site_id=op["siteId"],
                            clock=op["clock"],
                            op_type=op["opType"],
                            node_id=op["nodeId"],
                            char=op.get("char"),
                            visible=op.get("visible", True),
                            left_id=op.get("leftId"),
                            right_id=op.get("rightId"),
                            position=op.get("position")
                        )
                        results.append({"clock": op["clock"], "status": "ok", "nodeId": op["nodeId"]})

                        await manager.broadcast(doc_id, op, exclude_site_id=op["siteId"])

                    except Exception as e:
                        if "UNIQUE constraint failed" in str(e):
                            results.append({"clock": op["clock"], "status": "duplicate", "nodeId": op["nodeId"]})
                        else:
                            logger.error(f"Error in batch operation: {e}")
                            results.append({"clock": op["clock"], "status": "error", "nodeId": op["nodeId"]})

                await manager.send_to_site(doc_id, message["siteId"], {
                    "type": "batch_ack",
                    "results": results
                })

            elif msg_type == "cursor":
                if not site_id:
                    continue

                await store_cursor(
                    doc_id=doc_id,
                    site_id=message["siteId"],
                    user_name=message.get("userName", "Anonymous"),
                    cursor_position=message["cursorPosition"],
                    selection_start=message.get("selectionStart"),
                    selection_end=message.get("selectionEnd")
                )

                await manager.broadcast(doc_id, message, exclude_site_id=message["siteId"])

            elif msg_type == "ping":
                await manager.send_to_site(doc_id, site_id, {"type": "pong", "timestamp": message.get("timestamp")})

            else:
                logger.warning(f"Unknown message type: {msg_type}")

    except WebSocketDisconnect:
        if site_id:
            manager.disconnect(doc_id, site_id)
            await manager.broadcast(doc_id, {
                "type": "site_left",
                "siteId": site_id,
                "connectedSites": manager.get_connected_sites(doc_id)
            })
    except Exception as e:
        logger.error(f"WebSocket error: {e}")
        if site_id:
            manager.disconnect(doc_id, site_id)
