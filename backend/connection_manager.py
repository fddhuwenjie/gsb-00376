import json
import logging
from typing import Dict, Set
from fastapi import WebSocket
from collections import defaultdict

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class ConnectionManager:
    def __init__(self):
        self.doc_connections: Dict[str, Dict[str, WebSocket]] = defaultdict(dict)
        self.site_info: Dict[str, Dict[str, str]] = defaultdict(dict)

    async def connect(self, doc_id: str, site_id: str, user_name: str, websocket: WebSocket):
        # 同一 actor 只允许一个活动 socket：旧连接被新连接顶替时主动关闭
        old = self.doc_connections[doc_id].get(site_id)
        if old is not None and old is not websocket:
            try:
                await old.close(code=4000)
            except Exception:
                pass
        self.doc_connections[doc_id][site_id] = websocket
        self.site_info[doc_id][site_id] = user_name
        logger.info(f"Site {site_id} ({user_name}) connected to document {doc_id}")

    def disconnect(self, doc_id: str, site_id: str, websocket: WebSocket = None):
        # 仅当断开的仍是当前活动 socket 时才移除，避免旧连接迟到事件顶掉新连接
        if websocket is not None and self.doc_connections[doc_id].get(site_id) is not websocket:
            return
        if site_id in self.doc_connections[doc_id]:
            del self.doc_connections[doc_id][site_id]
        if site_id in self.site_info[doc_id]:
            del self.site_info[doc_id][site_id]
        logger.info(f"Site {site_id} disconnected from document {doc_id}")

    async def broadcast(self, doc_id: str, message: dict, exclude_site_id: str = None):
        message_json = json.dumps(message)
        for site_id, websocket in self.doc_connections[doc_id].items():
            if site_id != exclude_site_id:
                try:
                    await websocket.send_text(message_json)
                except Exception as e:
                    logger.error(f"Error sending to site {site_id}: {e}")

    async def send_to_site(self, doc_id: str, site_id: str, message: dict):
        if site_id in self.doc_connections[doc_id]:
            try:
                await self.doc_connections[doc_id][site_id].send_text(json.dumps(message))
            except Exception as e:
                logger.error(f"Error sending to site {site_id}: {e}")

    def get_connected_sites(self, doc_id: str) -> Dict[str, str]:
        return dict(self.site_info[doc_id])

    def is_connected(self, doc_id: str, site_id: str) -> bool:
        return site_id in self.doc_connections[doc_id]


manager = ConnectionManager()
