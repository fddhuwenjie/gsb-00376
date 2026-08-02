"""WebSocket connection manager.

Enforces **one active socket per actor** for a document.  Each connection is
tagged with a monotonically increasing *epoch*; when the same actor reconnects,
the old epoch is superseded.  Messages that arrive from — or are about to be
delivered to — a superseded socket are dropped, so a straggling old connection
can never overwrite a client that has already resynced to a fresh snapshot.
"""

from __future__ import annotations

import json
import logging
from collections import defaultdict
from typing import Dict, Optional

from fastapi import WebSocket

logger = logging.getLogger(__name__)


class ConnectionManager:
    def __init__(self) -> None:
        # doc_id -> actor_id -> websocket
        self._sockets: Dict[str, Dict[str, WebSocket]] = defaultdict(dict)
        # doc_id -> actor_id -> epoch (current active epoch for that actor)
        self._epochs: Dict[str, Dict[str, int]] = defaultdict(dict)
        # doc_id -> actor_id -> user name
        self._names: Dict[str, Dict[str, str]] = defaultdict(dict)

    def next_epoch(self, doc_id: str, actor_id: str) -> int:
        """Allocate a new epoch for an actor, superseding any previous socket."""
        current = self._epochs[doc_id].get(actor_id, 0)
        return current + 1

    def register(
        self, doc_id: str, actor_id: str, epoch: int, user_name: str, ws: WebSocket
    ) -> None:
        self._sockets[doc_id][actor_id] = ws
        self._epochs[doc_id][actor_id] = epoch
        self._names[doc_id][actor_id] = user_name
        logger.info("actor %s connected to %s (epoch %d)", actor_id, doc_id, epoch)

    def is_current(self, doc_id: str, actor_id: str, epoch: int) -> bool:
        return self._epochs[doc_id].get(actor_id) == epoch

    def unregister(self, doc_id: str, actor_id: str, epoch: int) -> None:
        """Remove a socket only if it is still the current epoch (a late close
        from a superseded socket must not evict the fresh one)."""
        if self._epochs[doc_id].get(actor_id) != epoch:
            return
        self._sockets[doc_id].pop(actor_id, None)
        self._names[doc_id].pop(actor_id, None)
        logger.info("actor %s disconnected from %s (epoch %d)", actor_id, doc_id, epoch)

    async def send(self, doc_id: str, actor_id: str, message: dict) -> None:
        ws = self._sockets[doc_id].get(actor_id)
        if not ws:
            return
        try:
            await ws.send_text(json.dumps(message))
        except Exception as e:  # pragma: no cover - network best effort
            logger.warning("send to %s failed: %s", actor_id, e)

    async def broadcast(
        self, doc_id: str, message: dict, exclude_actor_id: Optional[str] = None
    ) -> None:
        payload = json.dumps(message)
        for actor_id, ws in list(self._sockets[doc_id].items()):
            if actor_id == exclude_actor_id:
                continue
            try:
                await ws.send_text(payload)
            except Exception as e:  # pragma: no cover
                logger.warning("broadcast to %s failed: %s", actor_id, e)

    def connected_actors(self, doc_id: str) -> Dict[str, str]:
        return dict(self._names[doc_id])


manager = ConnectionManager()
