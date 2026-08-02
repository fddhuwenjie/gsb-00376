"""Server-side review service (comments & suggested edits).

Persists the review envelope log and rebuilds a :class:`review.ReviewWorkspace`
from it, so — like the other services — a process restart recovers the identical
committed state (body text, comment/suggestion states, review hash) purely from
storage.  The confirmation watermark advances only over contiguous seqs.
"""

from __future__ import annotations

import asyncio
from typing import Any, Dict, List, Optional

import database as db
from envelope import Envelope
from review import ReviewWorkspace


class ReviewService:
    def __init__(self, db_path: str = db.DB_PATH) -> None:
        self._db_path = db_path
        self._cache: Dict[str, ReviewWorkspace] = {}
        self._locks: Dict[str, asyncio.Lock] = {}

    def _lock(self, review_id: str) -> asyncio.Lock:
        if review_id not in self._locks:
            self._locks[review_id] = asyncio.Lock()
        return self._locks[review_id]

    async def load(self, review_id: str) -> ReviewWorkspace:
        if review_id in self._cache:
            return self._cache[review_id]
        rw = ReviewWorkspace()
        for env_dict in await db.get_review_ops(review_id, self._db_path):
            rw.add(Envelope.from_dict(env_dict))
        self._cache[review_id] = rw
        return rw

    def evict(self, review_id: str) -> None:
        """Force the next load to rebuild from disk (simulates a restart)."""
        self._cache.pop(review_id, None)

    async def ingest(self, review_id: str, envelopes: List[Envelope]) -> Dict[str, Any]:
        async with self._lock(review_id):
            rw = await self.load(review_id)
            results = []
            actors = set()
            for env in envelopes:
                if rw.has_op(env.op_id):
                    results.append({"opId": env.op_id, "status": "duplicate"})
                    rw.add(env)
                    actors.add(env.actor_id)
                    continue
                stored = await db.store_review_op(
                    review_id, env.to_dict(), self._db_path
                )
                rw.add(env)
                actors.add(env.actor_id)
                results.append(
                    {"opId": env.op_id, "status": "applied" if stored else "duplicate"}
                )
            watermark = {}
            for actor in actors:
                watermark = await self._advance_watermark(review_id, actor)
            return {
                "results": results,
                "watermark": watermark,
                "reviewHash": rw.review_hash(),
            }

    async def _advance_watermark(self, review_id: str, actor_id: str) -> Dict[str, int]:
        ops = await db.get_review_ops(review_id, self._db_path)
        seqs = sorted(op["seq"] for op in ops if op["actorId"] == actor_id)
        current = (await db.get_review_watermarks(review_id, self._db_path)).get(
            actor_id, 0
        )
        expected = current + 1
        for s in seqs:
            if s < expected:
                continue
            if s == expected:
                expected += 1
            else:
                break
        new_wm = expected - 1
        if new_wm > current:
            await db.set_review_watermark(review_id, actor_id, new_wm, self._db_path)
        return await db.get_review_watermarks(review_id, self._db_path)

    async def sync_payload(
        self, review_id: str, client_vv: Optional[Dict[str, int]]
    ) -> Dict[str, Any]:
        async with self._lock(review_id):
            rw = await self.load(review_id)
            client_vv = client_vv or {}
            all_ops = await db.get_review_ops(review_id, self._db_path)
            missing = [
                op for op in all_ops if op["seq"] > client_vv.get(op["actorId"], 0)
            ]
            return {
                "operations": missing,
                "bodyText": rw.body_text(),
                "comments": rw.comments(),
                "suggestions": rw.suggestions(),
                "versionVector": rw.version_vector(),
                "reviewHash": rw.review_hash(),
                "watermark": await db.get_review_watermarks(review_id, self._db_path),
            }

    async def state(self, review_id: str) -> Dict[str, Any]:
        async with self._lock(review_id):
            rw = await self.load(review_id)
            return {
                "bodyText": rw.body_text(),
                "comments": rw.comments(),
                "suggestions": rw.suggestions(),
                "versionVector": rw.version_vector(),
                "reviewHash": rw.review_hash(),
            }

    async def compact(self, review_id: str) -> Dict[str, Any]:
        async with self._lock(review_id):
            rw = await self.load(review_id)
            watermark = await db.get_review_watermarks(review_id, self._db_path)
            removed = rw.compact(watermark)
            return {"removed": removed, "reviewHash": rw.review_hash()}


review_service = ReviewService()
