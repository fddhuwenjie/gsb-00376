"""Server-side workspace service for multi-document atomic transactions.

Owns the durable envelope log + cancellation set for each workspace and a
rebuilt in-memory :class:`workspace.Workspace`.  The service is deliberately
*stateless in memory beyond a cache*: every read path can be reconstructed
purely from the durable log + cancellations, which is exactly what makes
service-restart recovery converge to the identical committed document set.

Confirmation watermark: as in the single-document service, an actor's watermark
only advances across contiguous seqs, so an ack never claims durability for a
sub-operation the server has not actually stored.
"""

from __future__ import annotations

import asyncio
from typing import Any, Dict, List, Optional

import database as db
from envelope import Envelope
from workspace import Workspace


class WorkspaceService:
    def __init__(self, db_path: str = db.DB_PATH) -> None:
        self._db_path = db_path
        self._cache: Dict[str, Workspace] = {}
        self._locks: Dict[str, asyncio.Lock] = {}

    def _lock(self, workspace_id: str) -> asyncio.Lock:
        if workspace_id not in self._locks:
            self._locks[workspace_id] = asyncio.Lock()
        return self._locks[workspace_id]

    async def load(self, workspace_id: str) -> Workspace:
        """Rebuild the workspace from the durable log + cancellations.

        Rebuilding from storage (rather than trusting in-memory state) is what
        gives us restart recovery for free: the committed document set is a pure
        function of the stored op/cancellation sets."""
        if workspace_id in self._cache:
            return self._cache[workspace_id]
        ws = Workspace()
        for env_dict in await db.get_workspace_ops(workspace_id, self._db_path):
            ws.add(Envelope.from_dict(env_dict))
        for txid in await db.get_workspace_cancellations(workspace_id, self._db_path):
            ws.cancel(txid)
        self._cache[workspace_id] = ws
        return ws

    def evict(self, workspace_id: str) -> None:
        """Drop the in-memory cache, forcing the next load to rebuild from disk.
        Used by tests to simulate a service restart."""
        self._cache.pop(workspace_id, None)

    # ---------------------------------------------------------- ingestion

    async def ingest_transaction(
        self, workspace_id: str, envelopes: List[Envelope]
    ) -> Dict[str, Any]:
        """Persist + integrate all sub-operations of one command atomically.

        The members may share a transactionId (atomic multi-document command) or
        be a single solo op.  Each is stored (idempotently) and added to the
        workspace; the caller receives per-op ack status plus the resulting
        watermark and, if the transaction committed, its transaction hash."""
        async with self._lock(workspace_id):
            ws = await self.load(workspace_id)
            results = []
            actors_touched = set()
            for env in envelopes:
                if ws.has_op(env.op_id):
                    results.append({"opId": env.op_id, "status": "duplicate"})
                    ws.add(env)  # idempotent no-op
                    actors_touched.add(env.actor_id)
                    continue
                stored = await db.store_workspace_op(
                    workspace_id, env.to_dict(), self._db_path
                )
                ws.add(env)
                actors_touched.add(env.actor_id)
                results.append(
                    {"opId": env.op_id, "status": "applied" if stored else "duplicate"}
                )

            watermark = {}
            for actor in actors_touched:
                watermark = await self._advance_watermark(workspace_id, actor)

            txn_id = envelopes[0].transaction_id if envelopes else None
            return {
                "results": results,
                "watermark": watermark,
                "transactionId": txn_id,
                "committed": bool(txn_id and txn_id in ws.committed_transactions()),
                "transactionHash": ws.transaction_hash(txn_id) if txn_id else None,
            }

    async def cancel_transaction(
        self, workspace_id: str, transaction_id: str
    ) -> Dict[str, Any]:
        async with self._lock(workspace_id):
            ws = await self.load(workspace_id)
            await db.store_workspace_cancellation(
                workspace_id, transaction_id, self._db_path
            )
            ws.cancel(transaction_id)
            return {
                "transactionId": transaction_id,
                "cancelled": True,
                "documentSetHash": ws.document_set_hash(),
            }

    async def _advance_watermark(self, workspace_id: str, actor_id: str) -> Dict[str, int]:
        ops = await db.get_workspace_ops(workspace_id, self._db_path)
        seqs = sorted(op["seq"] for op in ops if op["actorId"] == actor_id)
        current = (await db.get_workspace_watermarks(workspace_id, self._db_path)).get(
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
            await db.set_workspace_watermark(
                workspace_id, actor_id, new_wm, self._db_path
            )
        return await db.get_workspace_watermarks(workspace_id, self._db_path)

    # --------------------------------------------------------- sync / reads

    async def sync_payload(
        self, workspace_id: str, client_vv: Optional[Dict[str, int]]
    ) -> Dict[str, Any]:
        """What to send a (re)joining client: every op it is missing plus the
        cancellation set.  The client integrates them into its own workspace and
        applies the identical commit fixpoint, so half-states never surface."""
        async with self._lock(workspace_id):
            ws = await self.load(workspace_id)
            client_vv = client_vv or {}
            all_ops = await db.get_workspace_ops(workspace_id, self._db_path)
            missing = [
                op for op in all_ops if op["seq"] > client_vv.get(op["actorId"], 0)
            ]
            return {
                "operations": missing,
                "cancellations": await db.get_workspace_cancellations(
                    workspace_id, self._db_path
                ),
                "documents": ws.document_texts(),
                "references": ws.references(),
                "versionVector": ws.version_vector(),
                "documentSetHash": ws.document_set_hash(),
                "transactionHashes": ws.all_transaction_hashes(),
                "watermark": await db.get_workspace_watermarks(
                    workspace_id, self._db_path
                ),
            }

    async def state(self, workspace_id: str) -> Dict[str, Any]:
        async with self._lock(workspace_id):
            ws = await self.load(workspace_id)
            return {
                "documents": ws.document_texts(),
                "references": ws.references(),
                "versionVector": ws.version_vector(),
                "documentSetHash": ws.document_set_hash(),
                "transactionHashes": ws.all_transaction_hashes(),
                "pendingTransactions": ws.pending_transactions(),
            }


workspace_service = WorkspaceService()
