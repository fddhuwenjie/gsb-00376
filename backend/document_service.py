"""Server-side document service.

Owns the authoritative in-memory RGA per document plus the durable log,
snapshots and confirmation watermarks.  This is where the correctness rules
that the CRDT engine cannot enforce on its own live:

* **Confirmation watermark.**  The server only advances an actor's watermark
  across *contiguous* sequence numbers.  A gap (a missing seq) halts the
  watermark until the hole is filled, so an ack never claims durability for an
  op the server has not actually received.
* **Snapshot on stale reconnect.**  When a client presents a version vector the
  log can no longer fully satisfy (because ops were compacted away), it is sent
  the latest snapshot instead of a partial op stream — compacted ops are never
  re-injected.
* **Compaction safety.**  Tombstones are only compacted once every known actor's
  confirmation watermark has crossed them, guaranteeing no replica still needs
  the tombstone to place a late insert.
"""

from __future__ import annotations

import asyncio
from typing import Any, Dict, List, Optional

import database as db
from envelope import Envelope
from rga import RGA

# How many confirmed ops to accumulate before writing a fresh snapshot.
SNAPSHOT_EVERY = 50


class DocumentService:
    def __init__(self, db_path: str = db.DB_PATH) -> None:
        self._db_path = db_path
        self._docs: Dict[str, RGA] = {}
        self._locks: Dict[str, asyncio.Lock] = {}
        # per-doc count of ops integrated since the last snapshot.
        self._since_snapshot: Dict[str, int] = {}

    def _lock(self, doc_id: str) -> asyncio.Lock:
        if doc_id not in self._locks:
            self._locks[doc_id] = asyncio.Lock()
        return self._locks[doc_id]

    # ------------------------------------------------------------- loading

    async def load(self, doc_id: str) -> RGA:
        """Load (or rebuild) the authoritative RGA for a document."""
        if doc_id in self._docs:
            return self._docs[doc_id]

        await db.get_or_create_doc(doc_id, self._db_path)
        snap = await db.get_latest_snapshot(doc_id, self._db_path)
        if snap:
            rga = RGA.from_snapshot(snap["state"])
        else:
            rga = RGA()

        # Replay any logged ops not already covered by the snapshot.
        base_vv = rga.version_vector
        for op in await db.get_operations(doc_id, self._db_path):
            if op["seq"] <= base_vv.get(op["actorId"], 0):
                continue
            rga.apply(Envelope.from_dict(op))

        self._docs[doc_id] = rga
        self._since_snapshot.setdefault(doc_id, 0)
        return rga

    # ----------------------------------------------------------- ingestion

    async def ingest(self, doc_id: str, env: Envelope) -> Dict[str, Any]:
        """Persist + integrate one envelope.

        Returns a result dict describing the outcome:
            {"status": "applied"|"duplicate", "opId", "watermark"}
        """
        async with self._lock(doc_id):
            rga = await self.load(doc_id)

            if rga.has_applied(env.op_id):
                return {
                    "status": "duplicate",
                    "opId": env.op_id,
                    "watermark": await db.get_watermarks(doc_id, self._db_path),
                }

            stored = await db.store_operation(doc_id, env.to_dict(), self._db_path)
            if not stored:
                # Present in the durable log but not yet integrated in memory
                # (e.g. after a restart): integrate and continue.
                rga.apply(env)
                return {
                    "status": "duplicate",
                    "opId": env.op_id,
                    "watermark": await db.get_watermarks(doc_id, self._db_path),
                }

            rga.apply(env)
            self._since_snapshot[doc_id] = self._since_snapshot.get(doc_id, 0) + 1

            watermark = await self._advance_watermark(doc_id, env.actor_id)

            if self._since_snapshot[doc_id] >= SNAPSHOT_EVERY:
                await self._write_snapshot(doc_id, rga)

            return {"status": "applied", "opId": env.op_id, "watermark": watermark}

    async def _advance_watermark(self, doc_id: str, actor_id: str) -> Dict[str, int]:
        """Advance an actor's confirmation watermark across contiguous seqs."""
        ops = await db.get_operations(doc_id, self._db_path)
        seqs = sorted(op["seq"] for op in ops if op["actorId"] == actor_id)
        current = (await db.get_watermarks(doc_id, self._db_path)).get(actor_id, 0)
        expected = current + 1
        for s in seqs:
            if s < expected:
                continue
            if s == expected:
                expected += 1
            else:
                break  # gap: stop advancing
        new_wm = expected - 1
        if new_wm > current:
            await db.set_watermark(doc_id, actor_id, new_wm, self._db_path)
        return await db.get_watermarks(doc_id, self._db_path)

    # ------------------------------------------------------------ snapshots

    async def _write_snapshot(self, doc_id: str, rga: RGA) -> Dict[str, Any]:
        latest = await db.get_latest_snapshot(doc_id, self._db_path)
        version = (latest["version"] + 1) if latest else 1
        snap = rga.snapshot()
        await db.store_snapshot(
            doc_id, version, snap, snap["versionVector"], snap["hash"], self._db_path
        )
        self._since_snapshot[doc_id] = 0
        return snap

    async def force_snapshot(self, doc_id: str) -> Dict[str, Any]:
        async with self._lock(doc_id):
            rga = await self.load(doc_id)
            return await self._write_snapshot(doc_id, rga)

    async def compact(self, doc_id: str) -> Dict[str, Any]:
        """Compact tombstones that the confirmation watermark has cleared, then
        snapshot and prune the covered log.

        Safety: compaction only removes a tombstone element created by actor A at
        seq s when ``watermark[A] >= s`` for *every* known actor's watermark —
        i.e. the delete is durable and observed everywhere.
        """
        async with self._lock(doc_id):
            rga = await self.load(doc_id)
            watermark = await db.get_watermarks(doc_id, self._db_path)
            removed = rga.compact(watermark)
            snap = await self._write_snapshot(doc_id, rga)
            pruned = await db.prune_operations_covered_by_snapshot(
                doc_id, snap["versionVector"], self._db_path
            )
            return {
                "removedTombstones": removed,
                "prunedOps": pruned,
                "versionVector": snap["versionVector"],
                "hash": snap["hash"],
            }

    # --------------------------------------------------------- sync / rejoin

    async def sync_payload(
        self, doc_id: str, client_vv: Optional[Dict[str, int]]
    ) -> Dict[str, Any]:
        """Compute what to send a (re)joining client.

        If the client's version vector is *stale* — it is missing ops that have
        already been compacted out of the log — we send the full snapshot so the
        client resets cleanly.  Otherwise we send the incremental op stream.
        Compacted ops are never re-injected as individual ops.
        """
        async with self._lock(doc_id):
            rga = await self.load(doc_id)
            client_vv = client_vv or {}
            snap_meta = await db.get_latest_snapshot(doc_id, self._db_path)
            snapshot_vv = snap_meta["vv"] if snap_meta else {}

            # Stale if the snapshot covers an actor beyond what's recoverable from
            # the remaining log for the client, i.e. the client is behind the
            # snapshot's version vector for some actor.
            stale = self._is_stale(client_vv, snapshot_vv)

            if stale and snap_meta:
                # Send snapshot + any ops layered on top of it.
                extra = await db.get_operations_after_vv(
                    doc_id, snapshot_vv, self._db_path
                )
                return {
                    "mode": "snapshot",
                    "snapshot": snap_meta["state"],
                    "operations": extra,
                    "text": rga.text(),
                    "versionVector": rga.version_vector,
                    "hash": rga.state_hash(),
                    "watermark": await db.get_watermarks(doc_id, self._db_path),
                }

            ops = await db.get_operations_after_vv(doc_id, client_vv, self._db_path)
            return {
                "mode": "incremental",
                "operations": ops,
                "text": rga.text(),
                "versionVector": rga.version_vector,
                "hash": rga.state_hash(),
                "watermark": await db.get_watermarks(doc_id, self._db_path),
            }

    @staticmethod
    def _is_stale(client_vv: Dict[str, int], snapshot_vv: Dict[str, int]) -> bool:
        """A client is stale when the snapshot already subsumes ops the client
        never saw AND the log can no longer replay them (they were pruned).

        We approximate by: for any actor, the client is behind the snapshot's
        watermark for that actor.  Since compaction prunes ops <= snapshot_vv,
        any op the client is missing below snapshot_vv is unrecoverable.
        """
        for actor, snap_seq in snapshot_vv.items():
            if client_vv.get(actor, 0) < snap_seq:
                return True
        return False

    # -------------------------------------------------------------- helpers

    async def state(self, doc_id: str) -> Dict[str, Any]:
        async with self._lock(doc_id):
            rga = await self.load(doc_id)
            return {
                "text": rga.text(),
                "versionVector": rga.version_vector,
                "hash": rga.state_hash(),
                "pending": rga.pending_count(),
            }

    def evict(self, doc_id: str) -> None:
        self._docs.pop(doc_id, None)
        self._since_snapshot.pop(doc_id, None)


service = DocumentService()
