"""SQLite persistence for the CRDT editor.

Everything is stored in terms of the operation envelope.  Three tables carry
the collaborative state:

* ``operations``  — the append-only log of envelopes.  ``UNIQUE(doc_id, op_id)``
  gives us global de-duplication for free, and ``UNIQUE(doc_id, actor_id, seq)``
  enforces per-actor monotonic sequence numbers.
* ``snapshots``   — periodic materialised RGA state (elements + version vector +
  verifiable hash).  A snapshot lets a stale client rejoin without replaying the
  whole log, and is the anchor for tombstone compaction.
* ``watermarks``  — per-actor confirmation watermark: the highest *contiguous*
  seq the server has durably accepted from that actor.  Compaction is only ever
  allowed to cross a tombstone once every known actor's watermark covers it.

``cursors`` anchors a caret to an element ``opId`` (not an integer offset) so it
survives concurrent edits and deletions.
"""

from __future__ import annotations

import json
from typing import Any, Dict, List, Optional

import aiosqlite

DB_PATH = "crdt_editor.db"


async def init_db(db_path: str = DB_PATH) -> None:
    async with aiosqlite.connect(db_path) as db:
        await db.execute(
            """
            CREATE TABLE IF NOT EXISTS documents (
                id TEXT PRIMARY KEY,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
            """
        )
        await db.execute(
            """
            CREATE TABLE IF NOT EXISTS operations (
                doc_id   TEXT NOT NULL,
                actor_id TEXT NOT NULL,
                seq      INTEGER NOT NULL,
                op_id    TEXT NOT NULL,
                deps     TEXT NOT NULL,
                payload  TEXT NOT NULL,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                PRIMARY KEY (doc_id, op_id),
                UNIQUE (doc_id, actor_id, seq)
            )
            """
        )
        await db.execute(
            """
            CREATE TABLE IF NOT EXISTS snapshots (
                doc_id   TEXT NOT NULL,
                version  INTEGER NOT NULL,
                state    TEXT NOT NULL,
                vv       TEXT NOT NULL,
                hash     TEXT NOT NULL,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                PRIMARY KEY (doc_id, version)
            )
            """
        )
        await db.execute(
            """
            CREATE TABLE IF NOT EXISTS watermarks (
                doc_id   TEXT NOT NULL,
                actor_id TEXT NOT NULL,
                confirmed_seq INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY (doc_id, actor_id)
            )
            """
        )
        await db.execute(
            """
            CREATE TABLE IF NOT EXISTS cursors (
                doc_id   TEXT NOT NULL,
                actor_id TEXT NOT NULL,
                user_name TEXT,
                anchor   TEXT,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                PRIMARY KEY (doc_id, actor_id)
            )
            """
        )
        await db.execute(
            "CREATE INDEX IF NOT EXISTS idx_ops_doc ON operations(doc_id, actor_id, seq)"
        )
        # -- multi-document atomic transactions ---------------------------
        # The full envelope log for a *workspace* (a set of documents edited
        # together).  ``op_id`` is globally unique so duplicates/replays are
        # idempotent; ``transaction_id`` groups atomic multi-document commands.
        await db.execute(
            """
            CREATE TABLE IF NOT EXISTS workspace_ops (
                workspace_id   TEXT NOT NULL,
                op_id          TEXT NOT NULL,
                actor_id       TEXT NOT NULL,
                seq            INTEGER NOT NULL,
                transaction_id TEXT,
                envelope       TEXT NOT NULL,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                PRIMARY KEY (workspace_id, op_id),
                UNIQUE (workspace_id, actor_id, seq)
            )
            """
        )
        await db.execute(
            """
            CREATE TABLE IF NOT EXISTS workspace_cancellations (
                workspace_id   TEXT NOT NULL,
                transaction_id TEXT NOT NULL,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                PRIMARY KEY (workspace_id, transaction_id)
            )
            """
        )
        await db.execute(
            """
            CREATE TABLE IF NOT EXISTS workspace_watermarks (
                workspace_id  TEXT NOT NULL,
                actor_id      TEXT NOT NULL,
                confirmed_seq INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY (workspace_id, actor_id)
            )
            """
        )
        await db.execute(
            "CREATE INDEX IF NOT EXISTS idx_ws_ops ON workspace_ops(workspace_id, actor_id, seq)"
        )
        # -- review layer (comments & suggested edits) --------------------
        await db.execute(
            """
            CREATE TABLE IF NOT EXISTS review_ops (
                review_id TEXT NOT NULL,
                op_id     TEXT NOT NULL,
                actor_id  TEXT NOT NULL,
                seq       INTEGER NOT NULL,
                envelope  TEXT NOT NULL,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                PRIMARY KEY (review_id, op_id),
                UNIQUE (review_id, actor_id, seq)
            )
            """
        )
        await db.execute(
            """
            CREATE TABLE IF NOT EXISTS review_watermarks (
                review_id     TEXT NOT NULL,
                actor_id      TEXT NOT NULL,
                confirmed_seq INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY (review_id, actor_id)
            )
            """
        )
        await db.execute(
            "CREATE INDEX IF NOT EXISTS idx_review_ops ON review_ops(review_id, actor_id, seq)"
        )
        await db.commit()


async def get_or_create_doc(doc_id: str, db_path: str = DB_PATH) -> str:
    async with aiosqlite.connect(db_path) as db:
        async with db.execute("SELECT id FROM documents WHERE id = ?", (doc_id,)) as cur:
            if await cur.fetchone():
                return doc_id
        await db.execute("INSERT INTO documents (id) VALUES (?)", (doc_id,))
        await db.commit()
        return doc_id


# ---------------------------------------------------------------- operations


async def store_operation(
    doc_id: str, env_dict: Dict[str, Any], db_path: str = DB_PATH
) -> bool:
    """Persist an envelope.  Returns True if stored, False if it was a duplicate
    (same op_id already present)."""
    async with aiosqlite.connect(db_path) as db:
        try:
            await db.execute(
                """INSERT INTO operations (doc_id, actor_id, seq, op_id, deps, payload)
                   VALUES (?, ?, ?, ?, ?, ?)""",
                (
                    doc_id,
                    env_dict["actorId"],
                    int(env_dict["seq"]),
                    env_dict["opId"],
                    json.dumps(env_dict.get("deps", [])),
                    json.dumps(env_dict.get("payload", {})),
                ),
            )
            await db.execute(
                "UPDATE documents SET updated_at = CURRENT_TIMESTAMP WHERE id = ?",
                (doc_id,),
            )
            await db.commit()
            return True
        except aiosqlite.IntegrityError:
            return False  # duplicate op_id or (actor, seq)


async def get_operations(doc_id: str, db_path: str = DB_PATH) -> List[Dict[str, Any]]:
    async with aiosqlite.connect(db_path) as db:
        db.row_factory = aiosqlite.Row
        async with db.execute(
            """SELECT actor_id, seq, op_id, deps, payload
               FROM operations WHERE doc_id = ?
               ORDER BY created_at ASC, actor_id ASC, seq ASC""",
            (doc_id,),
        ) as cur:
            rows = await cur.fetchall()
    return [
        {
            "documentId": doc_id,
            "actorId": r["actor_id"],
            "seq": r["seq"],
            "opId": r["op_id"],
            "deps": json.loads(r["deps"]),
            "payload": json.loads(r["payload"]),
        }
        for r in rows
    ]


async def get_operations_after_vv(
    doc_id: str, vv: Dict[str, int], db_path: str = DB_PATH
) -> List[Dict[str, Any]]:
    """Return envelopes not covered by the client's version vector ``vv``."""
    ops = await get_operations(doc_id, db_path)
    return [op for op in ops if op["seq"] > vv.get(op["actorId"], 0)]


# ---------------------------------------------------------------- watermarks


async def get_watermarks(doc_id: str, db_path: str = DB_PATH) -> Dict[str, int]:
    async with aiosqlite.connect(db_path) as db:
        db.row_factory = aiosqlite.Row
        async with db.execute(
            "SELECT actor_id, confirmed_seq FROM watermarks WHERE doc_id = ?",
            (doc_id,),
        ) as cur:
            rows = await cur.fetchall()
    return {r["actor_id"]: r["confirmed_seq"] for r in rows}


async def set_watermark(
    doc_id: str, actor_id: str, confirmed_seq: int, db_path: str = DB_PATH
) -> None:
    async with aiosqlite.connect(db_path) as db:
        await db.execute(
            """INSERT INTO watermarks (doc_id, actor_id, confirmed_seq)
               VALUES (?, ?, ?)
               ON CONFLICT(doc_id, actor_id)
               DO UPDATE SET confirmed_seq = excluded.confirmed_seq""",
            (doc_id, actor_id, confirmed_seq),
        )
        await db.commit()


# ---------------------------------------------------------------- snapshots


async def store_snapshot(
    doc_id: str,
    version: int,
    state: Dict[str, Any],
    vv: Dict[str, int],
    hash_: str,
    db_path: str = DB_PATH,
) -> None:
    async with aiosqlite.connect(db_path) as db:
        await db.execute(
            """INSERT INTO snapshots (doc_id, version, state, vv, hash)
               VALUES (?, ?, ?, ?, ?)
               ON CONFLICT(doc_id, version)
               DO UPDATE SET state=excluded.state, vv=excluded.vv, hash=excluded.hash""",
            (doc_id, version, json.dumps(state), json.dumps(vv), hash_),
        )
        await db.commit()


async def get_latest_snapshot(
    doc_id: str, db_path: str = DB_PATH
) -> Optional[Dict[str, Any]]:
    async with aiosqlite.connect(db_path) as db:
        db.row_factory = aiosqlite.Row
        async with db.execute(
            """SELECT version, state, vv, hash FROM snapshots
               WHERE doc_id = ? ORDER BY version DESC LIMIT 1""",
            (doc_id,),
        ) as cur:
            row = await cur.fetchone()
    if not row:
        return None
    return {
        "version": row["version"],
        "state": json.loads(row["state"]),
        "vv": json.loads(row["vv"]),
        "hash": row["hash"],
    }


async def prune_operations_covered_by_snapshot(
    doc_id: str, vv: Dict[str, int], db_path: str = DB_PATH
) -> int:
    """Delete logged ops fully covered by a snapshot's version vector.

    Only ops whose ``seq <= vv[actor]`` are removed; anything the snapshot does
    not yet cover stays in the log.  Returns the number of ops pruned.
    """
    ops = await get_operations(doc_id, db_path)
    to_delete = [op["opId"] for op in ops if op["seq"] <= vv.get(op["actorId"], 0)]
    if not to_delete:
        return 0
    async with aiosqlite.connect(db_path) as db:
        await db.executemany(
            "DELETE FROM operations WHERE doc_id = ? AND op_id = ?",
            [(doc_id, op_id) for op_id in to_delete],
        )
        await db.commit()
    return len(to_delete)


# ---------------------------------------------------------------- cursors


async def store_cursor(
    doc_id: str,
    actor_id: str,
    user_name: str,
    anchor: Optional[str],
    db_path: str = DB_PATH,
) -> None:
    async with aiosqlite.connect(db_path) as db:
        await db.execute(
            """INSERT INTO cursors (doc_id, actor_id, user_name, anchor, updated_at)
               VALUES (?, ?, ?, ?, CURRENT_TIMESTAMP)
               ON CONFLICT(doc_id, actor_id)
               DO UPDATE SET user_name=excluded.user_name, anchor=excluded.anchor,
                             updated_at=CURRENT_TIMESTAMP""",
            (doc_id, actor_id, user_name, anchor),
        )
        await db.commit()


async def get_cursors(
    doc_id: str, exclude_actor_id: Optional[str] = None, db_path: str = DB_PATH
) -> List[Dict[str, Any]]:
    async with aiosqlite.connect(db_path) as db:
        db.row_factory = aiosqlite.Row
        async with db.execute(
            "SELECT actor_id, user_name, anchor FROM cursors WHERE doc_id = ?",
            (doc_id,),
        ) as cur:
            rows = await cur.fetchall()
    return [
        {"actorId": r["actor_id"], "userName": r["user_name"], "anchor": r["anchor"]}
        for r in rows
        if r["actor_id"] != exclude_actor_id
    ]


# ------------------------------------------------------- workspace transactions


async def store_workspace_op(
    workspace_id: str, env_dict: Dict[str, Any], db_path: str = DB_PATH
) -> bool:
    """Persist one workspace envelope.  Returns True if stored, False if it was
    a duplicate (same op_id, or (actor, seq) already present)."""
    async with aiosqlite.connect(db_path) as db:
        try:
            await db.execute(
                """INSERT INTO workspace_ops
                   (workspace_id, op_id, actor_id, seq, transaction_id, envelope)
                   VALUES (?, ?, ?, ?, ?, ?)""",
                (
                    workspace_id,
                    env_dict["opId"],
                    env_dict["actorId"],
                    int(env_dict["seq"]),
                    env_dict.get("transactionId"),
                    json.dumps(env_dict),
                ),
            )
            await db.commit()
            return True
        except aiosqlite.IntegrityError:
            return False


async def get_workspace_ops(
    workspace_id: str, db_path: str = DB_PATH
) -> List[Dict[str, Any]]:
    async with aiosqlite.connect(db_path) as db:
        db.row_factory = aiosqlite.Row
        async with db.execute(
            """SELECT envelope FROM workspace_ops WHERE workspace_id = ?
               ORDER BY created_at ASC, actor_id ASC, seq ASC""",
            (workspace_id,),
        ) as cur:
            rows = await cur.fetchall()
    return [json.loads(r["envelope"]) for r in rows]


async def store_workspace_cancellation(
    workspace_id: str, transaction_id: str, db_path: str = DB_PATH
) -> bool:
    async with aiosqlite.connect(db_path) as db:
        try:
            await db.execute(
                """INSERT INTO workspace_cancellations (workspace_id, transaction_id)
                   VALUES (?, ?)""",
                (workspace_id, transaction_id),
            )
            await db.commit()
            return True
        except aiosqlite.IntegrityError:
            return False


async def get_workspace_cancellations(
    workspace_id: str, db_path: str = DB_PATH
) -> List[str]:
    async with aiosqlite.connect(db_path) as db:
        db.row_factory = aiosqlite.Row
        async with db.execute(
            "SELECT transaction_id FROM workspace_cancellations WHERE workspace_id = ?",
            (workspace_id,),
        ) as cur:
            rows = await cur.fetchall()
    return [r["transaction_id"] for r in rows]


async def get_workspace_watermarks(
    workspace_id: str, db_path: str = DB_PATH
) -> Dict[str, int]:
    async with aiosqlite.connect(db_path) as db:
        db.row_factory = aiosqlite.Row
        async with db.execute(
            "SELECT actor_id, confirmed_seq FROM workspace_watermarks WHERE workspace_id = ?",
            (workspace_id,),
        ) as cur:
            rows = await cur.fetchall()
    return {r["actor_id"]: r["confirmed_seq"] for r in rows}


async def set_workspace_watermark(
    workspace_id: str, actor_id: str, confirmed_seq: int, db_path: str = DB_PATH
) -> None:
    async with aiosqlite.connect(db_path) as db:
        await db.execute(
            """INSERT INTO workspace_watermarks (workspace_id, actor_id, confirmed_seq)
               VALUES (?, ?, ?)
               ON CONFLICT(workspace_id, actor_id)
               DO UPDATE SET confirmed_seq = excluded.confirmed_seq""",
            (workspace_id, actor_id, confirmed_seq),
        )
        await db.commit()


# ------------------------------------------------------------- review layer


async def store_review_op(
    review_id: str, env_dict: Dict[str, Any], db_path: str = DB_PATH
) -> bool:
    """Persist one review envelope.  Returns True if stored, False on duplicate
    (same op_id, or (actor, seq) already present)."""
    async with aiosqlite.connect(db_path) as db:
        try:
            await db.execute(
                """INSERT INTO review_ops (review_id, op_id, actor_id, seq, envelope)
                   VALUES (?, ?, ?, ?, ?)""",
                (
                    review_id,
                    env_dict["opId"],
                    env_dict["actorId"],
                    int(env_dict["seq"]),
                    json.dumps(env_dict),
                ),
            )
            await db.commit()
            return True
        except aiosqlite.IntegrityError:
            return False


async def get_review_ops(review_id: str, db_path: str = DB_PATH) -> List[Dict[str, Any]]:
    async with aiosqlite.connect(db_path) as db:
        db.row_factory = aiosqlite.Row
        async with db.execute(
            """SELECT envelope FROM review_ops WHERE review_id = ?
               ORDER BY created_at ASC, actor_id ASC, seq ASC""",
            (review_id,),
        ) as cur:
            rows = await cur.fetchall()
    return [json.loads(r["envelope"]) for r in rows]


async def get_review_watermarks(
    review_id: str, db_path: str = DB_PATH
) -> Dict[str, int]:
    async with aiosqlite.connect(db_path) as db:
        db.row_factory = aiosqlite.Row
        async with db.execute(
            "SELECT actor_id, confirmed_seq FROM review_watermarks WHERE review_id = ?",
            (review_id,),
        ) as cur:
            rows = await cur.fetchall()
    return {r["actor_id"]: r["confirmed_seq"] for r in rows}


async def set_review_watermark(
    review_id: str, actor_id: str, confirmed_seq: int, db_path: str = DB_PATH
) -> None:
    async with aiosqlite.connect(db_path) as db:
        await db.execute(
            """INSERT INTO review_watermarks (review_id, actor_id, confirmed_seq)
               VALUES (?, ?, ?)
               ON CONFLICT(review_id, actor_id)
               DO UPDATE SET confirmed_seq = excluded.confirmed_seq""",
            (review_id, actor_id, confirmed_seq),
        )
        await db.commit()
