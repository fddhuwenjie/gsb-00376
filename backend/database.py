"""SQLite persistence for envelopes, snapshots and cursors."""
import aiosqlite
import json
import os
from typing import List, Optional, Dict, Any

DB_PATH = os.environ.get("CRDT_DB_PATH", "crdt_editor.db")


async def init_db():
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("""
            CREATE TABLE IF NOT EXISTS documents (
                id TEXT PRIMARY KEY,
                name TEXT NOT NULL DEFAULT 'Untitled',
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)

        await db.execute("""
            CREATE TABLE IF NOT EXISTS envelopes (
                op_id TEXT NOT NULL,
                doc_id TEXT NOT NULL,
                actor_id TEXT NOT NULL,
                seq INTEGER NOT NULL,
                payload TEXT NOT NULL,
                deps TEXT NOT NULL DEFAULT '[]',
                transaction_id TEXT,
                compacted INTEGER NOT NULL DEFAULT 0,
                timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                PRIMARY KEY (doc_id, op_id)
            )
        """)
        # Add transaction_id column for databases created before transactions
        # existed. SQLite's ADD COLUMN is idempotent-safe when guarded.
        try:
            await db.execute(
                "ALTER TABLE envelopes ADD COLUMN transaction_id TEXT"
            )
        except aiosqlite.OperationalError:
            pass
        await db.execute("""
            CREATE INDEX IF NOT EXISTS idx_env_actor_seq
            ON envelopes(doc_id, actor_id, seq)
        """)

        await db.execute("""
            CREATE TABLE IF NOT EXISTS snapshots (
                doc_id TEXT PRIMARY KEY,
                version_vector TEXT NOT NULL,
                base_version_vector TEXT NOT NULL,
                rga TEXT NOT NULL,
                visible_hash TEXT NOT NULL,
                structure_hash TEXT NOT NULL,
                compacted_frontier TEXT NOT NULL DEFAULT '{}',
                title TEXT NOT NULL DEFAULT '',
                refs TEXT NOT NULL DEFAULT '{}',
                resolved_tx TEXT NOT NULL DEFAULT '{}',
                comments TEXT NOT NULL DEFAULT '{}',
                suggestions TEXT NOT NULL DEFAULT '{}',
                accepted_winner TEXT NOT NULL DEFAULT '{}',
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)
        for col, ddl in (
            ("title", "ALTER TABLE snapshots ADD COLUMN title TEXT NOT NULL DEFAULT ''"),
            ("refs", "ALTER TABLE snapshots ADD COLUMN refs TEXT NOT NULL DEFAULT '{}'"),
            ("resolved_tx", "ALTER TABLE snapshots ADD COLUMN resolved_tx TEXT NOT NULL DEFAULT '{}'"),
            ("comments", "ALTER TABLE snapshots ADD COLUMN comments TEXT NOT NULL DEFAULT '{}'"),
            ("suggestions", "ALTER TABLE snapshots ADD COLUMN suggestions TEXT NOT NULL DEFAULT '{}'"),
            ("accepted_winner", "ALTER TABLE snapshots ADD COLUMN accepted_winner TEXT NOT NULL DEFAULT '{}'"),
        ):
            try:
                await db.execute(ddl)
            except aiosqlite.OperationalError:
                pass

        await db.execute("""
            CREATE TABLE IF NOT EXISTS cursors (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                doc_id TEXT NOT NULL,
                site_id TEXT NOT NULL,
                user_name TEXT NOT NULL,
                anchor TEXT,
                anchor_dir INTEGER NOT NULL DEFAULT 1,
                sel_anchor TEXT,
                sel_anchor_dir INTEGER NOT NULL DEFAULT 1,
                timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)

        await db.commit()


async def get_or_create_doc(doc_id: str) -> str:
    async with aiosqlite.connect(DB_PATH) as db:
        async with db.execute("SELECT id FROM documents WHERE id = ?", (doc_id,)) as cur:
            row = await cur.fetchone()
            if row:
                return row[0]
        await db.execute(
            "INSERT OR IGNORE INTO documents (id, name) VALUES (?, ?)",
            (doc_id, f"Document {doc_id}")
        )
        await db.commit()
        return doc_id


async def store_envelope(env: Dict[str, Any]) -> bool:
    """Persist an envelope. Returns False if it already existed (duplicate)."""
    async with aiosqlite.connect(DB_PATH) as db:
        try:
            await db.execute(
                """INSERT INTO envelopes
                   (op_id, doc_id, actor_id, seq, payload, deps, transaction_id)
                   VALUES (?, ?, ?, ?, ?, ?, ?)""",
                (
                    env["opId"],
                    env["documentId"],
                    env["actorId"],
                    int(env["seq"]),
                    json.dumps(env.get("payload") or {}),
                    json.dumps(env.get("deps") or []),
                    env.get("transactionId"),
                ),
            )
            await db.execute(
                "UPDATE documents SET updated_at = CURRENT_TIMESTAMP WHERE id = ?",
                (env["documentId"],),
            )
            await db.commit()
            return True
        except aiosqlite.IntegrityError:
            return False


async def mark_envelopes_compacted(doc_id: str, op_ids: List[str]) -> None:
    if not op_ids:
        return
    async with aiosqlite.connect(DB_PATH) as db:
        placeholders = ",".join("?" for _ in op_ids)
        await db.execute(
            f"UPDATE envelopes SET compacted = 1 WHERE doc_id = ? AND op_id IN ({placeholders})",
            [doc_id, *op_ids],
        )
        await db.commit()


async def load_envelopes(doc_id: str, after_vv: Optional[Dict[str, int]] = None) -> List[Dict[str, Any]]:
    """Load envelopes, optionally only those ahead of ``after_vv``."""
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        query = """SELECT op_id, actor_id, seq, payload, deps, transaction_id
                   FROM envelopes WHERE doc_id = ? AND compacted = 0"""
        params: List[Any] = [doc_id]
        if after_vv:
            clauses = []
            for actor, seq in after_vv.items():
                clauses.append("(actor_id = ? AND seq > ?)")
                params.extend([actor, seq])
            # include envelopes from actors the client has never seen
            clauses.append("actor_id NOT IN ({})".format(
                ",".join("?" for _ in after_vv)))
            params.extend(list(after_vv.keys()))
            query += " AND (" + " OR ".join(clauses) + ")"
        query += " ORDER BY actor_id ASC, seq ASC"
        async with db.execute(query, params) as cur:
            rows = await cur.fetchall()
    out: List[Dict[str, Any]] = []
    for r in rows:
        out.append({
            "documentId": doc_id,
            "actorId": r["actor_id"],
            "seq": r["seq"],
            "opId": r["op_id"],
            "deps": json.loads(r["deps"] or "[]"),
            "payload": json.loads(r["payload"] or "{}"),
            "transactionId": r["transaction_id"] if "transaction_id" in r.keys() else None,
        })
    return out


async def save_snapshot(
    doc_id: str,
    version_vector: Dict[str, int],
    base_version_vector: Dict[str, int],
    rga_snapshot: Dict[str, Any],
    visible_hash: str,
    structure_hash: str,
    compacted_frontier: Dict[str, int],
    title: str = "",
    refs: Optional[Dict[str, str]] = None,
    resolved_tx: Optional[Dict[str, str]] = None,
    comments: Optional[Dict[str, Dict[str, Any]]] = None,
    suggestions: Optional[Dict[str, Dict[str, Any]]] = None,
    accepted_winner: Optional[Dict[str, str]] = None,
) -> None:
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            """INSERT INTO snapshots
               (doc_id, version_vector, base_version_vector, rga,
                visible_hash, structure_hash, compacted_frontier,
                title, refs, resolved_tx, comments, suggestions,
                accepted_winner, updated_at)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP)
               ON CONFLICT(doc_id) DO UPDATE SET
                 version_vector=excluded.version_vector,
                 base_version_vector=excluded.base_version_vector,
                 rga=excluded.rga,
                 visible_hash=excluded.visible_hash,
                 structure_hash=excluded.structure_hash,
                 compacted_frontier=excluded.compacted_frontier,
                 title=excluded.title,
                 refs=excluded.refs,
                 resolved_tx=excluded.resolved_tx,
                 comments=excluded.comments,
                 suggestions=excluded.suggestions,
                 accepted_winner=excluded.accepted_winner,
                 updated_at=CURRENT_TIMESTAMP""",
            (
                doc_id,
                json.dumps(version_vector),
                json.dumps(base_version_vector),
                json.dumps(rga_snapshot),
                visible_hash,
                structure_hash,
                json.dumps(compacted_frontier),
                title,
                json.dumps(refs or {}),
                json.dumps(resolved_tx or {}),
                json.dumps(comments or {}),
                json.dumps(suggestions or {}),
                json.dumps(accepted_winner or {}),
            ),
        )
        await db.commit()


async def load_snapshot(doc_id: str) -> Optional[Dict[str, Any]]:
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        async with db.execute(
            "SELECT * FROM snapshots WHERE doc_id = ?", (doc_id,)
        ) as cur:
            row = await cur.fetchone()
    if row is None:
        return None
    keys = row.keys()
    return {
        "versionVector": json.loads(row["version_vector"]),
        "baseVersionVector": json.loads(row["base_version_vector"]),
        "rga": json.loads(row["rga"]),
        "visibleHash": row["visible_hash"],
        "structureHash": row["structure_hash"],
        "compactedFrontier": json.loads(row["compacted_frontier"] or "{}"),
        "title": row["title"] if "title" in keys else "",
        "refs": json.loads(row["refs"] or "{}") if "refs" in keys else {},
        "resolvedTx": (
            json.loads(row["resolved_tx"] or "{}")
            if "resolved_tx" in keys else {}
        ),
        "comments": (
            json.loads(row["comments"] or "{}")
            if "comments" in keys else {}
        ),
        "suggestions": (
            json.loads(row["suggestions"] or "{}")
            if "suggestions" in keys else {}
        ),
        "acceptedWinner": (
            json.loads(row["accepted_winner"] or "{}")
            if "accepted_winner" in keys else {}
        ),
    }


async def store_cursor(
    doc_id: str,
    site_id: str,
    user_name: str,
    anchor: Optional[str],
    anchor_dir: int,
    sel_anchor: Optional[str],
    sel_anchor_dir: int,
):
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            """INSERT INTO cursors
               (doc_id, site_id, user_name, anchor, anchor_dir,
                sel_anchor, sel_anchor_dir)
               VALUES (?, ?, ?, ?, ?, ?, ?)""",
            (doc_id, site_id, user_name, anchor, anchor_dir,
             sel_anchor, sel_anchor_dir),
        )
        await db.commit()


async def get_active_cursors(doc_id: str, exclude_site_id: Optional[str] = None) -> List[dict]:
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        query = """
            SELECT c.site_id, c.user_name, c.anchor, c.anchor_dir,
                   c.sel_anchor, c.sel_anchor_dir, c.timestamp
            FROM cursors c
            INNER JOIN (
                SELECT site_id, MAX(timestamp) AS max_ts
                FROM cursors WHERE doc_id = ? GROUP BY site_id
            ) latest ON c.site_id = latest.site_id AND c.timestamp = latest.max_ts
            WHERE c.doc_id = ? AND c.timestamp > datetime('now', '-60 seconds')
        """
        params: List[Any] = [doc_id, doc_id]
        if exclude_site_id:
            query += " AND c.site_id != ?"
            params.append(exclude_site_id)
        async with db.execute(query, params) as cur:
            rows = await cur.fetchall()
            return [dict(r) for r in rows]
