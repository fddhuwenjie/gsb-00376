import aiosqlite
import json
from typing import List, Optional, Tuple
from datetime import datetime

DB_PATH = "crdt_editor.db"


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
            CREATE TABLE IF NOT EXISTS operations (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                doc_id TEXT NOT NULL,
                site_id TEXT NOT NULL,
                clock INTEGER NOT NULL,
                op_type TEXT NOT NULL,
                node_id TEXT NOT NULL,
                char TEXT,
                visible INTEGER DEFAULT 1,
                left_id TEXT,
                right_id TEXT,
                position INTEGER,
                timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                FOREIGN KEY (doc_id) REFERENCES documents(id),
                UNIQUE(doc_id, site_id, clock)
            )
        """)

        await db.execute("""
            CREATE TABLE IF NOT EXISTS cursors (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                doc_id TEXT NOT NULL,
                site_id TEXT NOT NULL,
                user_name TEXT NOT NULL,
                cursor_position INTEGER NOT NULL,
                selection_start INTEGER,
                selection_end INTEGER,
                timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                FOREIGN KEY (doc_id) REFERENCES documents(id)
            )
        """)

        await db.execute("CREATE INDEX IF NOT EXISTS idx_ops_doc_clock ON operations(doc_id, timestamp)")
        await db.execute("CREATE INDEX IF NOT EXISTS idx_ops_site_clock ON operations(site_id, clock)")
        await db.commit()


async def get_or_create_doc(doc_id: str) -> str:
    async with aiosqlite.connect(DB_PATH) as db:
        async with db.execute("SELECT id FROM documents WHERE id = ?", (doc_id,)) as cursor:
            row = await cursor.fetchone()
            if row:
                return row[0]
        await db.execute(
            "INSERT INTO documents (id, name) VALUES (?, ?)",
            (doc_id, f"Document {doc_id}")
        )
        await db.commit()
        return doc_id


async def store_operation(
    doc_id: str,
    site_id: str,
    clock: int,
    op_type: str,
    node_id: str,
    char: Optional[str] = None,
    visible: bool = True,
    left_id: Optional[str] = None,
    right_id: Optional[str] = None,
    position: Optional[int] = None
) -> int:
    async with aiosqlite.connect(DB_PATH) as db:
        cursor = await db.execute(
            """INSERT INTO operations
               (doc_id, site_id, clock, op_type, node_id, char, visible, left_id, right_id, position)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (doc_id, site_id, clock, op_type, node_id, char, 1 if visible else 0, left_id, right_id, position)
        )
        await db.execute(
            "UPDATE documents SET updated_at = ? WHERE id = ?",
            (datetime.now().isoformat(), doc_id)
        )
        await db.commit()
        return cursor.lastrowid


async def get_operations_since(
    doc_id: str,
    since_timestamp: Optional[str] = None,
    limit: Optional[int] = None
) -> List[dict]:
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        query = """
            SELECT site_id, clock, op_type, node_id, char, visible, left_id, right_id, position, timestamp
            FROM operations
            WHERE doc_id = ?
        """
        params = [doc_id]
        if since_timestamp:
            query += " AND timestamp > ?"
            params.append(since_timestamp)
        query += " ORDER BY timestamp ASC"
        if limit:
            query += " LIMIT ?"
            params.append(limit)

        async with db.execute(query, params) as cursor:
            rows = await cursor.fetchall()
            return [dict(row) for row in rows]


async def get_operations_until(
    doc_id: str,
    until_timestamp: str
) -> List[dict]:
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        async with db.execute(
            """SELECT site_id, clock, op_type, node_id, char, visible, left_id, right_id, position, timestamp
               FROM operations
               WHERE doc_id = ? AND timestamp <= ?
               ORDER BY timestamp ASC""",
            (doc_id, until_timestamp)
        ) as cursor:
            rows = await cursor.fetchall()
            return [dict(row) for row in rows]


async def store_cursor(
    doc_id: str,
    site_id: str,
    user_name: str,
    cursor_position: int,
    selection_start: Optional[int] = None,
    selection_end: Optional[int] = None
):
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            """INSERT INTO cursors
               (doc_id, site_id, user_name, cursor_position, selection_start, selection_end)
               VALUES (?, ?, ?, ?, ?, ?)""",
            (doc_id, site_id, user_name, cursor_position, selection_start, selection_end)
        )
        await db.commit()


async def get_active_cursors(doc_id: str, exclude_site_id: Optional[str] = None) -> List[dict]:
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        query = """
            SELECT c.site_id, c.user_name, c.cursor_position, c.selection_start, c.selection_end, c.timestamp
            FROM cursors c
            INNER JOIN (
                SELECT site_id, MAX(timestamp) as max_ts
                FROM cursors
                WHERE doc_id = ?
                GROUP BY site_id
            ) latest ON c.site_id = latest.site_id AND c.timestamp = latest.max_ts
            WHERE c.doc_id = ? AND c.timestamp > datetime('now', '-30 seconds')
        """
        params = [doc_id, doc_id]
        if exclude_site_id:
            query += " AND c.site_id != ?"
            params.append(exclude_site_id)

        async with db.execute(query, params) as cursor:
            rows = await cursor.fetchall()
            return [dict(row) for row in rows]


async def get_doc_timeline(doc_id: str) -> List[Tuple[str, int]]:
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        async with db.execute(
            """SELECT timestamp, COUNT(*) as op_count
               FROM operations
               WHERE doc_id = ?
               GROUP BY strftime('%Y-%m-%d %H:%M', timestamp)
               ORDER BY timestamp ASC""",
            (doc_id,)
        ) as cursor:
            rows = await cursor.fetchall()
            return [(row["timestamp"], row["op_count"]) for row in rows]
