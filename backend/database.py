"""
SQLite 持久化层。

表结构：
- operations：统一操作信封（op_id 全局唯一；(doc_id, actor_id, seq) 唯一）
- watermarks：服务端确认水位 —— 每个 actor 已连续存储的最大 seq
- actor_vectors：各客户端最近一次上报的版本向量（压缩安全判断依据）
- compaction_horizon：压缩地平线 —— 每个 author 已压缩进快照的最大 seq
- snapshots：{version, nodes, redirects, hash} 持久化快照
- cursors：锚定元素 ID 的远端光标
"""

import aiosqlite
import json
import os
from typing import List, Optional, Tuple
from datetime import datetime


def _db_path() -> str:
    return os.environ.get("CRDT_DB_PATH", "crdt_editor.db")


async def init_db():
    async with aiosqlite.connect(_db_path()) as db:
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
                op_id TEXT NOT NULL,
                actor_id TEXT NOT NULL,
                seq INTEGER NOT NULL,
                deps TEXT NOT NULL DEFAULT '[]',
                payload TEXT NOT NULL,
                tx TEXT,
                timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                FOREIGN KEY (doc_id) REFERENCES documents(id),
                UNIQUE(doc_id, op_id),
                UNIQUE(doc_id, actor_id, seq)
            )
        """)
        # 旧库迁移：补 tx 列（事务成员身份必须随操作持久化）
        try:
            await db.execute("ALTER TABLE operations ADD COLUMN tx TEXT")
        except Exception:
            pass
        await db.execute("""
            CREATE TABLE IF NOT EXISTS watermarks (
                doc_id TEXT NOT NULL,
                actor_id TEXT NOT NULL,
                seq INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY (doc_id, actor_id)
            )
        """)
        await db.execute("""
            CREATE TABLE IF NOT EXISTS actor_vectors (
                doc_id TEXT NOT NULL,
                actor_id TEXT NOT NULL,
                vector TEXT NOT NULL DEFAULT '{}',
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                PRIMARY KEY (doc_id, actor_id)
            )
        """)
        await db.execute("""
            CREATE TABLE IF NOT EXISTS compaction_horizon (
                doc_id TEXT NOT NULL,
                actor_id TEXT NOT NULL,
                seq INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY (doc_id, actor_id)
            )
        """)
        await db.execute("""
            CREATE TABLE IF NOT EXISTS snapshots (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                doc_id TEXT NOT NULL,
                version TEXT NOT NULL,
                nodes TEXT NOT NULL,
                redirects TEXT NOT NULL DEFAULT '{}',
                registers TEXT NOT NULL DEFAULT '{}',
                hash TEXT NOT NULL,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)
        # 旧库迁移：补 registers 列
        try:
            await db.execute("ALTER TABLE snapshots ADD COLUMN registers TEXT NOT NULL DEFAULT '{}'")
        except Exception:
            pass
        await db.execute("""
            CREATE TABLE IF NOT EXISTS cursors (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                doc_id TEXT NOT NULL,
                site_id TEXT NOT NULL,
                user_name TEXT NOT NULL,
                anchor_id TEXT,
                timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                FOREIGN KEY (doc_id) REFERENCES documents(id)
            )
        """)
        await db.execute("CREATE INDEX IF NOT EXISTS idx_ops_doc ON operations(doc_id, actor_id, seq)")
        await db.commit()


async def get_or_create_doc(doc_id: str) -> str:
    async with aiosqlite.connect(_db_path()) as db:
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


# ------------------------------------------------------------------ 操作信封

def _row_to_envelope(doc_id: str, row) -> dict:
    env = {
        "documentId": doc_id,
        "actorId": row["actor_id"],
        "seq": row["seq"],
        "opId": row["op_id"],
        "deps": json.loads(row["deps"]),
        "payload": json.loads(row["payload"]),
    }
    if row["tx"]:
        env["tx"] = json.loads(row["tx"])
    return env


async def store_operation(doc_id: str, env: dict) -> None:
    """存储操作信封；op_id 重复时抛出 IntegrityError（全局去重）。"""
    async with aiosqlite.connect(_db_path()) as db:
        await db.execute(
            """INSERT INTO operations (doc_id, op_id, actor_id, seq, deps, payload, tx)
               VALUES (?, ?, ?, ?, ?, ?, ?)""",
            (
                doc_id,
                env["opId"],
                env["actorId"],
                env["seq"],
                json.dumps(env["deps"]),
                json.dumps(env["payload"], ensure_ascii=False),
                json.dumps(env.get("tx")) if env.get("tx") else None,
            ),
        )
        await db.execute(
            "UPDATE documents SET updated_at = ? WHERE id = ?",
            (datetime.now().isoformat(), doc_id),
        )
        await db.commit()


async def get_all_operations(doc_id: str) -> List[dict]:
    async with aiosqlite.connect(_db_path()) as db:
        db.row_factory = aiosqlite.Row
        async with db.execute(
            "SELECT op_id, actor_id, seq, deps, payload, tx FROM operations WHERE doc_id = ? ORDER BY actor_id, seq",
            (doc_id,),
        ) as cursor:
            rows = await cursor.fetchall()
            return [_row_to_envelope(doc_id, row) for row in rows]


async def get_operations_above(doc_id: str, vector: dict) -> List[dict]:
    """返回客户端版本向量之上缺失的操作（seq > vector[actor]）。"""
    async with aiosqlite.connect(_db_path()) as db:
        db.row_factory = aiosqlite.Row
        async with db.execute(
            "SELECT op_id, actor_id, seq, deps, payload, tx FROM operations WHERE doc_id = ? ORDER BY actor_id, seq",
            (doc_id,),
        ) as cursor:
            rows = await cursor.fetchall()
    out = []
    for row in rows:
        if row["seq"] > int(vector.get(row["actor_id"], 0)):
            out.append(_row_to_envelope(doc_id, row))
    return out


async def delete_operations_below(doc_id: str, horizon: dict) -> int:
    """删除低于压缩地平线的操作（seq <= horizon[author]），返回删除条数。"""
    total = 0
    async with aiosqlite.connect(_db_path()) as db:
        for actor, seq in horizon.items():
            if seq <= 0:
                continue
            cur = await db.execute(
                "DELETE FROM operations WHERE doc_id = ? AND actor_id = ? AND seq <= ?",
                (doc_id, actor, seq),
            )
            total += cur.rowcount if cur.rowcount else 0
        await db.commit()
    return total


# ------------------------------------------------------------------ 确认水位

async def get_watermark(doc_id: str, actor_id: str) -> int:
    async with aiosqlite.connect(_db_path()) as db:
        async with db.execute(
            "SELECT seq FROM watermarks WHERE doc_id = ? AND actor_id = ?",
            (doc_id, actor_id),
        ) as cursor:
            row = await cursor.fetchone()
            return row[0] if row else 0


async def set_watermark(doc_id: str, actor_id: str, seq: int):
    async with aiosqlite.connect(_db_path()) as db:
        await db.execute(
            """INSERT INTO watermarks (doc_id, actor_id, seq) VALUES (?, ?, ?)
               ON CONFLICT(doc_id, actor_id) DO UPDATE SET seq = excluded.seq""",
            (doc_id, actor_id, seq),
        )
        await db.commit()


async def get_all_watermarks(doc_id: str) -> dict:
    async with aiosqlite.connect(_db_path()) as db:
        async with db.execute(
            "SELECT actor_id, seq FROM watermarks WHERE doc_id = ?", (doc_id,)
        ) as cursor:
            rows = await cursor.fetchall()
            return {r[0]: r[1] for r in rows}


# ------------------------------------------------------------------ 客户端版本向量

async def set_actor_vector(doc_id: str, actor_id: str, vector: dict):
    async with aiosqlite.connect(_db_path()) as db:
        await db.execute(
            """INSERT INTO actor_vectors (doc_id, actor_id, vector, updated_at)
               VALUES (?, ?, ?, ?)
               ON CONFLICT(doc_id, actor_id) DO UPDATE SET
                   vector = excluded.vector, updated_at = excluded.updated_at""",
            (doc_id, actor_id, json.dumps(vector), datetime.now().isoformat()),
        )
        await db.commit()


async def get_actor_vectors(doc_id: str) -> dict:
    async with aiosqlite.connect(_db_path()) as db:
        async with db.execute(
            "SELECT actor_id, vector FROM actor_vectors WHERE doc_id = ?", (doc_id,)
        ) as cursor:
            rows = await cursor.fetchall()
            return {r[0]: json.loads(r[1]) for r in rows}


# ------------------------------------------------------------------ 压缩地平线

async def set_horizon(doc_id: str, horizon: dict):
    async with aiosqlite.connect(_db_path()) as db:
        for actor, seq in horizon.items():
            await db.execute(
                """INSERT INTO compaction_horizon (doc_id, actor_id, seq) VALUES (?, ?, ?)
                   ON CONFLICT(doc_id, actor_id) DO UPDATE SET seq = excluded.seq""",
                (doc_id, actor, seq),
            )
        await db.commit()


async def get_horizon(doc_id: str) -> dict:
    async with aiosqlite.connect(_db_path()) as db:
        async with db.execute(
            "SELECT actor_id, seq FROM compaction_horizon WHERE doc_id = ?", (doc_id,)
        ) as cursor:
            rows = await cursor.fetchall()
            return {r[0]: r[1] for r in rows}


# ------------------------------------------------------------------ 快照

async def save_snapshot(doc_id: str, snapshot: dict):
    async with aiosqlite.connect(_db_path()) as db:
        await db.execute(
            """INSERT INTO snapshots (doc_id, version, nodes, redirects, registers, hash)
               VALUES (?, ?, ?, ?, ?, ?)""",
            (
                doc_id,
                json.dumps(snapshot["version"]),
                json.dumps(snapshot["nodes"], ensure_ascii=False),
                json.dumps(snapshot.get("redirects", {})),
                json.dumps(snapshot.get("registers", {}), ensure_ascii=False),
                snapshot["hash"],
            ),
        )
        await db.commit()


async def get_latest_snapshot(doc_id: str) -> Optional[dict]:
    async with aiosqlite.connect(_db_path()) as db:
        db.row_factory = aiosqlite.Row
        async with db.execute(
            "SELECT version, nodes, redirects, registers, hash FROM snapshots WHERE doc_id = ? ORDER BY id DESC LIMIT 1",
            (doc_id,),
        ) as cursor:
            row = await cursor.fetchone()
            if not row:
                return None
            return {
                "documentId": doc_id,
                "version": json.loads(row["version"]),
                "nodes": json.loads(row["nodes"]),
                "redirects": json.loads(row["redirects"]),
                "registers": json.loads(row["registers"]),
                "hash": row["hash"],
            }


# ------------------------------------------------------------------ 光标

async def store_cursor(doc_id: str, site_id: str, user_name: str, anchor_id: Optional[str]):
    async with aiosqlite.connect(_db_path()) as db:
        await db.execute(
            "INSERT INTO cursors (doc_id, site_id, user_name, anchor_id) VALUES (?, ?, ?, ?)",
            (doc_id, site_id, user_name, anchor_id),
        )
        await db.commit()


async def get_active_cursors(doc_id: str, exclude_site_id: Optional[str] = None) -> List[dict]:
    async with aiosqlite.connect(_db_path()) as db:
        db.row_factory = aiosqlite.Row
        query = """
            SELECT c.site_id, c.user_name, c.anchor_id, c.timestamp
            FROM cursors c
            INNER JOIN (
                SELECT site_id, MAX(timestamp) as max_ts
                FROM cursors WHERE doc_id = ? GROUP BY site_id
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
    async with aiosqlite.connect(_db_path()) as db:
        db.row_factory = aiosqlite.Row
        async with db.execute(
            """SELECT timestamp, COUNT(*) as op_count
               FROM operations WHERE doc_id = ?
               GROUP BY strftime('%Y-%m-%d %H:%M', timestamp)
               ORDER BY timestamp ASC""",
            (doc_id,),
        ) as cursor:
            rows = await cursor.fetchall()
            return [(row["timestamp"], row["op_count"]) for row in rows]
