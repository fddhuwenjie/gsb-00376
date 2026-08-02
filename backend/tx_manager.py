"""
多文档原子事务管理器（与 frontend/src/crdt/tx.ts 逻辑对应）。

- 一次用户命令的子操作（可跨文档：正文/标题/引用）共享 tx.id；
  成员仍是所在文档内的普通信封（actor/seq/opId/deps 不变）。
- 副本在全部成员到达且依赖齐备前不应用任何成员（不暴露半完成状态）；
  齐备后按 index 顺序原子生效。
- 取消标记先被知晓时，该事务成员永久 no-op（只占位推进版本向量）。
  取消仅在成员尚未传播时有效：作者以 commit_cancel_local 替代 commit_local。
- 事务内部重复/乱序/重放由 routed 集合 + 引擎去重保证不产生额外字符。
"""

from __future__ import annotations

import hashlib
from typing import Callable, Optional

from crdt_engine import RgaEngine, make_op_id


def _env_key(env: dict) -> str:
    """opId 只在单文档内唯一：跨文档去重必须带文档前缀。"""
    return f"{env['documentId']}/{env['opId']}"


class TxRecord:
    def __init__(self, tx_id: str, count: int):
        self.id = tx_id
        self.count = count
        self.members: dict[int, dict] = {}
        self.cancel: Optional[dict] = None
        self.resolved: Optional[str] = None  # 'applied' | 'cancelled'
        self.applied_members: set[str] = set()


class TxBuilder:
    def __init__(self, tx_id: str):
        self.id = tx_id
        self.intents: list[tuple[str, Callable[[RgaEngine], tuple[dict, list]]]] = []

    def insert(self, doc_id: str, text: str, position: int) -> "TxBuilder":
        for offset, ch in enumerate(text):
            pos = position + offset

            def make(engine: RgaEngine, pos=pos, ch=ch):
                visible = engine.get_visible_nodes()
                origin_left = None
                if pos > 0 and visible:
                    origin_left = visible[-1]["id"] if pos > len(visible) else visible[pos - 1]["id"]
                extra = [origin_left] if origin_left else []
                return {"type": "insert", "nodeId": "", "char": ch, "originLeft": origin_left}, extra

            self.intents.append((doc_id, make))
        return self

    def delete_range(self, doc_id: str, start: int, end: int) -> "TxBuilder":
        for pos in range(end - 1, start - 1, -1):
            def make(engine: RgaEngine, pos=pos):
                visible = engine.get_visible_nodes()
                target = visible[pos]
                return {"type": "delete", "targetId": target["id"]}, [target["id"]]

            self.intents.append((doc_id, make))
        return self

    def set_title(self, doc_id: str, title: str) -> "TxBuilder":
        self.intents.append((doc_id, lambda engine: ({"type": "set_title", "title": title}, [])))
        return self

    def set_ref(self, doc_id: str, ref_id: str, target_doc: Optional[str]) -> "TxBuilder":
        self.intents.append(
            (doc_id, lambda engine: ({"type": "set_ref", "refId": ref_id, "targetDoc": target_doc}, []))
        )
        return self

    def raw(self, doc_id: str, payload: dict, extra_deps: Optional[list] = None) -> "TxBuilder":
        self.intents.append((doc_id, lambda engine: (payload, list(extra_deps or []))))
        return self

    def delete_by_id(self, doc_id: str, target_id: str) -> "TxBuilder":
        self.intents.append(
            (doc_id, lambda engine: ({"type": "delete", "targetId": target_id}, [target_id]))
        )
        return self

    def insert_with_node_id(self, doc_id: str, char: str, origin_left: Optional[str], node_id: str) -> "TxBuilder":
        self.intents.append(
            (doc_id, lambda engine: (
                {"type": "insert", "nodeId": node_id, "char": char, "originLeft": origin_left},
                [origin_left] if origin_left else [],
            ))
        )
        return self

    @property
    def count(self) -> int:
        return len(self.intents)


class TxManager:
    def __init__(self, actor_id: str, factory: Callable[[str], RgaEngine]):
        self.actor_id = actor_id
        self.factory = factory
        self.engines: dict[str, RgaEngine] = {}
        self.routed: set[str] = set()
        self.by_id: dict[str, dict] = {}
        self.txs: dict[str, TxRecord] = {}
        self.cancelled: set[str] = set()
        self.tx_counter = 0

    def get_engine(self, doc_id: str) -> RgaEngine:
        engine = self.engines.get(doc_id)
        if engine is None:
            engine = self.factory(doc_id)
            self.engines[doc_id] = engine
        return engine

    def get_doc_ids(self) -> list[str]:
        return sorted(self.engines.keys())

    def new_tx_id(self) -> str:
        self.tx_counter += 1
        return f"{self.actor_id}#tx{self.tx_counter}"

    def begin_tx(self, tx_id: Optional[str] = None) -> TxBuilder:
        return TxBuilder(tx_id or self.new_tx_id())

    # ------------------------------------------------------------------ 本地提交

    def commit_local(self, builder: TxBuilder) -> list[dict]:
        rec = self._get_or_create(builder.id, builder.count)
        envs = []
        for index, (doc_id, make) in enumerate(builder.intents):
            engine = self.get_engine(doc_id)
            payload, extra_deps = make(engine)
            env = engine.build_op(payload, extra_deps)
            env["tx"] = {"id": builder.id, "index": index, "count": builder.count}
            rec.members[index] = env
            self.routed.add(_env_key(env))
            self.by_id[_env_key(env)] = env
            engine.apply_resolved(env, True)
            rec.applied_members.add(_env_key(env))
            envs.append(env)
        rec.resolved = "applied"
        return envs

    def commit_cancel_local(self, builder: TxBuilder, primary_doc_id: str) -> dict:
        """
        取消事务（以取消标记替代成员发送）：标记占用作者在主文档的下一个
        连续 seq，成员从未产生（服务端确认水位保持连续）。
        本地与副本均不产生任何成员效果。
        """
        rec = self._get_or_create(builder.id, builder.count)
        engine = self.get_engine(primary_doc_id)
        marker = engine.build_op({"type": "tx_cancel", "txId": builder.id})
        marker["tx"] = {"id": builder.id, "index": 0, "count": builder.count, "cancel": True}
        rec.cancel = marker
        rec.resolved = "cancelled"
        self.cancelled.add(builder.id)
        self.routed.add(_env_key(marker))
        self.by_id[_env_key(marker)] = marker
        engine.apply_resolved(marker, False)
        rec.applied_members.add(_env_key(marker))
        return marker

    def accept_suggestion_local(self, doc_id: str, suggestion_id: str) -> Optional[list[dict]]:
        """
        接受建议：生成普通 CRDT 事务 [accept_op, ...deletes, ...inserts]。
        替换文本使用跨客户端共享的确定性 nodeId（accept/{suggestionId}:{i}），
        并发/重复/旧客户端接受不产生重复字符。仅 pending 时生成。
        """
        engine = self.get_engine(doc_id)
        s = engine.get_suggestion(suggestion_id)
        if s is None or engine.get_suggestion_status(suggestion_id) != "pending":
            return None

        builder = self.begin_tx()
        builder.raw(doc_id, {"type": "accept_suggestion", "suggestionId": suggestion_id}, [suggestion_id])

        targets = list(reversed(engine.visible_ids_in_range(s["anchorStart"], s["anchorEnd"])))
        for t in targets:
            builder.delete_by_id(doc_id, t)

        for i, ch in enumerate(s["replacement"]):
            node_id = f"accept/{suggestion_id}:{i}"
            origin_left = s["leftOf"] if i == 0 else f"accept/{suggestion_id}:{i - 1}"
            builder.insert_with_node_id(doc_id, ch, origin_left, node_id)

        return self.commit_local(builder)

    # ------------------------------------------------------------------ 远端路由

    def route(self, env: dict) -> tuple[str, list[tuple[dict, bool]]]:
        """返回 (status, released[(env, effective)])。"""
        if _env_key(env) in self.routed:
            return "duplicate", []
        self.routed.add(_env_key(env))
        self.by_id[_env_key(env)] = env

        tx = env.get("tx")
        if not tx:
            engine = self.get_engine(env["documentId"])
            status, released_ids = engine.apply(env)
            if status == "duplicate":
                return "duplicate", []
            # 引擎 pending 释放可能解除某些事务成员的依赖：继续推进事务
            released = [
                (self.by_id[f"{env['documentId']}/{op_id}"], True) for op_id in released_ids
            ]
            released.extend(self._process())
            return status, released

        rec = self._get_or_create(tx["id"], tx["count"])
        if tx.get("cancel") or env["payload"]["type"] == "tx_cancel":
            rec.cancel = env
        else:
            rec.members[tx["index"]] = env
        released = self._process()

        if rec.resolved == "applied":
            return "tx_applied", released
        if rec.resolved == "cancelled":
            return "tx_cancelled", released
        return "tx_pending", released

    def _process(self) -> list[tuple[dict, bool]]:
        released: list[tuple[dict, bool]] = []
        progress = True
        while progress:
            progress = False
            for rec in self.txs.values():
                # 1) 取消标记落位
                if rec.cancel and _env_key(rec.cancel) not in rec.applied_members:
                    if self._engine_deps_ready(rec.cancel):
                        self.get_engine(rec.cancel["documentId"]).apply_resolved(rec.cancel, False)
                        rec.applied_members.add(_env_key(rec.cancel))
                        released.append((rec.cancel, False))
                        progress = True

                if rec.resolved is None:
                    # 2) 取消优先
                    if rec.cancel:
                        rec.resolved = "cancelled"
                        self.cancelled.add(rec.id)
                        progress = True
                    # 3) 成员齐备且依赖就绪 → 原子生效
                    elif len(rec.members) == rec.count and self._all_members_deps_ready(rec):
                        for index in sorted(rec.members.keys()):
                            env = rec.members[index]
                            self.get_engine(env["documentId"]).apply_resolved(env, True)
                            rec.applied_members.add(_env_key(env))
                            released.append((env, True))
                        rec.resolved = "applied"
                        progress = True

                # 4) 已取消事务成员按 (文档, actor, seq) 顺序 no-op 占位
                if rec.resolved == "cancelled":
                    pending_members = sorted(
                        (e for e in rec.members.values() if _env_key(e) not in rec.applied_members),
                        key=lambda e: (e["documentId"], e["actorId"], e["seq"]),
                    )
                    for env in pending_members:
                        if self._actor_chain_ready(env):
                            self.get_engine(env["documentId"]).apply_resolved(env, False)
                            rec.applied_members.add(_env_key(env))
                            released.append((env, False))
                            progress = True
        return released

    def _engine_deps_ready(self, env: dict) -> bool:
        engine = self.get_engine(env["documentId"])
        return all(engine.has(d) for d in env["deps"])

    def _all_members_deps_ready(self, rec: TxRecord) -> bool:
        """
        信封的 deps 永远指向同一文档内的操作（actor 前驱 / originLeft /
        targetId）；兄弟成员按文档分组判定，跨文档的相同 opId 不得互相满足。
        """
        siblings_by_doc: dict[str, set[str]] = {}
        for e in rec.members.values():
            sibs = siblings_by_doc.setdefault(e["documentId"], set())
            sibs.add(e["opId"])
            # insert 成员的 nodeId 也算兄弟（接受建议的共享确定性 nodeId 链）
            if e["payload"]["type"] == "insert":
                sibs.add(e["payload"]["nodeId"])
        for env in rec.members.values():
            engine = self.get_engine(env["documentId"])
            sibs = siblings_by_doc[env["documentId"]]
            for d in env["deps"]:
                if engine.has(d) or d in sibs:
                    continue
                return False
        return True

    def _tx_member_keys(self, rec: TxRecord) -> str:
        return ",".join(
            _env_key(rec.members[i]) for i in sorted(rec.members.keys())
        )

    def _actor_chain_ready(self, env: dict) -> bool:
        if env["seq"] <= 1:
            return True
        engine = self.get_engine(env["documentId"])
        return engine.has(make_op_id(env["actorId"], env["seq"] - 1))

    def _get_or_create(self, tx_id: str, count: int) -> TxRecord:
        rec = self.txs.get(tx_id)
        if rec is None:
            rec = TxRecord(tx_id, count)
            self.txs[tx_id] = rec
        return rec

    # ------------------------------------------------------------------ 哈希

    def get_doc_set_hash(self) -> str:
        lines = [f"{doc_id}={self.get_engine(doc_id).get_state_hash()}" for doc_id in self.get_doc_ids()]
        return hashlib.sha256("\n".join(lines).encode("utf-8")).hexdigest()

    def get_tx_hash(self) -> str:
        lines = []
        for rec in sorted(self.txs.values(), key=lambda r: r.id):
            lines.append(
                f"{rec.id}|{rec.resolved or 'unresolved'}|{self._tx_member_keys(rec)}{'|C' if rec.cancel else ''}"
            )
        return hashlib.sha256("\n".join(lines).encode("utf-8")).hexdigest()

    def get_tx_status(self, tx_id: str) -> str:
        rec = self.txs.get(tx_id)
        if rec is None:
            return "unknown"
        return rec.resolved or "unresolved"
