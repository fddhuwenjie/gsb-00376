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

    def seal_local(self, builder: TxBuilder) -> list[dict]:
        """组成但不应用事务成员（占用 seq）：用于"组成后取消"流程。"""
        offsets: dict[str, int] = {}
        last_insert: dict[str, str] = {}
        envs = []
        for index, (doc_id, make) in enumerate(builder.intents):
            engine = self.get_engine(doc_id)
            seq = engine.get_seq() + offsets.get(doc_id, 0) + 1
            offsets[doc_id] = offsets.get(doc_id, 0) + 1
            op_id = make_op_id(self.actor_id, seq)
            payload, extra_deps = make(engine)
            payload = dict(payload)
            if payload["type"] == "insert":
                prev = last_insert.get(doc_id)
                if prev:
                    payload["originLeft"] = prev
                    extra_deps = [prev]
                payload["nodeId"] = op_id
                last_insert[doc_id] = op_id
            deps = list(extra_deps)
            if seq > 1:
                deps.append(make_op_id(self.actor_id, seq - 1))
            envs.append({
                "documentId": doc_id,
                "actorId": self.actor_id,
                "seq": seq,
                "opId": op_id,
                "deps": deps,
                "payload": payload,
                "tx": {"id": builder.id, "index": index, "count": builder.count},
            })
        return envs

    def commit_cancel_local(self, builder: TxBuilder, primary_doc_id: str) -> tuple[dict, list[dict]]:
        """
        取消事务（成员已组成但未传播）：发出取消标记替代成员。
        标记 seq 接续成员之后；返回 (marker, members)，members 仅用于测试，正常不发送。
        """
        members = self.seal_local(builder)
        rec = self._get_or_create(builder.id, builder.count)
        for i, env in enumerate(members):
            rec.members[i] = env

        engine = self.get_engine(primary_doc_id)
        seq = engine.get_seq() + len([e for e in members if e["documentId"] == primary_doc_id]) + 1
        marker = {
            "documentId": primary_doc_id,
            "actorId": self.actor_id,
            "seq": seq,
            "opId": make_op_id(self.actor_id, seq),
            "deps": [make_op_id(self.actor_id, seq - 1)] if seq > 1 else [],
            "payload": {"type": "tx_cancel", "txId": builder.id},
            "tx": {"id": builder.id, "index": builder.count, "count": builder.count, "cancel": True},
        }
        rec.cancel = marker
        rec.resolved = "cancelled"
        self.cancelled.add(builder.id)

        # 本地：成员 no-op 占位（保持版本向量连续），标记落位
        for env in members:
            self.routed.add(_env_key(env))
            self.by_id[_env_key(env)] = env
            self.get_engine(env["documentId"]).apply_resolved(env, False)
            rec.applied_members.add(_env_key(env))
        self.routed.add(_env_key(marker))
        self.by_id[_env_key(marker)] = marker
        engine.apply_resolved(marker, False)
        rec.applied_members.add(_env_key(marker))
        return marker, members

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
        sibling_ids = {e["opId"] for e in rec.members.values()}
        for env in rec.members.values():
            engine = self.get_engine(env["documentId"])
            for d in env["deps"]:
                if engine.has(d) or d in sibling_ids:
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
