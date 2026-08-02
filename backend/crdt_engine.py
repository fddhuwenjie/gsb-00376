"""
确定性 RGA 引擎（与 frontend/src/crdt/rga.ts 逻辑逐一对应）。

统一操作信封：{documentId, actorId, seq, opId, deps, payload}
- 同一 actor 的 seq 从 1 开始严格单调递增
- opId = f"{actorId}:{seq}"，全局唯一，用于去重
- deps 为因果依赖：必含本 actor 前一操作；insert 依赖 originLeft；delete 依赖目标元素

收敛保证：opId 全局去重；依赖未齐进入 pending，依赖齐后按 (actorId, seq)
确定性顺序释放；任意应用顺序下最终文本 / 版本向量 / 状态哈希一致。
"""

from __future__ import annotations

import hashlib
from typing import Optional


def make_op_id(actor_id: str, seq: int) -> str:
    return f"{actor_id}:{seq}"


def parse_op_id(op_id: str) -> tuple[str, int]:
    actor, _, seq = op_id.rpartition(":")
    return actor, int(seq)


def compare_ids(a: str, b: str) -> int:
    """元素/操作 ID 的确定性全序：先 actorId 字典序，再 seq 数值序。"""
    actor_a, seq_a = parse_op_id(a)
    actor_b, seq_b = parse_op_id(b)
    if actor_a != actor_b:
        return -1 if actor_a < actor_b else 1
    return (seq_a > seq_b) - (seq_a < seq_b)


def canonical_string(
    version: dict[str, int],
    nodes: list[tuple[str, str, bool, Optional[str]]],
    redirects: Optional[dict[str, Optional[str]]] = None,
    registers: Optional[dict[str, tuple]] = None,
) -> str:
    """规范化串：字符以码点数值表示，保证与 TS 实现逐字节一致。"""
    vv_part = ",".join(f"{a}:{version[a]}" for a in sorted(version))
    nodes_part = ";".join(
        f"{nid},{ord(ch) if ch else ''},{1 if vis else 0},{origin_left or ''}"
        for nid, ch, vis, origin_left in nodes
    )
    redirect_part = ",".join(
        f"{k}>{(redirects or {}).get(k) or ''}" for k in sorted(redirects or {})
    )
    register_part = ",".join(
        f"{k}>{'.'.join(str(ord(c)) for c in v[0]) if v[0] is not None else ''}@{v[1]}:{v[2]}"
        for k, v in sorted((registers or {}).items())
    )
    return f"{vv_part}\n{nodes_part}\n{redirect_part}\n{register_part}"


def state_hash(
    version: dict[str, int],
    nodes: list[tuple[str, str, bool, Optional[str]]],
    redirects: Optional[dict[str, Optional[str]]] = None,
    registers: Optional[dict[str, tuple]] = None,
) -> str:
    return hashlib.sha256(
        canonical_string(version, nodes, redirects, registers).encode("utf-8")
    ).hexdigest()


class RgaEngine:
    def __init__(self, actor_id: str, document_id: str = "default"):
        self.actor_id = actor_id
        self.document_id = document_id
        # id -> {char, visible, origin_left}
        self.nodes: dict[str, dict] = {}
        self.succ: dict[str, Optional[str]] = {}
        self.head: Optional[str] = None
        self.seen: set[str] = set()
        self.version: dict[str, int] = {}
        self.pending: dict[str, dict] = {}
        # 已压缩 tombstone -> 左侧最近幸存元素
        self.redirects: dict[str, Optional[str]] = {}
        # 文档级寄存器（标题、引用等）：key -> (value, actor_id, seq)，LWW
        self.registers: dict[str, tuple] = {}

    # ------------------------------------------------------------------ 读取

    def get_seq(self) -> int:
        return self.version.get(self.actor_id, 0)

    def get_version(self) -> dict[str, int]:
        return dict(self.version)

    def has(self, op_id: str) -> bool:
        """opId 已解析（seen 或被版本向量水位覆盖）。"""
        if op_id in self.seen:
            return True
        actor, seq = parse_op_id(op_id)
        return seq <= self.version.get(actor, 0)

    def get_all_nodes(self) -> list[dict]:
        out = []
        cur = self.head
        while cur is not None:
            node = self.nodes.get(cur)
            if node is None:
                break
            out.append({"id": cur, **node})
            cur = self.succ.get(cur)
        return out

    def get_visible_nodes(self) -> list[dict]:
        return [n for n in self.get_all_nodes() if n["visible"]]

    def get_text(self) -> str:
        return "".join(n["char"] for n in self.get_visible_nodes())

    def get_state_hash(self) -> str:
        nodes = [
            (n["id"], n["char"], n["visible"], n["origin_left"])
            for n in self.get_all_nodes()
        ]
        return state_hash(self.get_version(), nodes, dict(self.redirects), dict(self.registers))

    # ------------------------------------------------------------------ 本地操作

    def make_insert(self, char: str, origin_left: Optional[str]) -> dict:
        seq = self.get_seq() + 1
        op_id = make_op_id(self.actor_id, seq)
        deps = []
        if seq > 1:
            deps.append(make_op_id(self.actor_id, seq - 1))
        if origin_left:
            deps.append(origin_left)
        env = {
            "documentId": self.document_id,
            "actorId": self.actor_id,
            "seq": seq,
            "opId": op_id,
            "deps": deps,
            "payload": {"type": "insert", "nodeId": op_id, "char": char, "originLeft": origin_left},
        }
        self.apply(env)
        return env

    def local_insert(self, char: str, position: int) -> dict:
        visible = self.get_visible_nodes()
        if position <= 0:
            origin_left = None
        elif position > len(visible):
            origin_left = visible[-1]["id"]
        else:
            origin_left = visible[position - 1]["id"]
        return self.make_insert(char, origin_left)

    def local_delete(self, position: int) -> Optional[dict]:
        visible = self.get_visible_nodes()
        if position < 0 or position >= len(visible):
            return None
        return self.delete_by_id(visible[position]["id"])

    def delete_by_id(self, target_id: str) -> Optional[dict]:
        node = self.nodes.get(target_id)
        if node is None or not node["visible"]:
            return None
        seq = self.get_seq() + 1
        op_id = make_op_id(self.actor_id, seq)
        deps = [target_id]
        if seq > 1:
            deps.append(make_op_id(self.actor_id, seq - 1))
        env = {
            "documentId": self.document_id,
            "actorId": self.actor_id,
            "seq": seq,
            "opId": op_id,
            "deps": deps,
            "payload": {"type": "delete", "targetId": target_id},
        }
        self.apply(env)
        return env

    # ------------------------------------------------------------------ 寄存器与事务构造

    def build_op(self, payload: dict, extra_deps: Optional[list] = None) -> dict:
        """构造（但不应用）一个操作信封：供 TxBuilder 使用。"""
        seq = self.get_seq() + 1
        op_id = make_op_id(self.actor_id, seq)
        deps = list(extra_deps or [])
        if seq > 1:
            deps.append(make_op_id(self.actor_id, seq - 1))
        if payload["type"] == "insert":
            payload = {**payload, "nodeId": op_id}
        return {
            "documentId": self.document_id,
            "actorId": self.actor_id,
            "seq": seq,
            "opId": op_id,
            "deps": deps,
            "payload": payload,
        }

    def local_set_title(self, title: str) -> dict:
        env = self.build_op({"type": "set_title", "title": title})
        self.apply(env)
        return env

    def local_set_ref(self, ref_id: str, target_doc: Optional[str]) -> dict:
        env = self.build_op({"type": "set_ref", "refId": ref_id, "targetDoc": target_doc})
        self.apply(env)
        return env

    def get_title(self) -> str:
        entry = self.registers.get("__title__")
        return entry[0] if entry and entry[0] is not None else ""

    def get_refs(self) -> dict[str, Optional[str]]:
        return {k[4:]: v[0] for k, v in self.registers.items() if k.startswith("ref:")}

    # ------------------------------------------------------------------ 应用

    def apply_resolved(self, env: dict, effective: bool) -> None:
        """由 TxManager 调用：应用事务已解析操作；effective=False 只占位。"""
        if env["opId"] in self.seen:
            return
        if effective:
            self._integrate(env)
        self.seen.add(env["opId"])
        self.version[env["actorId"]] = env["seq"]
        self._drain_pending()


    def apply(self, env: dict) -> tuple[str, list[str]]:
        """
        返回 (status, released)：
        - duplicate：seen 或 seq 低于该 actor 水位
        - pending：依赖未齐
        - applied：已应用（released 含级联释放的 pending，按确定性顺序）
        """
        if env["opId"] in self.seen or env["seq"] <= self.version.get(env["actorId"], 0):
            return "duplicate", []
        self.pending[env["opId"]] = env
        released = self._drain_pending()
        status = "applied" if env["opId"] in released else "pending"
        return status, released

    def _drain_pending(self) -> list[str]:
        released = []
        while True:
            best = None
            for env in self.pending.values():
                if not all(self.has(d) for d in env["deps"]):
                    continue
                if best is None or (env["actorId"], env["seq"]) < (best["actorId"], best["seq"]):
                    best = env
            if best is None:
                break
            del self.pending[best["opId"]]
            self._integrate(best)
            self.seen.add(best["opId"])
            self.version[best["actorId"]] = best["seq"]
            released.append(best["opId"])
        return released

    def _resolve_left(self, origin_left: Optional[str]) -> Optional[str]:
        cur = origin_left
        guard = set()
        while cur is not None and cur not in self.nodes:
            if cur in guard:
                return None
            guard.add(cur)
            if cur not in self.redirects:
                return None
            cur = self.redirects[cur]
        return cur

    def _set_register_lww(self, key: str, value: Optional[str], actor_id: str, seq: int) -> None:
        cur = self.registers.get(key)
        if cur and (cur[1] > actor_id or (cur[1] == actor_id and cur[2] >= seq)):
            return
        self.registers[key] = (value, actor_id, seq)

    def _integrate(self, env: dict) -> None:
        payload = env["payload"]
        ptype = payload["type"]
        if ptype == "insert":
            node_id = payload["nodeId"]
            if node_id in self.nodes:
                return
            self.nodes[node_id] = {
                "char": payload["char"],
                "visible": True,
                "origin_left": payload.get("originLeft"),
            }
            prev = self._resolve_left(payload.get("originLeft"))
            nxt = self.succ.get(prev) if prev else self.head
            while nxt is not None and compare_ids(nxt, node_id) > 0:
                prev = nxt
                nxt = self.succ.get(nxt)
            if prev:
                self.succ[prev] = node_id
            else:
                self.head = node_id
            self.succ[node_id] = nxt
        elif ptype == "delete":
            target = self.nodes.get(payload["targetId"])
            if target is not None:
                target["visible"] = False
        elif ptype == "set_title":
            self._set_register_lww("__title__", payload["title"], env["actorId"], env["seq"])
        elif ptype == "set_ref":
            self._set_register_lww(f"ref:{payload['refId']}", payload.get("targetDoc"), env["actorId"], env["seq"])
        # tx_cancel：引擎层无效果（由 TxManager 处理成员 no-op）

    # ------------------------------------------------------------------ 光标锚定

    def anchor_for_position(self, position: int) -> Optional[str]:
        visible = self.get_visible_nodes()
        if position <= 0 or not visible:
            return None
        if position > len(visible):
            return visible[-1]["id"]
        return visible[position - 1]["id"]

    def cursor_position(self, anchor_id: Optional[str]) -> int:
        """锚点被删时确定性向文档头移动到最近可见元素之后。"""
        if anchor_id is None or anchor_id not in self.nodes:
            return 0
        visible_before = 0
        cur = self.head
        while cur is not None:
            node = self.nodes.get(cur)
            if node is None:
                break
            if cur == anchor_id:
                return visible_before + 1 if node["visible"] else visible_before
            if node["visible"]:
                visible_before += 1
            cur = self.succ.get(cur)
        return 0

    # ------------------------------------------------------------------ 快照

    def export_snapshot(self) -> dict:
        version = self.get_version()
        nodes = [
            [n["id"], n["char"], n["visible"], n["origin_left"]]
            for n in self.get_all_nodes()
        ]
        redirects = dict(self.redirects)
        registers = {k: [v[0], v[1], v[2]] for k, v in self.registers.items()}
        return {
            "documentId": self.document_id,
            "version": version,
            "nodes": nodes,
            "redirects": redirects,
            "registers": registers,
            "hash": state_hash(
                version,
                [tuple(n) for n in nodes],
                redirects,
                {k: tuple(v) for k, v in registers.items()},
            ),
        }

    def import_snapshot(self, snapshot: dict) -> None:
        version = dict(snapshot["version"])
        redirects = dict(snapshot.get("redirects") or {})
        registers = {k: tuple(v) for k, v in (snapshot.get("registers") or {}).items()}
        nodes = [tuple(n) for n in snapshot["nodes"]]
        expected = state_hash(version, nodes, redirects, registers)
        if expected != snapshot["hash"]:
            raise ValueError(
                f"snapshot hash mismatch: expected {expected}, got {snapshot['hash']}"
            )
        self.nodes.clear()
        self.succ.clear()
        self.pending.clear()
        self.seen = {n[0] for n in nodes}
        self.version = dict(version)
        self.redirects = dict(redirects)
        self.registers = dict(registers)
        self.head = None
        prev = None
        for nid, char, visible, origin_left in nodes:
            self.nodes[nid] = {"char": char, "visible": visible, "origin_left": origin_left}
            if prev is None:
                self.head = nid
            else:
                self.succ[prev] = nid
            self.succ[nid] = None
            prev = nid

    # ------------------------------------------------------------------ 压缩

    def remove_tombstones(self, ids: list[str]) -> None:
        """物理移除 tombstone；记录 redirect 保证后续引用位置确定性一致。"""
        id_set = set(ids)
        all_nodes = self.get_all_nodes()
        last_kept: Optional[str] = None
        for n in all_nodes:
            if n["id"] in id_set:
                self.redirects[n["id"]] = last_kept
            else:
                last_kept = n["id"]
        kept = [n for n in all_nodes if n["id"] not in id_set]
        for nid in id_set:
            self.nodes.pop(nid, None)
            self.succ.pop(nid, None)
        self.head = kept[0]["id"] if kept else None
        for i, n in enumerate(kept):
            self.succ[n["id"]] = kept[i + 1]["id"] if i + 1 < len(kept) else None
