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


def _encode_text(s: Optional[str]) -> str:
    return "" if s is None else ".".join(str(ord(c)) for c in s)


def canonical_string(
    version: dict[str, int],
    nodes: list[tuple[str, str, bool, Optional[str]]],
    redirects: Optional[dict[str, Optional[str]]] = None,
    registers: Optional[dict[str, tuple]] = None,
    comments: Optional[dict] = None,
    suggestions: Optional[dict] = None,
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
        f"{k}>{_encode_text(v[0])}@{v[1]}:{v[2]}"
        for k, v in sorted((registers or {}).items())
    )
    comment_part = ",".join(
        f"{k}>{v[0] or ''},{v[1] or ''},{_encode_text(v[2])},{v[3]},{v[4]}:{v[5]}"
        for k, v in sorted((comments or {}).items())
    )
    suggestion_part = ",".join(
        f"{k}>{v[0] or ''},{v[1] or ''},{v[2] or ''},{_encode_text(v[3])},{v[4]},{v[5]}:{v[6]},{v[7]}"
        for k, v in sorted((suggestions or {}).items())
    )
    return f"{vv_part}\n{nodes_part}\n{redirect_part}\n{register_part}\n{comment_part}\n{suggestion_part}"


def state_hash(
    version: dict[str, int],
    nodes: list[tuple[str, str, bool, Optional[str]]],
    redirects: Optional[dict[str, Optional[str]]] = None,
    registers: Optional[dict[str, tuple]] = None,
    comments: Optional[dict] = None,
    suggestions: Optional[dict] = None,
) -> str:
    return hashlib.sha256(
        canonical_string(version, nodes, redirects, registers, comments, suggestions).encode("utf-8")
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
        # 评论：comment_id（= opId）→ dict
        self.comments: dict[str, dict] = {}
        # 建议：suggestion_id（= opId）→ dict
        self.suggestions: dict[str, dict] = {}
        # 接受/反对事件：suggestion_id → (actor_id, seq)
        self.accepts: dict[str, tuple] = {}
        self.rejects: dict[str, tuple] = {}

    # ------------------------------------------------------------------ 读取

    def get_seq(self) -> int:
        return self.version.get(self.actor_id, 0)

    def get_version(self) -> dict[str, int]:
        return dict(self.version)

    def has(self, op_id: str) -> bool:
        """opId/元素 ID 已解析（seen、版本向量水位覆盖，或元素已存在）。"""
        if op_id in self.seen or op_id in self.nodes:
            return True
        actor, seq = parse_op_id(op_id)
        # 版本向量只覆盖 seq >= 1（seq=0 的共享节点 id 不得被水位误判为已覆盖）
        return seq >= 1 and seq <= self.version.get(actor, 0)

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
        return state_hash(
            self.get_version(),
            nodes,
            dict(self.redirects),
            dict(self.registers),
            self.get_comment_entries(),
            self.get_suggestion_entries(),
        )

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
        if payload["type"] == "insert" and not payload.get("nodeId"):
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

    # ------------------------------------------------------------------ 评论与建议

    def local_add_comment(self, anchor_start: Optional[str], anchor_end: Optional[str], text: str) -> dict:
        seq = self.get_seq() + 1
        comment_id = make_op_id(self.actor_id, seq)
        deps = [x for x in (anchor_start, anchor_end) if x]
        env = self.build_op(
            {"type": "add_comment", "commentId": comment_id, "anchorStart": anchor_start,
             "anchorEnd": anchor_end, "text": text},
            deps,
        )
        self.apply(env)
        return env

    def local_resolve_comment(self, comment_id: str) -> Optional[dict]:
        if comment_id not in self.comments:
            return None
        env = self.build_op({"type": "resolve_comment", "commentId": comment_id}, [comment_id])
        self.apply(env)
        return env

    def local_propose(self, anchor_start: Optional[str], anchor_end: Optional[str], replacement: str) -> dict:
        seq = self.get_seq() + 1
        suggestion_id = make_op_id(self.actor_id, seq)
        # leftOf：anchorStart 在链表中的直接前驱（含 tombstone）
        left_of = None
        if anchor_start is not None:
            cur = self.head
            prev = None
            while cur is not None:
                if cur == anchor_start:
                    left_of = prev
                    break
                prev = cur
                cur = self.succ.get(cur)
        deps = [x for x in (anchor_start, anchor_end) if x]
        env = self.build_op(
            {"type": "propose_suggestion", "suggestionId": suggestion_id,
             "anchorStart": anchor_start, "anchorEnd": anchor_end,
             "leftOf": left_of, "replacement": replacement},
            deps,
        )
        self.apply(env)
        return env

    def local_reject(self, suggestion_id: str) -> Optional[dict]:
        if suggestion_id not in self.suggestions:
            return None
        env = self.build_op({"type": "reject_suggestion", "suggestionId": suggestion_id}, [suggestion_id])
        self.apply(env)
        return env

    def get_suggestion(self, suggestion_id: str) -> Optional[dict]:
        return self.suggestions.get(suggestion_id)

    def visible_ids_in_range(self, anchor_start: Optional[str], anchor_end: Optional[str]) -> list[str]:
        out = []
        cur = self.head
        in_range = anchor_start is None
        while cur is not None:
            node = self.nodes.get(cur)
            if node is None:
                break
            if cur == anchor_start:
                in_range = True
            if in_range and node["visible"]:
                out.append(cur)
            if cur == anchor_end:
                break
            cur = self.succ.get(cur)
        return out

    def _resolve_anchor_range(self, anchor_start: Optional[str], anchor_end: Optional[str]) -> dict:
        all_nodes = self.get_all_nodes()
        visible_idx = []
        total = 0
        for n in all_nodes:
            if n["visible"]:
                visible_idx.append(total)
                total += 1
            else:
                visible_idx.append(-1)

        def position_of(nid, fallback, is_start):
            if nid is None:
                return fallback
            if nid in self.nodes:
                return next(i for i, n in enumerate(all_nodes) if n["id"] == nid)
            r = self._resolve_left(nid)
            if r is None:
                return fallback
            idx = next(i for i, n in enumerate(all_nodes) if n["id"] == r)
            return idx + 1 if is_start else idx

        def is_deleted(nid):
            if nid is None:
                return False
            if nid in self.nodes:
                return not self.nodes[nid]["visible"]
            return nid in self.redirects

        start_idx = position_of(anchor_start, 0, True)
        end_idx = position_of(anchor_end, len(all_nodes) - 1, False)
        start_pos = total
        for i in range(max(0, start_idx), len(all_nodes)):
            if visible_idx[i] >= 0:
                start_pos = visible_idx[i]
                break
        end_pos = 0
        for i in range(min(end_idx, len(all_nodes) - 1), -1, -1):
            if visible_idx[i] >= 0:
                end_pos = visible_idx[i] + 1
                break
        return {
            "startPos": start_pos,
            "endPos": end_pos,
            "empty": start_pos >= end_pos,
            "anchorsDeleted": is_deleted(anchor_start) or is_deleted(anchor_end),
        }

    def get_comment_state(self, comment_id: str) -> Optional[dict]:
        c = self.comments.get(comment_id)
        if c is None:
            return None
        r = self._resolve_anchor_range(c["anchorStart"], c["anchorEnd"])
        if c["resolvedBy"]:
            status = "resolved"
        elif r["empty"] and r["anchorsDeleted"]:
            status = "orphaned"
        else:
            status = "open"
        end_pos = max(r["startPos"], r["endPos"])
        return {
            "commentId": comment_id,
            "anchorStart": c["anchorStart"],
            "anchorEnd": c["anchorEnd"],
            "text": c["text"],
            "authorId": c["authorId"],
            "status": status,
            "startPos": r["startPos"],
            "endPos": end_pos,
            "quote": self.get_text()[r["startPos"]:end_pos],
        }

    def list_comments(self) -> list[dict]:
        return [s for s in (self.get_comment_state(cid) for cid in sorted(self.comments)) if s]

    def get_suggestion_status(self, suggestion_id: str) -> str:
        acc = self.accepts.get(suggestion_id)
        rej = self.rejects.get(suggestion_id)
        if not acc and not rej:
            return "pending"
        if acc and (not rej or (acc[0], acc[1]) >= (rej[0], rej[1])):
            return "accepted"
        return "rejected"

    def get_suggestion_state(self, suggestion_id: str) -> Optional[dict]:
        s = self.suggestions.get(suggestion_id)
        if s is None:
            return None
        r = self._resolve_anchor_range(s["anchorStart"], s["anchorEnd"])
        end_pos = max(r["startPos"], r["endPos"])
        return {
            "suggestionId": suggestion_id,
            "anchorStart": s["anchorStart"],
            "anchorEnd": s["anchorEnd"],
            "leftOf": s["leftOf"],
            "replacement": s["replacement"],
            "authorId": s["authorId"],
            "status": self.get_suggestion_status(suggestion_id),
            "startPos": r["startPos"],
            "endPos": end_pos,
            "quote": self.get_text()[r["startPos"]:end_pos],
        }

    def list_suggestions(self) -> list[dict]:
        return [s for s in (self.get_suggestion_state(sid) for sid in sorted(self.suggestions)) if s]

    def get_comment_entries(self) -> dict:
        return {
            cid: [c["anchorStart"], c["anchorEnd"], c["text"], c["authorId"],
                  (c["resolvedBy"] or ("", 0))[0], (c["resolvedBy"] or ("", 0))[1]]
            for cid, c in self.comments.items()
        }

    def get_suggestion_entries(self) -> dict:
        out = {}
        for sid, s in self.suggestions.items():
            status = self.get_suggestion_status(sid)
            by = self.accepts.get(sid) if status == "accepted" else self.rejects.get(sid) if status == "rejected" else ("", 0)
            out[sid] = [s["anchorStart"], s["anchorEnd"], s["leftOf"], s["replacement"], s["authorId"], by[0], by[1], status]
        return out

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
        elif ptype == "add_comment":
            cid = payload["commentId"]
            if cid not in self.comments:
                self.comments[cid] = {
                    "anchorStart": payload.get("anchorStart"),
                    "anchorEnd": payload.get("anchorEnd"),
                    "text": payload["text"],
                    "authorId": env["actorId"],
                    "resolvedBy": None,
                }
        elif ptype == "resolve_comment":
            c = self.comments.get(payload["commentId"])
            if c is not None:
                c["resolvedBy"] = self._max_actor_seq(c["resolvedBy"], (env["actorId"], env["seq"]))
        elif ptype == "propose_suggestion":
            sid = payload["suggestionId"]
            if sid not in self.suggestions:
                self.suggestions[sid] = {
                    "anchorStart": payload.get("anchorStart"),
                    "anchorEnd": payload.get("anchorEnd"),
                    "leftOf": payload.get("leftOf"),
                    "replacement": payload["replacement"],
                    "authorId": env["actorId"],
                }
        elif ptype == "accept_suggestion":
            sid = payload["suggestionId"]
            self.accepts[sid] = self._max_actor_seq(self.accepts.get(sid), (env["actorId"], env["seq"]))
        elif ptype == "reject_suggestion":
            sid = payload["suggestionId"]
            self.rejects[sid] = self._max_actor_seq(self.rejects.get(sid), (env["actorId"], env["seq"]))
        # tx_cancel：引擎层无效果（由 TxManager 处理成员 no-op）

    @staticmethod
    def _max_actor_seq(cur: Optional[tuple], nxt: tuple) -> tuple:
        if cur is None or (nxt[0], nxt[1]) > (cur[0], cur[1]):
            return nxt
        return cur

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
        comments = self.get_comment_entries()
        suggestions = self.get_suggestion_entries()
        return {
            "documentId": self.document_id,
            "version": version,
            "nodes": nodes,
            "redirects": redirects,
            "registers": registers,
            "comments": comments,
            "suggestions": suggestions,
            "hash": state_hash(
                version,
                [tuple(n) for n in nodes],
                redirects,
                {k: tuple(v) for k, v in registers.items()},
                comments,
                suggestions,
            ),
        }

    def import_snapshot(self, snapshot: dict) -> None:
        version = dict(snapshot["version"])
        redirects = dict(snapshot.get("redirects") or {})
        registers = {k: tuple(v) for k, v in (snapshot.get("registers") or {}).items()}
        comments = {k: list(v) for k, v in (snapshot.get("comments") or {}).items()}
        suggestions = {k: list(v) for k, v in (snapshot.get("suggestions") or {}).items()}
        nodes = [tuple(n) for n in snapshot["nodes"]]
        expected = state_hash(version, nodes, redirects, registers, comments, suggestions)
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
        self.comments = {
            cid: {
                "anchorStart": v[0],
                "anchorEnd": v[1],
                "text": v[2],
                "authorId": v[3],
                "resolvedBy": (v[4], v[5]) if v[4] else None,
            }
            for cid, v in comments.items()
        }
        self.suggestions = {
            sid: {
                "anchorStart": v[0],
                "anchorEnd": v[1],
                "leftOf": v[2],
                "replacement": v[3],
                "authorId": v[4],
            }
            for sid, v in suggestions.items()
        }
        self.accepts = {sid: (v[5], v[6]) for sid, v in suggestions.items() if v[7] == "accepted"}
        self.rejects = {sid: (v[5], v[6]) for sid, v in suggestions.items() if v[7] == "rejected"}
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
