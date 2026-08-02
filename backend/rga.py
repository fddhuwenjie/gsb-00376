"""Reference RGA (Replicated Growable Array) CRDT engine.

This is the *authoritative* implementation.  ``frontend/src/crdt/rga.ts`` is a
faithful port so that both ends compute identical text, version vectors and
hashes for any set of operations, regardless of delivery order.

Model
-----
The document is a tree.  Every element's parent is the element it was inserted
after (its ``originLeft``); the virtual root is HEAD.  Document order is the
pre-order DFS traversal where sibling elements sharing the same parent are
visited by :func:`compare_ids` **descending** (higher id first / leftmost).

Because the parent link and the sibling ordering are fixed properties of each
element, the traversal is identical on every replica that has integrated the
same set of operations — this is what makes RGA order-independent and
convergent.

Key properties implemented here:

* **Deterministic integration** via the tree + DFS ordering above.
* **Pending buffer.**  An op whose dependencies are not yet integrated waits in
  ``pending`` and is released once every dep arrives.  Covers reordering,
  delete-before-insert and reconnect replay.
* **Idempotent / dedup.**  ``opId`` integration is idempotent; replays and
  duplicates never insert a character twice.
* **Tombstones.**  Deletes only flip ``visible`` off, keeping the element so
  late inserts anchored to it still resolve.
* **Version vector + hash.**  Two replicas with the same op set have identical
  ``version_vector`` and ``state_hash``.
* **Snapshot / compaction.**  Tombstones are physically dropped only when the
  compaction watermark proves every known actor has observed the delete.
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Set

from envelope import ElemId, Envelope, compare_ids

# A sentinel origin meaning "start of document".
HEAD: ElemId = ""


@dataclass
class Element:
    id: ElemId
    char: str
    origin_left: Optional[ElemId]
    visible: bool = True
    deleted: bool = False


class RGA:
    """Order-independent RGA replica (tree + DFS model)."""

    def __init__(self) -> None:
        self._by_id: Dict[ElemId, Element] = {}
        # parent id ("" == HEAD) -> child ids, kept sorted (higher id first).
        self._children: Dict[ElemId, List[ElemId]] = {HEAD: []}
        # opId -> True for every integrated op (insert AND delete) for dedup.
        self._applied: Dict[ElemId, bool] = {}
        # version vector: actor -> highest seq integrated.
        self._version: Dict[str, int] = {}
        # ops waiting on unmet dependencies, keyed by their own opId.
        self._pending: Dict[ElemId, Envelope] = {}
        # deletes that arrived before their target insert: target -> True.
        self._orphan_deletes: Dict[ElemId, bool] = {}
        # cached DFS order; invalidated on structural change.
        self._order_cache: Optional[List[Element]] = None

    # ------------------------------------------------------------------ core

    def has_applied(self, op_id: ElemId) -> bool:
        return op_id in self._applied

    def apply(self, env: Envelope) -> bool:
        """Integrate an envelope. Returns True if the document changed.
        Idempotent for duplicates/replays."""
        changed = self._apply_one(env)
        drained = self._drain_pending()
        return changed or drained

    def _deps_met(self, env: Envelope) -> bool:
        for dep in env.deps:
            if dep and dep not in self._by_id:
                return False
        return True

    def _apply_one(self, env: Envelope) -> bool:
        if env.op_id in self._applied:
            return False  # global dedup

        if not self._deps_met(env):
            self._pending[env.op_id] = env
            return False

        if env.op_type == "insert":
            self._integrate_insert(env)
        elif env.op_type == "delete":
            self._integrate_delete(env)
        else:
            raise ValueError(f"unknown op type {env.op_type!r}")

        self._applied[env.op_id] = True
        self._bump_version(env.actor_id, env.seq)
        self._pending.pop(env.op_id, None)
        return True

    def _drain_pending(self) -> bool:
        changed = False
        progress = True
        while progress:
            progress = False
            for op_id in list(self._pending.keys()):
                env = self._pending.get(op_id)
                if env is None:
                    continue
                if self._deps_met(env):
                    if self._apply_one(env):
                        changed = True
                        progress = True
        return changed

    # ------------------------------------------------------------- integrate

    def _integrate_insert(self, env: Envelope) -> None:
        elem_id = env.op_id
        origin_left = env.payload.get("originLeft") or None
        char = env.payload.get("char", "")

        element = Element(
            id=elem_id,
            char=char,
            origin_left=origin_left,
            visible=True,
        )
        if self._orphan_deletes.pop(elem_id, None):
            element.visible = False
            element.deleted = True

        self._by_id[elem_id] = element
        parent = origin_left if origin_left else HEAD
        self._insert_child(parent, elem_id)
        self._order_cache = None

    def _insert_child(self, parent: ElemId, child: ElemId) -> None:
        siblings = self._children.setdefault(parent, [])
        # keep siblings ordered by compare_ids descending (higher id first).
        pos = 0
        while pos < len(siblings) and compare_ids(siblings[pos], child) > 0:
            pos += 1
        siblings.insert(pos, child)
        self._children.setdefault(child, [])

    def _integrate_delete(self, env: Envelope) -> None:
        target = env.payload.get("target")
        element = self._by_id.get(target)
        if element is None:
            self._orphan_deletes[target] = True
            return
        if element.visible:
            element.visible = False
            element.deleted = True
            self._order_cache = None
        else:
            element.deleted = True

    def _bump_version(self, actor_id: str, seq: int) -> None:
        if seq > self._version.get(actor_id, 0):
            self._version[actor_id] = seq

    # ------------------------------------------------------------- ordering

    def _ordered(self) -> List[Element]:
        if self._order_cache is not None:
            return self._order_cache
        result: List[Element] = []
        # iterative pre-order DFS from HEAD.
        stack: List[ElemId] = list(reversed(self._children.get(HEAD, [])))
        while stack:
            cur = stack.pop()
            elem = self._by_id.get(cur)
            if elem is None:
                continue
            result.append(elem)
            kids = self._children.get(cur, [])
            for k in reversed(kids):
                stack.append(k)
        self._order_cache = result
        return result

    # ---------------------------------------------------------------- reads

    def text(self) -> str:
        return "".join(e.char for e in self._ordered() if e.visible)

    def visible_ids(self) -> List[ElemId]:
        return [e.id for e in self._ordered() if e.visible]

    def ordered_elements(self) -> List[Dict[str, Any]]:
        """Document-ordered view of every element (incl. tombstones) as plain
        dicts.  Used by the review layer to resolve comment/suggestion anchors
        against stable element ids independently of delivery order."""
        return [
            {"id": e.id, "char": e.char, "visible": e.visible}
            for e in self._ordered()
        ]

    def has_element(self, elem_id: ElemId) -> bool:
        return elem_id in self._by_id

    def is_visible(self, elem_id: ElemId) -> bool:
        e = self._by_id.get(elem_id)
        return bool(e and e.visible)

    @property
    def version_vector(self) -> Dict[str, int]:
        return dict(self._version)

    def pending_count(self) -> int:
        return len(self._pending)

    def state_hash(self) -> str:
        """Verifiable hash over the ordered element list (incl. tombstones)."""
        h = hashlib.sha256()
        for e in self._ordered():
            h.update(e.id.encode("utf-8"))
            h.update(b"\x01" if e.visible else b"\x00")
            h.update(e.char.encode("utf-8"))
            h.update(b"|")
        return h.hexdigest()

    # ------------------------------------------------------------ cursors

    def anchor_for_index(self, index: int) -> Optional[ElemId]:
        """Map a visible caret index to the element id it anchors to."""
        visible = [e for e in self._ordered() if e.visible]
        if not visible:
            return None
        if index <= 0:
            return visible[0].id
        if index >= len(visible):
            return visible[-1].id
        return visible[index].id

    def resolve_cursor(self, anchor: Optional[ElemId]) -> int:
        """Resolve a cursor anchor to a visible index.

        If the anchored element was deleted, move deterministically to the
        nearest visible element: prefer the next visible element to the right,
        else the nearest to the left, else 0."""
        if not anchor or anchor not in self._by_id:
            return 0
        ordered = self._ordered()
        idx = next((i for i, e in enumerate(ordered) if e.id == anchor), -1)
        if idx < 0:
            return 0
        if ordered[idx].visible:
            return self._visible_index_at(ordered, idx)
        for j in range(idx + 1, len(ordered)):
            if ordered[j].visible:
                return self._visible_index_at(ordered, j)
        for j in range(idx - 1, -1, -1):
            if ordered[j].visible:
                return self._visible_index_at(ordered, j) + 1
        return 0

    @staticmethod
    def _visible_index_at(ordered: List[Element], idx: int) -> int:
        return sum(1 for e in ordered[:idx] if e.visible)

    # ---------------------------------------------------------- snapshots

    def snapshot(self) -> Dict[str, Any]:
        """Serialise full replica state (including tombstones) in document
        order so it can be rehydrated deterministically."""
        return {
            "elements": [
                {
                    "id": e.id,
                    "char": e.char,
                    "originLeft": e.origin_left,
                    "visible": e.visible,
                    "deleted": e.deleted,
                }
                for e in self._ordered()
            ],
            "versionVector": dict(self._version),
            "hash": self.state_hash(),
        }

    @staticmethod
    def from_snapshot(snap: Dict[str, Any]) -> "RGA":
        rga = RGA()
        for ed in snap.get("elements", []):
            elem = Element(
                id=ed["id"],
                char=ed["char"],
                origin_left=ed.get("originLeft") or None,
                visible=ed.get("visible", True),
                deleted=ed.get("deleted", False),
            )
            rga._by_id[elem.id] = elem
            parent = elem.origin_left if elem.origin_left else HEAD
            rga._children.setdefault(parent, []).append(elem.id)
            rga._children.setdefault(elem.id, [])
            rga._applied[elem.id] = True
        rga._version = dict(snap.get("versionVector", {}))
        rga._order_cache = None
        return rga

    def compact(self, watermark: Dict[str, int], keep_ids: Optional[Set[ElemId]] = None) -> int:
        """Physically remove tombstones every known actor has observed.

        A tombstone element created by actor ``A`` at seq ``s`` may be dropped
        only when ``watermark[A] >= s`` (the confirmation watermark proves the
        element — and therefore any delete of it — is durable and known to all
        actors) AND it is not referenced as a live ``originLeft`` nor awaited by
        a pending op.  ``keep_ids`` pins additional tombstones that must survive
        compaction — e.g. elements still referenced by a comment / suggestion
        anchor, so an orphaned anchor stays explainable.  Returns the number of
        elements dropped.
        """
        if not self._by_id:
            return 0

        referenced = self._referenced_origins()
        keep = keep_ids or set()
        removed = 0
        for elem_id in list(self._by_id.keys()):
            elem = self._by_id[elem_id]
            if elem.visible:
                continue
            actor, seq = self._split(elem_id)
            if watermark.get(actor, 0) < seq:
                continue
            if elem_id in referenced or elem_id in keep:
                continue
            if self._children.get(elem_id):
                continue  # still has children anchored to it
            # detach from parent
            parent = elem.origin_left if elem.origin_left else HEAD
            if parent in self._children and elem_id in self._children[parent]:
                self._children[parent].remove(elem_id)
            self._children.pop(elem_id, None)
            del self._by_id[elem_id]
            removed += 1
        if removed:
            self._order_cache = None
        return removed

    def _referenced_origins(self) -> Set[ElemId]:
        refs: Set[ElemId] = set()
        for e in self._by_id.values():
            if e.visible and e.origin_left:
                refs.add(e.origin_left)
        for env in self._pending.values():
            for dep in env.deps:
                if dep:
                    refs.add(dep)
        return refs

    @staticmethod
    def _split(elem_id: ElemId):
        actor, _, seq = elem_id.rpartition(":")
        return actor, int(seq)
