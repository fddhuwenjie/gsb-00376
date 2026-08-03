"""CRDT core: RGA sequence, operation envelope, version vectors, atomic
multi-document transactions, content hashing, snapshots.

The same algorithm is implemented in TypeScript (frontend/src/crdt/rga.ts). The
two must stay byte-for-byte compatible for hashes to match.
"""
from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field, asdict
from typing import Any, Dict, List, Optional, Set, Tuple


# ---------------------------------------------------------------------------
# Identifier ordering (deterministic tie-breaker for concurrent inserts)
# ---------------------------------------------------------------------------
def compare_ids(a: str, b: str) -> int:
    """Order op/node ids lexicographically by actor then seq.

    Normal ids are ``actor:seq`` where ``seq`` is an integer. Suggestion-
    generated nodes use ``suggestion:<sid>#<index>``; their seq component is
    compared as an integer when both sides parse as one, otherwise
    lexicographically, so every replica orders them identically. This is the
    convergence tie-breaker for concurrent inserts.
    """
    aa, sa = a.split(":", 1)
    bb, sb = b.split(":", 1)
    if aa < bb:
        return -1
    if aa > bb:
        return 1
    try:
        return int(sa) - int(sb)
    except ValueError:
        if sa < sb:
            return -1
        if sa > sb:
            return 1
        return 0


def split_id(op_id: str) -> Tuple[str, int]:
    actor, seq_s = op_id.split(":", 1)
    return actor, int(seq_s)


def build_accept_transaction(
    doc: "Document",
    actor_id: str,
    seq_start: int,
    suggestion_id: str,
    accept_op_id: str,
) -> Tuple[List[Envelope], Envelope, int]:
    """Build the ordinary CRDT transaction that accepts a suggestion.

    Accepting a suggestion never edits the body directly; it produces a
    normal transaction consisting of:

    * one ``delete`` member per visible node currently in the suggestion's
      anchor range (idempotent -- re-deleting is a no-op);
    * one ``insert`` member per character of the replacement text, each
      tagged with ``suggestionId`` and ``acceptOpId`` so concurrent accepts
      render only the deterministic winner's text;
    * an ``accept_suggestion`` register member recording the winner;
    * a final ``tx_commit`` barrier.

    Returns ``(members, commit, next_seq)``.  The caller assigns real
    actor/seq values. This is shared by the server and (mirrored) by the
    client so every replica constructs an identical transaction.
    """
    sug = doc.suggestions.get(suggestion_id)
    members: List[Envelope] = []
    seq = seq_start
    doc_id = doc.document_id
    tx_id = accept_op_id

    if sug is not None and sug.get("status") != "rejected":
        anchor = doc.resolve_anchor(sug.get("startId"), sug.get("endId"))
        # Collect the visible node ids in the anchored range.
        to_delete: List[str] = []
        if anchor["state"] == "anchored":
            cur = anchor["startId"]
            while cur is not None:
                n = doc.rga.nodes.get(cur)
                if n is not None and doc.rga._node_rendered(n):
                    to_delete.append(cur)
                if cur == anchor["endId"]:
                    break
                cur = n.beforeId if n is not None else None
        # Delete members (idempotent).
        for target in to_delete:
            members.append(Envelope.make(
                doc_id, actor_id, seq,
                {"type": "delete", "targetId": target},
                deps=[target], transaction_id=tx_id,
            ))
            seq += 1
        # Replacement inserts chain off the predecessor of the first deleted
        # node (the node before the range), or the head if none.
        replacement = sug.get("replacement", "") or ""
        after_id: Optional[str] = None
        if to_delete:
            first = doc.rga.nodes.get(to_delete[0])
            after_id = first.afterId if first is not None else None
        for i, ch in enumerate(replacement):
            # Include the acceptOpId in the node id so concurrent/duplicate
            # accepts each wire their own replacement nodes. The deterministic
            # winner is chosen by accepted_winner (smallest acceptOpId); losers'
            # nodes stay wired but are invisible, so text is never duplicated
            # regardless of delivery order.
            node_op_id = f"suggestion:{suggestion_id}#{accept_op_id}#{i}"
            members.append(Envelope(
                documentId=doc_id,
                actorId=actor_id,
                seq=seq,
                opId=node_op_id,
                deps=[after_id] if after_id else [],
                transactionId=tx_id,
                payload={
                    "type": "insert",
                    "afterId": after_id,
                    "char": ch,
                    "suggestionId": suggestion_id,
                    "acceptOpId": accept_op_id,
                },
            ))
            after_id = node_op_id
            seq += 1

    # The accept register member records the winner deterministically.
    members.append(Envelope.make(
        doc_id, actor_id, seq,
        {
            "type": "accept_suggestion",
            "suggestionId": suggestion_id,
            "acceptOpId": accept_op_id,
        },
        deps=[m.opId for m in members],
        transaction_id=tx_id,
    ))
    seq += 1
    commit = Envelope.make(
        doc_id, actor_id, seq,
        {
            "type": "tx_commit",
            "transactionId": tx_id,
            "members": [
                {"documentId": m.documentId, "opId": m.opId} for m in members
            ],
            "docIds": [doc_id],
        },
        deps=[m.opId for m in members],
    )
    seq += 1
    return members, commit, seq


# ---------------------------------------------------------------------------
# Operation envelope
# ---------------------------------------------------------------------------
@dataclass
class Envelope:
    """Unified operation envelope used by every client and the server.

    Fields
    ------
    documentId: logical document the op applies to. For cross-document
                transactions a member op carries its own ``documentId`` while
                the ``tx_commit``/``tx_cancel`` envelopes are broadcast to
                every document in ``docIds``.
    actorId:    id of the originating client.
    seq:        monotonic per-actor sequence (1..N).
    opId:       globally unique id ``f"{actorId}:{seq}"``.
    deps:       list of opIds that must be observed before this op integrates.
    transactionId: optional id grouping several member envelopes into one
                atomic transaction. ``None`` for non-transactional ops.
    payload:    one of:
                * ``{"type": "insert", "afterId": ..., "char": ...}``
                * ``{"type": "delete", "targetId": ...}``
                * ``{"type": "set_title", "title": ...}``
                * ``{"type": "add_ref", "ref": ...}``
                * ``{"type": "remove_ref", "ref": ...}``
                * ``{"type": "tx_commit", "members": [...], "docIds": [...]}``
                * ``{"type": "tx_cancel", "members": [...], "docIds": [...]}``
    """

    documentId: str
    actorId: str
    seq: int
    opId: str
    deps: List[str] = field(default_factory=list)
    payload: Dict[str, Any] = field(default_factory=dict)
    transactionId: Optional[str] = None

    @staticmethod
    def make(
        document_id: str,
        actor_id: str,
        seq: int,
        payload: Dict[str, Any],
        deps: Optional[List[str]] = None,
        transaction_id: Optional[str] = None,
    ) -> "Envelope":
        return Envelope(
            documentId=document_id,
            actorId=actor_id,
            seq=seq,
            opId=f"{actor_id}:{seq}",
            deps=list(deps or []),
            payload=dict(payload),
            transactionId=transaction_id,
        )

    def to_dict(self) -> Dict[str, Any]:
        d = asdict(self)
        # Drop the transactionId key entirely when absent to keep the wire
        # format backwards-compatible with the previous envelope version.
        if d.get("transactionId") is None:
            d.pop("transactionId", None)
        return d

    @staticmethod
    def from_dict(d: Dict[str, Any]) -> "Envelope":
        return Envelope(
            documentId=d["documentId"],
            actorId=d["actorId"],
            seq=int(d["seq"]),
            opId=d["opId"],
            deps=list(d.get("deps") or []),
            payload=dict(d.get("payload") or {}),
            transactionId=d.get("transactionId"),
        )


# ---------------------------------------------------------------------------
# RGA sequence (linked list of nodes, tombstones supported)
# ---------------------------------------------------------------------------
@dataclass
class RGANode:
    id: str
    char: str
    visible: bool = True
    afterId: Optional[str] = None   # predecessor (left)
    beforeId: Optional[str] = None  # successor (right)
    transactionId: Optional[str] = None  # tx that created this node
    # When a delete is part of an open transaction the tombstone is held here
    # instead of flipping ``visible`` immediately, so cancelling the tx can
    # revert it. It takes effect (hides the node) only once that tx commits.
    deleteTransactionId: Optional[str] = None
    # When this node is replacement text produced by accepting a suggestion,
    # it carries the suggestionId and the id of the accept op that created
    # it. The node is only rendered when that accept is the deterministic
    # winner for the suggestion (see Document.accepted_winner).
    suggestionId: Optional[str] = None
    acceptOpId: Optional[str] = None


class RGA:
    """Replicated Growable Array.

    The list grows head -> ... -> tail following ``beforeId``.  ``afterId`` is
    the predecessor link and ``beforeId`` is the successor link (naming mirrors
    the original Python implementation).

    Transaction visibility is a *separate gate* from the delete tombstone
    (``visible``): a node is rendered only when it is not deleted **and** its
    transaction (if any) has been committed on this replica.  Nodes belonging
    to a not-yet-committed or cancelled transaction are still wired into the
    chain so that later inserts can anchor to them deterministically, but they
    are invisible until the transaction commits.
    """

    def __init__(self) -> None:
        self.nodes: Dict[str, RGANode] = {}
        self.head: Optional[str] = None
        self.tail: Optional[str] = None
        self.seen: set = set()
        self.deleted_by: Dict[str, str] = {}
        # Delete operations whose target insert has not arrived yet. When the
        # target node is later inserted it is immediately tombstoned, so a
        # delete that arrives before its insert still takes effect.
        self.pending_deletes: Dict[str, str] = {}  # targetId -> deleteOpId
        # Transaction visibility state on this replica.
        self.committed_tx: Set[str] = set()
        self.cancelled_tx: Set[str] = set()
        # suggestionId -> acceptOpId that deterministically wins concurrent
        # accepts. Only replacement nodes whose acceptOpId equals this winner
        # are rendered; losers' nodes stay wired but invisible so they never
        # duplicate text. Updated by Document when resolving accepts.
        self.accepted_winner: Dict[str, str] = {}

    # ----- transaction state ----------------------------------------------
    def is_committed(self, tx_id: Optional[str]) -> bool:
        return tx_id is None or tx_id in self.committed_tx

    def commit_transaction(self, tx_id: str) -> None:
        self.cancelled_tx.discard(tx_id)
        self.committed_tx.add(tx_id)

    def cancel_transaction(self, tx_id: str) -> None:
        self.committed_tx.discard(tx_id)
        self.cancelled_tx.add(tx_id)

    def _node_rendered(self, node: RGANode) -> bool:
        """A node contributes to visible text iff:

        * it is not a hard tombstone (``visible``);
        * its creation transaction (if any) is committed and not cancelled;
        * its deletion transaction (if any) is NOT committed.
        """
        if not node.visible:
            return False
        if node.transactionId is not None:
            if node.transactionId in self.cancelled_tx:
                return False
            if node.transactionId not in self.committed_tx:
                return False
        del_tx = node.deleteTransactionId
        if del_tx is not None:
            # A transactional delete hides the node only once its tx commits;
            # while the tx is open or cancelled the node stays visible.
            if del_tx in self.committed_tx and del_tx not in self.cancelled_tx:
                return False
        # Replacement text for an accepted suggestion is only visible when its
        # accept op is the deterministic winner; concurrent/old/late accepts
        # produce wired-but-invisible nodes so text is never duplicated.
        if node.suggestionId is not None and node.acceptOpId is not None:
            if self.accepted_winner.get(node.suggestionId) != node.acceptOpId:
                return False
        return True

    # ----- introspection ---------------------------------------------------
    def has(self, node_id: str) -> bool:
        return node_id in self.seen

    def iter_visible(self) -> List[RGANode]:
        out: List[RGANode] = []
        cur = self.head
        while cur is not None:
            n = self.nodes.get(cur)
            if n is None:
                break
            if self._node_rendered(n):
                out.append(n)
            cur = n.beforeId
        return out

    def iter_all(self) -> List[RGANode]:
        out: List[RGANode] = []
        cur = self.head
        while cur is not None:
            n = self.nodes.get(cur)
            if n is None:
                break
            out.append(n)
            cur = n.beforeId
        return out

    def visible_text(self) -> str:
        return "".join(n.char for n in self.iter_visible())

    def visible_count(self) -> int:
        return len(self.iter_visible())

    def position_of(self, node_id: str) -> int:
        pos = 0
        cur = self.head
        found = False
        while cur is not None:
            if cur == node_id:
                found = True
                break
            n = self.nodes[cur]
            if self._node_rendered(n):
                pos += 1
            cur = n.beforeId
        return pos if found else -1

    def node_at_position(self, position: int) -> Optional[RGANode]:
        idx = 0
        cur = self.head
        while cur is not None:
            n = self.nodes[cur]
            if self._node_rendered(n):
                if idx == position:
                    return n
                idx += 1
            cur = n.beforeId
        return None

    def anchor_after_position(self, position: int) -> Optional[str]:
        """Return the visible node immediately left of ``position``.

        ``None`` means "insert at the head".  ``position == len`` anchors at
        the tail.
        """
        if position <= 0:
            return None
        vis = self.iter_visible()
        if position >= len(vis):
            return vis[-1].id if vis else None
        return vis[position - 1].id

    # ----- local ops -------------------------------------------------------
    def local_insert(
        self,
        op_id: str,
        char: str,
        after_id: Optional[str],
        transaction_id: Optional[str] = None,
        suggestion_id: Optional[str] = None,
        accept_op_id: Optional[str] = None,
    ) -> None:
        if op_id in self.seen:
            return
        # If a delete for this node arrived earlier, the node must be born
        # already tombstoned so the delete still takes effect.
        born_deleted = op_id in self.pending_deletes
        node = RGANode(
            id=op_id,
            char=char,
            visible=not born_deleted,
            afterId=after_id,
            transactionId=transaction_id,
            suggestionId=suggestion_id,
            acceptOpId=accept_op_id,
        )
        self.nodes[op_id] = node
        self.seen.add(op_id)
        if born_deleted:
            self.deleted_by[op_id] = self.pending_deletes.pop(op_id)
        self._wire_insert(node, after_id)

    def local_delete(
        self,
        op_id: str,
        target_id: str,
        transaction_id: Optional[str] = None,
    ) -> bool:
        if op_id in self.seen:
            return False
        self.seen.add(op_id)
        node = self.nodes.get(target_id)
        if node is not None:
            if transaction_id is not None:
                # Defer the tombstone until the transaction commits. The node
                # stays visible while the tx is open so a cancellation reverts
                # the delete cleanly.
                node.deleteTransactionId = transaction_id
            elif node.visible:
                node.visible = False
                self.deleted_by[target_id] = op_id
            return True
        # Target insert has not arrived yet. Remember the delete so the node is
        # born tombstoned when it eventually integrates.
        self.pending_deletes[target_id] = op_id
        return True

    # ----- integration of a remote envelope --------------------------------
    def apply(self, env: Envelope) -> bool:
        if env.opId in self.seen:
            return False
        ptype = env.payload.get("type")
        if ptype == "insert":
            after_id = env.payload.get("afterId")
            if after_id is not None and after_id not in self.nodes:
                return False  # anchor not present -> must stay pending
            self.local_insert(
                env.opId,
                str(env.payload.get("char", "")),
                after_id,
                transaction_id=env.transactionId,
                suggestion_id=env.payload.get("suggestionId"),
                accept_op_id=env.payload.get("acceptOpId"),
            )
        elif ptype == "delete":
            target = env.payload.get("targetId")
            # The delete is always integrated (its opId is marked seen and the
            # version vector advanced). If the target node is missing we record
            # a pending delete; the missing insert itself stays buffered/pending
            # and will be tombstoned on arrival. If the target exists but is
            # already deleted this is a no-op but still integrated.
            self.local_delete(
                env.opId, target, transaction_id=env.transactionId,
            )
        elif ptype in ("set_title", "add_ref", "remove_ref", "tx_commit",
                       "tx_cancel", "add_comment", "delete_comment",
                       "add_suggestion", "accept_suggestion",
                       "reject_suggestion"):
            # These are handled by the Document layer (registers / transaction
            # barrier / comments & suggestions). RGA only tracks text nodes.
            self.seen.add(env.opId)
        else:
            raise ValueError(f"unknown payload type: {ptype}")
        return True

    def _wire_insert(self, node: RGANode, anchor: Optional[str]) -> None:
        if anchor is None or anchor not in self.nodes:
            self._insert_in_chain(node, None)
        else:
            self._insert_in_chain(node, anchor)

    def _insert_in_chain(self, node: RGANode, anchor: Optional[str]) -> None:
        if anchor is None:
            cur_id = self.head
            prev: Optional[RGANode] = None
        else:
            anchor_node = self.nodes[anchor]
            cur_id = anchor_node.beforeId
            prev = anchor_node

        while cur_id is not None:
            if compare_ids(cur_id, node.id) > 0:
                break
            prev = self.nodes[cur_id]
            cur_id = prev.beforeId

        if prev is None:
            node.beforeId = self.head
            if self.head is not None:
                self.nodes[self.head].afterId = node.id
            else:
                self.tail = node.id
            self.head = node.id
        else:
            node.afterId = prev.id
            node.beforeId = cur_id
            prev.beforeId = node.id
            if cur_id is not None:
                self.nodes[cur_id].afterId = node.id
            else:
                self.tail = node.id

    # ----- cursor anchoring ------------------------------------------------
    def resolve_cursor(self, anchor: Optional[str], direction: int = 1) -> int:
        """Resolve a cursor anchored to element id ``anchor`` to a position.

        If the anchor is missing/deleted (or physically removed by
        compaction) the cursor moves deterministically in ``direction``
        (1 = right/towards tail, -1 = left/towards head) to the nearest
        visible node.
        """
        if anchor is None:
            return 0
        node = self.nodes.get(anchor)
        if node is not None and self._node_rendered(node):
            return self.position_of(anchor) + 1

        # Try the preferred direction first, then the opposite so the cursor
        # always lands somewhere valid.
        if direction >= 0:
            pos = self._next_visible_position(anchor, node)
            if pos is not None:
                return pos
            pos = self._prev_visible_position(anchor, node)
            if pos is not None:
                return pos
        else:
            pos = self._prev_visible_position(anchor, node)
            if pos is not None:
                return pos
            pos = self._next_visible_position(anchor, node)
            if pos is not None:
                return pos
        return 0

    def _next_visible_position(
        self, anchor: str, node: Optional[RGANode]
    ) -> Optional[int]:
        # First visible node at or after the anchor (towards the tail).
        if node is not None:
            nxt = node.beforeId
        else:
            nxt = self._first_ge(anchor)
        while nxt is not None:
            n = self.nodes[nxt]
            if self._node_rendered(n):
                return self.position_of(nxt)
            nxt = n.beforeId
        return None

    def _prev_visible_position(
        self, anchor: str, node: Optional[RGANode]
    ) -> Optional[int]:
        # Last visible node before the anchor (towards the head); returns the
        # insertion position just after it.
        if node is not None:
            prv = node.afterId
        else:
            prv = self._last_lt(anchor)
        while prv is not None:
            p = self.nodes[prv]
            if self._node_rendered(p):
                return self.position_of(prv) + 1
            prv = p.afterId
        return None

    def _first_ge(self, anchor: str) -> Optional[str]:
        cur = self.head
        while cur is not None:
            if compare_ids(cur, anchor) >= 0:
                return cur
            cur = self.nodes[cur].beforeId
        return None

    def _last_lt(self, anchor: str) -> Optional[str]:
        """Last node whose id compares less than ``anchor`` (its predecessor
        in id order), used when the anchor has been compacted away."""
        last: Optional[str] = None
        cur = self.head
        while cur is not None:
            if compare_ids(cur, anchor) < 0:
                last = cur
            else:
                break
            cur = self.nodes[cur].beforeId
        return last

    # ----- snapshot / hashing ---------------------------------------------
    def snapshot(self) -> Dict[str, Any]:
        return {
            "head": self.head,
            "tail": self.tail,
            "committedTx": sorted(self.committed_tx),
            "cancelledTx": sorted(self.cancelled_tx),
            "acceptedWinner": dict(self.accepted_winner),
            "nodes": [
                {
                    "id": n.id,
                    "char": n.char,
                    "visible": n.visible,
                    "afterId": n.afterId,
                    "transactionId": n.transactionId,
                    "deleteTransactionId": n.deleteTransactionId,
                    "suggestionId": n.suggestionId,
                    "acceptOpId": n.acceptOpId,
                }
                for n in self.iter_all()
            ],
        }

    def load_snapshot(self, snap: Dict[str, Any]) -> Dict[str, bool]:
        """Load a snapshot. Returns ``{"visible": bool, "structure": bool}``
        indicating whether the recomputed hashes match the snapshot hashes."""
        self.nodes.clear()
        self.seen.clear()
        self.deleted_by.clear()
        self.pending_deletes.clear()
        self.committed_tx = set(snap.get("committedTx") or [])
        self.cancelled_tx = set(snap.get("cancelledTx") or [])
        self.accepted_winner = dict(snap.get("acceptedWinner") or {})
        prev_id: Optional[str] = None
        for raw in snap.get("nodes", []):
            node = RGANode(
                id=raw["id"],
                char=raw.get("char", ""),
                visible=bool(raw.get("visible", True)),
                afterId=raw.get("afterId"),
                beforeId=raw.get("beforeId"),
                transactionId=raw.get("transactionId"),
                deleteTransactionId=raw.get("deleteTransactionId"),
                suggestionId=raw.get("suggestionId"),
                acceptOpId=raw.get("acceptOpId"),
            )
            if node.afterId is None and prev_id is not None and prev_id != node.id:
                node.afterId = prev_id
            self.nodes[node.id] = node
            self.seen.add(node.id)
            if not node.visible:
                self.deleted_by[node.id] = f"snapshot:{node.id}"
            prev_id = node.id
        # Wire successor links from predecessor links.
        for n in self.nodes.values():
            n.beforeId = None
        for n in self.nodes.values():
            if n.afterId and n.afterId in self.nodes:
                self.nodes[n.afterId].beforeId = n.id
        # Determine head/tail from the persisted hints when valid, otherwise
        # derive them from the linked structure.
        head = snap.get("head")
        if head not in self.nodes:
            head = None
            for n in self.nodes.values():
                if n.afterId is None:
                    head = n.id
                    break
        tail = snap.get("tail")
        if tail not in self.nodes:
            tail = None
            for n in self.nodes.values():
                if n.beforeId is None:
                    tail = n.id
                    break
        self.head = head
        self.tail = tail

        result = {"visible": True, "structure": True}
        expected_visible = snap.get("visibleHash")
        if expected_visible is not None:
            result["visible"] = (self.visible_hash() == expected_visible)
        expected_structure = snap.get("structureHash")
        if expected_structure is not None:
            result["structure"] = (self.structure_hash() == expected_structure)
        return result

    def remove_node(self, node_id: str) -> None:
        """Physically splice a node out of the chain (used by compaction)."""
        node = self.nodes.get(node_id)
        if node is None:
            return
        a = node.afterId
        b = node.beforeId
        if a is not None and a in self.nodes:
            self.nodes[a].beforeId = b
        else:
            self.head = b
        if b is not None and b in self.nodes:
            self.nodes[b].afterId = a
        else:
            self.tail = a
        del self.nodes[node_id]
        self.seen.discard(node_id)
        self.deleted_by.pop(node_id, None)
        self.pending_deletes.pop(node_id, None)

    def structure_hash(self) -> str:
        parts = [f"{n.id}|{n.char}|{1 if n.visible else 0}" for n in self.iter_all()]
        # Include transaction visibility state so two replicas with identical
        # text but different commit/cancel sets never collide.
        parts.append("committed:" + ",".join(sorted(self.committed_tx)))
        parts.append("cancelled:" + ",".join(sorted(self.cancelled_tx)))
        return hashlib.sha256("\n".join(parts).encode("utf-8")).hexdigest()

    def visible_hash(self) -> str:
        parts = [f"{n.id}|{n.char}" for n in self.iter_visible()]
        return hashlib.sha256("\n".join(parts).encode("utf-8")).hexdigest()


# ---------------------------------------------------------------------------
# Version vector
# ---------------------------------------------------------------------------
class VersionVector:
    """Maps actor -> highest contiguous seq observed/integrated for that actor."""

    def __init__(self, initial: Optional[Dict[str, int]] = None) -> None:
        self.v: Dict[str, int] = dict(initial or {})

    def get(self, actor: str) -> int:
        return self.v.get(actor, 0)

    def observe(self, actor: str, seq: int) -> None:
        if seq > self.get(actor):
            self.v[actor] = seq

    def merge(self, other) -> None:
        for a, s in other.v.items():
            self.observe(a, s)

    def contains(self, env: Envelope) -> bool:
        return self.get(env.actorId) >= env.seq

    def dominates(self, other) -> bool:
        for a, s in other.v.items():
            if self.get(a) < s:
                return False
        return True

    def to_dict(self) -> Dict[str, int]:
        return dict(self.v)

    def copy(self) -> "VersionVector":
        return VersionVector(dict(self.v))

    def __repr__(self) -> str:
        return f"VV({self.v})"


# ---------------------------------------------------------------------------
# Dependency / readiness helpers
# ---------------------------------------------------------------------------
def deps_satisfied(deps: List[str], vv: VersionVector, rga: RGA) -> bool:
    for dep in deps:
        if ":" not in dep:
            continue
        actor, seq_s = dep.split(":", 1)
        try:
            seq = int(seq_s)
        except ValueError:
            continue
        if vv.get(actor) < seq:
            return False
    return True


def envelope_ready(env: Envelope, vv: VersionVector, rga: RGA) -> bool:
    ptype = env.payload.get("type")
    # A transaction barrier spans documents; its deps may reference members
    # that live in other documents and will never satisfy this replica's
    # version vector. Readiness is decided by Document._can_resolve_barrier
    # (every member declared for THIS document is integrated) rather than deps.
    if ptype in ("tx_commit", "tx_cancel"):
        return True
    if not deps_satisfied(env.deps, vv, rga):
        return False
    if ptype == "insert":
        after = env.payload.get("afterId")
        if after is not None and after not in rga.nodes:
            return False
        return True
    if ptype == "delete":
        # A delete never blocks on its target: if the target insert is missing
        # the delete is recorded as a pending delete and applied when the
        # insert arrives. Contiguous seq is the only ordering requirement.
        return True
    if ptype in ("set_title", "add_ref", "remove_ref",
                 "add_comment", "delete_comment",
                 "add_suggestion", "accept_suggestion", "reject_suggestion"):
        # Register operations have no structural dependency beyond deps.
        return True
    return False


# ---------------------------------------------------------------------------
# Document engine: buffers, pending queue, integration, compression
# ---------------------------------------------------------------------------
class Document:
    """In-memory CRDT document used by the server."""

    def __init__(self, document_id: str) -> None:
        self.document_id = document_id
        self.rga = RGA()
        self.vv = VersionVector()
        # buffers keyed by actor -> seq -> envelope (arrived but not yet
        # integrated because of gaps or missing deps)
        self.buffer: Dict[str, Dict[int, Envelope]] = {}
        self.pending: Dict[str, Envelope] = {}  # opId -> envelope
        self.log: List[Envelope] = []  # integrated envelopes in integration order
        self.log_by_id: Dict[str, Envelope] = {}
        self.compacted_frontier: Dict[str, int] = {}  # actor -> seq

        # --- atomic transactions -----------------------------------------
        # Members of an open transaction that have been integrated into the
        # RGA / staged into registers but whose commit/cancel barrier has not
        # arrived yet.  While open, the originating actor's contiguous drain
        # is held at the first member so that no later op can leapfrog the
        # barrier -- this guarantees every replica applies the transaction as
        # an atomic unit and never observes a half-applied state.
        self.open_tx_members: Dict[str, List[Envelope]] = {}  # txId -> members
        # actor -> txId whose barrier this actor is currently waiting on.
        self.actor_blocked_by: Dict[str, str] = {}
        # Resolved (committed/cancelled) transactions known to this document,
        # mapped to their resolved status so a replayed barrier is a no-op.
        self.resolved_tx: Dict[str, str] = {}

        # --- document-level registers ------------------------------------
        # Title is a last-writer-wins register keyed by (actor, seq) of the
        # set_title op that produced it. Only committed set_title ops win.
        self.title: str = ""
        self._title_ts: Tuple[str, int] = ("", 0)  # (actor, seq)
        # References are an add-wins set. A ref added by a committed add_ref
        # stays until a committed remove_ref with a greater/equal op ordering
        # removes it. Stored as ref -> adding opId for deterministic tie-break.
        self.refs: Dict[str, str] = {}
        self.refs_removed: Dict[str, str] = {}  # ref -> removing opId

        # --- comments & suggestions ------------------------------------
        # Comments and suggestions are keyed by their stable id (the opId of
        # the add_comment/add_suggestion envelope that created them). They are
        # grow-only sets with LWW-mutable fields; acceptance of a suggestion
        # is a compare-and-set that derives an ordinary CRDT transaction.
        self.comments: Dict[str, Dict[str, Any]] = {}
        self.suggestions: Dict[str, Dict[str, Any]] = {}
        # Suggestions whose text mutation has already been applied (keyed by
        # suggestion id) so duplicate/old/concurrent accepts never modify the
        # body text more than once.
        self.applied_suggestions: Set[str] = set()
        # Re-entrancy guard: while a barrier is pulling its own members out of
        # the buffer, member integration must not recursively drain (which
        # would re-enter the half-resolved barrier).
        self._integration_depth: int = 0

        # --- snapshot ----------------------------------------------------
        # Frozen snapshot captured at the instant of the last compaction. The
        # snapshot must reflect exactly ``snapshot_base_vv``: it is sent to
        # stale reconnecting clients together with every envelope integrated
        # afterwards, so capturing a *live* rga snapshot here would silently
        # include post-compaction operations that are also replayed as deltas
        # (duplicate characters) and produce a visibleHash/structureHash that
        # does not match the base state the client reconstructs.
        self.snapshot: Optional[Dict[str, Any]] = None
        self.snapshot_base_vv: Dict[str, int] = {}
        self.snapshot_visible_hash: Optional[str] = None
        self.snapshot_structure_hash: Optional[str] = None
        self.dirty = False

    # ----- receiving an operation from a client ----------------------------
    def receive(self, env: Envelope) -> Tuple[str, List[Envelope]]:
        """Ingest an envelope.

        Returns ``(status, newly_integrated)`` where ``status`` is one of
        ``"integrated"``, ``"buffered"`` or ``"duplicate"`` and
        ``newly_integrated`` lists every envelope that became integrated as a
        consequence of this call (the received envelope itself plus any
        previously buffered/pending envelopes whose gap or dependency was
        satisfied by it).  The caller uses this list to persist and broadcast
        envelopes that were buffered on arrival and only integrated later.
        """
        try:
            id_actor, id_seq = split_id(env.opId)
            standard_id = True
        except (ValueError, AttributeError):
            # Suggestion-generated replacement nodes use deterministic ids of
            # the form ``suggestion:<sid>#<accept>#<index>`` shared by every
            # replica. Their opId is non-standard, but their envelope seq still
            # participates in the actor's contiguous version-vector stream.
            standard_id = False
            id_actor, id_seq = env.actorId, env.seq
        # malformed opId / mismatched identity; treat as duplicate so client
        # does not resend it forever.
        if standard_id and (env.actorId != id_actor or env.seq != id_seq):
            return "duplicate", []
        # A tx_commit/tx_cancel barrier is fanned out to every document in its
        # ``docIds``. Accept it here when this document is one of its targets
        # even though the envelope's own documentId points at the origin doc,
        # and normalise it to this document for logging/dedup consistency.
        ptype = env.payload.get("type")
        if ptype in ("tx_commit", "tx_cancel"):
            affected = env.payload.get("docIds") or [env.documentId]
            if self.document_id not in affected:
                return "duplicate", []
            env.documentId = self.document_id
        elif env.documentId != self.document_id:
            return "duplicate", []
        if env.opId in self.log_by_id or env.opId in self.pending:
            return "duplicate", []

        actor_buf = self.buffer.setdefault(env.actorId, {})
        if env.seq in actor_buf:
            return "duplicate", []
        # seq may only advance; a seq at or below the watermark is a replay of
        # something already integrated -> duplicate.
        if env.seq <= self.vv.get(env.actorId):
            return "duplicate", []

        before = len(self.log)
        actor_buf[env.seq] = env
        self._drain_all()
        integrated_now = list(self.log[before:])

        if env.opId in self.log_by_id:
            return "integrated", integrated_now
        return "buffered", integrated_now

    def _drain_all(self) -> None:
        """Drain every actor's contiguous buffer and the pending queue until
        no further progress can be made."""
        progressed = True
        while progressed:
            progressed = False
            for actor in list(self.buffer.keys()):
                if self._drain_actor(actor):
                    progressed = True
            if self._release_pending():
                progressed = True

    def _drain_actor(self, actor: str) -> bool:
        actor_buf = self.buffer.get(actor, {})
        progressed = False
        while True:
            # If this actor has an open transaction, no later envelope (which
            # necessarily has a greater seq) may integrate before the matching
            # commit/cancel barrier. The barrier itself is the next envelope
            # the actor is waiting for; hold everything else so the transaction
            # becomes visible atomically on every replica at the same point.
            #
            # In a cross-document transaction some intervening seqs belong to
            # other documents and will never arrive here, so the barrier is
            # allowed to skip the contiguous gap once every member it declares
            # for THIS document has integrated.
            blocking_tx = self.actor_blocked_by.get(actor)
            next_seq = self.vv.get(actor) + 1
            env = actor_buf.get(next_seq)
            if env is None:
                # Cross-document case: the next contiguous seq belongs to
                # another document and never arrives. Look for a barrier in
                # the buffer whose local members are all present/integrable,
                # and let it pull those members through.
                barrier = self._find_ready_barrier(actor, actor_buf)
                if barrier is not None:
                    env = barrier
                else:
                    break
            if blocking_tx is not None:
                ptype = env.payload.get("type")
                is_barrier = (
                    ptype in ("tx_commit", "tx_cancel")
                    and env.payload.get("transactionId") == blocking_tx
                )
                is_same_tx_member = (
                    env.transactionId == blocking_tx
                )
                if not is_barrier and not is_same_tx_member:
                    # Wait for the barrier; do not pull anything further.
                    break
            del actor_buf[env.seq]
            if envelope_ready(env, self.vv, self.rga):
                integrated = self._integrate(env)
                if not integrated:
                    # A barrier that could not resolve parked itself in
                    # pending; the actor stays blocked until its members
                    # arrive and release it.
                    progressed = True
                    break
            else:
                self.pending[env.opId] = env
            progressed = True
            # a newly integrated op may unblock the pending queue; release any
            # pending ops whose deps are now satisfied before continuing.
            self._release_pending()
            # If the barrier just resolved the open transaction, loop again so
            # subsequent buffered envelopes for this actor can drain.
        return progressed

    def _find_barrier(
        self, actor_buf: Dict[int, Envelope], tx_id: str
    ) -> Optional[Envelope]:
        for seq in sorted(actor_buf.keys()):
            env = actor_buf[seq]
            ptype = env.payload.get("type")
            if ptype in ("tx_commit", "tx_cancel") and env.payload.get("transactionId") == tx_id:
                return env
        return None

    def _find_ready_barrier(
        self, actor: str, actor_buf: Dict[int, Envelope]
    ) -> Optional[Envelope]:
        """Find a buffered barrier that may skip a *cross-document* seq gap.

        The barrier may only be pulled out of order when every buffered
        envelope with a smaller seq from the same actor targets a *different*
        document (these seqs legitimately never arrive at this replica). It
        must never leapfrog earlier buffered envelopes that belong to this
        document -- those must drain contiguously first, otherwise the version
        vector would advance past them and they would be wrongly discarded as
        duplicates (breaking convergence under reverse delivery).
        """
        next_seq = self.vv.get(actor) + 1
        for seq in sorted(actor_buf.keys()):
            env = actor_buf[seq]
            ptype = env.payload.get("type")
            if ptype not in ("tx_commit", "tx_cancel"):
                continue
            tx_id = env.payload.get("transactionId") or env.opId
            declared_local = {
                m.get("opId")
                for m in (env.payload.get("members") or [])
                if isinstance(m, dict)
                and m.get("documentId") in (None, self.document_id)
            }
            declared_other_seqs: Set[int] = set()
            for member_ref in env.payload.get("members") or []:
                if not isinstance(member_ref, dict):
                    continue
                if member_ref.get("documentId") in (None, self.document_id):
                    continue
                try:
                    member_actor, member_seq = split_id(member_ref.get("opId", ""))
                except (ValueError, AttributeError):
                    continue
                if member_actor == actor:
                    declared_other_seqs.add(member_seq)
            # Ordinary operations for this document must drain contiguously.
            # Members of this same transaction may be skipped here because the
            # barrier will pull and integrate them in seq order below.
            gap_ok = True
            for gseq in range(next_seq, seq):
                g = actor_buf.get(gseq)
                if g is None:
                    # An absent sequence is safe to skip only when the barrier
                    # explicitly proves that sequence belongs to a member in
                    # another document. Otherwise it may simply be a delayed
                    # ordinary operation for this document.
                    if gseq not in declared_other_seqs:
                        gap_ok = False
                        break
                    continue
                if g.documentId != self.document_id:
                    continue
                is_local_member = (
                    g.transactionId == tx_id
                    and (not declared_local or g.opId in declared_local)
                )
                if not is_local_member:
                    gap_ok = False
                    break
            if not gap_ok:
                continue
            if ptype == "tx_cancel":
                return env
            members = self.open_tx_members.get(tx_id, [])
            have = {m.opId for m in members}
            buf_ids = {e.opId for e in actor_buf.values()}
            ready = True
            for m in env.payload.get("members") or []:
                if not isinstance(m, dict):
                    continue
                if m.get("documentId") not in (None, self.document_id):
                    continue
                op_id = m.get("opId")
                if op_id in have:
                    continue
                if op_id not in buf_ids and op_id not in self.pending:
                    ready = False
                    break
            if ready:
                return env
        return None

    def _release_pending(self) -> bool:
        progressed = False
        released = True
        while released:
            released = False
            # deterministic release order: actor id asc, then seq asc.
            # Suggestion replacement nodes use non-standard opIds
            # (``suggestion:<sid>#...``); sort them after standard ids by actor
            # bucket so the key never raises.
            def _key(k: str):
                if ":" in k:
                    try:
                        return split_id(k)
                    except ValueError:
                        pass
                return ("~suggestion", 0)

            keys = sorted(self.pending.keys(), key=_key)
            for op_id in keys:
                env = self.pending[op_id]
                if envelope_ready(env, self.vv, self.rga):
                    del self.pending[op_id]
                    integrated = self._integrate(env)
                    if not integrated:
                        # The barrier was put back unchanged. Report no new
                        # progress so the outer drain loop can quiesce until a
                        # missing member actually arrives.
                        return progressed
                    progressed = True
                    released = True
                    break  # restart scan after vv change
        return progressed

    def _integrate(self, env: Envelope) -> bool:
        """Integrate one ready envelope.

        Returns False if a commit barrier cannot yet apply because some of
        its declared members are still missing; the barrier is then moved to
        ``pending`` and retried after those members integrate.
        """
        ptype = env.payload.get("type")
        if ptype in ("tx_commit", "tx_cancel"):
            # In a cross-document transaction some of this document's members
            # may be sitting in the actor's buffer behind seqs that belong to
            # other documents and will never arrive. Integrate them (in seq
            # order) before resolving the barrier so the commit sees a complete
            # local member set. Suppress recursive draining while pulling
            # members in to avoid re-entering this barrier mid-resolution.
            self._integration_depth += 1
            try:
                self._integrate_tx_members_from_buffer(env)
                if not self._can_resolve_barrier(env):
                    self.pending[env.opId] = env
                    self.actor_blocked_by[env.actorId] = (
                        env.payload.get("transactionId") or env.opId
                    )
                    return False
                self._integrate_barrier(env)
            finally:
                self._integration_depth -= 1
        else:
            self.rga.apply(env)
            # Mark opId as seen even if it was a delete no-op etc.
            if env.opId not in self.rga.seen:
                self.rga.seen.add(env.opId)
            self._stage_register(env)
            self._stage_comment_op(env)
            self._stage_suggestion_op(env, committed=env.transactionId is None)
            # A member envelope opens the transaction and blocks its actor
            # until the matching barrier arrives.
            if env.transactionId is not None and env.transactionId not in self.resolved_tx:
                members = self.open_tx_members.setdefault(env.transactionId, [])
                members.append(env)
                self.actor_blocked_by[env.actorId] = env.transactionId
        # Every envelope consumes an actor sequence, even when a deterministic
        # suggestion node uses a non-standard opId.
        self.vv.observe(env.actorId, env.seq)
        self.log.append(env)
        self.log_by_id[env.opId] = env
        self.dirty = True
        return True

    def _can_resolve_barrier(self, env: Envelope) -> bool:
        """A commit barrier may apply only when every member it declares for
        this document has already integrated. Cancel barriers always apply
        (cancellation must win even if members are still missing -- any late
        members are then born into a cancelled tx and stay invisible)."""
        if env.payload.get("type") == "tx_cancel":
            return True
        tx_id = env.payload.get("transactionId") or env.opId
        members = self.open_tx_members.get(tx_id, [])
        member_ids = {m.opId for m in members}
        for m in env.payload.get("members") or []:
            op_id = m.get("opId") if isinstance(m, dict) else m
            doc_id = m.get("documentId") if isinstance(m, dict) else None
            if doc_id is not None and doc_id != self.document_id:
                continue
            if op_id not in member_ids:
                return False
        return True

    def _integrate_tx_members_from_buffer(self, barrier: Envelope) -> None:
        """Integrate members declared for this document that are still in the
        actor's buffer behind cross-document seq gaps.

        Normally members drain contiguously, but in a cross-document
        transaction the seqs between two local members may belong to other
        documents and never reach this replica. When the barrier arrives it
        carries the authoritative member list, so we can safely pull our own
        members out of the buffer (in ascending seq order) and integrate them
        directly.
        """
        tx_id = barrier.payload.get("transactionId") or barrier.opId
        local_ids = {
            m.get("opId")
            for m in (barrier.payload.get("members") or [])
            if (not isinstance(m, dict))
            or m.get("documentId") in (None, self.document_id)
        }
        actor_buf = self.buffer.get(barrier.actorId, {})
        # Collect buffered member envelopes and integrate in seq order.
        pending = sorted(
            (e for e in actor_buf.values() if e.opId in local_ids),
            key=lambda e: e.seq,
        )
        for member in pending:
            if member.opId in self.log_by_id or member.opId in self.pending:
                actor_buf.pop(member.seq, None)
                continue
            # Only integrate members whose structural deps (insert anchor) are
            # already present; otherwise leave them and the barrier will retry.
            if not envelope_ready(member, self.vv, self.rga):
                self.pending[member.opId] = member
                actor_buf.pop(member.seq, None)
                continue
            actor_buf.pop(member.seq, None)
            self._integrate(member)

    # ----- transaction registers ------------------------------------------
    def _stage_register(self, env: Envelope) -> None:
        """Stage a set_title/add_ref/remove_ref envelope.

        Register mutations belonging to an open transaction are *staged* but
        not applied until the transaction commits. Non-transactional register
        ops apply immediately (they are already ordered by seq, so the last
        writer deterministically wins).
        """
        ptype = env.payload.get("type")
        if ptype == "set_title":
            title = str(env.payload.get("title", ""))
            if env.transactionId is None or env.transactionId in self.rga.committed_tx:
                self._apply_title(env.actorId, env.seq, title)
        elif ptype == "add_ref":
            ref = str(env.payload.get("ref", ""))
            if ref and (env.transactionId is None or env.transactionId in self.rga.committed_tx):
                self._apply_add_ref(ref, env.opId)
        elif ptype == "remove_ref":
            ref = str(env.payload.get("ref", ""))
            if ref and (env.transactionId is None or env.transactionId in self.rga.committed_tx):
                self._apply_remove_ref(ref, env.opId)

    def _apply_title(self, actor: str, seq: int, title: str) -> None:
        # LWW by (actor, seq): later seq wins; ties broken by actor id.
        cur_actor, cur_seq = self._title_ts
        if (seq, actor) >= (cur_seq, cur_actor):
            self.title = title
            self._title_ts = (actor, seq)

    def _apply_add_ref(self, ref: str, op_id: str) -> None:
        # add-wins: an add beats a previously recorded remove unless the
        # remove op is ordered later (greater opId).
        prev_remove = self.refs_removed.get(ref)
        if prev_remove is not None and compare_ids(prev_remove, op_id) > 0:
            return
        self.refs_removed.pop(ref, None)
        existing = self.refs.get(ref)
        if existing is None or compare_ids(op_id, existing) > 0:
            self.refs[ref] = op_id

    def _apply_remove_ref(self, ref: str, op_id: str) -> None:
        existing_add = self.refs.get(ref)
        if existing_add is not None and compare_ids(existing_add, op_id) > 0:
            return
        self.refs.pop(ref, None)
        prev = self.refs_removed.get(ref)
        if prev is None or compare_ids(op_id, prev) > 0:
            self.refs_removed[ref] = op_id

    # ----- comments & suggestions ----------------------------------------
    def _stage_comment_op(self, env: Envelope) -> None:
        ptype = env.payload.get("type")
        if ptype == "add_comment":
            cid = env.payload.get("commentId") or env.opId
            if cid in self.comments:
                return
            self.comments[cid] = {
                "id": cid,
                "opId": env.opId,
                "actorId": env.actorId,
                "startId": env.payload.get("startId"),
                "endId": env.payload.get("endId"),
                "quote": env.payload.get("quote", ""),
                "text": env.payload.get("text", ""),
                "resolved": False,
                "deleted": False,
                "createdSeq": env.seq,
            }
        elif ptype == "delete_comment":
            cid = env.payload.get("commentId")
            if cid in self.comments:
                self.comments[cid]["deleted"] = True
        # Comments are not transaction-scoped (they are metadata); if they
        # ever arrive as a transaction member they still apply immediately.

    def _stage_suggestion_op(self, env: Envelope, committed: bool) -> None:
        ptype = env.payload.get("type")
        if ptype == "add_suggestion":
            sid = env.payload.get("suggestionId") or env.opId
            if sid in self.suggestions:
                return
            self.suggestions[sid] = {
                "id": sid,
                "opId": env.opId,
                "actorId": env.actorId,
                "startId": env.payload.get("startId"),
                "endId": env.payload.get("endId"),
                "quote": env.payload.get("quote", ""),
                "replacement": env.payload.get("replacement", ""),
                "text": env.payload.get("text", ""),
                # open | accepted | rejected
                "status": "open",
                "acceptedBy": None,
                "rejectedBy": None,
                "createdSeq": env.seq,
            }
        elif ptype == "reject_suggestion":
            sid = env.payload.get("suggestionId")
            sug = self.suggestions.get(sid)
            if sug is None:
                return
            # Reject is idempotent. It must not override an already-accepted
            # suggestion (accept wins once applied).
            if sug["status"] == "accepted":
                return
            reject_op = env.payload.get("opId") or env.opId
            if sug["rejectedBy"] is None or compare_ids(
                env.opId, sug["rejectedBy"]
            ) > 0:
                sug["rejectedBy"] = reject_op
            sug["status"] = "rejected"
        elif ptype == "accept_suggestion":
            if not committed:
                # The accept's body mutation is held by the transaction; only
                # apply the suggestion status once the tx commits.
                return
            sid = env.payload.get("suggestionId")
            sug = self.suggestions.get(sid)
            if sug is None:
                return
            accept_op = env.payload.get("acceptOpId") or env.opId
            # Deterministic winner across concurrent/duplicate/old accepts:
            # the smallest accept opId wins. Losers stay wired but invisible
            # (their replacement nodes reference this winner map).
            winner = sug.get("acceptedBy")
            if winner is None or compare_ids(accept_op, winner) < 0:
                sug["acceptedBy"] = accept_op
                self.rga.accepted_winner[sid] = accept_op
            # Whatever the winner, the suggestion is now accepted and any
            # later reject must not override it.
            sug["status"] = "accepted"
            sug["rejectedBy"] = None

    # ----- anchor resolution --------------------------------------------
    def resolve_anchor(self, start_id: Optional[str], end_id: Optional[str]) -> Dict[str, Any]:
        """Resolve a character-ID range anchor against the current RGA.

        Comments/suggestions store the stable element IDs of the first and
        last selected character. After concurrent inserts/deletes this maps
        them deterministically to a current visible range:

        * the range starts at the first *visible* node at or after
          ``start_id`` (following ``beforeId`` links);
        * it ends at the last *visible* node at or before ``end_id``;
        * if either anchor is unknown (physically removed by compaction) or
          no visible node lies within the range, the anchor is ``orphaned``
          and the original quoted text is preserved for the UI.

        The result is independent of message delivery order because it only
        depends on the converged RGA structure.
        """
        if not start_id or not end_id:
            return {"state": "orphaned", "startId": start_id, "endId": end_id,
                    "startPos": None, "endPos": None, "text": ""}
        if start_id not in self.rga.nodes or end_id not in self.rga.nodes:
            return {"state": "orphaned", "startId": start_id, "endId": end_id,
                    "startPos": None, "endPos": None, "text": ""}

        # Walk right from start_id until we find a visible range start.
        first_id: Optional[str] = None
        cur: Optional[str] = start_id
        while cur is not None:
            n = self.rga.nodes.get(cur)
            if n is None:
                break
            if self.rga._node_rendered(n):
                first_id = cur
                break
            cur = n.beforeId
        if first_id is None:
            return {"state": "orphaned", "startId": start_id, "endId": end_id,
                    "startPos": None, "endPos": None, "text": ""}

        # Walk left from end_id until we find a visible range end.
        last_id: Optional[str] = None
        cur = end_id
        while cur is not None:
            n = self.rga.nodes.get(cur)
            if n is None:
                break
            if self.rga._node_rendered(n):
                last_id = cur
                break
            cur = n.afterId
        if last_id is None:
            return {"state": "orphaned", "startId": start_id, "endId": end_id,
                    "startPos": None, "endPos": None, "text": ""}

        start_pos = self.rga.position_of(first_id)
        end_pos = self.rga.position_of(last_id)
        if start_pos < 0 or end_pos < 0 or end_pos < start_pos:
            return {"state": "orphaned", "startId": start_id, "endId": end_id,
                    "startPos": None, "endPos": None, "text": ""}
        text = self.rga.visible_text()[start_pos:end_pos + 1]
        return {
            "state": "anchored",
            "startId": first_id,
            "endId": last_id,
            "startPos": start_pos,
            "endPos": end_pos,
            "text": text,
        }

    def comment_view(self) -> List[Dict[str, Any]]:
        """Return comments with their anchor resolution state applied."""
        out = []
        for c in self.comments.values():
            if c.get("deleted"):
                continue
            anchor = self.resolve_anchor(c.get("startId"), c.get("endId"))
            out.append({
                **c,
                "anchorState": anchor["state"],
                "startPos": anchor["startPos"],
                "endPos": anchor["endPos"],
                "currentText": anchor["text"],
                "orphaned": anchor["state"] == "orphaned",
            })
        return sorted(out, key=lambda c: (c["createdSeq"], c["id"]))

    def suggestion_view(self) -> List[Dict[str, Any]]:
        out = []
        for s in self.suggestions.values():
            anchor = self.resolve_anchor(s.get("startId"), s.get("endId"))
            out.append({
                **s,
                "anchorState": anchor["state"],
                "startPos": anchor["startPos"],
                "endPos": anchor["endPos"],
                "currentText": anchor["text"],
                "orphaned": anchor["state"] == "orphaned",
            })
        return sorted(out, key=lambda s: (s["createdSeq"], s["id"]))

    def _integrate_barrier(self, env: Envelope) -> None:
        """Apply a tx_commit/tx_cancel barrier atomically."""
        tx_id = env.payload.get("transactionId") or env.opId
        commit = env.payload.get("type") == "tx_commit"
        # Replayed barrier for an already-resolved transaction is a no-op.
        if tx_id in self.resolved_tx:
            return

        members = self.open_tx_members.get(tx_id, [])
        if commit:
            # _integrate_barrier is only reached once _can_resolve_barrier
            # confirms every local member is integrated, so just commit.
            self.rga.commit_transaction(tx_id)
            for m in members:
                self._stage_register(m)
                self._stage_comment_op(m)
                self._stage_suggestion_op(m, committed=True)
            self.resolved_tx[tx_id] = "committed"
        else:
            self.rga.cancel_transaction(tx_id)
            # Cancelled transactional deletes must be reverted: clear the
            # deferred tombstone so the node is visible again.
            for node in self.rga.nodes.values():
                if node.deleteTransactionId == tx_id:
                    node.deleteTransactionId = None
            # Cancelled suggestion members should not mutate suggestion state.
            for m in members:
                self._stage_comment_op(m)
            self.resolved_tx[tx_id] = "cancelled"

        self.open_tx_members.pop(tx_id, None)
        self.actor_blocked_by.pop(env.actorId, None)

    # ----- snapshot / delta for a reconnecting client ----------------------
    def needs_snapshot(self, client_vv: Dict[str, int]) -> bool:
        for actor, seq in self.compacted_frontier.items():
            if client_vv.get(actor, 0) < seq:
                return True
        return False

    def snapshot_for_client(self, client_vv: Dict[str, int]) -> Optional[Dict[str, Any]]:
        if not self.needs_snapshot(client_vv):
            return None
        # Prefer the frozen snapshot captured at compaction time so its rga
        # state, hashes and baseVersionVector all describe the same instant.
        # Fall back to a fresh in-memory snapshot only when no compaction has
        # run yet (e.g. tests driving Document directly).
        if self.snapshot is not None:
            rga_snap = self.snapshot
            vhash = self.snapshot_visible_hash or self.rga.visible_hash()
            shash = self.snapshot_structure_hash or self.rga.structure_hash()
            base_vv = dict(self.snapshot_base_vv)
        else:
            rga_snap = self.rga.snapshot()
            vhash = self.rga.visible_hash()
            shash = self.rga.structure_hash()
            base_vv = dict(self.vv.v)
        return {
            "documentId": self.document_id,
            "versionVector": dict(base_vv),
            "baseVersionVector": dict(base_vv),
            "compactedFrontier": dict(self.compacted_frontier),
            "rga": rga_snap,
            "visibleHash": vhash,
            "structureHash": shash,
            "title": self.title,
            "refs": dict(self.refs),
            "resolvedTx": dict(self.resolved_tx),
            "comments": {cid: dict(c) for cid, c in self.comments.items()},
            "suggestions": {sid: dict(s) for sid, s in self.suggestions.items()},
            "acceptedWinner": dict(self.rga.accepted_winner),
        }

    def delta_for_client(self, client_vv: Dict[str, int]) -> List[Dict[str, Any]]:
        out: List[Envelope] = []
        for env in self.log:
            if client_vv.get(env.actorId, 0) < env.seq:
                out.append(env)
        return [e.to_dict() for e in out]

    # ----- compaction ------------------------------------------------------
    def _referenced_ids(self) -> set:
        """Return every opId referenced by buffered or pending envelopes.

        A node referenced as an insert anchor (``afterId``) or as a delete
        target must not be physically removed by compaction even if it is a
        tombstone, because the buffered/pending op still needs the node to
        integrate correctly. Removing it would break convergence when the op
        eventually drains (it would fall back to head insertion or a
        never-satisfied pending delete).
        """
        refs: set = set()
        for actor_buf in self.buffer.values():
            for env in actor_buf.values():
                for dep in env.deps:
                    refs.add(dep)
                ptype = env.payload.get("type")
                if ptype == "insert":
                    after = env.payload.get("afterId")
                    if after:
                        refs.add(after)
                elif ptype == "delete":
                    target = env.payload.get("targetId")
                    if target:
                        refs.add(target)
        for env in self.pending.values():
            for dep in env.deps:
                refs.add(dep)
            ptype = env.payload.get("type")
            if ptype == "insert":
                after = env.payload.get("afterId")
                if after:
                    refs.add(after)
            elif ptype == "delete":
                target = env.payload.get("targetId")
                if target:
                    refs.add(target)
        return refs

    def maybe_compact(self, ack_frontier: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        """Compact tombstones whose insert+delete are acked by every actor.

        ``ack_frontier`` maps observer actor -> (origin actor -> highest seq
        the observer has acknowledged).  A tombstone is only safe to remove
        when *every* known actor has observed both the insert that created the
        node and the delete that hid it.  Until then a late/reconnecting client
        might still need either operation to reconstruct state correctly.
        """
        known_actors = set(self.vv.v.keys())
        # GC frontier[origin] = min over all observers of their ack for origin.
        # Actors that have never sent an ack contribute 0, which prevents any
        # compaction involving them until they reconnect and catch up.
        gc_frontier: Dict[str, int] = {}
        for actor in known_actors:
            minimum = self.vv.get(actor)
            for a in known_actors:
                observer_acks = ack_frontier.get(a, {}) if ack_frontier else {}
                minimum = min(minimum, observer_acks.get(actor, 0))
            gc_frontier[actor] = minimum

        removed_inserts: List[str] = []
        removed_delete_ids: set = set()
        referenced = self._referenced_ids()
        # Capture the frozen snapshot state BEFORE physically splicing nodes
        # out of the chain. ``snapshot_base_vv`` and the hashes must describe
        # exactly this rga state: after removal the rga represents a strictly
        # later (compacted) state whose hashes would no longer match the base
        # version vector, so a client loading it could not verify integrity.
        frozen_rga = self.rga.snapshot()
        frozen_visible_hash = self.rga.visible_hash()
        frozen_structure_hash = self.rga.structure_hash()
        frozen_base_vv = dict(self.vv.v)
        for node_id, node in list(self.rga.nodes.items()):
            if node.visible:
                continue
            # Never physically remove a node that a buffered/pending envelope
            # still references as an anchor or delete target.
            if node_id in referenced:
                continue
            # Suggestion replacement nodes use non-standard opIds and are not
            # tied to a per-actor seq watermark; never physically compact them
            # (they remain wired so concurrent/duplicate accepts stay
            # invisible rather than losing their winner gating).
            if node_id.startswith("suggestion:") or ":" not in node_id:
                continue
            try:
                insert_actor, insert_seq = split_id(node_id)
            except ValueError:
                continue
            delete_op = self.rga.deleted_by.get(node_id, "")
            if delete_op.startswith("snapshot:"):
                # Tombstone inherited from a loaded snapshot: its delete is
                # already covered by the snapshot base version vector.
                del_seq = insert_seq
                del_actor = insert_actor
            elif ":" in delete_op:
                del_actor, del_seq_s = delete_op.split(":", 1)
                del_seq = int(del_seq_s)
            else:
                continue
            if insert_seq > gc_frontier.get(insert_actor, 0):
                continue
            if del_seq > gc_frontier.get(del_actor, 0):
                continue
            self.rga.remove_node(node_id)
            removed_inserts.append(node_id)
            if ":" in delete_op and not delete_op.startswith("snapshot:"):
                removed_delete_ids.add(delete_op)

        if not removed_inserts:
            return None

        removed_set = set(removed_inserts) | removed_delete_ids
        # Compact log: drop both removed insert envelopes and the delete
        # envelopes that targeted them.
        new_log = [
            e for e in self.log
            if e.opId not in removed_set
            and not (
                e.payload.get("type") == "delete"
                and e.payload.get("targetId") in set(removed_inserts)
            )
        ]
        self.log = new_log
        self.log_by_id = {e.opId: e for e in new_log}
        for actor in known_actors:
            self.compacted_frontier[actor] = max(
                self.compacted_frontier.get(actor, 0), gc_frontier.get(actor, 0)
            )
        self.snapshot = frozen_rga
        # The snapshot base version vector is the full VV at compaction time
        # (frozen before removals). After loading it a client's VV equals this
        # base, so only later deltas need to be replayed. This invariant is
        # what guarantees ``snapshot + delta == current state``.
        self.snapshot_base_vv = frozen_base_vv
        self.snapshot_visible_hash = frozen_visible_hash
        self.snapshot_structure_hash = frozen_structure_hash
        self.dirty = True
        return {
            "removed": removed_inserts,
            "removedDeletes": sorted(removed_delete_ids),
            "compactedOpIds": sorted(removed_set),
            "gcFrontier": gc_frontier,
            "snapshot": frozen_rga,
            "versionVector": self.vv.to_dict(),
            "baseVersionVector": dict(frozen_base_vv),
            "visibleHash": frozen_visible_hash,
            "structureHash": frozen_structure_hash,
        }

    # ----- document state / transaction hashes ----------------------------
    def state_dict(self) -> Dict[str, Any]:
        """Canonical per-document state used for convergence verification."""
        return {
            "documentId": self.document_id,
            "text": self.rga.visible_text(),
            "title": self.title,
            "refs": dict(sorted(self.refs.items())),
            "vv": self.vv.to_dict(),
            "visibleHash": self.rga.visible_hash(),
            "structureHash": self.rga.structure_hash(),
            # Comments/suggestions contribute to state hash by id + status so
            # all replicas agree on the review state. Anchor positions are
            # derived and excluded (they depend on rendered text only).
            "comments": {
                cid: {"deleted": bool(c.get("deleted")),
                      "resolved": bool(c.get("resolved"))}
                for cid, c in sorted(self.comments.items())
            },
            "suggestions": {
                sid: {"status": s.get("status"),
                      "acceptedBy": s.get("acceptedBy"),
                      "rejectedBy": s.get("rejectedBy")}
                for sid, s in sorted(self.suggestions.items())
            },
            "acceptedWinner": dict(sorted(self.rga.accepted_winner.items())),
        }

    def state_hash(self) -> str:
        """Stable hash of the whole document state (text + registers + review)."""
        canonical = json.dumps(
            self.state_dict(), sort_keys=True, ensure_ascii=False,
        )
        return hashlib.sha256(canonical.encode("utf-8")).hexdigest()

    def load_registers_from_snapshot(
        self,
        title: Optional[str],
        refs: Optional[Dict[str, str]],
        resolved_tx: Optional[Dict[str, str]],
        comments: Optional[Dict[str, Dict[str, Any]]] = None,
        suggestions: Optional[Dict[str, Dict[str, Any]]] = None,
        accepted_winner: Optional[Dict[str, str]] = None,
    ) -> None:
        """Restore document-level registers/review state from a snapshot."""
        if title is not None:
            self.title = title
        if refs is not None:
            self.refs = dict(refs)
        if resolved_tx is not None:
            self.resolved_tx = dict(resolved_tx)
            for tx_id, status in resolved_tx.items():
                if status == "committed":
                    self.rga.commit_transaction(tx_id)
                elif status == "cancelled":
                    self.rga.cancel_transaction(tx_id)
        if comments is not None:
            self.comments = {cid: dict(c) for cid, c in comments.items()}
        if suggestions is not None:
            self.suggestions = {sid: dict(s) for sid, s in suggestions.items()}
        if accepted_winner is not None:
            self.rga.accepted_winner = dict(accepted_winner)


def transaction_hash(
    tx_id: str,
    actor_id: str,
    members: List[Dict[str, Any]],
    doc_ids: List[str],
) -> str:
    """Deterministic hash over a transaction's member set.

    Every replica computes the same hash from the same member envelopes
    regardless of delivery order (members are sorted by opId before hashing).
    This is the value all clients must agree on once the transaction commits.
    """
    sorted_members = sorted(
        (
            {
                "documentId": m.get("documentId"),
                "opId": m.get("opId"),
                "payload": m.get("payload"),
            }
            for m in members
        ),
        key=lambda m: (m.get("documentId") or "", m.get("opId") or ""),
    )
    canonical = json.dumps(
        {
            "transactionId": tx_id,
            "actorId": actor_id,
            "docIds": sorted(doc_ids),
            "members": sorted_members,
        },
        sort_keys=True,
        ensure_ascii=False,
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()
