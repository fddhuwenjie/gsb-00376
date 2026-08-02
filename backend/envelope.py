"""Unified operation envelope shared by the whole CRDT stack.

An operation is always transported and persisted as an *envelope*:

    {
        "documentId": str,   # target document
        "actorId":    str,   # the replica that authored the op
        "seq":        int,   # per-actor monotonically increasing counter (>= 1)
        "opId":       str,   # globally unique id, always f"{actorId}:{seq}"
        "deps":       [str], # opIds that must be integrated before this one
        "payload":    dict,  # operation body (insert / delete)
    }

Invariants enforced across backend and frontend:

* ``seq`` is monotonic per ``actorId`` (1, 2, 3, ...); never reused.
* ``opId`` is globally unique and is the identity used for de-duplication.
* An RGA element's identity *is* the ``opId`` of the insert that created it.
* ``deps`` lists the predecessors that must exist before the op can be
  integrated deterministically (the left origin for inserts, the target for
  deletes).  While a dependency is missing the op waits in a pending buffer.

The Python implementation here is the reference; ``frontend/src/crdt/envelope.ts``
mirrors it byte-for-byte so both ends agree on identity, ordering and hashing.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Tuple

# ---------------------------------------------------------------------------
# Element / operation identity helpers
# ---------------------------------------------------------------------------

ElemId = str  # "actorId:seq"


def make_op_id(actor_id: str, seq: int) -> str:
    """Build the globally unique operation / element id."""
    return f"{actor_id}:{seq}"


def parse_op_id(op_id: str) -> Tuple[str, int]:
    """Split an opId back into ``(actorId, seq)``.

    ``actorId`` itself may contain ``:`` so we split on the *last* separator.
    """
    actor_id, _, seq_str = op_id.rpartition(":")
    return actor_id, int(seq_str)


def compare_ids(a: ElemId, b: ElemId) -> int:
    """Total order over element ids used for deterministic RGA tie-breaking.

    Higher ``seq`` sorts "greater"; ties break on ``actorId`` lexicographically.
    Any total order works for convergence as long as both ends agree.
    """
    if a == b:
        return 0
    actor_a, seq_a = parse_op_id(a)
    actor_b, seq_b = parse_op_id(b)
    if seq_a != seq_b:
        return -1 if seq_a < seq_b else 1
    if actor_a != actor_b:
        return -1 if actor_a < actor_b else 1
    return 0


# ---------------------------------------------------------------------------
# Envelope model
# ---------------------------------------------------------------------------


@dataclass
class Envelope:
    document_id: str
    actor_id: str
    seq: int
    op_id: str
    deps: List[str] = field(default_factory=list)
    payload: Dict[str, Any] = field(default_factory=dict)
    # -- multi-document atomic transactions --------------------------------
    # ``transaction_id`` groups sub-operations that must become visible all at
    # once.  ``txn_members`` lists every opId that belongs to the transaction so
    # a replica can tell, from any single member, whether it has the whole set.
    # Solo operations leave both empty and behave exactly as before.
    transaction_id: Optional[str] = None
    txn_members: List[str] = field(default_factory=list)

    # -- construction -------------------------------------------------------

    @staticmethod
    def insert(
        document_id: str,
        actor_id: str,
        seq: int,
        char: str,
        origin_left: Optional[ElemId],
    ) -> "Envelope":
        op_id = make_op_id(actor_id, seq)
        deps = [origin_left] if origin_left else []
        return Envelope(
            document_id=document_id,
            actor_id=actor_id,
            seq=seq,
            op_id=op_id,
            deps=deps,
            payload={"type": "insert", "char": char, "originLeft": origin_left},
        )

    @staticmethod
    def delete(
        document_id: str,
        actor_id: str,
        seq: int,
        target: ElemId,
    ) -> "Envelope":
        op_id = make_op_id(actor_id, seq)
        return Envelope(
            document_id=document_id,
            actor_id=actor_id,
            seq=seq,
            op_id=op_id,
            deps=[target],
            payload={"type": "delete", "target": target},
        )

    @staticmethod
    def reference(
        document_id: str,
        actor_id: str,
        seq: int,
        target_document: str,
        target_anchor: Optional[ElemId] = None,
        label: str = "",
    ) -> "Envelope":
        """A cross-document reference relation.

        References are not RGA text elements; they are a keyed relation owned by
        ``document_id`` that points at ``target_document`` (optionally anchored
        to an element in it).  ``deps`` includes the target anchor so the
        relation only becomes visible once the referenced element is committed.
        """
        op_id = make_op_id(actor_id, seq)
        deps = [target_anchor] if target_anchor else []
        return Envelope(
            document_id=document_id,
            actor_id=actor_id,
            seq=seq,
            op_id=op_id,
            deps=deps,
            payload={
                "type": "reference",
                "targetDocument": target_document,
                "targetAnchor": target_anchor,
                "label": label,
            },
        )

    # -- review layer: comments & suggested edits --------------------------

    @staticmethod
    def comment(
        document_id: str,
        actor_id: str,
        seq: int,
        comment_id: str,
        anchor_start: ElemId,
        anchor_end: ElemId,
        body: str,
    ) -> "Envelope":
        """A comment anchored to a *character-id range* ``[anchor_start,
        anchor_end]`` of the target text document.  Anchors are stable element
        ids, so concurrent inserts/deletes in the body never move the anchor —
        resolution is recomputed deterministically from the body RGA."""
        op_id = make_op_id(actor_id, seq)
        return Envelope(
            document_id=document_id,
            actor_id=actor_id,
            seq=seq,
            op_id=op_id,
            deps=[a for a in (anchor_start, anchor_end) if a],
            payload={
                "type": "comment",
                "commentId": comment_id,
                "anchorStart": anchor_start,
                "anchorEnd": anchor_end,
                "body": body,
            },
        )

    @staticmethod
    def comment_status(
        document_id: str,
        actor_id: str,
        seq: int,
        comment_id: str,
        status: str,
    ) -> "Envelope":
        """Change a comment's status (open / resolved).  Statuses form a small
        lattice resolved deterministically (see ReviewWorkspace)."""
        op_id = make_op_id(actor_id, seq)
        return Envelope(
            document_id=document_id,
            actor_id=actor_id,
            seq=seq,
            op_id=op_id,
            deps=[],
            payload={
                "type": "comment_status",
                "commentId": comment_id,
                "status": status,
            },
        )

    @staticmethod
    def suggestion(
        document_id: str,
        actor_id: str,
        seq: int,
        suggestion_id: str,
        anchor_start: ElemId,
        anchor_end: ElemId,
        replacement: str,
    ) -> "Envelope":
        """A suggested edit: replace the character-id range ``[anchor_start,
        anchor_end]`` with ``replacement`` text.  It does NOT touch the body
        until accepted."""
        op_id = make_op_id(actor_id, seq)
        return Envelope(
            document_id=document_id,
            actor_id=actor_id,
            seq=seq,
            op_id=op_id,
            deps=[a for a in (anchor_start, anchor_end) if a],
            payload={
                "type": "suggestion",
                "suggestionId": suggestion_id,
                "anchorStart": anchor_start,
                "anchorEnd": anchor_end,
                "replacement": replacement,
            },
        )

    @staticmethod
    def suggestion_status(
        document_id: str,
        actor_id: str,
        seq: int,
        suggestion_id: str,
        status: str,
    ) -> "Envelope":
        """Change a suggestion's status: ``accepted`` or ``rejected``.

        Acceptance is *materialised separately* as a deterministic CRDT
        transaction (see ReviewWorkspace) whose opIds are a pure function of the
        suggestion, so repeated / concurrent / stale accepts never edit the body
        twice.  Rejection only changes state."""
        op_id = make_op_id(actor_id, seq)
        return Envelope(
            document_id=document_id,
            actor_id=actor_id,
            seq=seq,
            op_id=op_id,
            deps=[],
            payload={
                "type": "suggestion_status",
                "suggestionId": suggestion_id,
                "status": status,
            },
        )

    # -- (de)serialisation --------------------------------------------------

    def to_dict(self) -> Dict[str, Any]:
        d = {
            "documentId": self.document_id,
            "actorId": self.actor_id,
            "seq": self.seq,
            "opId": self.op_id,
            "deps": list(self.deps),
            "payload": dict(self.payload),
        }
        if self.transaction_id:
            d["transactionId"] = self.transaction_id
            d["txnMembers"] = list(self.txn_members)
        return d

    @staticmethod
    def from_dict(data: Dict[str, Any]) -> "Envelope":
        actor_id = data["actorId"]
        seq = int(data["seq"])
        op_id = data.get("opId") or make_op_id(actor_id, seq)
        env = Envelope(
            document_id=data["documentId"],
            actor_id=actor_id,
            seq=seq,
            op_id=op_id,
            deps=list(data.get("deps") or []),
            payload=dict(data.get("payload") or {}),
            transaction_id=data.get("transactionId"),
            txn_members=list(data.get("txnMembers") or []),
        )
        env.validate()
        return env

    # -- validation ---------------------------------------------------------

    def validate(self) -> None:
        if self.seq < 1:
            raise ValueError(f"seq must be >= 1, got {self.seq}")
        if self.op_id != make_op_id(self.actor_id, self.seq):
            raise ValueError(
                f"opId {self.op_id!r} does not match actorId/seq "
                f"({self.actor_id}:{self.seq})"
            )
        op_type = self.payload.get("type")
        valid = (
            "insert",
            "delete",
            "reference",
            "comment",
            "comment_status",
            "suggestion",
            "suggestion_status",
        )
        if op_type not in valid:
            raise ValueError(f"unknown payload type {op_type!r}")
        if op_type == "delete" and not self.payload.get("target"):
            raise ValueError("delete payload requires a target element id")
        if op_type == "reference":
            if not self.payload.get("targetDocument"):
                raise ValueError("reference payload requires a targetDocument")
        if op_type in ("comment", "suggestion") and not (
            self.payload.get("commentId") or self.payload.get("suggestionId")
        ):
            raise ValueError(f"{op_type} payload requires an id")
        if op_type in ("comment_status", "suggestion_status") and not self.payload.get(
            "status"
        ):
            raise ValueError(f"{op_type} payload requires a status")

    @property
    def op_type(self) -> str:
        return self.payload.get("type", "")

    @property
    def in_transaction(self) -> bool:
        return bool(self.transaction_id)


def link_transaction(transaction_id: str, members: List["Envelope"]) -> List["Envelope"]:
    """Stamp a set of envelopes as one atomic transaction.

    Every member records the shared ``transaction_id`` and the full member opId
    list (sorted for a canonical, order-independent set).  Returns the same
    envelopes for convenience.
    """
    member_ids = sorted(e.op_id for e in members)
    for e in members:
        e.transaction_id = transaction_id
        e.txn_members = list(member_ids)
    return members
