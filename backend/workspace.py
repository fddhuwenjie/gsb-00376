"""Multi-document atomic transactions layered over the RGA foundation.

A :class:`Workspace` holds several documents (each an :class:`rga.RGA`) plus a
set of cross-document *reference* relations.  A single user command may touch
many documents at once — body + title + a cross-reference — by grouping its
sub-operations into one **transaction** that shares a ``transactionId`` and
lists all its member opIds (``txnMembers``).

Atomic visibility
-----------------
The committed state is computed as a **pure fixpoint** of two inputs:

* the *set* of received envelopes (keyed by opId — duplicates collapse), and
* the *set* of cancelled transactionIds.

A transaction is **committed** iff:

1. every one of its ``txnMembers`` has been received, AND
2. it is not cancelled, AND
3. every external dependency (a ``dep`` opId that is not itself a member) is
   already committed.

Only envelopes belonging to committed transactions (or solo envelopes whose
deps are committed) are fed into the per-document RGAs.  Therefore a client that
has only some members of a transaction shows *none* of them — never a
half-finished state.  Because the commit decision is a fixpoint over unordered
sets, delivery order, duplicates and replays cannot change the outcome, and a
service restart that rebuilds from the durable set reaches the identical state.

Convergence
-----------
Once committed, sub-operations flow into the ordinary RGAs and converge by the
existing, order-independent RGA rules.  The workspace exposes a
``document_set_hash`` (a hash over every document hash) and a per-transaction
``transaction_hash`` so convergence is verifiable.
"""

from __future__ import annotations

import hashlib
from typing import Any, Dict, List, Optional, Set, Tuple

from envelope import Envelope
from rga import RGA


class Workspace:
    def __init__(self) -> None:
        # opId -> Envelope (a *set*; re-adding the same opId is a no-op).
        self._ops: Dict[str, Envelope] = {}
        # cancelled transaction ids.
        self._cancelled: Set[str] = set()
        # derived state (rebuilt on demand):
        self._docs: Dict[str, RGA] = {}
        self._references: Dict[str, Envelope] = {}  # opId -> reference envelope
        self._committed_txns: Set[str] = set()
        self._committed_ops: Set[str] = set()
        self._dirty = True

    # ------------------------------------------------------------ ingestion

    def add(self, env: Envelope) -> bool:
        """Add an envelope to the received set.  Returns True if new."""
        if env.op_id in self._ops:
            return False
        self._ops[env.op_id] = env
        self._dirty = True
        return True

    def cancel(self, transaction_id: str) -> bool:
        if transaction_id in self._cancelled:
            return False
        self._cancelled.add(transaction_id)
        self._dirty = True
        return True

    def has_op(self, op_id: str) -> bool:
        return op_id in self._ops

    def is_cancelled(self, transaction_id: str) -> bool:
        return transaction_id in self._cancelled

    # ---------------------------------------------------------- transactions

    def _transactions(self) -> Dict[str, List[Envelope]]:
        """Group received ops by transactionId (solo ops are excluded)."""
        txns: Dict[str, List[Envelope]] = {}
        for env in self._ops.values():
            if env.transaction_id:
                txns.setdefault(env.transaction_id, []).append(env)
        return txns

    def _members_declared(self, txn_ops: List[Envelope]) -> Set[str]:
        members: Set[str] = set()
        for e in txn_ops:
            members.update(e.txn_members)
            members.add(e.op_id)
        return members

    def _recompute(self) -> None:
        """Rebuild committed state as a pure fixpoint of ops + cancellations."""
        if not self._dirty:
            return

        txns = self._transactions()
        received = set(self._ops.keys())

        # A transaction is "complete" (all members present, not cancelled).  Its
        # external deps are the union of members' deps that are not co-members.
        complete_txns: Dict[str, Set[str]] = {}
        txn_external_deps: Dict[str, Set[str]] = {}
        for txid, ops in txns.items():
            if txid in self._cancelled:
                continue
            members = self._members_declared(ops)
            if not (members <= received):
                continue  # partial delivery: not yet complete
            complete_txns[txid] = members
            ext: Set[str] = set()
            for m in members:
                env = self._ops.get(m)
                if env is None:
                    continue
                for d in env.deps:
                    if d and d not in members:
                        ext.add(d)
            txn_external_deps[txid] = ext

        # Fixpoint where the unit of commit is a whole transaction (atomic) or a
        # solo op.  Monotonic + set-based ⇒ order/duplicate/replay independent.
        committed_ops: Set[str] = set()
        committed_txns: Set[str] = set()
        member_of = {m: txid for txid, ms in complete_txns.items() for m in ms}

        changed = True
        while changed:
            changed = False
            # commit whole complete transactions whose external deps are met.
            for txid, members in complete_txns.items():
                if txid in committed_txns:
                    continue
                if all(d in committed_ops for d in txn_external_deps[txid]):
                    committed_txns.add(txid)
                    committed_ops |= members
                    changed = True
            # commit solo ops (no transaction) whose deps are met.
            for op_id, env in self._ops.items():
                if op_id in committed_ops or op_id in member_of:
                    continue
                if env.transaction_id:
                    continue  # member of an incomplete/cancelled txn
                if all(d in committed_ops for d in env.deps if d):
                    committed_ops.add(op_id)
                    changed = True

        # Build documents from committed insert/delete ops; references from
        # committed reference ops.
        docs: Dict[str, RGA] = {}
        references: Dict[str, Envelope] = {}
        # deterministic application order: opId total order (RGA is order-free,
        # but a stable order keeps rebuilds identical byte-for-byte).
        for op_id in sorted(committed_ops):
            env = self._ops[op_id]
            if env.op_type == "reference":
                references[op_id] = env
            else:
                rga = docs.setdefault(env.document_id, RGA())
                rga.apply(env)

        self._docs = docs
        self._references = references
        self._committed_txns = committed_txns
        self._committed_ops = committed_ops
        self._dirty = False

    # ---------------------------------------------------------------- reads

    def document_ids(self) -> List[str]:
        self._recompute()
        return sorted(self._docs.keys())

    def document_text(self, document_id: str) -> str:
        self._recompute()
        rga = self._docs.get(document_id)
        return rga.text() if rga else ""

    def document_texts(self) -> Dict[str, str]:
        self._recompute()
        return {doc_id: rga.text() for doc_id, rga in sorted(self._docs.items())}

    def references(self) -> List[Dict[str, Any]]:
        self._recompute()
        out = []
        for op_id in sorted(self._references.keys()):
            env = self._references[op_id]
            out.append(
                {
                    "opId": op_id,
                    "sourceDocument": env.document_id,
                    "targetDocument": env.payload.get("targetDocument"),
                    "targetAnchor": env.payload.get("targetAnchor"),
                    "label": env.payload.get("label", ""),
                }
            )
        return out

    def committed_transactions(self) -> Set[str]:
        self._recompute()
        return set(self._committed_txns)

    def is_committed(self, op_id: str) -> bool:
        self._recompute()
        return op_id in self._committed_ops

    def pending_transactions(self) -> List[str]:
        """Transactions received but not yet visible (missing members / deps /
        cancelled-not-yet-known).  Useful for the timeline UI."""
        self._recompute()
        result = []
        for txid in self._transactions():
            if txid not in self._committed_txns and txid not in self._cancelled:
                result.append(txid)
        return sorted(result)

    # --------------------------------------------------------- version vector

    def version_vector(self) -> Dict[str, int]:
        """Workspace-wide version vector over *all received* ops (committed or
        not) so a reconnecting client can request exactly what it is missing."""
        vv: Dict[str, int] = {}
        for env in self._ops.values():
            if env.seq > vv.get(env.actor_id, 0):
                vv[env.actor_id] = env.seq
        return vv

    # ------------------------------------------------------------- hashing

    def document_set_hash(self) -> str:
        """Hash over the whole committed document set + references.

        Two replicas with the same committed transaction set produce the same
        value regardless of delivery order."""
        self._recompute()
        h = hashlib.sha256()
        for doc_id in sorted(self._docs.keys()):
            h.update(b"doc:")
            h.update(doc_id.encode("utf-8"))
            h.update(b"=")
            h.update(self._docs[doc_id].state_hash().encode("utf-8"))
            h.update(b"\n")
        for op_id in sorted(self._references.keys()):
            env = self._references[op_id]
            h.update(b"ref:")
            h.update(op_id.encode("utf-8"))
            h.update(b"->")
            h.update((env.payload.get("targetDocument") or "").encode("utf-8"))
            h.update(b"@")
            h.update((env.payload.get("targetAnchor") or "").encode("utf-8"))
            h.update(b"\n")
        return h.hexdigest()

    def transaction_hash(self, transaction_id: str) -> Optional[str]:
        """Deterministic hash of a committed transaction's member ops.

        Returns None if the transaction is not committed (so half-states have no
        hash).  The hash is over the sorted member opIds and their payloads, so
        it is identical on every replica that has committed it."""
        self._recompute()
        if transaction_id not in self._committed_txns:
            return None
        members = sorted(
            op_id
            for op_id, env in self._ops.items()
            if env.transaction_id == transaction_id
        )
        h = hashlib.sha256()
        h.update(transaction_id.encode("utf-8"))
        for op_id in members:
            env = self._ops[op_id]
            h.update(b"|")
            h.update(op_id.encode("utf-8"))
            h.update(b":")
            h.update(env.document_id.encode("utf-8"))
            h.update(b":")
            h.update(_canonical_payload(env).encode("utf-8"))
        return h.hexdigest()

    def all_transaction_hashes(self) -> Dict[str, str]:
        self._recompute()
        return {
            txid: self.transaction_hash(txid) or ""
            for txid in sorted(self._committed_txns)
        }

    # --------------------------------------------------------------- export

    def received_ops(self) -> List[Dict[str, Any]]:
        return [self._ops[k].to_dict() for k in sorted(self._ops.keys())]

    def cancelled_ids(self) -> List[str]:
        return sorted(self._cancelled)


def _canonical_payload(env: Envelope) -> str:
    p = env.payload
    t = p.get("type")
    if t == "insert":
        return f"insert:{p.get('char','')}:{p.get('originLeft') or ''}"
    if t == "delete":
        return f"delete:{p.get('target','')}"
    if t == "reference":
        return (
            f"reference:{p.get('targetDocument','')}:"
            f"{p.get('targetAnchor') or ''}:{p.get('label','')}"
        )
    return str(p)
