"""Comments and suggested edits layered on the stable-id RGA foundation.

A :class:`ReviewWorkspace` owns one text document (the *body*, an
:class:`rga.RGA`) plus a set of **comments** and **suggested edits**, all carried
as ordinary envelopes so they inherit actor/seq monotonicity, opId de-dup and
the pending mechanism.

Anchoring
---------
Comments and suggestions anchor to a *character-id range* ``[anchorStart,
anchorEnd]`` of stable element ids.  Anchors never move: after concurrent body
inserts/deletes we simply re-resolve the range against the converged body RGA.
Resolution is one of:

* ``pending``  – an anchor element has not been integrated yet;
* ``anchored`` – at least one element in the range is still visible;
* ``orphaned`` – every element in the range has been deleted (tombstoned).  The
  comment/suggestion is kept in an explainable ``orphaned`` state rather than
  silently dropped, and compaction pins those tombstones so it stays resolvable.

Accepting a suggestion
----------------------
Acceptance **materialises a deterministic CRDT transaction**: delete ops for the
current user content in the range plus insert ops for the replacement text,
authored by a synthetic actor ``acc:<suggestionId>`` with deterministic seqs.
Because the whole thing is a pure function of the suggestion and the converged
body, every replica derives byte-identical ops with identical opIds — so
**repeated, stale, or concurrent accepts collapse via opId de-dup and never edit
the body twice**.  Rejection only changes the suggestion's status.

Convergence is verifiable through :meth:`ReviewWorkspace.review_hash`, computed
over the visible body text plus comment/suggestion states, making it invariant
to tombstone compaction.
"""

from __future__ import annotations

import hashlib
from typing import Any, Dict, List, Optional, Set, Tuple

from envelope import Envelope
from rga import RGA

# Synthetic actor prefix for materialised accept operations.
ACCEPT_ACTOR_PREFIX = "acc:"


class ReviewWorkspace:
    def __init__(self, body_document_id: str = "body") -> None:
        self._body_doc = body_document_id
        self._ops: Dict[str, Envelope] = {}  # opId -> envelope (a set)
        # derived state, rebuilt on demand
        self._body = RGA()
        self._comments: Dict[str, Dict[str, Any]] = {}
        self._suggestions: Dict[str, Dict[str, Any]] = {}
        self._dirty = True

    # ------------------------------------------------------------ ingestion

    def add(self, env: Envelope) -> bool:
        if env.op_id in self._ops:
            return False
        self._ops[env.op_id] = env
        self._dirty = True
        return True

    def has_op(self, op_id: str) -> bool:
        return op_id in self._ops

    # -------------------------------------------------------------- compute

    def _recompute(self) -> None:
        if not self._dirty:
            return

        # 1. Base body from user insert/delete ops (and any already-materialised
        #    accept ops that happen to be in the log; recompute regenerates them
        #    deterministically anyway).
        body = RGA()
        for op_id in sorted(self._ops.keys()):
            env = self._ops[op_id]
            if env.op_type in ("insert", "delete") and not env.actor_id.startswith(
                ACCEPT_ACTOR_PREFIX
            ):
                body.apply(env)

        # 2. Gather comments & suggestions and resolve their statuses.
        comments: Dict[str, Dict[str, Any]] = {}
        suggestions: Dict[str, Dict[str, Any]] = {}
        comment_statuses: Dict[str, Set[str]] = {}
        suggestion_statuses: Dict[str, Set[str]] = {}

        for op_id in sorted(self._ops.keys()):
            env = self._ops[op_id]
            p = env.payload
            t = env.op_type
            if t == "comment":
                comments[p["commentId"]] = {
                    "commentId": p["commentId"],
                    "anchorStart": p["anchorStart"],
                    "anchorEnd": p["anchorEnd"],
                    "body": p["body"],
                    "author": env.actor_id,
                }
            elif t == "comment_status":
                comment_statuses.setdefault(p["commentId"], set()).add(p["status"])
            elif t == "suggestion":
                suggestions[p["suggestionId"]] = {
                    "suggestionId": p["suggestionId"],
                    "anchorStart": p["anchorStart"],
                    "anchorEnd": p["anchorEnd"],
                    "replacement": p["replacement"],
                    "author": env.actor_id,
                }
            elif t == "suggestion_status":
                suggestion_statuses.setdefault(p["suggestionId"], set()).add(
                    p["status"]
                )

        # 3. Materialise accepted suggestions deterministically (sorted by id).
        #    Each accept is applied to the running body; opIds are a pure
        #    function of the suggestion, so this is idempotent across replicas.
        resolved_suggestion_status: Dict[str, str] = {}
        for sid in sorted(suggestions.keys()):
            resolved_suggestion_status[sid] = self._resolve_suggestion_status(
                suggestion_statuses.get(sid, set())
            )

        for sid in sorted(suggestions.keys()):
            if resolved_suggestion_status[sid] != "accepted":
                continue
            self._materialise_accept(body, suggestions[sid])

        # 4. Resolve comment states & anchor resolution against final body.
        for cid, c in comments.items():
            c["status"] = self._resolve_comment_status(comment_statuses.get(cid, set()))
            c["anchorState"] = self._resolve_anchor(
                body, c["anchorStart"], c["anchorEnd"]
            )
        for sid, s in suggestions.items():
            s["status"] = resolved_suggestion_status[sid]
            s["anchorState"] = self._resolve_anchor(
                body, s["anchorStart"], s["anchorEnd"]
            )

        self._body = body
        self._comments = comments
        self._suggestions = suggestions
        self._dirty = False

    # ------------------------------------------------------- status lattices

    @staticmethod
    def _resolve_suggestion_status(statuses: Set[str]) -> str:
        """Deterministic, order-independent resolution.  Accept wins over reject
        so that a concurrent accept + reject always materialises exactly once."""
        if "accepted" in statuses:
            return "accepted"
        if "rejected" in statuses:
            return "rejected"
        return "pending"

    @staticmethod
    def _resolve_comment_status(statuses: Set[str]) -> str:
        if "resolved" in statuses:
            return "resolved"
        return "open"

    # ------------------------------------------------------ anchor resolution

    def _resolve_anchor(self, body: RGA, start: str, end: str) -> str:
        if not body.has_element(start) or not body.has_element(end):
            return "pending"
        interval = self._interval_ids(body, start, end)
        if any(body.is_visible(i) for i in interval):
            return "anchored"
        return "orphaned"

    @staticmethod
    def _interval_ids(body: RGA, start: str, end: str) -> List[str]:
        ordered = [e["id"] for e in body.ordered_elements()]
        try:
            i = ordered.index(start)
            j = ordered.index(end)
        except ValueError:
            return []
        if i > j:
            i, j = j, i
        return ordered[i : j + 1]

    # ---------------------------------------------------- accept materialise

    def _materialise_accept(self, body: RGA, suggestion: Dict[str, Any]) -> None:
        """Apply the deterministic CRDT transaction for one accepted suggestion.

        Delete every *user-authored* element currently in the anchor range, then
        insert the replacement text anchored at ``anchorStart``.  All ops use the
        synthetic actor ``acc:<suggestionId>`` with deterministic seqs, so the
        opIds are identical on every replica and re-running is a no-op."""
        sid = suggestion["suggestionId"]
        start = suggestion["anchorStart"]
        end = suggestion["anchorEnd"]
        replacement = suggestion["replacement"]
        actor = f"{ACCEPT_ACTOR_PREFIX}{sid}"

        interval = self._interval_ids(body, start, end)
        # Only delete user content; never re-delete another accept's insertions.
        targets = [i for i in interval if not i.startswith(ACCEPT_ACTOR_PREFIX)]

        seq = 0
        for target in targets:
            seq += 1
            env = Envelope.delete(self._body_doc, actor, seq, target)
            body.apply(env)

        origin = start  # insert replacement right after the range start anchor
        for ch in replacement:
            seq += 1
            env = Envelope.insert(self._body_doc, actor, seq, ch, origin)
            body.apply(env)
            origin = env.op_id

    # ---------------------------------------------------------------- reads

    def body_text(self) -> str:
        self._recompute()
        return self._body.text()

    def comments(self) -> List[Dict[str, Any]]:
        self._recompute()
        return [self._comments[c] for c in sorted(self._comments.keys())]

    def suggestions(self) -> List[Dict[str, Any]]:
        self._recompute()
        return [self._suggestions[s] for s in sorted(self._suggestions.keys())]

    def comment_state(self, comment_id: str) -> Optional[Dict[str, Any]]:
        self._recompute()
        return self._comments.get(comment_id)

    def suggestion_state(self, suggestion_id: str) -> Optional[Dict[str, Any]]:
        self._recompute()
        return self._suggestions.get(suggestion_id)

    def version_vector(self) -> Dict[str, int]:
        vv: Dict[str, int] = {}
        for env in self._ops.values():
            if env.seq > vv.get(env.actor_id, 0):
                vv[env.actor_id] = env.seq
        return vv

    def anchored_element_ids(self) -> Set[str]:
        """Every element id referenced by a comment/suggestion anchor range —
        these tombstones must survive compaction so orphaned anchors stay
        explainable."""
        self._recompute()
        keep: Set[str] = set()
        for c in list(self._comments.values()) + list(self._suggestions.values()):
            for i in self._interval_ids(self._body, c["anchorStart"], c["anchorEnd"]):
                keep.add(i)
            keep.add(c["anchorStart"])
            keep.add(c["anchorEnd"])
        return keep

    # ------------------------------------------------------------- hashing

    def review_hash(self) -> str:
        """Verifiable, compaction-invariant hash over the visible body text plus
        comment/suggestion states.  Two replicas with the same op set agree; the
        value does not change when tombstones are compacted (text + states are
        preserved)."""
        self._recompute()
        h = hashlib.sha256()
        h.update(b"text:")
        h.update(self._body.text().encode("utf-8"))
        h.update(b"\n")
        for cid in sorted(self._comments.keys()):
            c = self._comments[cid]
            h.update(
                f"c:{cid}:{c['status']}:{c['anchorState']}:{c['body']}\n".encode("utf-8")
            )
        for sid in sorted(self._suggestions.keys()):
            s = self._suggestions[sid]
            h.update(
                f"s:{sid}:{s['status']}:{s['anchorState']}:{s['replacement']}\n".encode(
                    "utf-8"
                )
            )
        return h.hexdigest()

    def body_hash(self) -> str:
        self._recompute()
        return self._body.state_hash()

    # ---------------------------------------------------------- snapshots

    def snapshot(self) -> Dict[str, Any]:
        """Full review state = the raw op set (body is derived).  Rehydrating and
        replaying yields the identical committed state (restart/recovery)."""
        return {
            "bodyDocument": self._body_doc,
            "operations": [self._ops[k].to_dict() for k in sorted(self._ops.keys())],
        }

    @staticmethod
    def from_snapshot(snap: Dict[str, Any]) -> "ReviewWorkspace":
        rw = ReviewWorkspace(snap.get("bodyDocument", "body"))
        for env_dict in snap.get("operations", []):
            rw.add(Envelope.from_dict(env_dict))
        return rw

    def compact(self, watermark: Dict[str, int]) -> int:
        """Compact body tombstones the watermark has cleared, while pinning any
        tombstone still referenced by a comment/suggestion anchor so orphaned
        anchors remain explainable.  review_hash is invariant across this."""
        self._recompute()
        keep = self.anchored_element_ids()
        return self._body.compact(watermark, keep_ids=keep)

    def received_ops(self) -> List[Dict[str, Any]]:
        return [self._ops[k].to_dict() for k in sorted(self._ops.keys())]
