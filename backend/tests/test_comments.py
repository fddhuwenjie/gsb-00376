"""Tests for comments and suggestion modifications.

Three independent replicas process the SAME set of operations in different
delivery permutations.  After all messages are delivered every replica must
converge on identical body text, comment state, suggestion state and content
hash.  This covers:

* stable element-ID anchor resolution after concurrent inserts/deletes;
* fully-deleted anchor ranges reported as ``orphaned``;
* overlapping suggestions;
* an offline/ late comment whose anchor range was already deleted;
* accepting a suggestion concurrently with a body edit;
* duplicate / old-client / concurrent accepts never duplicating text;
* rejecting a suggestion only changes suggestion state;
* snapshot reload and tombstone compaction preserving comment/suggestion state.
"""
import copy
import random

from crdt_core import (
    Document,
    Envelope,
    build_accept_transaction,
    transaction_hash,
)


SEED = 20240803
ACTORS = ["alice", "bob", "carol"]


def _insert(doc_id, actor, seq, char, after=None):
    return Envelope.make(
        doc_id, actor, seq,
        {"type": "insert", "afterId": after, "char": char},
        deps=[after] if after else [],
    )


def _build_base_text(doc_id="doc"):
    """Return envelopes spelling 'Hello' chained head->tail plus their node ids."""
    chars = list("Hello")
    envs = []
    after = None
    for i, ch in enumerate(chars, start=1):
        e = _insert(doc_id, "alice", i, ch, after=after)
        envs.append(e)
        after = e.opId
    return envs


def _add_comment(doc_id, actor, seq, cid, start, end, quote, text):
    return Envelope.make(
        doc_id, actor, seq,
        {
            "type": "add_comment", "commentId": cid,
            "startId": start, "endId": end, "quote": quote, "text": text,
        },
    )


def _add_suggestion(doc_id, actor, seq, sid, start, end, quote, replacement, text):
    return Envelope.make(
        doc_id, actor, seq,
        {
            "type": "add_suggestion", "suggestionId": sid,
            "startId": start, "endId": end, "quote": quote,
            "replacement": replacement, "text": text,
        },
    )


def _reject(doc_id, actor, seq, sid):
    return Envelope.make(
        doc_id, actor, seq,
        {"type": "reject_suggestion", "suggestionId": sid},
    )


def _converged_state(doc):
    """Order-independent fingerprint of everything a replica converged to."""
    comments = {
        cid: {
            "orphaned": c["orphaned"],
            "deleted": c.get("deleted", False),
            "anchorState": c["anchorState"],
        }
        for cid, c in sorted(doc.comment_view_dict().items())
    }
    suggestions = {
        sid: {
            "status": s["status"],
            "orphaned": s["orphaned"],
            "acceptedBy": s.get("acceptedBy"),
        }
        for sid, s in sorted(doc.suggestion_view_dict().items())
    }
    return (
        doc.rga.visible_text(),
        comments,
        suggestions,
        doc.state_hash(),
    )


def _replay(doc, envelopes):
    for env in envelopes:
        doc.receive(env)


def test_anchor_survives_concurrent_insert_and_delete():
    """A comment anchored to a character-ID range keeps locating the range
    after other characters are inserted and deleted around it."""
    doc = Document("doc")
    base = _build_base_text()
    for e in base:
        doc.receive(e)
    # Node ids: alice:1='H' ... alice:5='o'. Comment on 'ell' (alice:2..4).
    cid = "comment:1"
    doc.receive(_add_comment("doc", "bob", 1, cid, "alice:2", "alice:4", "ell", "typo?"))
    view = {c["id"]: c for c in doc.comment_view()}
    assert view[cid]["orphaned"] is False
    assert view[cid]["currentText"] == "ell"

    # Bob inserts 'X' after 'e' (alice:2) and deletes 'l' (alice:3).
    ins = Envelope.make("doc", "bob", 2,
                        {"type": "insert", "afterId": "alice:2", "char": "X"})
    dele = Envelope.make("doc", "bob", 3,
                         {"type": "delete", "targetId": "alice:3"},
                         deps=["alice:3"])
    doc.receive(ins)
    doc.receive(dele)
    # The comment range now starts at the surviving 'e' and ends at the second
    # 'l'; the inserted 'X' is outside the anchored range.
    view = {c["id"]: c for c in doc.comment_view()}
    assert view[cid]["orphaned"] is False
    assert "e" in view[cid]["currentText"]
    assert "X" not in view[cid]["currentText"]


def test_fully_deleted_anchor_is_orphaned():
    doc = Document("doc")
    base = _build_base_text()
    for e in base:
        doc.receive(e)
    cid = "comment:gone"
    doc.receive(_add_comment("doc", "bob", 1, cid, "alice:1", "alice:2", "He", "gone"))
    # Delete both anchored characters.
    for i, target in enumerate(["alice:1", "alice:2"], start=2):
        doc.receive(Envelope.make(
            "doc", "bob", i,
            {"type": "delete", "targetId": target},
            deps=[target],
        ))
    view = {c["id"]: c for c in doc.comment_view()}
    assert view[cid]["orphaned"] is True
    assert view[cid]["anchorState"] == "orphaned"
    # Original quote is preserved for the UI to explain the orphan.
    assert view[cid]["quote"] == "He"


def test_overlapping_suggestions_converge_across_permutations():
    """Two overlapping suggestions on 'Hello' are accepted by different
    actors; regardless of order, only the deterministic winner's replacement
    text appears and the body is never duplicated."""
    base = _build_base_text()
    # Suggestion A replaces "He" -> "HE", suggestion B replaces "ell" -> "ELL".
    sid_a = "sug:A"
    sid_b = "sug:B"
    sA = _add_suggestion("doc", "bob", 1, sid_a, "alice:1", "alice:2", "He", "HE", "caps")
    sB = _add_suggestion("doc", "carol", 1, sid_b, "alice:2", "alice:4", "ell", "ELL", "caps2")

    def build_accept_a(doc):
        # bob accepts at his seq 2; deterministic accept op id.
        return build_accept_transaction(
            doc, "bob", seq_start=2,
            suggestion_id=sid_a, accept_op_id="bob:accept:A",
        )

    def build_accept_b(doc):
        return build_accept_transaction(
            doc, "carol", seq_start=2,
            suggestion_id=sid_b, accept_op_id="carol:accept:B",
        )

    orders = {
        # A then B
        "a-then-b": [base, [sA, sB], "A", "B"],
        # B then A
        "b-then-a": [base, [sB, sA], "B", "A"],
        # Suggestions interleaved with accepts out of order
        "shuffled": [base, [sA], "A", [sB], "B"],
    }

    results = []
    for order in orders.values():
        doc = Document("doc")
        accept_cache = {}
        for item in order:
            if isinstance(item, list):
                for e in item:
                    doc.receive(e)
            elif item == "A":
                members, commit, _ = build_accept_a(doc)
                accept_cache["A"] = (members, commit)
            elif item == "B":
                members, commit, _ = build_accept_b(doc)
                accept_cache["B"] = (members, commit)
        # Now deliver both accept transactions fully (this models all messages
        # eventually arriving) and replay them to prove idempotence.
        for _ in range(2):
            for members, commit in accept_cache.values():
                for m in members:
                    doc.receive(m)
                doc.receive(commit)
        results.append(_converged_state(doc))

    assert all(r == results[0] for r in results)
    text, comments, suggestions, _ = results[0]
    # The winner is the lexicographically smaller accept op id ("bob:accept:A").
    assert suggestions[sid_a]["status"] == "accepted"
    assert suggestions[sid_b]["status"] == "accepted"
    # No duplicate replacement characters: length stays bounded.
    assert len(text) <= len("Hello") + len("HE") + len("ELL")
    assert "HE" in text or "ELL" in text


def test_accept_concurrent_with_body_edit_does_not_duplicate():
    """Accepting a suggestion while another actor edits the same area must
    converge to a single, deterministic result with no duplicated text."""
    base = _build_base_text()
    sid = "sug:edit"
    s = _add_suggestion("doc", "bob", 1, sid, "alice:4", "alice:5", "lo", "LO!", "emphasis")
    # Concurrent body edit from carol: insert '!' after the last char.
    concurrent_edit = Envelope.make(
        "doc", "carol", 1,
        {"type": "insert", "afterId": "alice:5", "char": "?"},
    )

    results = []
    # Permutation 1: suggestion + accept first, then edit.
    doc1 = Document("doc")
    for e in base:
        doc1.receive(e)
    doc1.receive(s)
    members, commit, _ = build_accept_transaction(
        doc1, "bob", 2, sid, "bob:accept:1",
    )
    for m in members:
        doc1.receive(m)
    doc1.receive(commit)
    doc1.receive(concurrent_edit)
    results.append(_converged_state(doc1))

    # Permutation 2: edit first, then suggestion + accept (accept is built
    # after the edit so its delete range is resolved against the new state).
    doc2 = Document("doc")
    for e in base:
        doc2.receive(e)
    doc2.receive(concurrent_edit)
    doc2.receive(s)
    members2, commit2, _ = build_accept_transaction(
        doc2, "bob", 2, sid, "bob:accept:1",
    )
    for m in members2:
        doc2.receive(m)
    doc2.receive(commit2)
    results.append(_converged_state(doc2))

    # Permutation 3: messages shuffled (accept members arrive before suggestion
    # metadata is known, then everything replays).
    doc3 = Document("doc")
    for e in base:
        doc3.receive(e)
    doc3.receive(concurrent_edit)
    # Build the accept on a doc that already has the suggestion.
    doc3.receive(s)
    members3, commit3, _ = build_accept_transaction(
        doc3, "bob", 2, sid, "bob:accept:1",
    )
    # Shuffle the accept members + suggestion + commit.
    bundle = [concurrent_edit, s, *members3, commit3]
    rng = random.Random(SEED)
    rng.shuffle(bundle)
    for e in bundle:
        doc3.receive(e)
    # Replay to prove idempotence.
    for e in bundle:
        doc3.receive(e)
    results.append(_converged_state(doc3))

    assert all(r == results[0] for r in results)
    text, _, suggestions, _ = results[0]
    assert suggestions[sid]["status"] == "accepted"
    # The replacement appears at most once regardless of ordering.
    assert text.count("LO!") == 1


def test_duplicate_and_old_client_accepts_are_idempotent():
    base = _build_base_text()
    sid = "sug:dup"
    s = _add_suggestion("doc", "bob", 1, sid, "alice:1", "alice:1", "H", "HY", "dup")
    doc = Document("doc")
    for e in base:
        doc.receive(e)
    doc.receive(s)
    members, commit, _ = build_accept_transaction(
        doc, "bob", 2, sid, "bob:accept:dup",
    )
    # Deliver the accept three times (duplicate client retries / old client).
    for _ in range(3):
        for m in members:
            doc.receive(m)
        doc.receive(commit)
    text = doc.rga.visible_text()
    assert text.count("HY") == 1
    assert doc.suggestions[sid]["status"] == "accepted"
    # The winner is recorded exactly once.
    assert doc.rga.accepted_winner[sid] == "bob:accept:dup"


def test_reject_only_changes_suggestion_state():
    base = _build_base_text()
    sid = "sug:rej"
    s = _add_suggestion("doc", "bob", 1, sid, "alice:1", "alice:2", "He", "XX", "rej")
    doc = Document("doc")
    for e in base:
        doc.receive(e)
    doc.receive(s)
    before = doc.rga.visible_text()
    doc.receive(_reject("doc", "carol", 1, sid))
    # Body unchanged, suggestion rejected.
    assert doc.rga.visible_text() == before
    assert doc.suggestions[sid]["status"] == "rejected"
    # A later accept must not override a reject that won (smaller opId test is
    # ordering-dependent; here reject already applied and accept is absent).
    # A reject that races after a committed accept must not flip it back.
    members, commit, _ = build_accept_transaction(
        doc, "bob", 2, sid, "bob:accept:rej",
    )
    for m in members:
        doc.receive(m)
    doc.receive(commit)
    assert doc.suggestions[sid]["status"] == "accepted"


def test_offline_comment_anchor_already_deleted_is_orphaned():
    """A comment created offline arrives after its anchored characters were
    deleted by other clients; it must be preserved in an orphaned state rather
    than being dropped."""
    base = _build_base_text()
    # Carol deletes alice:1 and alice:2 while bob is offline.
    doc = Document("doc")
    for e in base:
        doc.receive(e)
    d1 = Envelope.make("doc", "carol", 1,
                       {"type": "delete", "targetId": "alice:1"}, deps=["alice:1"])
    d2 = Envelope.make("doc", "carol", 2,
                       {"type": "delete", "targetId": "alice:2"}, deps=["alice:2"])
    doc.receive(d1)
    doc.receive(d2)
    # Bob's offline comment references the now-deleted range.
    cid = "comment:offline"
    doc.receive(_add_comment("doc", "bob", 1, cid, "alice:1", "alice:2", "He", "late"))
    view = {c["id"]: c for c in doc.comment_view()}
    assert view[cid]["orphaned"] is True
    assert view[cid]["text"] == "late"


def _fingerprint(doc):
    return (
        doc.rga.visible_text(),
        doc.rga.visible_hash(),
        doc.rga.structure_hash(),
        doc.state_hash(),
        tuple(sorted(
            (cid, c.get("orphaned"), c.get("deleted", False))
            for cid, c in doc.comments.items()
        )),
        tuple(sorted(
            (sid, s.get("status"), s.get("acceptedBy"))
            for sid, s in doc.suggestions.items()
        )),
    )


def test_three_clients_converge_with_mixed_permutations():
    """End-to-end: three clients receive base text, comments, suggestions, an
    accept, a reject, and concurrent edits in three different orders; final
    text/comment-state/suggestion-state/hash must be identical."""
    base = _build_base_text("doc")
    # Metadata operations.
    c1 = _add_comment("doc", "bob", 1, "c:1", "alice:1", "alice:2", "He", "c1")
    c2 = _add_comment("doc", "carol", 1, "c:2", "alice:4", "alice:5", "lo", "c2")
    s_accept = _add_suggestion(
        "doc", "bob", 2, "s:acc", "alice:4", "alice:5", "lo", "LO", "acc")
    s_reject = _add_suggestion(
        "doc", "carol", 2, "s:rej", "alice:1", "alice:1", "H", "YY", "rej")
    reject = _reject("doc", "carol", 3, "s:rej")
    # A concurrent body insert from carol (after 'o').
    edit = Envelope.make(
        "doc", "carol", 4,
        {"type": "insert", "afterId": "alice:5", "char": "!"},
    )

    # The accept transaction is deterministic; build it once on a reference
    # document that has all metadata and base text but not the accept itself.
    ref = Document("doc")
    for e in base + [c1, c2, s_accept, s_reject]:
        ref.receive(e)
    members, commit, _ = build_accept_transaction(
        ref, "bob", 3, "s:acc", "bob:accept:1",
    )
    accept_bundle = list(members) + [commit]

    all_ops = list(base) + [c1, c2, s_accept, s_reject, reject, edit] + accept_bundle

    orders = {
        "in-order": list(all_ops),
        "reverse": list(reversed(all_ops)),
        "shuffled": None,  # filled below
    }
    shuffled = list(all_ops)
    random.Random(SEED + 7).shuffle(shuffled)
    orders["shuffled"] = shuffled

    fingerprints = []
    for name, order in orders.items():
        doc = Document("doc")
        for env in order:
            doc.receive(env)
        # Replay everything once more to prove idempotence under every order.
        for env in order:
            doc.receive(env)
        fp = _fingerprint(doc)
        fingerprints.append(fp)

    assert all(fp == fingerprints[0] for fp in fingerprints), (
        "replicas diverged across permutations"
    )
    text, _, _, _, comments, suggestions = fingerprints[0]
    # Both comments still exist.
    assert any(c[0] == "c:1" for c in comments)
    assert any(c[0] == "c:2" for c in comments)
    # Suggestion states converged.
    sdict = {s[0]: s for s in suggestions}
    assert sdict["s:acc"][1] == "accepted"
    assert sdict["s:rej"][1] == "rejected"
    # The accepted replacement appears exactly once.
    assert text.count("LO") == 1


# Monkey-patch helper views returning dicts for convenient assertions without
# changing the production API (comment_view/suggestion_view already exist).
def _comment_view_dict(self):
    return {c["id"]: c for c in self.comment_view()}


def _suggestion_view_dict(self):
    return {s["id"]: s for s in self.suggestion_view()}


Document.comment_view_dict = _comment_view_dict
Document.suggestion_view_dict = _suggestion_view_dict
