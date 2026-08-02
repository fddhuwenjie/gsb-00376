/**
 * Comments and suggested edits — TypeScript mirror of backend/review.py.
 *
 * Anchors reference a character-id range of stable element ids and are
 * re-resolved against the converged body RGA (pending / anchored / orphaned).
 * Accepting a suggestion materialises a deterministic CRDT transaction authored
 * by a synthetic actor `acc:<suggestionId>`, so repeated / stale / concurrent
 * accepts collapse via opId de-dup and never edit the body twice.  Rejection
 * only changes state.  review_hash is over the visible text + states, hence
 * invariant to tombstone compaction.
 *
 * MUST stay behaviourally identical to the Python reference (same review hash).
 */

import { Envelope, makeDelete, makeInsert } from './envelope';
import { RGA } from './rga';
import { sha256Hex } from './sha256';

const ACCEPT_ACTOR_PREFIX = 'acc:';
const encoder = new TextEncoder();

export interface CommentView {
  commentId: string;
  anchorStart: string;
  anchorEnd: string;
  body: string;
  author: string;
  status: string;
  anchorState: string;
}

export interface SuggestionView {
  suggestionId: string;
  anchorStart: string;
  anchorEnd: string;
  replacement: string;
  author: string;
  status: string;
  anchorState: string;
}

export class ReviewWorkspace {
  private ops = new Map<string, Envelope>();
  private body = new RGA();
  private commentsMap = new Map<string, CommentView>();
  private suggestionsMap = new Map<string, SuggestionView>();
  private dirty = true;

  constructor(private bodyDoc: string = 'body') {}

  add(env: Envelope): boolean {
    if (this.ops.has(env.opId)) return false;
    this.ops.set(env.opId, env);
    this.dirty = true;
    return true;
  }

  hasOp(opId: string): boolean {
    return this.ops.has(opId);
  }

  private recompute(): void {
    if (!this.dirty) return;

    const body = new RGA();
    for (const opId of Array.from(this.ops.keys()).sort()) {
      const env = this.ops.get(opId)!;
      const t = env.payload.type;
      if (
        (t === 'insert' || t === 'delete') &&
        !env.actorId.startsWith(ACCEPT_ACTOR_PREFIX)
      ) {
        body.apply(env);
      }
    }

    const comments = new Map<string, CommentView>();
    const suggestions = new Map<string, SuggestionView>();
    const commentStatuses = new Map<string, Set<string>>();
    const suggestionStatuses = new Map<string, Set<string>>();

    for (const opId of Array.from(this.ops.keys()).sort()) {
      const env = this.ops.get(opId)!;
      const p = env.payload as any;
      switch (env.payload.type) {
        case 'comment':
          comments.set(p.commentId, {
            commentId: p.commentId,
            anchorStart: p.anchorStart,
            anchorEnd: p.anchorEnd,
            body: p.body,
            author: env.actorId,
            status: 'open',
            anchorState: 'pending',
          });
          break;
        case 'comment_status': {
          const s = commentStatuses.get(p.commentId) || new Set<string>();
          s.add(p.status);
          commentStatuses.set(p.commentId, s);
          break;
        }
        case 'suggestion':
          suggestions.set(p.suggestionId, {
            suggestionId: p.suggestionId,
            anchorStart: p.anchorStart,
            anchorEnd: p.anchorEnd,
            replacement: p.replacement,
            author: env.actorId,
            status: 'pending',
            anchorState: 'pending',
          });
          break;
        case 'suggestion_status': {
          const s = suggestionStatuses.get(p.suggestionId) || new Set<string>();
          s.add(p.status);
          suggestionStatuses.set(p.suggestionId, s);
          break;
        }
        default:
          break;
      }
    }

    const resolvedSuggestionStatus = new Map<string, string>();
    for (const sid of Array.from(suggestions.keys()).sort()) {
      resolvedSuggestionStatus.set(
        sid,
        this.resolveSuggestionStatus(suggestionStatuses.get(sid) || new Set())
      );
    }

    for (const sid of Array.from(suggestions.keys()).sort()) {
      if (resolvedSuggestionStatus.get(sid) !== 'accepted') continue;
      this.materialiseAccept(body, suggestions.get(sid)!);
    }

    for (const [cid, c] of comments) {
      c.status = this.resolveCommentStatus(commentStatuses.get(cid) || new Set());
      c.anchorState = this.resolveAnchor(body, c.anchorStart, c.anchorEnd);
    }
    for (const [sid, s] of suggestions) {
      s.status = resolvedSuggestionStatus.get(sid)!;
      s.anchorState = this.resolveAnchor(body, s.anchorStart, s.anchorEnd);
    }

    this.body = body;
    this.commentsMap = comments;
    this.suggestionsMap = suggestions;
    this.dirty = false;
  }

  private resolveSuggestionStatus(statuses: Set<string>): string {
    if (statuses.has('accepted')) return 'accepted';
    if (statuses.has('rejected')) return 'rejected';
    return 'pending';
  }

  private resolveCommentStatus(statuses: Set<string>): string {
    return statuses.has('resolved') ? 'resolved' : 'open';
  }

  private resolveAnchor(body: RGA, start: string, end: string): string {
    if (!body.hasElement(start) || !body.hasElement(end)) return 'pending';
    const interval = this.intervalIds(body, start, end);
    if (interval.some((i) => body.isVisible(i))) return 'anchored';
    return 'orphaned';
  }

  private intervalIds(body: RGA, start: string, end: string): string[] {
    const ordered = body.orderedElements().map((e) => e.id);
    let i = ordered.indexOf(start);
    let j = ordered.indexOf(end);
    if (i < 0 || j < 0) return [];
    if (i > j) [i, j] = [j, i];
    return ordered.slice(i, j + 1);
  }

  private materialiseAccept(body: RGA, suggestion: SuggestionView): void {
    const sid = suggestion.suggestionId;
    const start = suggestion.anchorStart;
    const end = suggestion.anchorEnd;
    const replacement = suggestion.replacement;
    const actor = `${ACCEPT_ACTOR_PREFIX}${sid}`;

    const interval = this.intervalIds(body, start, end);
    const targets = interval.filter((i) => !i.startsWith(ACCEPT_ACTOR_PREFIX));

    let seq = 0;
    for (const target of targets) {
      seq += 1;
      body.apply(makeDelete(this.bodyDoc, actor, seq, target));
    }
    let origin: string | null = start;
    for (const ch of replacement) {
      seq += 1;
      const env = makeInsert(this.bodyDoc, actor, seq, ch, origin);
      body.apply(env);
      origin = env.opId;
    }
  }

  bodyText(): string {
    this.recompute();
    return this.body.text();
  }

  /** Ordered body elements (incl. tombstones) — lets the UI pick char-id
   * anchors for new comments / suggestions. */
  bodyElements(): Array<{ id: string; char: string; visible: boolean }> {
    this.recompute();
    return this.body.orderedElements();
  }

  comments(): CommentView[] {
    this.recompute();
    return Array.from(this.commentsMap.keys())
      .sort()
      .map((k) => this.commentsMap.get(k)!);
  }

  suggestions(): SuggestionView[] {
    this.recompute();
    return Array.from(this.suggestionsMap.keys())
      .sort()
      .map((k) => this.suggestionsMap.get(k)!);
  }

  commentState(commentId: string): CommentView | undefined {
    this.recompute();
    return this.commentsMap.get(commentId);
  }

  suggestionState(suggestionId: string): SuggestionView | undefined {
    this.recompute();
    return this.suggestionsMap.get(suggestionId);
  }

  versionVector(): Record<string, number> {
    const vv: Record<string, number> = {};
    this.ops.forEach((env) => {
      if (env.seq > (vv[env.actorId] || 0)) vv[env.actorId] = env.seq;
    });
    return vv;
  }

  reviewHash(): string {
    this.recompute();
    let parts = `text:${this.body.text()}\n`;
    for (const cid of Array.from(this.commentsMap.keys()).sort()) {
      const c = this.commentsMap.get(cid)!;
      parts += `c:${cid}:${c.status}:${c.anchorState}:${c.body}\n`;
    }
    for (const sid of Array.from(this.suggestionsMap.keys()).sort()) {
      const s = this.suggestionsMap.get(sid)!;
      parts += `s:${sid}:${s.status}:${s.anchorState}:${s.replacement}\n`;
    }
    return sha256Hex(encoder.encode(parts));
  }

  bodyHash(): string {
    this.recompute();
    return this.body.stateHash();
  }

  snapshot(): any {
    return {
      bodyDocument: this.bodyDoc,
      operations: Array.from(this.ops.keys())
        .sort()
        .map((k) => this.ops.get(k)),
    };
  }

  static fromSnapshot(snap: any): ReviewWorkspace {
    const rw = new ReviewWorkspace(snap.bodyDocument || 'body');
    for (const env of snap.operations || []) rw.add(env);
    return rw;
  }
}
