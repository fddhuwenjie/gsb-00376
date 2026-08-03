/**
 * CRDT core: RGA sequence, operation envelope, version vectors, hashing,
 * snapshots, local document engine.
 *
 * This file is a line-by-line port of backend/crdt_core.py.  The two must
 * stay byte-for-byte compatible so content hashes match across languages.
 */

export interface TxMemberRef {
  documentId: string;
  opId: string;
}

export interface InsertPayload {
  type: 'insert';
  afterId: string | null;
  char: string;
  suggestionId?: string;
  acceptOpId?: string;
}

export interface DeletePayload {
  type: 'delete';
  targetId: string;
}

export interface SetTitlePayload {
  type: 'set_title';
  title: string;
}

export interface AddRefPayload {
  type: 'add_ref';
  ref: string;
}

export interface RemoveRefPayload {
  type: 'remove_ref';
  ref: string;
}

export interface AddCommentPayload {
  type: 'add_comment';
  commentId: string;
  startId: string;
  endId: string;
  quote: string;
  text: string;
}

export interface DeleteCommentPayload {
  type: 'delete_comment';
  commentId: string;
}

export interface AddSuggestionPayload {
  type: 'add_suggestion';
  suggestionId: string;
  startId: string;
  endId: string;
  quote: string;
  replacement: string;
  text: string;
}

export interface AcceptSuggestionPayload {
  type: 'accept_suggestion';
  suggestionId: string;
  acceptOpId: string;
}

export interface RejectSuggestionPayload {
  type: 'reject_suggestion';
  suggestionId: string;
}

export interface TxCommitPayload {
  type: 'tx_commit';
  transactionId: string;
  members: TxMemberRef[];
  docIds: string[];
}

export interface TxCancelPayload {
  type: 'tx_cancel';
  transactionId: string;
  members: TxMemberRef[];
  docIds: string[];
}

export type Payload =
  | InsertPayload | DeletePayload
  | SetTitlePayload | AddRefPayload | RemoveRefPayload
  | AddCommentPayload | DeleteCommentPayload
  | AddSuggestionPayload | AcceptSuggestionPayload | RejectSuggestionPayload
  | TxCommitPayload | TxCancelPayload;

export interface Envelope {
  documentId: string;
  actorId: string;
  seq: number;
  opId: string;
  deps: string[];
  payload: Payload;
  transactionId?: string | null;
}

export interface RGANode {
  id: string;
  char: string;
  visible: boolean;
  afterId: string | null;
  beforeId: string | null;
  transactionId?: string | null;
  deleteTransactionId?: string | null;
  suggestionId?: string | null;
  acceptOpId?: string | null;
}

export interface Snapshot {
  head: string | null;
  tail: string | null;
  committedTx?: string[];
  cancelledTx?: string[];
  acceptedWinner?: Record<string, string>;
  nodes: Array<{
    id: string; char: string; visible: boolean; afterId: string | null;
    transactionId?: string | null;
    deleteTransactionId?: string | null;
    suggestionId?: string | null;
    acceptOpId?: string | null;
  }>;
}

export type OpStatus = 'unconfirmed' | 'pending' | 'confirmed' | 'duplicate';

export function makeOpId(actorId: string, seq: number): string {
  return `${actorId}:${seq}`;
}

export function splitId(opId: string): [string, number] {
  const idx = opId.indexOf(':');
  return [opId.slice(0, idx), parseInt(opId.slice(idx + 1), 10)];
}

export function compareIds(a: string, b: string): number {
  const [aa, sa] = splitId(a);
  const [bb, sb] = splitId(b);
  if (aa < bb) return -1;
  if (aa > bb) return 1;
  return sa - sb;
}

// ---------------------------------------------------------------------------
// RGA
// ---------------------------------------------------------------------------
export class RGA {
  nodes: Map<string, RGANode> = new Map();
  head: string | null = null;
  tail: string | null = null;
  seen: Set<string> = new Set();
  deletedBy: Map<string, string> = new Map();
  // Delete operations whose target insert has not arrived yet. When the target
  // node is later inserted it is born tombstoned so a delete that arrives
  // before its insert still takes effect.
  pendingDeletes: Map<string, string> = new Map();
  // Transaction visibility state on this replica.
  committedTx: Set<string> = new Set();
  cancelledTx: Set<string> = new Set();
  // suggestionId -> winning acceptOpId (deterministic across replicas).
  acceptedWinner: Map<string, string> = new Map();

  isCommitted(txId: string | null | undefined): boolean {
    return txId == null || this.committedTx.has(txId);
  }
  commitTransaction(txId: string): void {
    this.cancelledTx.delete(txId);
    this.committedTx.add(txId);
  }
  cancelTransaction(txId: string): void {
    this.committedTx.delete(txId);
    this.cancelledTx.add(txId);
  }

  nodeRendered(node: RGANode): boolean {
    if (!node.visible) return false;
    if (node.transactionId != null) {
      if (this.cancelledTx.has(node.transactionId)) return false;
      if (!this.committedTx.has(node.transactionId)) return false;
    }
    const delTx = node.deleteTransactionId;
    if (delTx != null) {
      if (this.committedTx.has(delTx) && !this.cancelledTx.has(delTx)) return false;
    }
    if (node.suggestionId != null && node.acceptOpId != null) {
      if (this.acceptedWinner.get(node.suggestionId) !== node.acceptOpId) return false;
    }
    return true;
  }

  has(nodeId: string): boolean {
    return this.seen.has(nodeId);
  }

  *iterVisible(): Iterable<RGANode> {
    let cur = this.head;
    while (cur !== null) {
      const n = this.nodes.get(cur);
      if (!n) break;
      if (this.nodeRendered(n)) yield n;
      cur = n.beforeId;
    }
  }

  *iterAll(): Iterable<RGANode> {
    let cur = this.head;
    while (cur !== null) {
      const n = this.nodes.get(cur);
      if (!n) break;
      yield n;
      cur = n.beforeId;
    }
  }

  visibleText(): string {
    let s = '';
    for (const n of this.iterVisible()) s += n.char;
    return s;
  }

  visibleCount(): number {
    let c = 0;
    for (const _ of this.iterVisible()) c++;
    return c;
  }

  visibleList(): RGANode[] {
    return Array.from(this.iterVisible());
  }

  allList(): RGANode[] {
    return Array.from(this.iterAll());
  }

  positionOf(nodeId: string): number {
    let pos = 0;
    let cur = this.head;
    let found = false;
    while (cur !== null) {
      if (cur === nodeId) { found = true; break; }
      const n = this.nodes.get(cur)!;
      if (this.nodeRendered(n)) pos++;
      cur = n.beforeId;
    }
    return found ? pos : -1;
  }

  nodeAtPosition(position: number): RGANode | null {
    let idx = 0;
    let cur = this.head;
    while (cur !== null) {
      const n = this.nodes.get(cur)!;
      if (this.nodeRendered(n)) {
        if (idx === position) return n;
        idx++;
      }
      cur = n.beforeId;
    }
    return null;
  }

  anchorAfterPosition(position: number): string | null {
    if (position <= 0) return null;
    const vis = this.visibleList();
    if (position >= vis.length) return vis.length ? vis[vis.length - 1].id : null;
    return vis[position - 1].id;
  }

  localInsert(
    opId: string, char: string, afterId: string | null,
    transactionId?: string | null,
    suggestionId?: string | null,
    acceptOpId?: string | null,
  ): void {
    if (this.seen.has(opId)) return;
    // If a delete for this node arrived earlier, the node must be born
    // already tombstoned so a delete that arrives before its insert still
    // takes effect (delete-before-insert convergence).
    const bornDeleted = this.pendingDeletes.has(opId);
    const node: RGANode = {
      id: opId,
      char,
      visible: !bornDeleted,
      afterId,
      beforeId: null,
      transactionId: transactionId ?? null,
      suggestionId: suggestionId ?? null,
      acceptOpId: acceptOpId ?? null,
    };
    this.nodes.set(opId, node);
    this.seen.add(opId);
    if (bornDeleted) {
      this.deletedBy.set(opId, this.pendingDeletes.get(opId)!);
      this.pendingDeletes.delete(opId);
    }
    this._wireInsert(node, afterId);
  }

  localDelete(
    opId: string, targetId: string,
    transactionId?: string | null,
  ): boolean {
    if (this.seen.has(opId)) return false;
    this.seen.add(opId);
    const node = this.nodes.get(targetId);
    if (node) {
      if (transactionId != null) {
        // Defer the tombstone until the transaction commits; the node stays
        // visible while the tx is open so cancellation reverts the delete.
        node.deleteTransactionId = transactionId;
      } else if (node.visible) {
        node.visible = false;
        this.deletedBy.set(targetId, opId);
      }
      return true;
    }
    // Target insert has not arrived yet. Remember the delete so the node is
    // born tombstoned when it eventually integrates.
    this.pendingDeletes.set(targetId, opId);
    return true;
  }

  apply(env: Envelope): boolean {
    if (this.seen.has(env.opId)) return false;
    const ptype = env.payload.type;
    if (ptype === 'insert') {
      const after = env.payload.afterId;
      if (after !== null && !this.nodes.has(after)) return false;
      this.localInsert(
        env.opId, env.payload.char, after, env.transactionId,
        env.payload.suggestionId ?? null, env.payload.acceptOpId ?? null,
      );
    } else if (ptype === 'delete') {
      // A delete never blocks on its target. If the target is missing it is
      // recorded as a pending delete and applied when the insert arrives.
      this.localDelete(env.opId, env.payload.targetId, env.transactionId);
    } else if (
      ptype === 'set_title' || ptype === 'add_ref' || ptype === 'remove_ref'
      || ptype === 'tx_commit' || ptype === 'tx_cancel'
      || ptype === 'add_comment' || ptype === 'delete_comment'
      || ptype === 'add_suggestion' || ptype === 'accept_suggestion'
      || ptype === 'reject_suggestion'
    ) {
      // Registers / barriers / reviews are handled by ClientDocument.
      this.seen.add(env.opId);
    }
    return true;
  }

  private _wireInsert(node: RGANode, anchor: string | null): void {
    if (anchor === null || !this.nodes.has(anchor)) {
      this._insertInChain(node, null);
    } else {
      this._insertInChain(node, anchor);
    }
  }

  private _insertInChain(node: RGANode, anchor: string | null): void {
    let curId: string | null;
    let prev: RGANode | null;
    if (anchor === null) {
      curId = this.head;
      prev = null;
    } else {
      const anchorNode = this.nodes.get(anchor)!;
      curId = anchorNode.beforeId;
      prev = anchorNode;
    }
    while (curId !== null) {
      if (compareIds(curId, node.id) > 0) break;
      prev = this.nodes.get(curId)!;
      curId = prev.beforeId;
    }
    if (prev === null) {
      node.beforeId = this.head;
      if (this.head !== null) {
        this.nodes.get(this.head)!.afterId = node.id;
      } else {
        this.tail = node.id;
      }
      this.head = node.id;
    } else {
      node.afterId = prev.id;
      node.beforeId = curId;
      prev.beforeId = node.id;
      if (curId !== null) {
        this.nodes.get(curId)!.afterId = node.id;
      } else {
        this.tail = node.id;
      }
    }
  }

  resolveCursor(anchor: string | null, direction: 1 | -1 = 1): number {
    if (anchor === null) return 0;
    const node = this.nodes.get(anchor);
    if (node && this.nodeRendered(node)) {
      return this.positionOf(anchor) + 1;
    }

    // Try the preferred direction first, then the opposite so the cursor
    // always lands on a valid visible position.
    if (direction >= 0) {
      const fwd = this._nextVisiblePosition(anchor, node ?? null);
      if (fwd !== null) return fwd;
      const back = this._prevVisiblePosition(anchor, node ?? null);
      if (back !== null) return back;
    } else {
      const back = this._prevVisiblePosition(anchor, node ?? null);
      if (back !== null) return back;
      const fwd = this._nextVisiblePosition(anchor, node ?? null);
      if (fwd !== null) return fwd;
    }
    return 0;
  }

  private _nextVisiblePosition(anchor: string, node: RGANode | null): number | null {
    // First visible node at or after the anchor (towards the tail).
    let nxt: string | null;
    if (node) {
      nxt = node.beforeId;
    } else {
      nxt = this._firstGe(anchor);
    }
    while (nxt !== null) {
      const n = this.nodes.get(nxt)!;
      if (this.nodeRendered(n)) return this.positionOf(nxt);
      nxt = n.beforeId;
    }
    return null;
  }

  private _prevVisiblePosition(anchor: string, node: RGANode | null): number | null {
    // Last visible node before the anchor (towards the head); returns the
    // insertion position just after it.
    let prv: string | null;
    if (node) {
      prv = node.afterId;
    } else {
      prv = this._lastLt(anchor);
    }
    while (prv !== null) {
      const p = this.nodes.get(prv)!;
      if (this.nodeRendered(p)) return this.positionOf(prv) + 1;
      prv = p.afterId;
    }
    return null;
  }

  private _firstGe(anchor: string): string | null {
    let cur = this.head;
    while (cur !== null) {
      if (compareIds(cur, anchor) >= 0) return cur;
      cur = this.nodes.get(cur)!.beforeId;
    }
    return null;
  }

  private _lastLt(anchor: string): string | null {
    // Last node whose id compares less than anchor (its predecessor in id
    // order), used when the anchor has been compacted away.
    let last: string | null = null;
    let cur = this.head;
    while (cur !== null) {
      if (compareIds(cur, anchor) < 0) last = cur;
      else break;
      cur = this.nodes.get(cur)!.beforeId;
    }
    return last;
  }

  snapshot(): Snapshot {
    return {
      head: this.head,
      tail: this.tail,
      committedTx: Array.from(this.committedTx).sort(),
      cancelledTx: Array.from(this.cancelledTx).sort(),
      acceptedWinner: Object.fromEntries(this.acceptedWinner),
      nodes: this.allList().map((n) => ({
        id: n.id, char: n.char, visible: n.visible, afterId: n.afterId,
        transactionId: n.transactionId ?? null,
        deleteTransactionId: n.deleteTransactionId ?? null,
        suggestionId: n.suggestionId ?? null,
        acceptOpId: n.acceptOpId ?? null,
      })),
    };
  }

  loadSnapshot(snap: Snapshot): void {
    this.nodes.clear();
    this.seen.clear();
    this.deletedBy.clear();
    this.pendingDeletes.clear();
    this.committedTx = new Set(snap.committedTx ?? []);
    this.cancelledTx = new Set(snap.cancelledTx ?? []);
    this.acceptedWinner = new Map(Object.entries(snap.acceptedWinner ?? {}));
    this.head = snap.head;
    this.tail = snap.tail;
    let prevId: string | null = null;
    for (const raw of snap.nodes) {
      const node: RGANode = {
        id: raw.id, char: raw.char, visible: raw.visible,
        afterId: raw.afterId, beforeId: null,
        transactionId: raw.transactionId ?? null,
        deleteTransactionId: raw.deleteTransactionId ?? null,
        suggestionId: raw.suggestionId ?? null,
        acceptOpId: raw.acceptOpId ?? null,
      };
      if (node.afterId === null && prevId !== null && prevId !== node.id) {
        node.afterId = prevId;
      }
      this.nodes.set(node.id, node);
      this.seen.add(node.id);
      if (!node.visible) this.deletedBy.set(node.id, `snapshot:${node.id}`);
      prevId = node.id;
    }
    for (const n of this.nodes.values()) n.beforeId = null;
    for (const n of this.nodes.values()) {
      if (n.afterId && this.nodes.has(n.afterId)) {
        this.nodes.get(n.afterId)!.beforeId = n.id;
      }
    }
    this.head = null;
    for (const n of this.nodes.values()) {
      if (n.afterId === null) { this.head = n.id; break; }
    }
    this.tail = null;
    for (const n of this.nodes.values()) {
      if (n.beforeId === null) { this.tail = n.id; break; }
    }
  }

}

// ---------------------------------------------------------------------------
// Version vector
// ---------------------------------------------------------------------------
export class VersionVector {
  v: Record<string, number> = {};
  constructor(initial?: Record<string, number>) {
    if (initial) this.v = { ...initial };
  }
  get(actor: string): number { return this.v[actor] ?? 0; }
  observe(actor: string, seq: number): void {
    if (seq > this.get(actor)) this.v[actor] = seq;
  }
  merge(other: VersionVector): void {
    for (const [a, s] of Object.entries(other.v)) this.observe(a, s);
  }
  contains(env: Envelope): boolean {
    return this.get(env.actorId) >= env.seq;
  }
  dominates(other: Record<string, number>): boolean {
    for (const [a, s] of Object.entries(other)) {
      if (this.get(a) < s) return false;
    }
    return true;
  }
  toDict(): Record<string, number> { return { ...this.v }; }
  copy(): VersionVector { return new VersionVector({ ...this.v }); }
}

// ---------------------------------------------------------------------------
// SHA-256 (canonical, same encoding as Python's hashlib.sha256)
// ---------------------------------------------------------------------------
export async function sha256Hex(text: string): Promise<string> {
  const data = new TextEncoder().encode(text);
  const buf = await crypto.subtle.digest('SHA-256', data);
  return Array.from(new Uint8Array(buf))
    .map((b) => b.toString(16).padStart(2, '0'))
    .join('');
}

export async function structureHash(rga: RGA): Promise<string> {
  const parts = rga.allList().map(
    (n) => `${n.id}|${n.char}|${n.visible ? 1 : 0}`
  );
  parts.push('committed:' + Array.from(rga.committedTx).sort().join(','));
  parts.push('cancelled:' + Array.from(rga.cancelledTx).sort().join(','));
  return sha256Hex(parts.join('\n'));
}

export async function visibleHash(rga: RGA): Promise<string> {
  const parts = rga.visibleList().map((n) => `${n.id}|${n.char}`);
  return sha256Hex(parts.join('\n'));
}

// ---------------------------------------------------------------------------
// Readiness checks
// ---------------------------------------------------------------------------
export function depsSatisfied(
  deps: string[], vv: VersionVector, _rga: RGA
): boolean {
  for (const dep of deps) {
    if (!dep.includes(':')) continue;
    const [actor, seqS] = splitId(dep);
    const seq = seqS;
    if (vv.get(actor) < seq) return false;
  }
  return true;
}

export function envelopeReady(env: Envelope, vv: VersionVector, rga: RGA): boolean {
  const t = env.payload.type;
  // A transaction barrier spans documents; its deps may reference members in
  // other documents that never satisfy this replica's VV. Readiness is decided
  // by ClientDocument._canResolveBarrier rather than deps.
  if (t === 'tx_commit' || t === 'tx_cancel') return true;
  if (!depsSatisfied(env.deps, vv, rga)) return false;
  if (t === 'insert') {
    const after = env.payload.afterId;
    if (after !== null && !rga.nodes.has(after)) return false;
    return true;
  }
  if (t === 'delete') {
    // A delete never blocks on its target: if the target insert is missing
    // the delete is recorded as a pending delete and applied when the
    // insert arrives. Contiguous seq is the only ordering requirement.
    return true;
  }
  if (t === 'set_title' || t === 'add_ref' || t === 'remove_ref'
      || t === 'add_comment' || t === 'delete_comment'
      || t === 'add_suggestion' || t === 'accept_suggestion'
      || t === 'reject_suggestion') {
    return true;
  }
  return false;
}

// ---------------------------------------------------------------------------
// Client document engine
// ---------------------------------------------------------------------------
export type LocalOpState = 'unconfirmed' | 'pending' | 'confirmed' | 'duplicate';

export class ClientDocument {
  documentId: string;
  actorId: string;
  rga: RGA;
  vv: VersionVector;
  seq: number;
  buffer: Map<string, Map<number, Envelope>> = new Map();
  pending: Map<string, Envelope> = new Map();
  log: Envelope[] = [];
  logById: Map<string, Envelope> = new Map();

  unconfirmed: Map<string, Envelope> = new Map();
  opStates: Map<string, LocalOpState> = new Map();
  // Highest contiguous seq the server has confirmed for our own actor.
  // Confirmation may only advance contiguously: seq N is confirmed only when
  // 1..N are all confirmed.
  confirmedSeq = 0;
  lastSnapshotHash: string | null = null;

  // --- atomic transactions ----------------------------------------------
  openTxMembers: Map<string, Envelope[]> = new Map();
  actorBlockedBy: Map<string, string> = new Map();
  resolvedTx: Map<string, 'committed' | 'cancelled'> = new Map();
  // Committed transaction hashes observed by this client (txId -> hash), used
  // to assert all replicas agree on the transaction content.
  txHashes: Map<string, string> = new Map();

  // --- document-level registers -----------------------------------------
  title = '';
  private titleTs: [string, number] = ['', 0];
  refs: Map<string, string> = new Map();
  refsRemoved: Map<string, string> = new Map();

  // --- comments & suggestions ------------------------------------------
  comments: Map<string, Record<string, unknown>> = new Map();
  suggestions: Map<string, Record<string, unknown>> = new Map();

  // Re-entrancy guard: while a barrier is pulling its own members out of the
  // buffer, member integration must not recursively drain (which would
  // re-enter the half-resolved barrier). Mirrors the Python implementation.
  private integrationDepth = 0;

  constructor(documentId: string, actorId: string) {
    this.documentId = documentId;
    this.actorId = actorId;
    this.rga = new RGA();
    this.vv = new VersionVector();
    this.seq = 0;
  }

  nextSeq(): number {
    this.seq += 1;
    return this.seq;
  }

  setSeq(s: number): void {
    if (s > this.seq) this.seq = s;
  }

  localInsert(char: string, position: number): Envelope {
    const afterId = this.rga.anchorAfterPosition(position);
    const seq = this.nextSeq();
    const deps = afterId ? [afterId] : [];
    const env: Envelope = {
      documentId: this.documentId,
      actorId: this.actorId,
      seq,
      opId: makeOpId(this.actorId, seq),
      deps,
      payload: { type: 'insert', afterId, char },
    };
    this.rga.localInsert(env.opId, char, afterId);
    this._integrateLocal(env);
    return env;
  }

  localDelete(targetId: string): Envelope {
    const seq = this.nextSeq();
    const deps = [targetId];
    const env: Envelope = {
      documentId: this.documentId,
      actorId: this.actorId,
      seq,
      opId: makeOpId(this.actorId, seq),
      deps,
      payload: { type: 'delete', targetId },
    };
    this.rga.localDelete(env.opId, targetId);
    this._integrateLocal(env);
    return env;
  }

  localDeleteRange(start: number, end: number): Envelope[] {
    const targets: string[] = [];
    for (let i = end - 1; i >= start; i--) {
      const n = this.rga.nodeAtPosition(i);
      if (n) targets.push(n.id);
    }
    return targets.map((t) => this.localDelete(t));
  }

  localInsertRange(text: string, position: number): Envelope[] {
    const ops: Envelope[] = [];
    let p = position;
    for (const ch of text) {
      ops.push(this.localInsert(ch, p));
      p++;
    }
    return ops;
  }

  // --- transactional local ops ------------------------------------------
  /**
   * Build a member envelope for an atomic transaction. The member is applied
   * to the local RGA immediately (optimistic) and its transaction is marked
   * committed locally so the change is visible at once; the matching
   * tx_commit barrier is sent to the server which relays it to every document
   * in ``docIds``.
   */
  txInsert(
    txId: string, char: string, afterId: string | null,
    docId: string = this.documentId,
  ): Envelope {
    const seq = this.nextSeq();
    const env: Envelope = {
      documentId: docId,
      actorId: this.actorId,
      seq,
      opId: makeOpId(this.actorId, seq),
      deps: afterId ? [afterId] : [],
      transactionId: txId,
      payload: { type: 'insert', afterId, char },
    };
    if (docId === this.documentId) {
      this.rga.localInsert(env.opId, char, afterId, txId);
      this.rga.commitTransaction(txId);
    }
    this._integrateLocal(env);
    return env;
  }

  txDelete(txId: string, targetId: string, docId: string = this.documentId): Envelope {
    const seq = this.nextSeq();
    const env: Envelope = {
      documentId: docId,
      actorId: this.actorId,
      seq,
      opId: makeOpId(this.actorId, seq),
      deps: [targetId],
      transactionId: txId,
      payload: { type: 'delete', targetId },
    };
    if (docId === this.documentId) {
      this.rga.localDelete(env.opId, targetId, txId);
      this.rga.commitTransaction(txId);
    }
    this._integrateLocal(env);
    return env;
  }

  txSetTitle(txId: string, title: string): Envelope {
    const seq = this.nextSeq();
    const env: Envelope = {
      documentId: this.documentId,
      actorId: this.actorId,
      seq,
      opId: makeOpId(this.actorId, seq),
      deps: [],
      transactionId: txId,
      payload: { type: 'set_title', title },
    };
    this._applyTitle(this.actorId, seq, title);
    this.rga.commitTransaction(txId);
    this._integrateLocal(env);
    return env;
  }

  txAddRef(txId: string, ref: string, docId: string = this.documentId): Envelope {
    const seq = this.nextSeq();
    const env: Envelope = {
      documentId: docId,
      actorId: this.actorId,
      seq,
      opId: makeOpId(this.actorId, seq),
      deps: [],
      transactionId: txId,
      payload: { type: 'add_ref', ref },
    };
    if (docId === this.documentId) {
      this._applyAddRef(ref, env.opId);
      this.rga.commitTransaction(txId);
    }
    this._integrateLocal(env);
    return env;
  }

  /**
   * Produce the tx_commit barrier envelope that finalises a transaction.
   * ``members`` are the member envelopes (possibly across documents); the
   * barrier lists each as ``{documentId, opId}`` and is broadcast to every
   * document in ``docIds``.
   */
  txCommit(
    txId: string, members: Envelope[], docIds: string[],
  ): Envelope {
    const seq = this.nextSeq();
    const memberRefs = members.map((m) => ({ documentId: m.documentId, opId: m.opId }));
    const env: Envelope = {
      documentId: this.documentId,
      actorId: this.actorId,
      seq,
      opId: makeOpId(this.actorId, seq),
      deps: members.map((m) => m.opId),
      payload: {
        type: 'tx_commit',
        transactionId: txId,
        members: memberRefs,
        docIds: [...docIds],
      },
    };
    this.rga.seen.add(env.opId);
    this.vv.observe(env.actorId, env.seq);
    this.log.push(env);
    this.logById.set(env.opId, env);
    this.unconfirmed.set(env.opId, env);
    this.opStates.set(env.opId, 'unconfirmed');
    this.resolvedTx.set(txId, 'committed');
    return env;
  }

  private _applyTitle(actor: string, seq: number, title: string): void {
    const [curActor, curSeq] = this.titleTs;
    if (seq > curSeq || (seq === curSeq && actor >= curActor)) {
      this.title = title;
      this.titleTs = [actor, seq];
    }
  }
  private _applyAddRef(ref: string, opId: string): void {
    const prevRemove = this.refsRemoved.get(ref);
    if (prevRemove && compareIds(prevRemove, opId) > 0) return;
    this.refsRemoved.delete(ref);
    const existing = this.refs.get(ref);
    if (!existing || compareIds(opId, existing) > 0) this.refs.set(ref, opId);
  }
  private _applyRemoveRef(ref: string, opId: string): void {
    const existing = this.refs.get(ref);
    if (existing && compareIds(existing, opId) > 0) return;
    this.refs.delete(ref);
    const prev = this.refsRemoved.get(ref);
    if (!prev || compareIds(opId, prev) > 0) this.refsRemoved.set(ref, opId);
  }
  private _stageRegister(env: Envelope): void {
    const t = env.payload.type;
    const committed = env.transactionId == null
      || this.rga.committedTx.has(env.transactionId);
    if (t === 'set_title' && committed) {
      this._applyTitle(env.actorId, env.seq, (env.payload as { title: string }).title);
    } else if (t === 'add_ref' && committed) {
      this._applyAddRef((env.payload as { ref: string }).ref, env.opId);
    } else if (t === 'remove_ref' && committed) {
      this._applyRemoveRef((env.payload as { ref: string }).ref, env.opId);
    }
  }

  private _stageCommentOp(env: Envelope): void {
    const t = env.payload.type;
    if (t === 'add_comment') {
      const p = env.payload as AddCommentPayload;
      if (this.comments.has(p.commentId)) return;
      this.comments.set(p.commentId, {
        id: p.commentId, opId: env.opId, actorId: env.actorId,
        startId: p.startId, endId: p.endId, quote: p.quote, text: p.text,
        resolved: false, deleted: false, createdSeq: env.seq,
      });
    } else if (t === 'delete_comment') {
      const c = this.comments.get((env.payload as DeleteCommentPayload).commentId);
      if (c) c.deleted = true;
    }
  }

  private _stageSuggestionOp(env: Envelope, committed: boolean): void {
    const t = env.payload.type;
    if (t === 'add_suggestion') {
      const p = env.payload as AddSuggestionPayload;
      if (this.suggestions.has(p.suggestionId)) return;
      this.suggestions.set(p.suggestionId, {
        id: p.suggestionId, opId: env.opId, actorId: env.actorId,
        startId: p.startId, endId: p.endId, quote: p.quote,
        replacement: p.replacement, text: p.text,
        status: 'open', acceptedBy: null, rejectedBy: null,
        createdSeq: env.seq,
      });
    } else if (t === 'reject_suggestion') {
      const p = env.payload as RejectSuggestionPayload;
      const s = this.suggestions.get(p.suggestionId) as Record<string, unknown> | undefined;
      if (!s) return;
      if (s.status === 'accepted') return;
      const rejectOp = env.opId;
      const prev = s.rejectedBy as string | null;
      if (prev == null || compareIds(env.opId, prev) > 0) {
        s.rejectedBy = rejectOp;
      }
      s.status = 'rejected';
    } else if (t === 'accept_suggestion') {
      if (!committed) return;
      const p = env.payload as AcceptSuggestionPayload;
      const s = this.suggestions.get(p.suggestionId) as Record<string, unknown> | undefined;
      if (!s) return;
      const winner = s.acceptedBy as string | null;
      if (winner == null || compareIds(p.acceptOpId, winner) < 0) {
        s.acceptedBy = p.acceptOpId;
        this.rga.acceptedWinner.set(p.suggestionId, p.acceptOpId);
      }
      s.status = 'accepted';
      s.rejectedBy = null;
    }
  }

  resolveAnchor(startId: string | null, endId: string | null): Record<string, unknown> {
    if (!startId || !endId) {
      return { state: 'orphaned', startId, endId, startPos: null, endPos: null, text: '' };
    }
    if (!this.rga.nodes.has(startId) || !this.rga.nodes.has(endId)) {
      return { state: 'orphaned', startId, endId, startPos: null, endPos: null, text: '' };
    }
    let firstId: string | null = null;
    let cur: string | null = startId;
    while (cur != null) {
      const n = this.rga.nodes.get(cur);
      if (!n) break;
      if (this.rga.nodeRendered(n)) { firstId = cur; break; }
      cur = n.beforeId ?? null;
    }
    if (!firstId) {
      return { state: 'orphaned', startId, endId, startPos: null, endPos: null, text: '' };
    }
    let lastId: string | null = null;
    cur = endId;
    while (cur != null) {
      const n = this.rga.nodes.get(cur);
      if (!n) break;
      if (this.rga.nodeRendered(n)) { lastId = cur; break; }
      cur = n.afterId ?? null;
    }
    if (!lastId) {
      return { state: 'orphaned', startId, endId, startPos: null, endPos: null, text: '' };
    }
    const startPos = this.rga.positionOf(firstId);
    const endPos = this.rga.positionOf(lastId);
    if (startPos < 0 || endPos < 0 || endPos < startPos) {
      return { state: 'orphaned', startId, endId, startPos: null, endPos: null, text: '' };
    }
    const text = this.getText().slice(startPos, endPos + 1);
    return { state: 'anchored', startId: firstId, endId: lastId, startPos, endPos, text };
  }

  commentView(): Array<Record<string, unknown>> {
    const out: Array<Record<string, unknown>> = [];
    for (const c of this.comments.values()) {
      if (c.deleted) continue;
      const anchor = this.resolveAnchor(
        c.startId as string | null, c.endId as string | null,
      );
      out.push({
        ...c,
        anchorState: anchor.state,
        startPos: anchor.startPos,
        endPos: anchor.endPos,
        currentText: anchor.text,
        orphaned: anchor.state === 'orphaned',
      });
    }
    return out.sort((a, b) => {
      const sa = a.createdSeq as number; const sb = b.createdSeq as number;
      if (sa !== sb) return sa - sb;
      return (a.id as string) < (b.id as string) ? -1 : 1;
    });
  }

  suggestionView(): Array<Record<string, unknown>> {
    const out: Array<Record<string, unknown>> = [];
    for (const s of this.suggestions.values()) {
      const anchor = this.resolveAnchor(
        s.startId as string | null, s.endId as string | null,
      );
      out.push({
        ...s,
        anchorState: anchor.state,
        startPos: anchor.startPos,
        endPos: anchor.endPos,
        currentText: anchor.text,
        orphaned: anchor.state === 'orphaned',
      });
    }
    return out.sort((a, b) => {
      const sa = a.createdSeq as number; const sb = b.createdSeq as number;
      if (sa !== sb) return sa - sb;
      return (a.id as string) < (b.id as string) ? -1 : 1;
    });
  }

  private _integrateLocal(env: Envelope): void {
    this.rga.seen.add(env.opId);
    this.vv.observe(env.actorId, env.seq);
    this.log.push(env);
    this.logById.set(env.opId, env);
    this.unconfirmed.set(env.opId, env);
    this.opStates.set(env.opId, 'unconfirmed');
  }

  receiveRemote(env: Envelope): 'integrated' | 'buffered' | 'duplicate' {
    if (env.actorId === this.actorId) {
      // Echo of our own op broadcast back by the server (only happens for ops
      // that were buffered and integrated after the fact). It is integrated
      // here, so confirm it. The watermark advances contiguously.
      if (this.logById.has(env.opId)) {
        this._confirmUpTo(env.seq);
        return 'duplicate';
      }
    }
    if (this.logById.has(env.opId) || this.pending.has(env.opId)) {
      return 'duplicate';
    }
    const actorBuf = this.buffer.get(env.actorId) ?? new Map<number, Envelope>();
    if (actorBuf.has(env.seq)) return 'duplicate';
    if (env.seq <= this.vv.get(env.actorId)) return 'duplicate';
    actorBuf.set(env.seq, env);
    this.buffer.set(env.actorId, actorBuf);
    this._drainActor(env.actorId);
    if (this.logById.has(env.opId)) return 'integrated';
    return 'buffered';
  }

  markAck(opId: string, status: LocalOpState): void {
    if (status === 'duplicate' || status === 'confirmed') {
      this.unconfirmed.delete(opId);
    }
    // 'pending' means the server accepted the op but it is buffered behind a
    // gap/dependency; it must STAY in unconfirmed so it is resent on
    // reconnect, while the timeline reflects its pending state.
    this.opStates.set(opId, status);
  }

  /**
   * Advance the contiguous confirmation watermark for our own actor. Every
   * unconfirmed op with seq <= watermark becomes confirmed; this is the only
   * way confirmation may advance (never out of order).
   */
  private _confirmUpTo(watermark: number): void {
    if (watermark <= this.confirmedSeq) return;
    this.confirmedSeq = watermark;
    for (const [opId, env] of Array.from(this.unconfirmed.entries())) {
      if (env.actorId === this.actorId && env.seq <= watermark) {
        this.markAck(opId, 'confirmed');
      }
    }
  }

  handleAck(ack: {
    opId: string;
    status: string;
    watermark?: number;
    seq?: number;
  }): void {
    if (ack.status === 'duplicate') {
      this.markAck(ack.opId, 'duplicate');
      if (typeof ack.watermark === 'number') this._confirmUpTo(ack.watermark);
      return;
    }
    if (ack.status === 'buffered') {
      // Server holds the op but has not integrated it (open gap/dependency).
      // Keep it unconfirmed (will be resent on reconnect) and reflect the
      // pending state in the timeline. Do NOT advance the watermark.
      if (this.unconfirmed.has(ack.opId)) {
        this.opStates.set(ack.opId, 'pending');
      }
      return;
    }
    if (ack.status === 'integrated') {
      // A buffered ack only means the server accepted/deduped the op but has
      // NOT integrated it (a gap/dependency is open), so the client must keep
      // it unconfirmed and resend it on reconnect.
      if (typeof ack.watermark === 'number') {
        this._confirmUpTo(ack.watermark);
      } else if (typeof ack.seq === 'number') {
        this._confirmUpTo(ack.seq);
      } else if (this.unconfirmed.has(ack.opId)) {
        const env = this.unconfirmed.get(ack.opId)!;
        this._confirmUpTo(env.seq);
      }
    }
  }

  private _findBarrier(actorBuf: Map<number, Envelope>, txId: string): Envelope | null {
    for (const seq of Array.from(actorBuf.keys()).sort((a, b) => a - b)) {
      const env = actorBuf.get(seq)!;
      const t = env.payload.type;
      if ((t === 'tx_commit' || t === 'tx_cancel')
          && (env.payload as { transactionId: string }).transactionId === txId) {
        return env;
      }
    }
    return null;
  }

  private _findReadyBarrier(actor: string, actorBuf: Map<number, Envelope>): Envelope | null {
    // A barrier may only skip a seq gap when every buffered envelope with a
    // smaller seq from the same actor targets a different document (a genuine
    // cross-document gap). It must never leapfrog earlier buffered envelopes
    // that belong to this document, or the version vector would advance past
    // them and they would be discarded as duplicates (breaking convergence
    // under reverse delivery).
    const nextSeq = this.vv.get(actor) + 1;
    for (const seq of Array.from(actorBuf.keys()).sort((a, b) => a - b)) {
      const env = actorBuf.get(seq)!;
      const t = env.payload.type;
      if (t !== 'tx_commit' && t !== 'tx_cancel') continue;
      const p = env.payload as { transactionId: string; members?: TxMemberRef[] };
      const txId = p.transactionId;
      const declaredLocal = new Set(
        (p.members ?? [])
          .filter((m) => m.documentId === this.documentId || m.documentId == null)
          .map((m) => m.opId),
      );
      const declaredOtherSeqs = new Set<number>();
      for (const member of p.members ?? []) {
        if (member.documentId === this.documentId || member.documentId == null) continue;
        const [memberActor, memberSeq] = splitId(member.opId);
        if (memberActor === actor && Number.isFinite(memberSeq)) {
          declaredOtherSeqs.add(memberSeq);
        }
      }
      let gapOk = true;
      for (let g = nextSeq; g < seq; g++) {
        const ge = actorBuf.get(g);
        if (!ge) {
          if (!declaredOtherSeqs.has(g)) { gapOk = false; break; }
          continue;
        }
        if (ge.documentId !== this.documentId) continue;
        const isLocalMember = ge.transactionId === txId
          && (declaredLocal.size === 0 || declaredLocal.has(ge.opId));
        if (!isLocalMember) { gapOk = false; break; }
      }
      if (!gapOk) continue;
      if (t === 'tx_cancel') return env;
      const have = new Set(
        (this.openTxMembers.get(p.transactionId) ?? []).map((m) => m.opId),
      );
      const bufIds = new Set(Array.from(actorBuf.values()).map((e) => e.opId));
      let ready = true;
      for (const m of p.members ?? []) {
        if (m.documentId !== this.documentId && m.documentId != null) continue;
        if (have.has(m.opId)) continue;
        if (!bufIds.has(m.opId) && !this.pending.has(m.opId)) { ready = false; break; }
      }
      if (ready) return env;
    }
    return null;
  }

  private _integrateTxMembersFromBuffer(barrier: Envelope): void {
    const p = barrier.payload as { transactionId: string; members: TxMemberRef[] };
    const txId = p.transactionId;
    const localIds = new Set(
      p.members
        .filter((m) => m.documentId === this.documentId || m.documentId == null)
        .map((m) => m.opId),
    );
    const actorBuf = this.buffer.get(barrier.actorId);
    if (!actorBuf) return;
    const pending = Array.from(actorBuf.values())
      .filter((e) => localIds.has(e.opId))
      .sort((a, b) => a.seq - b.seq);
    for (const member of pending) {
      if (this.logById.has(member.opId) || this.pending.has(member.opId)) {
        actorBuf.delete(member.seq);
        continue;
      }
      if (!envelopeReady(member, this.vv, this.rga)) {
        this.pending.set(member.opId, member);
        actorBuf.delete(member.seq);
        continue;
      }
      actorBuf.delete(member.seq);
      this._integrate(member);
    }
    void txId;
  }

  private _drainActor(actor: string): void {
    const actorBuf = this.buffer.get(actor);
    if (!actorBuf) return;
    let progressed = true;
    while (progressed) {
      progressed = false;
      const blockingTx = this.actorBlockedBy.get(actor);
      const nextSeq = this.vv.get(actor) + 1;
      let env = actorBuf.get(nextSeq);
      if (!env) {
        // Cross-document tx: the next contiguous seq may belong to another
        // document. Find a buffered barrier whose local members are present.
        const barrier = this._findReadyBarrier(actor, actorBuf);
        if (barrier) env = barrier;
        else break;
      }
      if (blockingTx) {
        const t = env.payload.type;
        const isBarrier =
          (t === 'tx_commit' || t === 'tx_cancel')
          && (env.payload as { transactionId: string }).transactionId === blockingTx;
        const isSameTxMember = env.transactionId === blockingTx;
        if (!isBarrier && !isSameTxMember) break;
      }
      if (envelopeReady(env, this.vv, this.rga)) {
        // Remove from the buffer BEFORE integrating so any recursive drain
        // triggered by integrating cross-document members does not reprocess
        // the same barrier/envelope.
        actorBuf.delete(env.seq);
        const integrated = this._integrate(env);
        progressed = true;
        if (!integrated) break; // barrier parked in pending
        this._releasePending();
      } else {
        this.pending.set(env.opId, env);
        actorBuf.delete(env.seq);
        progressed = true;
      }
    }
  }

  private _releasePending(): void {
    let progressed = true;
    while (progressed) {
      progressed = false;
      const keys = Array.from(this.pending.keys()).sort((a, b) => {
        // Suggestion replacement nodes use non-standard opIds; sort them
        // deterministically after standard actor:seq ids.
        const aStd = a.includes(':') && Number.isFinite(splitId(a)[1]);
        const bStd = b.includes(':') && Number.isFinite(splitId(b)[1]);
        if (aStd && bStd) {
          const [aa, sa] = splitId(a);
          const [bb, sb] = splitId(b);
          if (aa < bb) return -1;
          if (aa > bb) return 1;
          return sa - sb;
        }
        if (aStd) return -1;
        if (bStd) return 1;
        return a < b ? -1 : a > b ? 1 : 0;
      });
      for (const opId of keys) {
        const env = this.pending.get(opId)!;
        if (envelopeReady(env, this.vv, this.rga)) {
          this.pending.delete(opId);
          const integrated = this._integrate(env);
          if (!integrated) return;
          progressed = true;
          break;
        }
      }
    }
  }

  private _canResolveBarrier(env: Envelope): boolean {
    const p = env.payload;
    if (p.type === 'tx_cancel') return true;
    if (p.type !== 'tx_commit') return true;
    const txId = p.transactionId;
    const members = this.openTxMembers.get(txId) ?? [];
    const memberIds = new Set(members.map((m) => m.opId));
    for (const m of p.members) {
      if (m.documentId !== this.documentId) continue;
      if (!memberIds.has(m.opId)) return false;
    }
    return true;
  }

  private _integrateBarrier(env: Envelope): void {
    const p = env.payload;
    const txId = (p as { transactionId: string }).transactionId;
    const commit = p.type === 'tx_commit';
    if (this.resolvedTx.has(txId)) return;
    const members = this.openTxMembers.get(txId) ?? [];
    if (commit) {
      this.rga.commitTransaction(txId);
      for (const m of members) {
        this._stageRegister(m);
        this._stageCommentOp(m);
        this._stageSuggestionOp(m, true);
      }
      this.resolvedTx.set(txId, 'committed');
    } else {
      this.rga.cancelTransaction(txId);
      for (const node of this.rga.nodes.values()) {
        if (node.deleteTransactionId === txId) node.deleteTransactionId = null;
      }
      for (const m of members) this._stageCommentOp(m);
      this.resolvedTx.set(txId, 'cancelled');
    }
    this.openTxMembers.delete(txId);
    this.actorBlockedBy.delete(env.actorId);
  }

  private _integrate(env: Envelope): boolean {
    const t = env.payload.type;
    const isBarrier = t === 'tx_commit' || t === 'tx_cancel';
    if (isBarrier) {
      // Pull any of this document's members that are buffered behind
      // cross-document seq gaps before resolving the barrier. Suppress
      // recursive draining while pulling members in so we do not re-enter
      // this half-resolved barrier.
      this.integrationDepth += 1;
      try {
        this._integrateTxMembersFromBuffer(env);
        if (!this._canResolveBarrier(env)) {
          this.pending.set(env.opId, env);
          const txId = (env.payload as { transactionId: string }).transactionId;
          this.actorBlockedBy.set(env.actorId, txId);
          return false;
        }
        this._integrateBarrier(env);
      } finally {
        this.integrationDepth -= 1;
      }
    } else {
      this.rga.apply(env);
      if (!this.rga.seen.has(env.opId)) this.rga.seen.add(env.opId);
      this._stageRegister(env);
      this._stageCommentOp(env);
      this._stageSuggestionOp(env, env.transactionId == null);
      if (env.transactionId != null && !this.resolvedTx.has(env.transactionId)) {
        const arr = this.openTxMembers.get(env.transactionId) ?? [];
        arr.push(env);
        this.openTxMembers.set(env.transactionId, arr);
        this.actorBlockedBy.set(env.actorId, env.transactionId);
      }
    }
    // Every envelope consumes an actor sequence, even when a deterministic
    // suggestion node uses a non-standard opId.
    this.vv.observe(env.actorId, env.seq);
    this.log.push(env);
    this.logById.set(env.opId, env);
    // While a barrier is actively pulling its members, do not recursively
    // drain -- the outermost drain loop will continue after it returns.
    if (this.integrationDepth === 0) {
      for (const actor of Array.from(this.buffer.keys())) {
        this._drainActor(actor);
      }
    }
    return true;
  }

  applySnapshot(snap: {
    versionVector: Record<string, number>;
    baseVersionVector?: Record<string, number>;
    rga: Snapshot;
    visibleHash?: string;
    structureHash?: string;
    compactedFrontier?: Record<string, number>;
    title?: string;
    refs?: Record<string, string>;
    resolvedTx?: Record<string, 'committed' | 'cancelled'>;
    comments?: Record<string, Record<string, unknown>>;
    suggestions?: Record<string, Record<string, unknown>>;
    acceptedWinner?: Record<string, string>;
  }): void {
    this.rga.loadSnapshot(snap.rga);
    // The snapshot's rga state and hashes describe EXACTLY baseVersionVector.
    // Prefer it; fall back to versionVector for older servers that did not
    // send baseVersionVector. Using a vector that includes post-snapshot ops
    // here would make the deltas that follow the snapshot be treated as
    // already-seen duplicates, dropping characters and breaking convergence.
    const base = snap.baseVersionVector ?? snap.versionVector;
    const newVv = new VersionVector(base);
    // Our own seq must never go backwards.
    if (newVv.get(this.actorId) > this.seq) {
      this.seq = newVv.get(this.actorId);
    }
    newVv.observe(this.actorId, this.seq);
    this.vv = newVv;
    this.pending.clear();
    this.buffer.clear();
    this.openTxMembers.clear();
    this.actorBlockedBy.clear();

    if (snap.title !== undefined) this.title = snap.title;
    if (snap.refs) {
      this.refs = new Map(Object.entries(snap.refs));
    }
    if (snap.resolvedTx) {
      this.resolvedTx = new Map(Object.entries(snap.resolvedTx));
    }
    if (snap.comments) {
      this.comments = new Map(Object.entries(snap.comments));
    }
    if (snap.suggestions) {
      this.suggestions = new Map(Object.entries(snap.suggestions));
    }

    // Any local unconfirmed op that is already covered by the snapshot's
    // version vector has been persisted/compacted server-side and is now
    // confirmed. It must NOT be re-applied (its node already lives in the
    // snapshot and re-inserting it would corrupt the chain).
    const stillUnconfirmed: Envelope[] = [];
    for (const env of Array.from(this.unconfirmed.values())) {
      if (base[env.actorId] !== undefined && base[env.actorId] >= env.seq) {
        this.markAck(env.opId, 'confirmed');
      } else {
        stillUnconfirmed.push(env);
      }
    }
    this.unconfirmed.clear();

    // Re-apply only genuinely-unconfirmed local ops on top of the snapshot.
    for (const env of stillUnconfirmed) {
      // Lower our own watermark just enough so this op re-integrates, then
      // run it through the normal remote path for consistency, and keep it
      // marked unconfirmed until the server acks.
      this.vv.v[this.actorId] = Math.min(
        this.vv.get(this.actorId), env.seq - 1
      );
      this.rga.seen.delete(env.opId);
      this.rga.nodes.delete(env.opId);
      this.logById.delete(env.opId);
      this.receiveRemote(env);
      this.unconfirmed.set(env.opId, env);
      this.opStates.set(env.opId, 'unconfirmed');
    }

    if (snap.visibleHash) this.lastSnapshotHash = snap.visibleHash;
  }

  getText(): string {
    return this.rga.visibleText();
  }

  /**
   * Build the ordinary CRDT transaction that accepts a suggestion. Mirrors
   * the Python ``build_accept_transaction`` so every replica constructs the
   * identical members/commit for the same (suggestion, acceptOpId). Accepting
   * never edits the body directly: it deletes the anchored range, inserts the
   * replacement (nodes tagged with suggestionId/acceptOpId, only the
   * deterministic winner's nodes render), and records the winner.
   */
  buildAcceptTransaction(
    actorId: string,
    seqStart: number,
    suggestionId: string,
    acceptOpId: string,
  ): { members: Envelope[]; commit: Envelope; nextSeq: number } {
    const sug = this.suggestions.get(suggestionId) as
      | (Record<string, unknown> & { startId?: string; endId?: string; replacement?: string; status?: string })
      | undefined;
    const members: Envelope[] = [];
    let seq = seqStart;
    const docId = this.documentId;
    const txId = acceptOpId;

    if (sug && sug.status !== 'rejected') {
      const anchor = this.resolveAnchor(
        (sug.startId as string) ?? null,
        (sug.endId as string) ?? null,
      ) as { state: string; startId?: string; endId?: string };
      const toDelete: string[] = [];
      if (anchor.state === 'anchored' && anchor.startId && anchor.endId) {
        let cur: string | null = anchor.startId;
        while (cur != null) {
          const n = this.rga.nodes.get(cur);
          if (!n) break;
          if (this.rga.nodeRendered(n)) toDelete.push(cur);
          if (cur === anchor.endId) break;
          cur = n.beforeId ?? null;
        }
      }
      for (const target of toDelete) {
        members.push({
          documentId: docId, actorId, seq, opId: makeOpId(actorId, seq),
          deps: [target], transactionId: txId,
          payload: { type: 'delete', targetId: target },
        });
        seq += 1;
      }
      const replacement = (sug.replacement as string) ?? '';
      let afterId: string | null = null;
      if (toDelete.length) {
        const first = this.rga.nodes.get(toDelete[0]);
        afterId = first ? (first.afterId ?? null) : null;
      }
      for (let i = 0; i < replacement.length; i++) {
        const nodeOpId = `suggestion:${suggestionId}#${acceptOpId}#${i}`;
        members.push({
          documentId: docId, actorId, seq, opId: nodeOpId,
          deps: afterId ? [afterId] : [], transactionId: txId,
          payload: {
            type: 'insert', afterId, char: replacement[i],
            suggestionId, acceptOpId,
          },
        });
        afterId = nodeOpId;
        seq += 1;
      }
    }

    members.push({
      documentId: docId, actorId, seq, opId: makeOpId(actorId, seq),
      deps: members.map((m) => m.opId), transactionId: txId,
      payload: { type: 'accept_suggestion', suggestionId, acceptOpId },
    });
    seq += 1;
    const commit: Envelope = {
      documentId: docId, actorId, seq, opId: makeOpId(actorId, seq),
      deps: members.map((m) => m.opId),
      payload: {
        type: 'tx_commit',
        transactionId: txId,
        members: members.map((m) => ({ documentId: m.documentId, opId: m.opId })),
        docIds: [docId],
      },
    };
    seq += 1;
    return { members, commit, nextSeq: seq };
  }

  getRefs(): string[] {
    return Array.from(this.refs.keys()).sort();
  }

  async stateHash(): Promise<string> {
    // Mirror the Python Document.state_dict exactly so client and server
    // compute the same convergence hash (text + registers + review state).
    const comments: Record<string, Record<string, unknown>> = {};
    for (const [cid, c] of Array.from(this.comments.entries()).sort()) {
      comments[cid] = {
        deleted: Boolean(c.deleted),
        resolved: Boolean(c.resolved),
      };
    }
    const suggestions: Record<string, Record<string, unknown>> = {};
    for (const [sid, s] of Array.from(this.suggestions.entries()).sort()) {
      suggestions[sid] = {
        status: s.status,
        acceptedBy: s.acceptedBy ?? null,
        rejectedBy: s.rejectedBy ?? null,
      };
    }
    const acceptedWinner: Record<string, string> = {};
    for (const [sid, aid] of Array.from(this.rga.acceptedWinner.entries()).sort()) {
      acceptedWinner[sid] = aid;
    }
    const state = {
      documentId: this.documentId,
      text: this.getText(),
      title: this.title,
      refs: this.getRefs(),
      vv: this.vv.toDict(),
      visibleHash: await visibleHash(this.rga),
      structureHash: await structureHash(this.rga),
      comments,
      suggestions,
      acceptedWinner,
    };
    return sha256Hex(JSON.stringify(state, Object.keys(state).sort()));
  }
}

/**
 * Deterministic hash over a transaction's member set. Mirrors the Python
 * ``transaction_hash`` so clients and the server agree on tx content.
 */
export async function transactionHash(
  txId: string,
  actorId: string,
  members: TxMemberRef[],
  docIds: string[],
): Promise<string> {
  const sortedMembers = [...members]
    .map((m) => ({ documentId: m.documentId, opId: m.opId }))
    .sort((a, b) => {
      if (a.documentId < b.documentId) return -1;
      if (a.documentId > b.documentId) return 1;
      return a.opId < b.opId ? -1 : a.opId > b.opId ? 1 : 0;
    });
  const canonical = JSON.stringify({
    actorId,
    docIds: [...docIds].sort(),
    members: sortedMembers,
    transactionId: txId,
  }, Object.keys({ actorId: 1, docIds: 1, members: 1, transactionId: 1 }).sort());
  return sha256Hex(canonical);
}
