/**
 * Unified operation envelope — TypeScript mirror of backend/envelope.py.
 *
 *   { documentId, actorId, seq, opId, deps, payload }
 *
 * Invariants (identical to the Python reference):
 *  - seq is monotonic per actorId (1, 2, 3, ...); never reused.
 *  - opId === `${actorId}:${seq}` and is the global de-duplication identity.
 *  - An RGA element's identity IS the opId of the insert that created it.
 *  - deps lists predecessors that must be integrated first (originLeft for
 *    inserts, target for deletes).
 */

export type ElemId = string; // "actorId:seq"

export interface InsertPayload {
  type: 'insert';
  char: string;
  originLeft: ElemId | null;
}

export interface DeletePayload {
  type: 'delete';
  target: ElemId;
}

export interface ReferencePayload {
  type: 'reference';
  targetDocument: string;
  targetAnchor: ElemId | null;
  label: string;
}

export interface CommentPayload {
  type: 'comment';
  commentId: string;
  anchorStart: ElemId;
  anchorEnd: ElemId;
  body: string;
}

export interface CommentStatusPayload {
  type: 'comment_status';
  commentId: string;
  status: string;
}

export interface SuggestionPayload {
  type: 'suggestion';
  suggestionId: string;
  anchorStart: ElemId;
  anchorEnd: ElemId;
  replacement: string;
}

export interface SuggestionStatusPayload {
  type: 'suggestion_status';
  suggestionId: string;
  status: string;
}

export type Payload =
  | InsertPayload
  | DeletePayload
  | ReferencePayload
  | CommentPayload
  | CommentStatusPayload
  | SuggestionPayload
  | SuggestionStatusPayload;

export interface Envelope {
  documentId: string;
  actorId: string;
  seq: number;
  opId: ElemId;
  deps: ElemId[];
  payload: Payload;
  // Multi-document atomic transactions (mirror of backend/envelope.py).
  // Solo ops omit both fields and behave exactly as before.
  transactionId?: string | null;
  txnMembers?: ElemId[];
}

export function makeOpId(actorId: string, seq: number): ElemId {
  return `${actorId}:${seq}`;
}

export function parseOpId(opId: ElemId): [string, number] {
  const idx = opId.lastIndexOf(':');
  return [opId.slice(0, idx), parseInt(opId.slice(idx + 1), 10)];
}

/**
 * Total order over element ids for deterministic RGA tie-breaking.
 * Higher seq sorts greater; ties break on actorId lexicographically.
 * MUST match compare_ids in backend/envelope.py.
 */
export function compareIds(a: ElemId, b: ElemId): number {
  if (a === b) return 0;
  const [actorA, seqA] = parseOpId(a);
  const [actorB, seqB] = parseOpId(b);
  if (seqA !== seqB) return seqA < seqB ? -1 : 1;
  if (actorA !== actorB) return actorA < actorB ? -1 : 1;
  return 0;
}

export function makeInsert(
  documentId: string,
  actorId: string,
  seq: number,
  char: string,
  originLeft: ElemId | null
): Envelope {
  return {
    documentId,
    actorId,
    seq,
    opId: makeOpId(actorId, seq),
    deps: originLeft ? [originLeft] : [],
    payload: { type: 'insert', char, originLeft },
  };
}

export function makeDelete(
  documentId: string,
  actorId: string,
  seq: number,
  target: ElemId
): Envelope {
  return {
    documentId,
    actorId,
    seq,
    opId: makeOpId(actorId, seq),
    deps: [target],
    payload: { type: 'delete', target },
  };
}

export function makeReference(
  documentId: string,
  actorId: string,
  seq: number,
  targetDocument: string,
  targetAnchor: ElemId | null = null,
  label = ''
): Envelope {
  return {
    documentId,
    actorId,
    seq,
    opId: makeOpId(actorId, seq),
    deps: targetAnchor ? [targetAnchor] : [],
    payload: { type: 'reference', targetDocument, targetAnchor, label },
  };
}

export function makeComment(
  documentId: string,
  actorId: string,
  seq: number,
  commentId: string,
  anchorStart: ElemId,
  anchorEnd: ElemId,
  body: string
): Envelope {
  return {
    documentId,
    actorId,
    seq,
    opId: makeOpId(actorId, seq),
    deps: [anchorStart, anchorEnd].filter(Boolean) as ElemId[],
    payload: { type: 'comment', commentId, anchorStart, anchorEnd, body },
  };
}

export function makeCommentStatus(
  documentId: string,
  actorId: string,
  seq: number,
  commentId: string,
  status: string
): Envelope {
  return {
    documentId,
    actorId,
    seq,
    opId: makeOpId(actorId, seq),
    deps: [],
    payload: { type: 'comment_status', commentId, status },
  };
}

export function makeSuggestion(
  documentId: string,
  actorId: string,
  seq: number,
  suggestionId: string,
  anchorStart: ElemId,
  anchorEnd: ElemId,
  replacement: string
): Envelope {
  return {
    documentId,
    actorId,
    seq,
    opId: makeOpId(actorId, seq),
    deps: [anchorStart, anchorEnd].filter(Boolean) as ElemId[],
    payload: {
      type: 'suggestion',
      suggestionId,
      anchorStart,
      anchorEnd,
      replacement,
    },
  };
}

export function makeSuggestionStatus(
  documentId: string,
  actorId: string,
  seq: number,
  suggestionId: string,
  status: string
): Envelope {
  return {
    documentId,
    actorId,
    seq,
    opId: makeOpId(actorId, seq),
    deps: [],
    payload: { type: 'suggestion_status', suggestionId, status },
  };
}

/**
 * Stamp a set of envelopes as one atomic transaction.  Mirrors
 * backend/envelope.py:link_transaction — members share the transactionId and
 * the canonical (sorted) member opId list.
 */
export function linkTransaction(
  transactionId: string,
  members: Envelope[]
): Envelope[] {
  const memberIds = members.map((e) => e.opId).sort();
  for (const e of members) {
    e.transactionId = transactionId;
    e.txnMembers = [...memberIds];
  }
  return members;
}

export function validateEnvelope(env: Envelope): void {
  if (env.seq < 1) throw new Error(`seq must be >= 1, got ${env.seq}`);
  if (env.opId !== makeOpId(env.actorId, env.seq)) {
    throw new Error(`opId ${env.opId} does not match ${env.actorId}:${env.seq}`);
  }
  const t = env.payload.type;
  const valid = [
    'insert',
    'delete',
    'reference',
    'comment',
    'comment_status',
    'suggestion',
    'suggestion_status',
  ];
  if (!valid.includes(t)) {
    throw new Error(`unknown payload type ${t}`);
  }
  if (t === 'delete' && !(env.payload as DeletePayload).target) {
    throw new Error('delete payload requires a target element id');
  }
  if (t === 'reference' && !(env.payload as ReferencePayload).targetDocument) {
    throw new Error('reference payload requires a targetDocument');
  }
}
