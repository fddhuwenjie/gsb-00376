import { describe, expect, it } from 'vitest';
import { Workspace } from '../src/crdt/workspace';
import {
  Envelope,
  linkTransaction,
  makeInsert,
  makeReference,
} from '../src/crdt/envelope';

/**
 * Frontend multi-document atomic transaction tests.  Mirror the backend suite
 * so both implementations are proven to converge identically; a couple of
 * fixed reference hashes are asserted against the Python reference (see README).
 */

function makeEditCommand(
  actor: string,
  baseSeq: number,
  bodyDoc: string,
  titleDoc: string,
  body: string,
  title: string,
  txid: string
): Envelope[] {
  const members: Envelope[] = [];
  let seq = baseSeq;
  let origin: string | null = null;
  for (const ch of body) {
    const e = makeInsert(bodyDoc, actor, seq, ch, origin);
    members.push(e);
    origin = e.opId;
    seq++;
  }
  let torigin: string | null = null;
  let tanchor: string | null = null;
  for (const ch of title) {
    const e = makeInsert(titleDoc, actor, seq, ch, torigin);
    members.push(e);
    if (tanchor === null) tanchor = e.opId;
    torigin = e.opId;
    seq++;
  }
  members.push(makeReference(bodyDoc, actor, seq, titleDoc, tanchor, 'title-of'));
  linkTransaction(txid, members);
  return members;
}

function applyAll(ops: Envelope[]): Workspace {
  const ws = new Workspace();
  for (const op of ops) ws.add(op);
  return ws;
}

function mulberry32(seed: number): () => number {
  let a = seed;
  return function () {
    a |= 0;
    a = (a + 0x6d2b79f5) | 0;
    let t = Math.imul(a ^ (a >>> 15), 1 | a);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

function shuffle<T>(arr: T[], rng: () => number): T[] {
  const a = arr.slice();
  for (let i = a.length - 1; i > 0; i--) {
    const j = Math.floor(rng() * (i + 1));
    [a[i], a[j]] = [a[j], a[i]];
  }
  return a;
}

function snapshot(ws: Workspace): string {
  return `${JSON.stringify(ws.documentTexts())}|${ws.documentSetHash()}|${JSON.stringify(
    ws.allTransactionHashes()
  )}`;
}

describe('atomic multi-document transactions', () => {
  it('commits body + title + reference atomically', () => {
    const ws = applyAll(makeEditCommand('A', 1, 'body', 'title', 'Hi', 'T', 'A:tx1'));
    expect(ws.documentTexts()).toEqual({ body: 'Hi', title: 'T' });
    expect(ws.references().length).toBe(1);
    expect(ws.committedTransactions().has('A:tx1')).toBe(true);
  });

  it('hides half-state during partial delivery', () => {
    const ops = makeEditCommand('A', 1, 'body', 'title', 'Hi', 'T', 'A:tx1');
    const ws = new Workspace();
    for (let i = 0; i < ops.length - 1; i++) {
      ws.add(ops[i]);
      expect(ws.documentTexts()).toEqual({});
      expect(ws.committedTransactions().size).toBe(0);
      expect(ws.pendingTransactions()).toContain('A:tx1');
    }
    ws.add(ops[ops.length - 1]);
    expect(ws.documentTexts()).toEqual({ body: 'Hi', title: 'T' });
  });

  it('converges under shuffles with duplicates/replays (two cross-ref txns)', () => {
    const cmd1 = makeEditCommand('A', 1, 'body', 'title', 'Ha', 'T1', 'A:tx1');
    const titleAnchor = cmd1.find((e) => e.documentId === 'title')!.opId;
    const e1 = makeInsert('body', 'B', 1, '!', null);
    const e2 = makeInsert('title', 'B', 2, '2', null);
    const e3 = makeReference('title', 'B', 3, 'title', titleAnchor, 'sibling');
    const cmd2 = linkTransaction('B:tx1', [e1, e2, e3]);
    const allOps = [...cmd1, ...cmd2];

    const outcomes = new Set<string>();
    const rng = mulberry32(2024);
    for (let k = 0; k < 20; k++) {
      let order = shuffle(allOps, rng);
      // sprinkle duplicates
      order = order.concat([allOps[0], allOps[3], allOps[allOps.length - 1]]);
      outcomes.add(snapshot(applyAll(order)));
    }
    expect(outcomes.size).toBe(1);
  });

  it('duplicates and replays never add characters', () => {
    const ops = makeEditCommand('A', 1, 'body', 'title', 'Hi', 'T', 'A:tx1');
    const ws = new Workspace();
    const rng = mulberry32(7);
    const stream = shuffle([...ops, ...ops, ...ops], rng);
    for (const op of stream) ws.add(op);
    expect(ws.documentTexts()).toEqual({ body: 'Hi', title: 'T' });
  });

  it('cancellation retracts a transaction on every replica', () => {
    const ops = makeEditCommand('A', 1, 'body', 'title', 'Hi', 'T', 'A:tx1');
    const ws1 = applyAll(ops);
    expect(ws1.documentTexts()).toEqual({ body: 'Hi', title: 'T' });
    ws1.cancel('A:tx1');
    expect(ws1.documentTexts()).toEqual({});

    // Cancel learned before all members arrive: still no half-state.
    const ws2 = new Workspace();
    ws2.cancel('A:tx1');
    for (const op of ops) ws2.add(op);
    expect(ws2.documentTexts()).toEqual({});
    expect(ws1.documentSetHash()).toBe(ws2.documentSetHash());
  });

  it('solo ops still commit alongside transactions', () => {
    const solo = makeInsert('notes', 'C', 1, 'x', null);
    const txn = makeEditCommand('A', 1, 'body', 'title', 'Hi', 'T', 'A:tx1');
    const ws = applyAll([solo, ...txn]);
    expect(ws.documentText('notes')).toBe('x');
    expect(ws.documentText('body')).toBe('Hi');
  });
});

describe('cross-implementation transaction hash parity', () => {
  it('matches the Python reference hashes', () => {
    // Same fixture as backend README: body 'H', title 'T', ref body->title@A:2.
    const body = makeInsert('body', 'A', 1, 'H', null);
    const title = makeInsert('title', 'A', 2, 'T', null);
    const ref = makeReference('body', 'A', 3, 'title', 'A:2', 'mentions');
    linkTransaction('tx1', [body, title, ref]);
    const ws = new Workspace();
    for (const o of [ref, body, title]) ws.add(o); // out of order on purpose
    expect(ws.documentTexts()).toEqual({ body: 'H', title: 'T' });
    expect(ws.documentSetHash()).toBe(REFERENCE_DOCSET_HASH);
    expect(ws.transactionHash('tx1')).toBe(REFERENCE_TXN_HASH);
  });
});

const REFERENCE_DOCSET_HASH =
  '4750d9f7db16c44df74ffa441c5382b725d248bb287e887307c92d136e96a999';
const REFERENCE_TXN_HASH =
  '8aeb6e7d55f6bde3a29dbfc2d6aaa3e08a121eb2262a0a2d14d934fd16129c87';
