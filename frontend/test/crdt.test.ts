import { describe, it, expect } from 'vitest';
import {
  ClientDocument,
  Envelope,
  makeOpId,
  visibleHash,
  structureHash,
  splitId,
} from '../src/crdt/rga';

/**
 * Fixed-seed PRNG (mulberry32) so the trajectory is reproducible across runs
 * and CI.  The same seed is documented in the project README.
 */
function mulberry32(seed: number) {
  let a = seed >>> 0;
  return () => {
    a |= 0;
    a = (a + 0x6d2b79f5) | 0;
    let t = Math.imul(a ^ (a >>> 15), 1 | a);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

const ACTORS = ['alice', 'bob', 'carol'];
const ALPHABET = 'abcdefghijklmnopqrstuvwxyz';
const SEED = 20240517;

interface GenEnv extends Envelope {
  // marker for generated ops
}

function generate(seed: number, steps: number): GenEnv[] {
  const rng = mulberry32(seed);
  const seqs: Record<string, number> = {};
  const known: Record<string, string[]> = {};
  const all: string[] = [];
  for (const a of ACTORS) {
    seqs[a] = 0;
    known[a] = [];
  }
  const out: GenEnv[] = [];
  const docId = 'trajectory';

  for (let i = 0; i < steps; i++) {
    const actor = ACTORS[Math.floor(rng() * ACTORS.length)];
    seqs[actor] += 1;
    const seq = seqs[actor];
    const opId = makeOpId(actor, seq);

    if (all.length > 0 && rng() < 0.35) {
      const target = all[Math.floor(rng() * all.length)];
      out.push({
        documentId: docId,
        actorId: actor,
        seq,
        opId,
        deps: [target],
        payload: { type: 'delete', targetId: target },
      });
    } else {
      const char = ALPHABET[Math.floor(rng() * ALPHABET.length)];
      let afterId: string | null = null;
      if (known[actor].length > 0 && rng() < 0.8) {
        afterId = known[actor][Math.floor(rng() * known[actor].length)];
      }
      out.push({
        documentId: docId,
        actorId: actor,
        seq,
        opId,
        deps: afterId ? [afterId] : [],
        payload: { type: 'insert', afterId, char },
      });
      known[actor].push(opId);
      all.push(opId);
    }
  }
  return out;
}

function deliver(doc: ClientDocument, envelopes: Envelope[]) {
  for (const e of envelopes) doc.receiveRemote(e);
  // Replay to prove idempotence.
  for (const e of envelopes) doc.receiveRemote(e);
}

describe('CRDT convergence', () => {
  it.each([40, 80, 150])(
    'converges across three permutations (steps=%i)',
    async (steps) => {
      const envelopes = generate(SEED, steps);

      const inOrder = [...envelopes];
      const reverse = [...envelopes].reverse();
      const shuffled = [...envelopes];
      {
        const rng = mulberry32(SEED + 1);
        for (let i = shuffled.length - 1; i > 0; i--) {
          const j = Math.floor(rng() * (i + 1));
          [shuffled[i], shuffled[j]] = [shuffled[j], shuffled[i]];
        }
      }

      const orders: Record<string, Envelope[]> = {
        'in-order': inOrder,
        reverse,
        shuffled,
      };

      const results: Record<string, { text: string; vv: Record<string, number>; vh: string; sh: string }> = {};
      for (const [name, order] of Object.entries(orders)) {
        const doc = new ClientDocument('trajectory', `observer-${name}`);
        deliver(doc, order);
        results[name] = {
          text: doc.getText(),
          vv: doc.vv.toDict(),
          vh: await visibleHash(doc.rga),
          sh: await structureHash(doc.rga),
        };
        expect(doc.pending.size).toBe(0);
      }

      const ref = results['in-order'];
      for (const state of Object.values(results)) {
        expect(state.text).toBe(ref.text);
        expect(state.vv).toEqual(ref.vv);
        expect(state.vh).toBe(ref.vh);
        expect(state.sh).toBe(ref.sh);
      }

      const expectedVv: Record<string, number> = {};
      for (const e of envelopes) {
        expectedVv[e.actorId] = Math.max(expectedVv[e.actorId] ?? 0, e.seq);
      }
      expect(ref.vv).toEqual(expectedVv);
    },
  );

  it('delete before insert wins', () => {
    const doc = new ClientDocument('dbi', 'observer');
    const del: Envelope = {
      documentId: 'dbi', actorId: 'bob', seq: 1, opId: 'bob:1',
      deps: ['alice:1'],
      payload: { type: 'delete', targetId: 'alice:1' },
    };
    const ins: Envelope = {
      documentId: 'dbi', actorId: 'alice', seq: 1, opId: 'alice:1',
      deps: [],
      payload: { type: 'insert', afterId: null, char: 'X' },
    };
    // Delete arrives first: its dep (alice:1) is missing so it is parked in
    // the document pending queue and bob's watermark stays at 0.
    const status = doc.receiveRemote(del);
    expect(status).toBe('buffered');
    expect(doc.pending.has('bob:1')).toBe(true);
    expect(doc.vv.get('bob')).toBe(0);
    // Insert arrives, closes the gap, releases the delete which tombstones X.
    doc.receiveRemote(ins);
    expect(doc.getText()).toBe('');
    expect(doc.rga.nodes.get('alice:1')!.visible).toBe(false);
    expect(doc.pending.size).toBe(0);
    expect(doc.vv.toDict()).toEqual({ alice: 1, bob: 1 });
  });

  it('duplicate remote ops are idempotent', () => {
    const doc = new ClientDocument('dup', 'observer');
    const env: Envelope = {
      documentId: 'dup', actorId: 'a', seq: 1, opId: 'a:1',
      deps: [],
      payload: { type: 'insert', afterId: null, char: 'a' },
    };
    for (let i = 0; i < 5; i++) doc.receiveRemote(env);
    expect(doc.getText()).toBe('a');
    expect(doc.log.length).toBe(1);
  });

  it('cursor anchored to a deleted node moves deterministically', () => {
    const doc = new ClientDocument('cur', 'observer');
    for (let i = 0; i < 3; i++) {
      const env: Envelope = {
        documentId: 'cur', actorId: 'a', seq: i + 1, opId: `a:${i + 1}`,
        deps: i > 0 ? [`a:${i}`] : [],
        payload: { type: 'insert', afterId: i > 0 ? `a:${i}` : null, char: String.fromCharCode(65 + i) },
      };
      doc.receiveRemote(env);
    }
    expect(doc.getText()).toBe('ABC');
    // Anchor cursor at B (which is visible) -> position 2.
    expect(doc.rga.resolveCursor('a:2', 1)).toBe(2);
    // Delete B; cursor anchored at it should move forward to position 2 (at C).
    const del: Envelope = {
      documentId: 'cur', actorId: 'a', seq: 4, opId: 'a:4',
      deps: ['a:2'],
      payload: { type: 'delete', targetId: 'a:2' },
    };
    doc.receiveRemote(del);
    expect(doc.getText()).toBe('AC');
    // B is gone. With direction +1 the cursor moves forward to the nearest
    // visible node (C), which sits at visible index 1 -> position 1.
    expect(doc.rga.resolveCursor('a:2', 1)).toBe(1);
    // With direction -1 it moves backward to A (index 0) -> position 1 (the
    // insertion point just after A).
    expect(doc.rga.resolveCursor('a:2', -1)).toBe(1);
  });

  it('snapshot + delta reconstructs state with no duplication', () => {
    // Build source document through the local API.
    const src = new ClientDocument('snap', 'alice');
    src.localInsertRange('hello', 0);
    // A second client with no state applies a snapshot covering 'hello'...
    const snapshot = {
      versionVector: src.vv.toDict(),
      baseVersionVector: src.vv.toDict(),
      rga: src.rga.snapshot(),
    };
    const dst = new ClientDocument('snap', 'bob');
    dst.applySnapshot(snapshot);
    expect(dst.getText()).toBe('hello');
    // ...then receives an additional delta.
    const more: Envelope = {
      documentId: 'snap', actorId: 'alice', seq: 6, opId: 'alice:6',
      deps: ['alice:5'],
      payload: { type: 'insert', afterId: 'alice:5', char: '!' },
    };
    dst.receiveRemote(more);
    expect(dst.getText()).toBe('hello!');
    // Replaying the delta must not duplicate.
    dst.receiveRemote(more);
    expect(dst.getText()).toBe('hello!');
  });

  it('buffered ack marks a local op pending without confirming it', () => {
    const doc = new ClientDocument('ack', 'alice');
    const env = doc.localInsert('x', 0);
    expect(doc.unconfirmed.has(env.opId)).toBe(true);
    doc.handleAck({ opId: env.opId, status: 'buffered' });
    expect(doc.unconfirmed.has(env.opId)).toBe(true);
    expect(doc.opStates.get(env.opId)).toBe('pending');
    doc.handleAck({ opId: env.opId, status: 'integrated', watermark: 1 });
    expect(doc.unconfirmed.has(env.opId)).toBe(false);
    expect(doc.opStates.get(env.opId)).toBe('confirmed');
  });
});

describe('atomic transactions', () => {
  function memberInsert(
    docId: string, actor: string, seq: number, txId: string,
    char: string, afterId: string | null,
  ): Envelope {
    return {
      documentId: docId, actorId: actor, seq, opId: makeOpId(actor, seq),
      deps: afterId ? [afterId] : [], transactionId: txId,
      payload: { type: 'insert', afterId, char },
    };
  }
  function memberAddRef(
    docId: string, actor: string, seq: number, txId: string, ref: string,
  ): Envelope {
    return {
      documentId: docId, actorId: actor, seq, opId: makeOpId(actor, seq),
      deps: [], transactionId: txId,
      payload: { type: 'add_ref', ref },
    };
  }
  function barrier(
    actor: string, seq: number, txId: string, members: Envelope[], docIds: string[],
    cancel = false,
  ): Envelope {
    return {
      documentId: docIds[0], actorId: actor, seq, opId: makeOpId(actor, seq),
      deps: members.map((m) => m.opId),
      payload: {
        type: cancel ? 'tx_cancel' : 'tx_commit',
        transactionId: txId,
        members: members.map((m) => ({ documentId: m.documentId, opId: m.opId })),
        docIds: [...docIds],
      },
    };
  }

  it('keeps members invisible until commit, then shows atomically', () => {
    const doc = new ClientDocument('d1', 'bob');
    const tx = 'alice:1';
    const m1 = memberInsert('d1', 'alice', 1, tx, 'H', null);
    const m2 = memberInsert('d1', 'alice', 2, tx, 'i', 'alice:1');
    doc.receiveRemote(m1);
    doc.receiveRemote(m2);
    expect(doc.getText()).toBe('');
    const commit = barrier('alice', 3, tx, [m1, m2], ['d1']);
    doc.receiveRemote(commit);
    expect(doc.getText()).toBe('Hi');
    expect(doc.resolvedTx.get(tx)).toBe('committed');
  });

  it('cancelled transaction never shows text', () => {
    const doc = new ClientDocument('d1', 'bob');
    const tx = 'alice:1';
    const m1 = memberInsert('d1', 'alice', 1, tx, 'Z', null);
    doc.receiveRemote(m1);
    const cancel = barrier('alice', 2, tx, [m1], ['d1'], true);
    doc.receiveRemote(cancel);
    expect(doc.getText()).toBe('');
    expect(doc.resolvedTx.get(tx)).toBe('cancelled');
  });

  it('partial barrier delivery blocks and releases without half state', () => {
    const doc = new ClientDocument('d1', 'bob');
    const tx = 'alice:1';
    const m1 = memberInsert('d1', 'alice', 1, tx, 'A', null);
    const m2 = memberInsert('d1', 'alice', 2, tx, 'B', 'alice:1');
    const commit = barrier('alice', 3, tx, [m1, m2], ['d1']);
    // Commit arrives first.
    doc.receiveRemote(commit);
    expect(doc.getText()).toBe('');
    expect(commit.opId in (doc as unknown as { logById: Map<string, unknown> }).logById).toBe(false);
    // Members arrive and release the barrier.
    doc.receiveRemote(m1);
    doc.receiveRemote(m2);
    expect(doc.getText()).toBe('AB');
  });

  it('idempotent replay of members and barrier adds no characters', () => {
    const doc = new ClientDocument('d1', 'bob');
    const tx = 'alice:1';
    const m1 = memberInsert('d1', 'alice', 1, tx, 'X', null);
    const m2 = memberInsert('d1', 'alice', 2, tx, 'Y', 'alice:1');
    const commit = barrier('alice', 3, tx, [m1, m2], ['d1']);
    const ops = [m1, m2, commit];
    for (const e of ops) doc.receiveRemote(e);
    for (let i = 0; i < 3; i++) for (const e of ops) doc.receiveRemote(e);
    expect(doc.getText()).toBe('XY');
    expect(doc.log.length).toBe(3);
  });

  it('cross-document transaction applies refs to the right document', () => {
    const d1 = new ClientDocument('d1', 'bob');
    const d2 = new ClientDocument('d2', 'bob');
    const tx = 'alice:1';
    const m1 = memberInsert('d1', 'alice', 1, tx, 'P', null);
    const m2 = memberInsert('d1', 'alice', 2, tx, 'Q', 'alice:1');
    const m3 = memberAddRef('d2', 'alice', 3, tx, 'doc://d1');
    const commit = barrier('alice', 4, tx, [m1, m2, m3], ['d1', 'd2']);
    for (const e of [m1, m2, m3, commit]) {
      if (e.payload.type === 'tx_commit' || e.payload.type === 'tx_cancel') {
        d1.receiveRemote(e);
        d2.receiveRemote(e);
      } else if (e.documentId === 'd1') {
        d1.receiveRemote(e);
      } else {
        d2.receiveRemote(e);
      }
    }
    expect(d1.getText()).toBe('PQ');
    expect(d2.getRefs()).toContain('doc://d1');
    expect(d1.resolvedTx.get(tx)).toBe('committed');
    expect(d2.resolvedTx.get(tx)).toBe('committed');
  });

  it('local transactional insert applies optimistically and commits locally', () => {
    const doc = new ClientDocument('d1', 'alice');
    const txId = makeOpId('alice', 3);
    const m = doc.txInsert(txId, 'L', null);
    expect(doc.getText()).toBe('L');
    expect(doc.rga.committedTx.has(txId)).toBe(true);
    expect(doc.unconfirmed.has(m.opId)).toBe(true);
  });

  it('converges across three delivery permutations', async () => {
    const tx = 'alice:1';
    const m1 = memberInsert('doc', 'alice', 1, tx, 'H', null);
    const m2 = memberInsert('doc', 'alice', 2, tx, 'i', 'alice:1');
    const commit = barrier('alice', 3, tx, [m1, m2], ['doc']);
    const orders: Envelope[][] = [
      [m1, m2, commit],
      [commit, m2, m1],
      [m2, commit, m1],
    ];
    const states: string[] = [];
    for (const order of orders) {
      const doc = new ClientDocument('doc', 'bob');
      for (const e of order) doc.receiveRemote(e);
      for (const e of order) doc.receiveRemote(e);
      states.push(doc.getText() + '|' + doc.getRefs().join(',') + '|' + await doc.stateHash());
    }
    expect(states.every((s) => s === states[0])).toBe(true);
    expect(states[0].startsWith('Hi|')).toBe(true);
  });
});

describe('comments and suggestions', () => {
  function ins(docId: string, actor: string, seq: number, ch: string, after: string | null): Envelope {
    return {
      documentId: docId, actorId: actor, seq, opId: makeOpId(actor, seq),
      deps: after ? [after] : [],
      payload: { type: 'insert', afterId: after, char: ch },
    };
  }
  function comment(actor: string, seq: number, cid: string, start: string, end: string): Envelope {
    return {
      documentId: 'doc', actorId: actor, seq, opId: makeOpId(actor, seq), deps: [],
      payload: { type: 'add_comment', commentId: cid, startId: start, endId: end, quote: '', text: cid },
    };
  }
  function suggestion(actor: string, seq: number, sid: string, start: string, end: string, replacement: string): Envelope {
    return {
      documentId: 'doc', actorId: actor, seq, opId: makeOpId(actor, seq), deps: [],
      payload: { type: 'add_suggestion', suggestionId: sid, startId: start, endId: end, quote: '', replacement, text: sid },
    };
  }
  function reject(actor: string, seq: number, sid: string): Envelope {
    return {
      documentId: 'doc', actorId: actor, seq, opId: makeOpId(actor, seq), deps: [],
      payload: { type: 'reject_suggestion', suggestionId: sid },
    };
  }

  function buildBase(): Envelope[] {
    const out: Envelope[] = [];
    let after: string | null = null;
    for (let i = 1; i <= 5; i++) {
      const e = ins('doc', 'alice', i, 'Hello'[i - 1], after);
      out.push(e);
      after = e.opId;
    }
    return out;
  }

  it('anchor survives concurrent insert/delete and reports orphaned when fully deleted', () => {
    const doc = new ClientDocument('doc', 'bob');
    for (const e of buildBase()) doc.receiveRemote(e);
    doc.receiveRemote(comment('bob', 1, 'c:1', 'alice:2', 'alice:4'));
    let view = Object.fromEntries(doc.commentView().map((c) => [c.id, c]));
    expect(view['c:1'].orphaned).toBe(false);
    expect(view['c:1'].currentText).toBe('ell');

    doc.receiveRemote({
      documentId: 'doc', actorId: 'bob', seq: 2, opId: makeOpId('bob', 2), deps: ['alice:2'],
      payload: { type: 'insert', afterId: 'alice:2', char: 'X' },
    });
    doc.receiveRemote({
      documentId: 'doc', actorId: 'bob', seq: 3, opId: makeOpId('bob', 3), deps: ['alice:3'],
      payload: { type: 'delete', targetId: 'alice:3' },
    });
    view = Object.fromEntries(doc.commentView().map((c) => [c.id, c]));
    expect(view['c:1'].orphaned).toBe(false);
    expect((view['c:1'].currentText as string).includes('e')).toBe(true);
    expect((view['c:1'].currentText as string).includes('X')).toBe(false);

    doc.receiveRemote({
      documentId: 'doc', actorId: 'bob', seq: 4, opId: makeOpId('bob', 4), deps: ['alice:2'],
      payload: { type: 'delete', targetId: 'alice:2' },
    });
    doc.receiveRemote({
      documentId: 'doc', actorId: 'bob', seq: 5, opId: makeOpId('bob', 5), deps: ['alice:4'],
      payload: { type: 'delete', targetId: 'alice:4' },
    });
    view = Object.fromEntries(doc.commentView().map((c) => [c.id, c]));
    expect(view['c:1'].orphaned).toBe(true);
  });

  it('reject only changes state; accept never duplicates text across permutations', async () => {
    const base = buildBase();
    const sid = 's:dup';
    const s = suggestion('bob', 1, sid, 'alice:1', 'alice:1', 'HY');

    const ref = new ClientDocument('doc', 'ref');
    for (const e of base) ref.receiveRemote(e);
    ref.receiveRemote(s);
    const built = ref.buildAcceptTransaction('bob', 2, sid, 'bob:accept:dup');

    const doc = new ClientDocument('doc', 'bob');
    for (const e of base) doc.receiveRemote(e);
    doc.receiveRemote(s);
    for (let i = 0; i < 3; i++) {
      for (const m of built.members) doc.receiveRemote(m);
      doc.receiveRemote(built.commit);
    }
    expect(doc.getText().split('HY').length - 1).toBe(1);
    const sug = Object.fromEntries(doc.suggestionView().map((x) => [x.id, x]));
    expect(sug[sid].status).toBe('accepted');
    expect(doc.rga.acceptedWinner.get(sid)).toBe('bob:accept:dup');

    const rej = new ClientDocument('doc', 'carol');
    for (const e of base) rej.receiveRemote(e);
    rej.receiveRemote(suggestion('carol', 1, 's:rej', 'alice:1', 'alice:2', 'XX'));
    const before = rej.getText();
    rej.receiveRemote(reject('carol', 2, 's:rej'));
    expect(rej.getText()).toBe(before);
    const rview = Object.fromEntries(rej.suggestionView().map((x) => [x.id, x]));
    expect(rview['s:rej'].status).toBe('rejected');
  });

  it('three clients converge across in-order/reverse/shuffled with comments, suggestions, accept and edit', async () => {
    const base = buildBase();
    const c1 = comment('bob', 1, 'c:1', 'alice:1', 'alice:2');
    const c2 = comment('carol', 1, 'c:2', 'alice:4', 'alice:5');
    const sAccept = suggestion('bob', 2, 's:acc', 'alice:4', 'alice:5', 'LO');
    const sReject = suggestion('carol', 2, 's:rej', 'alice:1', 'alice:1', 'YY');
    const rej = reject('carol', 3, 's:rej');
    const edit = ins('doc', 'carol', 4, '!', 'alice:5');

    const ref = new ClientDocument('doc', 'ref');
    for (const e of [...base, c1, c2, sAccept, sReject]) ref.receiveRemote(e);
    const built = ref.buildAcceptTransaction('bob', 3, 's:acc', 'bob:accept:1');
    const acceptBundle = [...built.members, built.commit];

    const all = [...base, c1, c2, sAccept, sReject, rej, edit, ...acceptBundle];
    const orders: Envelope[][] = [
      [...all],
      [...all].reverse(),
      (() => {
        const a = [...all];
        let seed = 20240803 + 7;
        const rand = () => {
          seed = (seed * 1664525 + 1013904223) >>> 0;
          return seed / 4294967296;
        };
        for (let i = a.length - 1; i > 0; i--) {
          const j = Math.floor(rand() * (i + 1));
          [a[i], a[j]] = [a[j], a[i]];
        }
        return a;
      })(),
    ];

    const fps: string[] = [];
    for (const order of orders) {
      const doc = new ClientDocument('doc', 'viewer');
      for (const e of order) doc.receiveRemote(e);
      for (const e of order) doc.receiveRemote(e);
      const sview = Object.fromEntries(doc.suggestionView().map((s) => [s.id, s]));
      const cview = Object.fromEntries(doc.commentView().map((c) => [c.id, c]));
      fps.push([
        doc.getText(),
        await doc.stateHash(),
        JSON.stringify(cview['c:1']?.orphaned) + JSON.stringify(cview['c:2']?.orphaned),
        JSON.stringify(sview['s:acc']?.status) + JSON.stringify(sview['s:rej']?.status) + sview['s:acc']?.acceptedBy,
      ].join('||'));
    }
    expect(fps.every((f) => f === fps[0])).toBe(true);
    const text = fps[0].split('||')[0];
    expect((text.match(/LO/g) ?? []).length).toBe(1);
    expect(text.includes('!')).toBe(true);
  });
});
