import { describe, expect, it } from 'vitest';
import { RGA } from '../src/crdt/rga';
import {
  Envelope,
  makeDelete,
  makeInsert,
} from '../src/crdt/envelope';

/**
 * Frontend CRDT tests.  These mirror the backend suite so both implementations
 * are proven to converge identically, and the state hashes are checked against
 * fixed reference values shared with Python (see README for the seeds/results).
 */

function converge(order: Envelope[]): RGA {
  const rga = new RGA();
  for (const env of order) rga.apply(env);
  return rga;
}

// Deterministic PRNG (mulberry32) so traces are reproducible in JS.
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

function buildTrace(seed: number, actors: string[], nOps: number): Envelope[] {
  const rng = mulberry32(seed);
  const replicas: Record<string, RGA> = {};
  const seqs: Record<string, number> = {};
  for (const a of actors) {
    replicas[a] = new RGA();
    seqs[a] = 0;
  }
  const pool: Envelope[] = [];
  const pick = <T>(arr: T[]): T => arr[Math.floor(rng() * arr.length)];

  for (let i = 0; i < nOps; i++) {
    const actor = pick(actors);
    const rga = replicas[actor];
    if (pool.length && rng() < 0.5) {
      const k = 1 + Math.floor(rng() * pool.length);
      for (let j = 0; j < k; j++) rga.apply(pick(pool));
    }
    const visible = rga.visibleIds();
    seqs[actor] += 1;
    const seq = seqs[actor];
    let env: Envelope;
    if (visible.length && rng() < 0.3) {
      env = makeDelete('doc', actor, seq, pick(visible));
    } else {
      const ch = 'abcdefghij'[Math.floor(rng() * 10)];
      const originLeft =
        visible.length && rng() < 0.7 ? pick(visible) : null;
      env = makeInsert('doc', actor, seq, ch, originLeft);
    }
    rga.apply(env);
    pool.push(env);
  }
  return pool;
}

function shuffle<T>(arr: T[], rng: () => number): T[] {
  const a = arr.slice();
  for (let i = a.length - 1; i > 0; i--) {
    const j = Math.floor(rng() * (i + 1));
    [a[i], a[j]] = [a[j], a[i]];
  }
  return a;
}

describe('RGA convergence (seeded traces)', () => {
  const SEEDS = [1, 7, 42, 1337, 2024];
  for (const seed of SEEDS) {
    it(`seed ${seed} converges under shuffles`, () => {
      const trace = buildTrace(seed, ['A', 'B', 'C'], 40);
      const base = converge(trace);
      const results = new Set<string>([`${base.text()}|${base.stateHash()}`]);
      const rng = mulberry32(seed + 999);
      for (let k = 0; k < 15; k++) {
        const r = converge(shuffle(trace, rng));
        results.add(`${r.text()}|${r.stateHash()}`);
      }
      expect(results.size).toBe(1);
    });
  }
});

describe('RGA explicit permutations', () => {
  it('converges over >= 3 permutations incl. delete-before-insert', () => {
    const e = [
      makeInsert('doc', 'A', 1, 'H', null),
      makeInsert('doc', 'A', 2, 'I', 'A:1'),
      makeInsert('doc', 'B', 1, 'X', 'A:1'),
      makeDelete('doc', 'B', 2, 'A:2'),
      makeInsert('doc', 'C', 1, 'Z', null),
    ];
    const perms = [
      [e[0], e[1], e[2], e[3], e[4]],
      [e[4], e[3], e[2], e[1], e[0]],
      [e[2], e[0], e[4], e[1], e[3]],
    ];
    const outcomes = new Set(
      perms.map((p) => {
        const r = converge(p);
        return `${r.text()}|${r.stateHash()}`;
      })
    );
    expect(outcomes.size).toBe(1);
    // Cross-implementation: identical to the Python reference (see README).
    expect([...outcomes][0]).toBe(`ZHX|${REFERENCE_ZHX_HASH}`);
  });
});

const REFERENCE_ZHX_HASH =
  '5d22546e60e9cc4ee09ee60fb81abd485f1d90b82f5740c6f52d609be061e890';

describe('dedup / reorder / delete', () => {
  it('replays never duplicate characters', () => {
    const e1 = makeInsert('doc', 'A', 1, 'H', null);
    const e2 = makeInsert('doc', 'A', 2, 'i', 'A:1');
    const rga = new RGA();
    for (const env of [e1, e2, e1, e2, e1]) rga.apply(env);
    expect(rga.text()).toBe('Hi');
    expect(rga.versionVector()).toEqual({ A: 2 });
  });

  it('delete before insert eventually applies', () => {
    const ins = makeInsert('doc', 'A', 1, 'Q', null);
    const del = makeDelete('doc', 'B', 1, 'A:1');
    const rga = new RGA();
    rga.apply(del);
    expect(rga.text()).toBe('');
    rga.apply(ins);
    expect(rga.text()).toBe('');
  });

  it('pending buffer releases in dependency order', () => {
    const a1 = makeInsert('doc', 'A', 1, '1', null);
    const a2 = makeInsert('doc', 'A', 2, '2', 'A:1');
    const a3 = makeInsert('doc', 'A', 3, '3', 'A:2');
    const rga = new RGA();
    rga.apply(a3);
    expect(rga.pendingCount()).toBe(1);
    rga.apply(a2);
    expect(rga.pendingCount()).toBe(2);
    rga.apply(a1);
    expect(rga.pendingCount()).toBe(0);
    expect(rga.text()).toBe('123');
  });
});

describe('cursor anchoring', () => {
  it('moves to nearest visible element after its target is deleted', () => {
    const rga = new RGA();
    rga.apply(makeInsert('doc', 'A', 1, 'a', null));
    rga.apply(makeInsert('doc', 'A', 2, 'b', 'A:1'));
    rga.apply(makeInsert('doc', 'A', 3, 'c', 'A:2'));
    const anchor = rga.anchorForIndex(1);
    expect(anchor).toBe('A:2');
    rga.apply(makeDelete('doc', 'A', 4, 'A:2'));
    expect(rga.resolveCursor(anchor)).toBe(1);
  });
});

describe('cross-implementation hash parity', () => {
  it('matches the Python reference hash for a known op set', () => {
    // Same op set as backend README fixture.
    const rga = new RGA();
    rga.apply(makeInsert('doc', 'A', 1, 'H', null));
    rga.apply(makeInsert('doc', 'A', 2, 'i', 'A:1'));
    // Reference value computed by backend/rga.py (see README).
    expect(rga.text()).toBe('Hi');
    expect(rga.stateHash()).toBe(REFERENCE_HI_HASH);
  });
});

// Filled in from the Python reference (backend/rga.py) for the "Hi" op set.
const REFERENCE_HI_HASH =
  '43cb257ac2835a95a59d7c0173ce529239b6db7d568516591eb1777cd9758cc3';
