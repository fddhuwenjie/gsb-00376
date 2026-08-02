import { describe, expect, it } from 'vitest';
import { ReviewWorkspace } from '../src/crdt/review';
import {
  Envelope,
  makeComment,
  makeDelete,
  makeInsert,
  makeSuggestion,
  makeSuggestionStatus,
} from '../src/crdt/envelope';

/**
 * Frontend review-layer tests.  Three clients receive the same op set in
 * different permutations (with duplicates / offline batches) and must converge
 * to the same body text, comment/suggestion states and review hash.  Mirrors
 * the backend suite and asserts cross-implementation hash parity.
 */

function bodyOps(text: string, actor = 'A'): { ops: Envelope[]; ids: string[] } {
  const ops: Envelope[] = [];
  let origin: string | null = null;
  let i = 0;
  for (const ch of text) {
    i++;
    const e = makeInsert('body', actor, i, ch, origin);
    ops.push(e);
    origin = e.opId;
  }
  return { ops, ids: ops.map((o) => o.opId) };
}

function replay(ops: Envelope[]): ReviewWorkspace {
  const rw = new ReviewWorkspace('body');
  for (const o of ops) rw.add(o);
  return rw;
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

function outcome(rw: ReviewWorkspace): string {
  const c = rw
    .comments()
    .map((x) => `${x.commentId}:${x.status}:${x.anchorState}`)
    .join(',');
  const s = rw
    .suggestions()
    .map((x) => `${x.suggestionId}:${x.status}:${x.anchorState}`)
    .join(',');
  return `${rw.bodyText()}|${rw.reviewHash()}|${c}|${s}`;
}

function threeClientPerms(ops: Envelope[], seed: number, rounds = 18): Envelope[][] {
  const perms: Envelope[][] = [ops.slice(), ops.slice().reverse()];
  const rng = mulberry32(seed);
  for (let r = 0; r < rounds; r++) {
    let p = shuffle(ops, rng);
    const k = 1 + Math.floor(rng() * Math.max(1, Math.floor(p.length / 3)));
    p = p.slice(k).concat(p.slice(0, k)); // offline batch moved to end
    // duplicate/replay noise
    for (let d = 0; d < 4; d++) p.push(ops[Math.floor(rng() * ops.length)]);
    perms.push(p);
  }
  return perms;
}

function assertConverges(ops: Envelope[], seed = 0): string {
  const outcomes = new Set(threeClientPerms(ops, seed).map((p) => outcome(replay(p))));
  expect(outcomes.size).toBe(1);
  return [...outcomes][0];
}

describe('review convergence (three clients)', () => {
  it('basic comment + accepted suggestion', () => {
    const { ops, ids } = bodyOps('Hello');
    const cm = makeComment('body', 'B', 1, 'c1', ids[1], ids[3], 'note');
    const sg = makeSuggestion('body', 'C', 1, 's1', ids[1], ids[3], 'ELL');
    const acc = makeSuggestionStatus('body', 'A', 6, 's1', 'accepted');
    const o = assertConverges([...ops, cm, sg, acc]);
    expect(o.startsWith('HELLo|')).toBe(true);
  });

  it('overlapping suggestions', () => {
    const { ops, ids } = bodyOps('Hello');
    const s1 = makeSuggestion('body', 'C', 1, 's1', ids[1], ids[3], 'ELL');
    const s2 = makeSuggestion('body', 'D', 1, 's2', ids[2], ids[4], 'XYZ');
    const a1 = makeSuggestionStatus('body', 'A', 6, 's1', 'accepted');
    const a2 = makeSuggestionStatus('body', 'A', 7, 's2', 'accepted');
    const o = assertConverges([...ops, s1, s2, a1, a2], 1);
    expect(o.startsWith('HELLXYZ|')).toBe(true);
  });

  it('anchor deletion becomes orphaned', () => {
    const { ops, ids } = bodyOps('Hello');
    const cm = makeComment('body', 'B', 1, 'c1', ids[1], ids[3], 'note');
    const d1 = makeDelete('body', 'A', 10, ids[1]);
    const d2 = makeDelete('body', 'A', 11, ids[2]);
    const d3 = makeDelete('body', 'A', 12, ids[3]);
    const o = assertConverges([...ops, cm, d1, d2, d3], 2);
    expect(o.startsWith('Ho|')).toBe(true);
    expect(o).toContain('c1:open:orphaned');
  });

  it('offline comment merges', () => {
    const { ops, ids } = bodyOps('Hello');
    const d = makeDelete('body', 'A', 10, ids[0]);
    const cm = makeComment('body', 'E', 1, 'c1', ids[2], ids[4], 'late');
    const o = assertConverges([...ops, d, cm], 3);
    expect(o.startsWith('ello|')).toBe(true);
    expect(o).toContain('c1:open:anchored');
  });

  it('accept concurrent with body edit', () => {
    const { ops, ids } = bodyOps('Hello');
    const sg = makeSuggestion('body', 'C', 1, 's1', ids[1], ids[3], 'ELL');
    const acc = makeSuggestionStatus('body', 'A', 6, 's1', 'accepted');
    const ins = makeInsert('body', 'F', 1, '!', ids[4]);
    const o = assertConverges([...ops, sg, acc, ins], 4);
    expect(o.startsWith('HELLo!|')).toBe(true);
  });

  it('duplicate/stale/concurrent accept never double-edits', () => {
    const { ops, ids } = bodyOps('Hello');
    const sg = makeSuggestion('body', 'C', 1, 's1', ids[1], ids[3], 'ELL');
    const aA = makeSuggestionStatus('body', 'A', 6, 's1', 'accepted');
    const aB = makeSuggestionStatus('body', 'B', 1, 's1', 'accepted');
    const aD = makeSuggestionStatus('body', 'D', 1, 's1', 'accepted');
    const o = assertConverges([...ops, sg, aA, aB, aD, aA, aB], 5);
    const text = o.split('|')[0];
    expect(text).toBe('HELLo');
    expect((text.match(/ELL/g) || []).length).toBe(1);
  });

  it('reject only changes state; accept wins over concurrent reject', () => {
    const { ops, ids } = bodyOps('Hello');
    const sg = makeSuggestion('body', 'C', 1, 's1', ids[1], ids[3], 'ELL');
    const rej = makeSuggestionStatus('body', 'A', 6, 's1', 'rejected');
    const o1 = assertConverges([...ops, sg, rej], 6);
    expect(o1.startsWith('Hello|')).toBe(true);
    expect(o1).toContain('s1:rejected:');

    const acc = makeSuggestionStatus('body', 'A', 6, 's1', 'accepted');
    const rej2 = makeSuggestionStatus('body', 'B', 1, 's1', 'rejected');
    const o2 = assertConverges([...ops, sg, acc, rej2], 7);
    expect(o2.startsWith('HELLo|')).toBe(true);
    expect(o2).toContain('s1:accepted:');
  });

  it('snapshot recovery roundtrip', () => {
    const { ops, ids } = bodyOps('Hello');
    const sg = makeSuggestion('body', 'C', 1, 's1', ids[1], ids[3], 'ELL');
    const acc = makeSuggestionStatus('body', 'A', 6, 's1', 'accepted');
    const rw = replay([...ops, sg, acc]);
    const rebuilt = ReviewWorkspace.fromSnapshot(rw.snapshot());
    expect(rebuilt.bodyText()).toBe(rw.bodyText());
    expect(rebuilt.reviewHash()).toBe(rw.reviewHash());
  });
});

describe('cross-implementation review hash parity', () => {
  it('matches the Python reference hash', () => {
    const { ops, ids } = bodyOps('Hello');
    const cm = makeComment('body', 'B', 1, 'c1', ids[1], ids[3], 'nice word');
    const sg = makeSuggestion('body', 'C', 1, 's1', ids[1], ids[3], 'ELL');
    const acc = makeSuggestionStatus('body', 'A', 6, 's1', 'accepted');
    const rw = replay([acc, cm, ...ops, sg]); // out of order + implicit dedup
    expect(rw.bodyText()).toBe('HELLo');
    expect(rw.reviewHash()).toBe(REFERENCE_REVIEW_HASH);
  });
});

const REFERENCE_REVIEW_HASH =
  'b3f60f308f1300740fbfd0cfd3b7d27b2d47f5cd8cde32c43e215929a2a151c7';
