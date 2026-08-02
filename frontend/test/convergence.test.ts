/**
 * 固定种子随机轨迹收敛测试。
 *
 * 每个种子生成一条多 actor 随机轨迹（插入/删除、断线分区、乱序投递），
 * 再以至少三种不同排列把同一操作集投递给全新副本，断言：
 *   最终文本、版本向量、状态哈希完全一致。
 *
 * 额外覆盖：pending 释放、删除先于插入到达、重连重放去重、
 *           快照导出/导入、压缩 redirect 一致性、光标锚定。
 */

import { describe, it, expect } from 'vitest';
import { RGA, OpEnvelope } from '../src/crdt/rga';
import { sha256Hex, canonicalString, stateHash } from '../src/crdt/envelope';

// ---------------------------------------------------------------- 工具

function mulberry32(seed: number): () => number {
  let a = seed >>> 0;
  return () => {
    a |= 0;
    a = (a + 0x6d2b79f5) | 0;
    let t = Math.imul(a ^ (a >>> 15), 1 | a);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

function shuffle<T>(arr: T[], rand: () => number): T[] {
  const a = [...arr];
  for (let i = a.length - 1; i > 0; i--) {
    const j = Math.floor(rand() * (i + 1));
    [a[i], a[j]] = [a[j], a[i]];
  }
  return a;
}

const CHARS = 'abcdefghijXYZ0123\n';

interface Trace {
  ops: OpEnvelope[];
  actors: string[];
}

/**
 * 生成随机轨迹：每个 actor 持有自己的副本视图，
 * 随机经历“收到远端操作 / 本地插入 / 本地删除”，并模拟断线分区
 * （分区内操作延迟到分区结束后才进入全局操作池）。
 */
function generateTrace(seed: number, actorCount: number, steps: number): Trace {
  const rand = mulberry32(seed);
  const actors = Array.from({ length: actorCount }, (_, i) => `actor-${i}`);
  const engines = new Map(actors.map((a) => [a, new RGA(a, 'doc')]));
  const delivered = new Map(actors.map((a) => [a, new Set<string>()]));
  const allOps: OpEnvelope[] = [];
  // 分区：[开始步, 结束步]，期间产生的操作暂缓投递
  const partition: [number, number] = [
    Math.floor(steps * 0.3),
    Math.floor(steps * 0.6),
  ];
  const buffered: OpEnvelope[] = [];

  for (let step = 0; step < steps; step++) {
    const actor = actors[Math.floor(rand() * actorCount)];
    const engine = engines.get(actor)!;
    const inPartition = step >= partition[0] && step < partition[1];

    // 非分区期：缓冲操作进入全局操作池，并随机投递一些未到操作
    if (!inPartition) {
      allOps.push(...buffered);
      buffered.length = 0;
      const pendingDelivery = allOps.filter(
        (op) => op.actorId !== actor && !delivered.get(actor)!.has(op.opId)
      );
      shuffle(pendingDelivery, rand)
        .slice(0, Math.floor(rand() * 4))
        .forEach((op) => {
          engine.applyRemote(op);
          delivered.get(actor)!.add(op.opId);
        });
    }

    const len = engine.getLength();
    const roll = rand();
    let op: OpEnvelope | null = null;
    if (roll < 0.65 || len === 0) {
      const pos = Math.floor(rand() * (len + 1));
      const ch = CHARS[Math.floor(rand() * CHARS.length)];
      op = engine.localInsert(ch, pos);
    } else {
      op = engine.localDelete(Math.floor(rand() * len));
    }
    if (op) {
      delivered.get(actor)!.add(op.opId);
      if (inPartition) buffered.push(op);
      else allOps.push(op);
    }
  }
  return { ops: [...allOps, ...buffered], actors };
}

function applyInOrder(ops: OpEnvelope[], actors: string[], order: OpEnvelope[]): RGA[] {
  return actors.map((a) => {
    const engine = new RGA(a, 'doc');
    order.forEach((op) => {
      engine.applyRemote(op);
      engine.applyRemote(op); // 重放：必须去重
    });
    return engine;
  });
}

function fingerprint(engine: RGA) {
  return {
    text: engine.getText(),
    version: engine.getVersion(),
    hash: engine.getStateHash(),
    pending: engine.getPendingCount(),
  };
}

// ---------------------------------------------------------------- 测试

const SEEDS = [7, 1234, 20260802];

describe('固定种子随机轨迹收敛', () => {
  SEEDS.forEach((seed) => {
    it(`种子 ${seed}：同一操作集以 ≥3 种排列投递后文本/版本向量/哈希一致`, () => {
      const { ops, actors } = generateTrace(seed, 3, 150);
      expect(ops.length).toBeGreaterThan(50);

      const rand = mulberry32(seed ^ 0x9e3779b9);
      const permutations = [
        [...ops].sort((a, b) => (a.actorId < b.actorId ? -1 : a.actorId > b.actorId ? 1 : a.seq - b.seq)),
        shuffle(ops, rand),
        shuffle(ops, rand),
        shuffle(ops, rand),
      ];

      const results = permutations.map((order) => applyInOrder(ops, actors, order));

      const base = results[0].map(fingerprint);
      results.slice(1).forEach((engines, pi) => {
        engines.forEach((engine, ai) => {
          const fp = fingerprint(engine);
          expect(fp.text, `排列 ${pi + 1} 副本 ${ai} 文本`).toBe(base[ai].text);
          expect(fp.version, `排列 ${pi + 1} 副本 ${ai} 版本向量`).toEqual(base[ai].version);
          expect(fp.hash, `排列 ${pi + 1} 副本 ${ai} 哈希`).toBe(base[ai].hash);
          expect(fp.pending).toBe(0);
        });
      });

      // 同一排列下不同副本之间也必须一致
      results.forEach((engines) => {
        const fps = engines.map(fingerprint);
        fps.slice(1).forEach((fp) => {
          expect(fp.text).toBe(fps[0].text);
          expect(fp.hash).toBe(fps[0].hash);
        });
      });
    });
  });
});

describe('pending 与去重语义', () => {
  it('插入的前驱未到达时进入 pending，依赖到达后按 actor/seq 确定性释放', () => {
    const a = new RGA('a', 'doc');
    const op1 = a.localInsert('x', 0);
    const op2 = a.localInsert('y', 1);
    const op3 = a.localInsert('z', 2);

    const b = new RGA('b', 'doc');
    // 逆序到达：op3 依赖 op2 依赖 op1
    expect(b.applyRemote(op3).status).toBe('pending');
    expect(b.applyRemote(op2).status).toBe('pending');
    expect(b.getText()).toBe('');
    const r = b.applyRemote(op1);
    expect(r.status).toBe('applied');
    expect(r.released).toEqual([op1.opId, op2.opId, op3.opId]);
    expect(b.getText()).toBe('xyz');
    expect(b.getStateHash()).toBe(a.getStateHash());
  });

  it('删除引用元素 ID，删除先于插入到达也最终生效', () => {
    const a = new RGA('a', 'doc');
    const [i1, i2] = [a.localInsert('a', 0), a.localInsert('b', 1)];
    const del = a.localDelete(0)!;
    expect(del.payload.type === 'delete' && del.payload.targetId).toBe(i1.opId);

    const b = new RGA('b', 'doc');
    expect(b.applyRemote(del).status).toBe('pending'); // 目标未到
    b.applyRemote(i2);
    b.applyRemote(i1); // 插入到达后删除级联生效
    expect(b.getText()).toBe('b');
    expect(b.isVisible(i1.opId)).toBe(false);
    expect(b.isVisible(i2.opId)).toBe(true);
    expect(b.getStateHash()).toBe(a.getStateHash());
  });

  it('重复、乱序和重连重放不能重复字符', () => {
    const a = new RGA('a', 'doc');
    const ops = a.localInsertRange('hello', 0);

    const b = new RGA('b', 'doc');
    const shuffled = shuffle(ops, mulberry32(42));
    shuffled.forEach((op) => b.applyRemote(op));
    // 模拟重连重放：整批再投两遍
    shuffled.forEach((op) => expect(b.applyRemote(op).status).toBe('duplicate'));
    ops.forEach((op) => expect(b.applyRemote(op).status).toBe('duplicate'));
    expect(b.getText()).toBe('hello');
    expect(b.getAllNodes().length).toBe(5);
  });
});

describe('快照与压缩', () => {
  it('快照导出/导入后文本、版本向量、哈希一致，且可继续增量合并', () => {
    const { ops, actors } = generateTrace(99, 2, 80);
    const full = new RGA(actors[0], 'doc');
    ops.forEach((op) => full.applyRemote(op));

    const half = Math.floor(ops.length / 2);
    const viaSnapshot = new RGA(actors[1], 'doc');
    ops.slice(0, half).forEach((op) => viaSnapshot.applyRemote(op));

    const snapshot = viaSnapshot.exportSnapshot();
    const restored = new RGA(actors[1], 'doc');
    restored.importSnapshot(snapshot);
    expect(restored.getStateHash()).toBe(snapshot.hash);
    expect(restored.getText()).toBe(viaSnapshot.getText());

    ops.slice(half).forEach((op) => restored.applyRemote(op));
    expect(restored.getText()).toBe(full.getText());
    expect(restored.getStateHash()).toBe(full.getStateHash());
  });

  it('哈希损坏的快照被拒绝', () => {
    const a = new RGA('a', 'doc');
    a.localInsertRange('abc', 0);
    const snapshot = a.exportSnapshot();
    snapshot.nodes[0][1] = 'X';
    const b = new RGA('b', 'doc');
    expect(() => b.importSnapshot(snapshot)).toThrow(/hash mismatch/);
  });

  it('压缩 redirect：引用已压缩 tombstone 的插入在各副本位置一致', () => {
    // 构造：a 插入 "abc"，b 删除 'b'
    const a = new RGA('a', 'doc');
    const inserts = a.localInsertRange('abc', 0);
    const bId = inserts[1].opId;
    const del = a.deleteById(bId)!;

    const ops = [...inserts, del];

    const keep = new RGA('keep', 'doc');
    const compact = new RGA('compact', 'doc');
    ops.forEach((op) => {
      keep.applyRemote(op);
      compact.applyRemote(op);
    });

    compact.removeTombstones([bId]);
    expect(compact.getAllNodes().length).toBe(2);
    expect(keep.getAllNodes().length).toBe(3);
    expect(compact.getText()).toBe(keep.getText());

    // c 基于未压缩视图在 'b' 之后插入（并发），两个副本分别接收
    const c = new RGA('c', 'doc');
    ops.forEach((op) => c.applyRemote(op));
    const newOp = c.insertAfter('X', bId);

    keep.applyRemote(newOp);
    compact.applyRemote(newOp);

    expect(compact.getText()).toBe(keep.getText());
    const keepOrder = keep.getAllNodes().filter((n) => n.visible).map((n) => n.id);
    const compactOrder = compact.getAllNodes().map((n) => n.id);
    expect(compactOrder).toEqual(keepOrder);
  });
});

describe('光标锚定', () => {
  it('锚点可见时位置随并发插入确定性解析', () => {
    const a = new RGA('a', 'doc');
    const ops = a.localInsertRange('hello', 0);
    // 光标在 "hel|lo"
    const anchor = a.anchorForPosition(3);
    expect(a.cursorPosition(anchor)).toBe(3);

    const b = new RGA('b', 'doc');
    ops.forEach((op) => b.applyRemote(op));
    // b 在文档头并发插入
    const headOp = b.localInsert('H', 0);
    a.applyRemote(headOp);

    expect(a.cursorPosition(anchor)).toBe(4);
    expect(b.cursorPosition(anchor)).toBe(4);
  });

  it('锚点被删后按确定性方向（向文档头）移动到最近可见元素', () => {
    const a = new RGA('a', 'doc');
    a.localInsertRange('abc', 0);
    const anchor = a.anchorForPosition(2); // 在 'b' 之后
    a.localDelete(1); // 删除 'b'
    expect(a.getText()).toBe('ac');
    // 左移到 'a' 之后
    expect(a.cursorPosition(anchor)).toBe(1);

    a.localDelete(0); // 再删 'a'
    expect(a.cursorPosition(anchor)).toBe(0);
  });
});

describe('哈希实现', () => {
  it('sha256Hex 与已知向量一致', () => {
    expect(sha256Hex('')).toBe('e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855');
    expect(sha256Hex('abc')).toBe('ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad');
    expect(sha256Hex('hello world')).toBe('b94d27b9934d3e08a52e52d7da7dabfac484efe37a5380ee9088f7ace2efcde9');
  });

  it('规范化串与哈希和 Python 实现逐字节一致', () => {
    const version = { b: 2, a: 1 };
    const nodes: Array<[string, string, boolean, string | null]> = [
      ['a:1', 'x', true, null],
      ['b:2', 'y', false, 'a:1'],
    ];
    const redirects = { 'a:9': null, 'b:7': 'a:1' };
    const registers = {
      __title__: ['hi', 'a', 1] as [string, string, number],
      'ref:r1': [null, 'b', 2] as [null, string, number],
    };
    const comments = { c1: ['n1', 'n2', 'hi', 'A', 'B', 3] as [string, string, string, string, string, number] };
    const suggestions = {
      s1: ['a', 'b', 'l', 'xy', 'A', 'B', 4, 'accepted'] as [string, string, string, string, string, string, number, string],
    };
    expect(canonicalString(version, nodes, redirects, registers, comments, suggestions)).toBe(
      'a:1,b:2\na:1,120,1,;b:2,121,0,a:1\na:9>,b:7>a:1\n' +
        '__title__>104.105@a:1,ref:r1>@b:2\nc1>n1,n2,104.105,A,B:3\n' +
        's1>a,b,l,120.121,A,B:4,accepted'
    );
    // 与 backend/tests/test_engine.py::test_cross_language_canonical_hash 相同
    expect(stateHash(version, nodes, redirects, registers, comments, suggestions)).toBe(
      'ed3a2adcdc008faf9be787a403279a1f877b8eece473d2fb9ac3cc596ab177a0'
    );
  });
});
