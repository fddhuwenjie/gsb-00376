/**
 * 多文档原子事务测试（TS）。
 *
 * 覆盖：跨文档原子显示（部分投递不暴露半完成状态）、事务内乱序/重复/重放、
 * 取消（标记先到/成员重放）、两文档交叉引用、并发寄存器 LWW、
 * 固定种子多事务随机轨迹以 ≥3 种排列证明 文档集合哈希 + 事务哈希 收敛。
 */

import { describe, it, expect } from 'vitest';
import { RGA, OpEnvelope } from '../src/crdt/rga';
import { TxManager } from '../src/crdt/tx';

function makeMgr(actor: string): TxManager {
  return new TxManager(actor, (docId) => new RGA(actor, docId));
}

function deliver(mgr: TxManager, envs: OpEnvelope[], times = 1) {
  for (let t = 0; t < times; t++) {
    envs.forEach((env) => mgr.route(env));
  }
}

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

/** 构造跨文档事务：doc1 正文插入 + doc1 标题 + doc1 引用 → doc2 + doc2 正文插入 */
function buildCrossDocTx(mgr: TxManager, text: string, title: string, refId: string) {
  const tx = mgr.beginTx();
  tx.insert('doc1', text, 0)
    .setTitle('doc1', title)
    .setRef('doc1', refId, 'doc2')
    .insert('doc2', `<<${title}>>`, 0);
  return tx;
}

describe('多文档原子事务', () => {
  it('部分投递不暴露半完成状态，齐备后整体生效', () => {
    const a = makeMgr('A');
    const b = makeMgr('B');

    const envs = a.commitLocal(buildCrossDocTx(a, 'hi', '标题', 'r1'));
    // 2(insert) + 1(title) + 1(ref) + 6(<<标题>>) = 10 个成员
    expect(envs.length).toBe(10);

    // 只投递前 9 个成员：B 的任何文档都不能看到事务效果
    deliver(b, envs.slice(0, 9));
    expect(b.getEngine('doc1').getText()).toBe('');
    expect(b.getEngine('doc1').getTitle()).toBe('');
    expect(b.getEngine('doc1').getRefs()).toEqual({});
    expect(b.getEngine('doc2').getText()).toBe('');
    expect(b.getTxStatus(envs[0].tx!.id)).toBe('unresolved');

    // 最后一个成员到达 → 原子生效
    const r = b.route(envs[9]);
    expect(r.status).toBe('tx_applied');
    expect(b.getEngine('doc1').getText()).toBe('hi');
    expect(b.getEngine('doc1').getTitle()).toBe('标题');
    expect(b.getEngine('doc1').getRefs()).toEqual({ r1: 'doc2' });
    expect(b.getEngine('doc2').getText()).toBe('<<标题>>');

    // 文档集合哈希与事务哈希一致
    expect(b.getDocSetHash()).toBe(a.getDocSetHash());
    expect(b.getTxHash()).toBe(a.getTxHash());
  });

  it('事务内部乱序、重复和重放不产生额外字符', () => {
    const a = makeMgr('A');
    const b = makeMgr('B');
    const c = makeMgr('C');

    const envs = a.commitLocal(buildCrossDocTx(a, 'abc', 'T', 'r1'));

    // B：乱序 + 每个重复两次
    const rand = mulberry32(5);
    shuffle(envs, rand).forEach((env) => {
      b.route(env);
      b.route(env);
    });
    // C：整批重放两遍（模拟重连重放）
    deliver(c, envs, 2);

    for (const replica of [b, c]) {
      expect(replica.getEngine('doc1').getText()).toBe('abc');
      expect(replica.getEngine('doc1').getAllNodes().length).toBe(3);
      expect(replica.getEngine('doc2').getText()).toBe('<<T>>');
      expect(replica.getDocSetHash()).toBe(a.getDocSetHash());
      expect(replica.getTxHash()).toBe(a.getTxHash());
    }
  });

  it('不同事务之间仍按 RGA 规则收敛', () => {
    const a = makeMgr('A');
    const b = makeMgr('B');

    // A、B 并发在同一文档头部各起一个事务
    const envsA = a.commitLocal(a.beginTx().insert('doc1', 'AA', 0).setTitle('doc1', 'fromA'));
    const envsB = b.commitLocal(b.beginTx().insert('doc1', 'BB', 0).setTitle('doc1', 'fromB'));

    deliver(a, envsB);
    deliver(b, envsA);

    expect(a.getEngine('doc1').getText()).toBe(b.getEngine('doc1').getText());
    // 并发同名寄存器：LWW 按 (actorId, seq) 确定性胜出
    expect(a.getEngine('doc1').getTitle()).toBe(b.getEngine('doc1').getTitle());
    expect(a.getEngine('doc1').getTitle()).toBe('fromB'); // 'B' > 'A'
    expect(a.getDocSetHash()).toBe(b.getDocSetHash());
    expect(a.getTxHash()).toBe(b.getTxHash());
  });

  it('两文档交叉引用：双向引用在一次事务中建立', () => {
    const a = makeMgr('A');
    const b = makeMgr('B');

    const tx = a.beginTx()
      .insert('doc1', 'main', 0)
      .setRef('doc1', 'see', 'doc2')
      .insert('doc2', 'backup', 0)
      .setRef('doc2', 'back', 'doc1');
    const envs = a.commitLocal(tx);
    deliver(b, envs);

    expect(b.getEngine('doc1').getRefs()).toEqual({ see: 'doc2' });
    expect(b.getEngine('doc2').getRefs()).toEqual({ back: 'doc1' });
    expect(b.getDocSetHash()).toBe(a.getDocSetHash());
    expect(b.getTxHash()).toBe(a.getTxHash());
  });

  it('事务取消：标记替代成员发送，副本无一字生效；成员重放被 no-op', () => {
    const a = makeMgr('A');
    const b = makeMgr('B');
    const c = makeMgr('C');

    const builder = a.beginTx().insert('doc1', 'xyz', 0).setTitle('doc1', 'cancelled');
    // 取消标记替代成员发送（标记占作者下一个连续 seq）
    const marker = a.commitCancelLocal(builder, 'doc1');
    expect(marker.seq).toBe(1);

    // B、C 收到取消标记（含重放）→ 事务取消，无一字生效
    for (const replica of [b, c]) {
      replica.route(marker);
      replica.route(marker); // 重放
      expect(replica.getTxStatus(builder.id)).toBe('cancelled');
      expect(replica.getEngine('doc1').getText()).toBe('');
      expect(replica.getEngine('doc1').getTitle()).toBe('');
      expect(replica.getEngine('doc1').getAllNodes().length).toBe(0);
      // 版本向量与作者一致（标记占位推进）
      expect(replica.getEngine('doc1').getVersion()).toEqual(a.getEngine('doc1').getVersion());
    }

    // 取消后作者继续新事务，副本照常收敛（版本向量连续）
    const envs2 = a.commitLocal(a.beginTx().insert('doc1', 'ok', 0));
    deliver(b, envs2);
    deliver(c, envs2);
    expect(b.getEngine('doc1').getText()).toBe('ok');
    expect(c.getEngine('doc1').getText()).toBe('ok');
    expect(b.getDocSetHash()).toBe(a.getDocSetHash());
    expect(c.getDocSetHash()).toBe(a.getDocSetHash());
    expect(b.getTxHash()).toBe(c.getTxHash());
  });

  it('跨文档相同 opId 不得互相满足依赖（回归）', () => {
    const a = makeMgr('A');
    // doc2 的非事务操作 A:1；doc1 即将在同名 opId 下产生 tx 成员
    const base = a.getEngine('doc2').localInsert('y', 0); // doc2/A:1
    // tx: member0 = doc1/A:1（与 doc2/A:1 同 opId），member1 = doc2/A:2 依赖 doc2/A:1
    const tx = a.beginTx().insert('doc1', 'x', 0).insert('doc2', 'z', 1);
    const envs = a.commitLocal(tx);
    expect(envs[0].opId).toBe('A:1');
    expect(envs[1].opId).toBe('A:2');
    expect(envs[1].deps).toContain('A:1'); // 指 doc2 的 A:1，不是 doc1 的

    const b = makeMgr('B');
    // 只投递 tx 成员：doc1/A:1 不得被误认为 doc2/A:1 的依赖
    deliver(b, envs);
    expect(b.getTxStatus(tx.id)).toBe('unresolved');
    expect(b.getEngine('doc2').getText()).toBe('');

    // 补齐 doc2/A:1 → 解析且顺序正确
    b.route(base);
    expect(b.getTxStatus(tx.id)).toBe('applied');
    expect(b.getEngine('doc2').getText()).toBe('yz');
    expect(b.getEngine('doc1').getText()).toBe('x');
    expect(b.getDocSetHash()).toBe(a.getDocSetHash());
  });

  it('固定种子多事务随机轨迹：≥3 种排列下文档集合哈希与事务哈希一致', () => {
    const SEEDS = [11, 20260802];
    for (const seed of SEEDS) {
      const rand = mulberry32(seed);
      const actors = ['A', 'B', 'C'];
      const docs = ['doc1', 'doc2'];
      const mgrs = new Map(actors.map((a) => [a, makeMgr(a)]));
      const delivered = new Map(actors.map((a) => [a, new Set<string>()]));
      const allEnvs: OpEnvelope[] = [];
      const CHARS = 'abcXYZ01';

      for (let step = 0; step < 90; step++) {
        const actor = actors[Math.floor(rand() * actors.length)];
        const mgr = mgrs.get(actor)!;
        // 随机投递一些未到操作
        const undelivered = allEnvs.filter(
          (e) => e.actorId !== actor && !delivered.get(actor)!.has(e.opId)
        );
        shuffle(undelivered, rand)
          .slice(0, Math.floor(rand() * 3))
          .forEach((e) => {
            mgr.route(e);
            delivered.get(actor)!.add(e.opId);
          });

        const doc = docs[Math.floor(rand() * docs.length)];
        const engine = mgr.getEngine(doc);
        const len = engine.getLength();
        const roll = rand();
        let newEnvs: OpEnvelope[] = [];
        if (roll < 0.35) {
          // 多文档事务：正文 + 标题/引用
          const tx = mgr.beginTx();
          tx.insert(doc, CHARS[Math.floor(rand() * CHARS.length)], len)
            .setTitle(doc, `T${step}`)
            .setRef(doc, `r${step % 3}`, docs[1 - docs.indexOf(doc)]);
          newEnvs = mgr.commitLocal(tx);
        } else if (roll < 0.5 && len > 0) {
          // 跨文档事务含删除
          const tx = mgr.beginTx();
          const delPos = Math.floor(rand() * len);
          tx.deleteRange(doc, delPos, delPos + 1)
            .insert(docs[1 - docs.indexOf(doc)], CHARS[Math.floor(rand() * CHARS.length)], 0);
          newEnvs = mgr.commitLocal(tx);
        } else if (roll < 0.8) {
          const op = engine.localInsert(CHARS[Math.floor(rand() * CHARS.length)], Math.floor(rand() * (len + 1)));
          newEnvs = [op];
        } else if (len > 0) {
          const op = engine.localDelete(Math.floor(rand() * len));
          newEnvs = op ? [op] : [];
        }
        newEnvs.forEach((e) => {
          delivered.get(actor)!.add(e.opId);
          allEnvs.push(e);
        });
      }

      expect(allEnvs.length).toBeGreaterThan(60);

      // ≥3 种排列 + 逐条重放，对新副本投递
      const perms = [
        [...allEnvs].sort((x, y) => x.opId.localeCompare(y.opId)),
        shuffle(allEnvs, rand),
        shuffle(allEnvs, rand),
        shuffle(allEnvs, rand),
      ];
      const results = perms.map((order) => {
        const replica = makeMgr('R');
        order.forEach((e) => {
          replica.route(e);
          replica.route(e); // 重放去重
        });
        return replica;
      });

      const base = results[0];
      for (const replica of results.slice(1)) {
        expect(replica.getDocSetHash()).toBe(base.getDocSetHash());
        expect(replica.getTxHash()).toBe(base.getTxHash());
        docs.forEach((d) => {
          expect(replica.getEngine(d).getText()).toBe(base.getEngine(d).getText());
          expect(replica.getEngine(d).getTitle()).toBe(base.getEngine(d).getTitle());
          expect(replica.getEngine(d).getRefs()).toEqual(base.getEngine(d).getRefs());
        });
      }
    }
  });
});
