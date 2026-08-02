/**
 * 评论与建议修改测试（TS）。
 *
 * 覆盖：锚点并发定位、区间完全删除 → orphaned、接受=普通 CRDT 事务、
 * 拒绝只改状态、并发/重复/旧客户端接受不重复修改正文、重叠建议、
 * 离线评论重放、快照恢复、tombstone 压缩后的 orphaned 判定、
 * 三客户端固定种子随机轨迹 ≥3 种排列下 文本/评论状态/哈希 收敛。
 */

import { describe, it, expect } from 'vitest';
import { RGA, OpEnvelope } from '../src/crdt/rga';
import { TxManager } from '../src/crdt/tx';

function makeMgr(actor: string): TxManager {
  return new TxManager(actor, (docId) => new RGA(actor, docId));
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

function deliver(mgr: TxManager, envs: OpEnvelope[], times = 1) {
  for (let t = 0; t < times; t++) envs.forEach((e) => mgr.route(e));
}

function anchors(engine: RGA, start: number, end: number): [string | null, string | null] {
  const visible = engine.getVisibleNodes();
  if (visible.length === 0) return [null, null];
  const s = Math.max(0, Math.min(start, visible.length - 1));
  const e = Math.max(s, Math.min(end - 1, visible.length - 1));
  return [visible[s].id, visible[e].id];
}

describe('评论锚点', () => {
  it('正文并发插入/删除后锚点仍确定性定位', () => {
    const a = makeMgr('A');
    const b = makeMgr('B');

    const inserts = a.getEngine('doc').localInsertRange('hello world', 0);
    deliver(b, inserts);

    const [s, e] = anchors(a.getEngine('doc'), 3, 8); // "lo wo"
    const comment = a.getEngine('doc').localAddComment(s, e, '注意这里');
    deliver(b, [comment]);

    // 并发：A 在头部插入，B 在区间内删除，互相交换
    const headIns = a.getEngine('doc').localInsert('H', 0);
    const del = b.getEngine('doc').localDelete(3);
    deliver(b, [headIns]);
    deliver(a, [del]);

    const ca = a.getEngine('doc').getCommentState(comment.payload.type === 'add_comment' ? comment.payload.commentId : '')!;
    const cb = b.getEngine('doc').getCommentState(comment.payload.type === 'add_comment' ? comment.payload.commentId : '')!;
    expect(ca.status).toBe('open');
    expect(cb.status).toBe('open');
    expect(ca.startPos).toBe(cb.startPos);
    expect(ca.endPos).toBe(cb.endPos);
    expect(ca.quote).toBe(cb.quote);
    expect(a.getEngine('doc').getStateHash()).toBe(b.getEngine('doc').getStateHash());
  });

  it('区间完全删除 → orphaned；显式解决 → resolved', () => {
    const a = makeMgr('A');
    const b = makeMgr('B');
    const inserts = a.getEngine('doc').localInsertRange('abcdef', 0);
    deliver(b, inserts);
    const [s, e] = anchors(a.getEngine('doc'), 1, 4); // bcd
    const comment = a.getEngine('doc').localAddComment(s, e, '评论');
    deliver(b, [comment]);

    // 删除整个区间
    const dels = a.getEngine('doc').localDeleteRange(1, 4);
    deliver(b, dels);

    const cid = comment.payload.type === 'add_comment' ? comment.payload.commentId : '';
    expect(a.getEngine('doc').getCommentState(cid)!.status).toBe('orphaned');
    expect(b.getEngine('doc').getCommentState(cid)!.status).toBe('orphaned');

    const resolve = a.getEngine('doc').localResolveComment(cid)!;
    deliver(b, [resolve]);
    expect(b.getEngine('doc').getCommentState(cid)!.status).toBe('resolved');
    expect(a.getEngine('doc').getStateHash()).toBe(b.getEngine('doc').getStateHash());
  });

  it('离线评论：重连重放去重', () => {
    const a = makeMgr('A');
    const b = makeMgr('B');
    const inserts = a.getEngine('doc').localInsertRange('abc', 0);
    deliver(b, inserts);
    const [s, e] = anchors(a.getEngine('doc'), 0, 2);
    const c1 = a.getEngine('doc').localAddComment(s, e, '离线评论1');
    const c2 = a.getEngine('doc').localAddComment(s, e, '离线评论2');

    // 重放两遍
    deliver(b, [c1, c2], 2);
    expect(b.getEngine('doc').listComments().length).toBe(2);
    expect(b.getEngine('doc').getStateHash()).toBe(a.getEngine('doc').getStateHash());
  });
});

describe('建议修改', () => {
  function setupDoc() {
    const a = makeMgr('A');
    const b = makeMgr('B');
    const c = makeMgr('C');
    const inserts = a.getEngine('doc').localInsertRange('the quick brown fox', 0);
    deliver(b, inserts);
    deliver(c, inserts);
    return { a, b, c, inserts };
  }

  it('接受建议生成普通 CRDT 事务；拒绝只改变状态', () => {
    const { a, b } = setupDoc();
    const [s, e] = anchors(a.getEngine('doc'), 4, 9); // quick
    const sug = a.getEngine('doc').localPropose(s, e, 'slow');
    deliver(b, [sug]);

    const sugId = sug.payload.type === 'propose_suggestion' ? sug.payload.suggestionId : '';
    // A 接受
    const acceptEnvs = a.acceptSuggestionLocal('doc', sugId);
    expect(acceptEnvs).not.toBeNull();
    deliver(b, acceptEnvs!);

    expect(a.getEngine('doc').getText()).toBe('the slow brown fox');
    expect(b.getEngine('doc').getText()).toBe('the slow brown fox');
    expect(b.getEngine('doc').getSuggestionState(sugId)!.status).toBe('accepted');
    // 接受事务是普通信封（insert/delete），可在操作日志中审计
    expect(acceptEnvs!.every((x) => x.tx && x.tx.id)).toBe(true);

    // B 拒绝另一个建议
    const [s2, e2] = anchors(a.getEngine('doc'), 10, 15);
    const sug2 = a.getEngine('doc').localPropose(s2, e2, 'red');
    deliver(b, [sug2]);
    const sug2Id = sug2.payload.type === 'propose_suggestion' ? sug2.payload.suggestionId : '';
    const rej = b.getEngine('doc').localReject(sug2Id)!;
    const textBefore = b.getEngine('doc').getText();
    deliver(a, [rej]);
    expect(b.getEngine('doc').getText()).toBe(textBefore); // 拒绝不动正文
    expect(a.getEngine('doc').getSuggestionState(sug2Id)!.status).toBe('rejected');
    expect(a.getEngine('doc').getStateHash()).toBe(b.getEngine('doc').getStateHash());
  });

  it('并发接受、重复接受、旧客户端接受都不重复修改正文', () => {
    const { a, b, c } = setupDoc();
    const [s, e] = anchors(a.getEngine('doc'), 4, 9);
    const sug = a.getEngine('doc').localPropose(s, e, 'slow');
    const sugId = sug.payload.type === 'propose_suggestion' ? sug.payload.suggestionId : '';
    deliver(b, [sug]);
    deliver(c, [sug]);

    // A 与 B 并发接受（B 未见 A 的接受）；C 是旧客户端（稍后也接受）
    const accA = a.acceptSuggestionLocal('doc', sugId)!;
    const accB = b.acceptSuggestionLocal('doc', sugId)!;

    deliver(a, accB);
    deliver(b, accA);
    deliver(c, accA);
    deliver(c, accB);

    // C 此时已见两者（accepted）→ 本地守卫拒绝再次生成
    expect(c.acceptSuggestionLocal('doc', sugId)).toBeNull();

    // A 重复接受（本地守卫）→ null
    expect(a.acceptSuggestionLocal('doc', sugId)).toBeNull();

    for (const replica of [a, b, c]) {
      expect(replica.getEngine('doc').getText()).toBe('the slow brown fox');
      expect(replica.getEngine('doc').getSuggestionState(sugId)!.status).toBe('accepted');
    }
    expect(a.getEngine('doc').getStateHash()).toBe(b.getEngine('doc').getStateHash());
    expect(b.getEngine('doc').getStateHash()).toBe(c.getEngine('doc').getStateHash());

    // 重放两次接受事务：仍无重复字符
    deliver(c, accA, 2);
    deliver(c, accB, 2);
    expect(c.getEngine('doc').getText()).toBe('the slow brown fox');
  });

  it('重叠建议都被接受时结果确定且收敛', () => {
    const { a, b, c } = setupDoc();
    // s1: [4,9) quick→slow；s2: [8,14) wn br→XX（区间 [8,14) 与 [4,9) 重叠于位置 8）
    const [s1, e1] = anchors(a.getEngine('doc'), 4, 9);
    const sug1 = a.getEngine('doc').localPropose(s1, e1, 'slow');
    const [s2, e2] = anchors(a.getEngine('doc'), 8, 14);
    const sug2 = a.getEngine('doc').localPropose(s2, e2, 'XX');
    const id1 = sug1.payload.type === 'propose_suggestion' ? sug1.payload.suggestionId : '';
    const id2 = sug2.payload.type === 'propose_suggestion' ? sug2.payload.suggestionId : '';
    deliver(b, [sug1, sug2]);
    deliver(c, [sug2, sug1]);

    const acc1 = a.acceptSuggestionLocal('doc', id1)!;
    const acc2 = b.acceptSuggestionLocal('doc', id2)!;

    deliver(a, acc2);
    deliver(b, acc1);
    deliver(c, acc1);
    deliver(c, acc2);

    const texts = [a, b, c].map((r) => r.getEngine('doc').getText());
    expect(texts[0]).toBe(texts[1]);
    expect(texts[1]).toBe(texts[2]);
    expect(a.getEngine('doc').getStateHash()).toBe(b.getEngine('doc').getStateHash());
    expect(b.getEngine('doc').getStateHash()).toBe(c.getEngine('doc').getStateHash());
    expect([a, b, c].every((r) => r.getEngine('doc').getSuggestionState(id1)!.status === 'accepted')).toBe(true);
    expect([a, b, c].every((r) => r.getEngine('doc').getSuggestionState(id2)!.status === 'accepted')).toBe(true);
  });

  it('接受与正文编辑并发：旧接受者的删除幂等', () => {
    const { a, b } = setupDoc();
    const [s, e] = anchors(a.getEngine('doc'), 4, 9);
    const sug = a.getEngine('doc').localPropose(s, e, 'slow');
    const sugId = sug.payload.type === 'propose_suggestion' ? sug.payload.suggestionId : '';
    deliver(b, [sug]);

    // B 在区间头部并发插入；A 基于旧视图接受
    const headIns = b.getEngine('doc').localInsert('N', 4);
    const acc = a.acceptSuggestionLocal('doc', sugId)!;

    deliver(a, [headIns]);
    deliver(b, acc);

    // B 的接受重放 + A 收到自己的接受回显（模拟重连重放）
    deliver(b, acc, 2);
    deliver(a, acc, 2);

    expect(a.getEngine('doc').getText()).toBe(b.getEngine('doc').getText());
    expect(a.getEngine('doc').getStateHash()).toBe(b.getEngine('doc').getStateHash());
    // 'slow' 只出现一次
    expect(b.getEngine('doc').getText().match(/slow/g)!.length).toBe(1);
  });
});

describe('快照与压缩', () => {
  it('快照恢复：评论与建议状态完整恢复且可继续收敛', () => {
    const { a, b } = (() => {
      const a = makeMgr('A');
      const b = makeMgr('B');
      const inserts = a.getEngine('doc').localInsertRange('hello world', 0);
      deliver(b, inserts);
      const [s, e] = anchors(a.getEngine('doc'), 0, 5);
      const comment = a.getEngine('doc').localAddComment(s, e, 'hi');
      const sug = a.getEngine('doc').localPropose(s, e, 'HELLO');
      deliver(b, [comment, sug]);
      const sugId = sug.payload.type === 'propose_suggestion' ? sug.payload.suggestionId : '';
      const acc = a.acceptSuggestionLocal('doc', sugId)!;
      deliver(b, acc);
      return { a, b, sugId };
    })();

    const snapshot = a.getEngine('doc').exportSnapshot();
    const restored = new RGA('C', 'doc');
    restored.importSnapshot(snapshot);
    expect(restored.getStateHash()).toBe(snapshot.hash);
    expect(restored.getText()).toBe(a.getEngine('doc').getText());
    expect(restored.listComments().length).toBe(1);
    expect(restored.listSuggestions().length).toBe(1);
    expect(restored.listSuggestions()[0].status).toBe('accepted');

    // 恢复快照的新副本继续接收后续操作并收敛
    const more = a.getEngine('doc').localInsert('!', 0);
    deliver(b, [more]);
    const c2 = makeMgr('C');
    c2.getEngine('doc').importSnapshot(snapshot);
    deliver(c2, [more]);
    expect(c2.getEngine('doc').getText()).toBe(b.getEngine('doc').getText());
    expect(c2.getEngine('doc').getStateHash()).toBe(b.getEngine('doc').getStateHash());
  });

  it('tombstone 压缩后 orphaned 仍可判定；快照副本与压缩副本一致', () => {
    const a = makeMgr('A');
    const inserts = a.getEngine('doc').localInsertRange('abcdef', 0);
    const [s, e] = anchors(a.getEngine('doc'), 1, 4);
    const comment = a.getEngine('doc').localAddComment(s, e, 'c');
    const dels = a.getEngine('doc').localDeleteRange(1, 4);
    const ops = [...inserts, comment, ...dels];

    const keep = makeMgr('K');
    const compact = makeMgr('X');
    deliver(keep, ops);
    deliver(compact, ops);

    const cid = comment.payload.type === 'add_comment' ? comment.payload.commentId : '';
    expect(compact.getEngine('doc').getCommentState(cid)!.status).toBe('orphaned');

    // 压缩：删除区间 tombstone（b,c,d）
    const tombIds = keep.getEngine('doc').getAllNodes().filter((n) => !n.visible).map((n) => n.id);
    expect(tombIds.length).toBe(3);
    compact.getEngine('doc').removeTombstones(tombIds);

    // 压缩副本导出快照 → 新副本导入：文本/评论状态一致
    const snap = compact.getEngine('doc').exportSnapshot();
    const restored = new RGA('R', 'doc');
    restored.importSnapshot(snap);
    expect(restored.getText()).toBe(compact.getEngine('doc').getText());
    expect(restored.getCommentState(cid)!.status).toBe('orphaned');
    expect(restored.getStateHash()).toBe(compact.getEngine('doc').getStateHash());
  });
});

describe('三客户端随机轨迹收敛', () => {
  it('种子 31/20260802：混合正文/评论/建议轨迹以 ≥3 种排列收敛', () => {
    const SEEDS = [31, 20260802];
    for (const seed of SEEDS) {
      const rand = mulberry32(seed);
      const actors = ['A', 'B', 'C'];
      const doc = 'doc';
      const mgrs = new Map(actors.map((x) => [x, makeMgr(x)]));
      const delivered = new Map(actors.map((x) => [x, new Set<string>()]));
      const allEnvs: OpEnvelope[] = [];
      const CHARS = 'abcdef';

      const push = (actor: string, envs: (OpEnvelope | null)[]) => {
        envs.forEach((e) => {
          if (!e) return;
          allEnvs.push(e);
          delivered.get(actor)!.add(e.opId);
        });
      };

      for (let step = 0; step < 120; step++) {
        const actor = actors[Math.floor(rand() * 3)];
        const mgr = mgrs.get(actor)!;
        const engine = mgr.getEngine(doc);
        // 随机投递
        const undelivered = allEnvs.filter((e) => e.actorId !== actor && !delivered.get(actor)!.has(e.opId));
        shuffle(undelivered, rand)
          .slice(0, Math.floor(rand() * 4))
          .forEach((e) => {
            mgr.route(e);
            delivered.get(actor)!.add(e.opId);
          });

        const len = engine.getLength();
        const roll = rand();
        if (roll < 0.45 || len === 0) {
          push(actor, [engine.localInsert(CHARS[Math.floor(rand() * CHARS.length)], Math.floor(rand() * (len + 1)))]);
        } else if (roll < 0.6) {
          push(actor, [engine.localDelete(Math.floor(rand() * len))]);
        } else if (roll < 0.72) {
          const [s, e] = anchors(engine, Math.floor(rand() * len), Math.floor(rand() * len) + 1 + Math.floor(rand() * 2));
          push(actor, [engine.localAddComment(s, e, `c${step}`)]);
        } else if (roll < 0.84) {
          const [s, e] = anchors(engine, Math.floor(rand() * len), Math.floor(rand() * len) + 1);
          push(actor, [engine.localPropose(s, e, `R${step}`)]);
        } else if (roll < 0.93) {
          const pending = engine.listSuggestions().filter((x) => x.status === 'pending');
          if (pending.length > 0) {
            const target = pending[Math.floor(rand() * pending.length)];
            push(actor, mgr.acceptSuggestionLocal(doc, target.suggestionId) ?? []);
          }
        } else {
          const pending = engine.listSuggestions().filter((x) => x.status === 'pending');
          if (pending.length > 0) {
            push(actor, [engine.localReject(pending[Math.floor(rand() * pending.length)].suggestionId)]);
          } else {
            const open = engine.listComments().filter((x) => x.status === 'open');
            if (open.length > 0) {
              push(actor, [engine.localResolveComment(open[Math.floor(rand() * open.length)].commentId)]);
            }
          }
        }
      }

      expect(allEnvs.length).toBeGreaterThan(80);
      expect(allEnvs.some((e) => e.tx)).toBe(true);

      const perms = [
        [...allEnvs].sort((x, y) => x.opId.localeCompare(y.opId)),
        shuffle(allEnvs, rand),
        shuffle(allEnvs, rand),
        shuffle(allEnvs, rand),
      ];
      const replicas = perms.map((order) => {
        const r = makeMgr('R');
        order.forEach((e) => {
          r.route(e);
          r.route(e);
        });
        return r;
      });

      const summarize = (r: TxManager) => {
        const e = r.getEngine(doc);
        return {
          text: e.getText(),
          hash: e.getStateHash(),
          comments: e.listComments().map((c) => [c.commentId, c.status, c.startPos, c.endPos]),
          suggestions: e.listSuggestions().map((s) => [s.suggestionId, s.status, s.startPos, s.endPos]),
          txHash: r.getTxHash(),
        };
      };
      const base = summarize(replicas[0]);
      for (const r of replicas.slice(1)) {
        expect(summarize(r)).toEqual(base);
      }
    }
  });
});
