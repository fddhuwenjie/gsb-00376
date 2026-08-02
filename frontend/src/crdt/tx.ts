/**
 * 多文档原子事务管理器（与 backend/tx_manager.py 逻辑对应）。
 *
 * 模型：
 * - 一次用户命令产生若干子操作（可跨文档：正文、标题、引用关系），
 *   共享 tx.id；每个成员仍是所在文档内的普通信封（actor/seq/opId/deps 不变）。
 * - 副本在事务 **全部成员到达且依赖齐备** 前不应用任何成员
 *   （部分到达/断线不暴露半完成状态）；齐备后按 index 顺序原子生效。
 * - 取消标记（cancel=true 的 tx_cancel 操作）先被副本知晓时，
 *   该事务所有成员永久为 no-op（只占位推进版本向量，不产生效果）。
 *   取消仅在成员尚未传播时有效：作者以 commitCancel 替代 commit 发送。
 * - 不同事务之间仍按既有 RGA 规则收敛；事务内部重复/乱序/重放
 *   由 routed 集合 + 引擎去重保证不产生额外字符。
 */

import { OpEnvelope, Payload, sha256Hex } from './envelope';
import { RGA } from './rga';

export type RouteStatus =
  | 'applied'
  | 'pending'
  | 'duplicate'
  | 'tx_applied'
  | 'tx_pending'
  | 'tx_cancelled';

export interface ReleasedOp {
  env: OpEnvelope;
  effective: boolean;
}

export interface RouteResult {
  status: RouteStatus;
  released: ReleasedOp[];
}

interface TxRecord {
  id: string;
  count: number;
  members: Map<number, OpEnvelope>;
  cancel: OpEnvelope | null;
  resolved: 'applied' | 'cancelled' | null;
  appliedMembers: Set<string>;
}

type EngineFactory = (docId: string) => RGA;

/** opId 只在单文档内唯一（actor seq 链按文档独立）：跨文档去重必须带文档前缀 */
export function docKey(documentId: string, opId: string): string {
  return `${documentId}/${opId}`;
}

function envKey(env: OpEnvelope): string {
  return docKey(env.documentId, env.opId);
}

export class TxManager {
  private engines: Map<string, RGA> = new Map();
  private routed: Set<string> = new Set();
  private byId: Map<string, OpEnvelope> = new Map();
  private txs: Map<string, TxRecord> = new Map();
  private cancelled: Set<string> = new Set();
  private txCounter = 0;

  constructor(private actorId: string, private factory: EngineFactory) {}

  getEngine(docId: string): RGA {
    let engine = this.engines.get(docId);
    if (!engine) {
      engine = this.factory(docId);
      this.engines.set(docId, engine);
    }
    return engine;
  }

  hasEngine(docId: string): boolean {
    return this.engines.has(docId);
  }

  getDocIds(): string[] {
    return [...this.engines.keys()].sort();
  }

  newTxId(): string {
    this.txCounter++;
    return `${this.actorId}#tx${this.txCounter}`;
  }

  beginTx(txId?: string): TxBuilder {
    return new TxBuilder(txId ?? this.newTxId());
  }

  // ------------------------------------------------------------------ 本地提交

  /** 提交事务：成员在本地原子生效（本地即完整），返回待发送信封 */
  commitLocal(builder: TxBuilder): OpEnvelope[] {
    const rec = this.getOrCreateTx(builder.id, builder.intents.length);
    const envs: OpEnvelope[] = [];
    builder.intents.forEach((intent, index) => {
      const engine = this.getEngine(intent.docId);
      const { payload, extraDeps } = intent.make(engine);
      const env = engine.buildOp(payload, extraDeps ?? []);
      env.tx = { id: builder.id, index, count: builder.intents.length };
      rec.members.set(index, env);
      this.routed.add(envKey(env));
      this.byId.set(envKey(env), env);
      engine.applyResolved(env, true);
      rec.appliedMembers.add(envKey(env));
      envs.push(env);
    });
    rec.resolved = 'applied';
    return envs;
  }

  /**
   * 组成但不应用事务成员（占用 seq）：用于"组成后取消"流程。
   * 成员不进入引擎、不广播；insert 成员在同一文档内按 index 顺序链式锚定。
   */
  sealLocal(builder: TxBuilder): OpEnvelope[] {
    const offsets = new Map<string, number>();
    const lastInsert = new Map<string, string>();
    const envs: OpEnvelope[] = [];
    builder.intents.forEach((intent, index) => {
      const engine = this.getEngine(intent.docId);
      const seq = engine.getSeq() + (offsets.get(intent.docId) ?? 0) + 1;
      offsets.set(intent.docId, (offsets.get(intent.docId) ?? 0) + 1);
      const opId = `${this.actorId}:${seq}`;
      let { payload, extraDeps = [] } = intent.make(engine);
      if (payload.type === 'insert') {
        const prev = lastInsert.get(intent.docId);
        if (prev) {
          payload = { ...payload, originLeft: prev };
          extraDeps = [prev];
        }
        payload = { ...payload, nodeId: opId };
        lastInsert.set(intent.docId, opId);
      }
      const deps = [...extraDeps];
      if (seq > 1) deps.push(`${this.actorId}:${seq - 1}`);
      envs.push({
        documentId: intent.docId,
        actorId: this.actorId,
        seq,
        opId,
        deps,
        payload,
        tx: { id: builder.id, index, count: builder.intents.length },
      });
    });
    return envs;
  }

  /**
   * 取消事务（成员已组成但未传播）：发出取消标记替代成员，
   * 本地与副本均不产生任何成员效果；标记 seq 接续成员之后，
   * 后续操作继续使用连续 seq，不与成员冲突。
   * 返回 { marker, members }：members 仅用于测试泄露/重放场景，正常不发送。
   */
  commitCancelLocal(builder: TxBuilder, primaryDocId: string): { marker: OpEnvelope; members: OpEnvelope[] } {
    const members = this.sealLocal(builder);
    const count = builder.intents.length;
    const rec = this.getOrCreateTx(builder.id, count);
    members.forEach((env, i) => rec.members.set(i, env));

    const engine = this.getEngine(primaryDocId);
    const seq = engine.getSeq() + (members.filter((e) => e.documentId === primaryDocId).length) + 1;
    const opId = `${this.actorId}:${seq}`;
    const marker: OpEnvelope = {
      documentId: primaryDocId,
      actorId: this.actorId,
      seq,
      opId,
      deps: seq > 1 ? [`${this.actorId}:${seq - 1}`] : [],
      payload: { type: 'tx_cancel', txId: builder.id },
      tx: { id: builder.id, index: count, count, cancel: true },
    };
    rec.cancel = marker;
    rec.resolved = 'cancelled';
    this.cancelled.add(builder.id);

    // 本地：成员 no-op 占位（保持版本向量连续），标记落位
    members.forEach((env) => {
      this.routed.add(envKey(env));
      this.byId.set(envKey(env), env);
      this.getEngine(env.documentId).applyResolved(env, false);
      rec.appliedMembers.add(envKey(env));
    });
    this.routed.add(envKey(marker));
    this.byId.set(envKey(marker), marker);
    engine.applyResolved(marker, false);
    rec.appliedMembers.add(envKey(marker));
    return { marker, members };
  }

  // ------------------------------------------------------------------ 远端路由

  route(env: OpEnvelope): RouteResult {
    if (this.routed.has(envKey(env))) {
      return { status: 'duplicate', released: [] };
    }
    this.routed.add(envKey(env));
    this.byId.set(envKey(env), env);

    if (!env.tx) {
      const engine = this.getEngine(env.documentId);
      const r = engine.applyRemote(env);
      if (r.status === 'duplicate') {
        return { status: 'duplicate', released: [] };
      }
      // 引擎 pending 释放可能解除某些事务成员的依赖：继续推进事务
      const txReleased = this.process();
      const released = [
        ...r.released.map((opId) => ({
          env: this.byId.get(docKey(env.documentId, opId))!,
          effective: true,
        })),
        ...txReleased,
      ];
      return { status: r.status, released };
    }

    const rec = this.getOrCreateTx(env.tx.id, env.tx.count);
    if (env.tx.cancel || env.payload.type === 'tx_cancel') {
      rec.cancel = env;
    } else {
      rec.members.set(env.tx.index, env);
    }
    const released = this.process();

    if (rec.resolved === 'applied') return { status: 'tx_applied', released };
    if (rec.resolved === 'cancelled') return { status: 'tx_cancelled', released };
    return { status: 'tx_pending', released };
  }

  /** 不动点推进：解析可解析的事务、占位可占位的取消成员 */
  private process(): ReleasedOp[] {
    const released: ReleasedOp[] = [];
    let progress = true;
    while (progress) {
      progress = false;
      for (const rec of this.txs.values()) {
        // 1) 取消标记落位（无论事务是否已解析，marker 占用主文档一个 seq）
        if (rec.cancel && !rec.appliedMembers.has(envKey(rec.cancel))) {
          if (this.engineDepsReady(rec.cancel)) {
            this.getEngine(rec.cancel.documentId).applyResolved(rec.cancel, false);
            rec.appliedMembers.add(envKey(rec.cancel));
            released.push({ env: rec.cancel, effective: false });
            progress = true;
          }
        }

        if (rec.resolved === null) {
          // 2) 取消优先：取消标记已知 → 事务取消
          if (rec.cancel) {
            rec.resolved = 'cancelled';
            this.cancelled.add(rec.id);
            progress = true;
          // 3) 成员齐备且依赖就绪 → 原子生效
          } else if (
            rec.members.size === rec.count &&
            this.allMembersDepsReady(rec)
          ) {
            const members = [...rec.members.entries()].sort((a, b) => a[0] - b[0]);
            for (const [, env] of members) {
              this.getEngine(env.documentId).applyResolved(env, true);
              rec.appliedMembers.add(envKey(env));
              released.push({ env, effective: true });
            }
            rec.resolved = 'applied';
            progress = true;
          }
        }

        // 4) 已取消事务的成员：按 (文档内 actor,seq) 顺序 no-op 占位
        if (rec.resolved === 'cancelled') {
          const pendingMembers = [...rec.members.values()]
            .filter((env) => !rec.appliedMembers.has(envKey(env)))
            .sort((a, b) =>
              a.documentId < b.documentId
                ? -1
                : a.documentId > b.documentId
                  ? 1
                  : a.actorId < b.actorId
                    ? -1
                    : a.actorId > b.actorId
                      ? 1
                      : a.seq - b.seq
            );
          for (const env of pendingMembers) {
            if (this.actorChainReady(env)) {
              this.getEngine(env.documentId).applyResolved(env, false);
              rec.appliedMembers.add(envKey(env));
              released.push({ env, effective: false });
              progress = true;
            }
          }
        }
      }
    }
    return released;
  }

  /** 引擎级依赖（含版本向量水位覆盖的旧操作） */
  private engineDepsReady(env: OpEnvelope): boolean {
    const engine = this.getEngine(env.documentId);
    return env.deps.every((d) => engine.has(d));
  }

  /** 应用解析的依赖检查：同事务更小 index 的成员视为将就绪 */
  private allMembersDepsReady(rec: TxRecord): boolean {
    const siblingIds = new Set<string>();
    for (const env of rec.members.values()) siblingIds.add(env.opId);
    for (const env of rec.members.values()) {
      const engine = this.getEngine(env.documentId);
      for (const d of env.deps) {
        if (engine.has(d)) continue;
        if (siblingIds.has(d)) continue; // 同一事务内按 index 顺序原子应用
        return false;
      }
    }
    return true;
  }

  /** 取消占位只要求本 actor 前一 seq 已落位（效果类依赖全部忽略） */
  private actorChainReady(env: OpEnvelope): boolean {
    if (env.seq <= 1) return true;
    const engine = this.getEngine(env.documentId);
    return engine.has(`${env.actorId}:${env.seq - 1}`);
  }

  private getOrCreateTx(id: string, count: number): TxRecord {
    let rec = this.txs.get(id);
    if (!rec) {
      rec = { id, count, members: new Map(), cancel: null, resolved: null, appliedMembers: new Set() };
      this.txs.set(id, rec);
    }
    return rec;
  }

  // ------------------------------------------------------------------ 哈希

  /** 文档集合哈希：所有已解析文档状态哈希的组合（排序保证确定性） */
  getDocSetHash(): string {
    const lines = this.getDocIds().map((docId) => `${docId}=${this.getEngine(docId).getStateHash()}`);
    return sha256Hex(lines.join('\n'));
  }

  /** 事务日志哈希：txId → 解析状态 + 成员 opId 列表（排序保证确定性） */
  getTxHash(): string {
    const lines = [...this.txs.values()]
      .sort((a, b) => (a.id < b.id ? -1 : 1))
      .map((rec) => {
        const members = [...rec.members.entries()]
          .sort((a, b) => a[0] - b[0])
          .map(([, env]) => docKey(env.documentId, env.opId))
          .join(',');
        return `${rec.id}|${rec.resolved ?? 'unresolved'}|${members}${rec.cancel ? '|C' : ''}`;
      });
    return sha256Hex(lines.join('\n'));
  }

  getTxStatus(txId: string): 'applied' | 'cancelled' | 'unresolved' | 'unknown' {
    const rec = this.txs.get(txId);
    if (!rec) return 'unknown';
    return rec.resolved ?? 'unresolved';
  }

  isCancelled(txId: string): boolean {
    return this.cancelled.has(txId);
  }
}

// ---------------------------------------------------------------------- Builder

interface TxIntent {
  docId: string;
  make: (engine: RGA) => { payload: Payload; extraDeps?: string[] };
}

export class TxBuilder {
  readonly intents: TxIntent[] = [];

  constructor(readonly id: string) {}

  /** 在 docId 正文 position 处插入文本（逐字符成员） */
  insert(docId: string, text: string, position: number): this {
    let offset = 0;
    for (const ch of text) {
      const pos = position + offset;
      this.intents.push({
        docId,
        make: (engine) => {
          const visible = engine.getVisibleNodes();
          let originLeft: string | null = null;
          if (pos > 0 && visible.length > 0) {
            originLeft = pos > visible.length
              ? visible[visible.length - 1].id
              : visible[pos - 1]?.id ?? visible[visible.length - 1].id;
          }
          const extraDeps = originLeft ? [originLeft] : [];
          return { payload: { type: 'insert', nodeId: '', char: ch, originLeft }, extraDeps };
        },
      });
      offset++;
    }
    return this;
  }

  /** 删除 docId 正文 [start, end) 区间（倒序成员，提交时按可见状态展开） */
  deleteRange(docId: string, start: number, end: number): this {
    for (let i = end - 1; i >= start; i--) {
      const pos = i;
      this.intents.push({
        docId,
        make: (engine) => {
          const visible = engine.getVisibleNodes();
          const target = visible[pos];
          if (!target) throw new Error(`deleteRange: position ${pos} out of range`);
          return { payload: { type: 'delete', targetId: target.id }, extraDeps: [target.id] };
        },
      });
    }
    return this;
  }

  setTitle(docId: string, title: string): this {
    this.intents.push({
      docId,
      make: () => ({ payload: { type: 'set_title', title } }),
    });
    return this;
  }

  setRef(docId: string, refId: string, targetDoc: string | null): this {
    this.intents.push({
      docId,
      make: () => ({ payload: { type: 'set_ref', refId, targetDoc } }),
    });
    return this;
  }

  get count(): number {
    return this.intents.length;
  }
}
