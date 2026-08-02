/**
 * 确定性 RGA 引擎。
 *
 * 收敛保证：
 * - opId 全局去重（seen 集合 + 版本向量水位）
 * - 依赖未到达的操作进入 pending，依赖齐后按 (actorId, seq) 确定性顺序释放
 * - insert 位置只依赖 originLeft 与 ID 全序，与应用顺序无关
 * - delete 引用元素 ID；目标尚未到达时经 deps 进入 pending，到达后生效
 * - 同一操作集以任意顺序应用后，文本 / 版本向量 / 状态哈希一致
 */

import {
  OpEnvelope,
  Payload,
  RegisterEntry,
  Snapshot,
  makeOpId,
  compareIds,
  stateHash,
} from './envelope';

export type { OpEnvelope, Payload, RegisterEntry, Snapshot };
export type Operation = OpEnvelope;

export type ApplyStatus = 'applied' | 'pending' | 'duplicate';

export interface ApplyResult {
  status: ApplyStatus;
  /** 本次调用后新应用（含 pending 释放）的 opId 列表，按确定性释放顺序 */
  released: string[];
}

export interface CursorInfo {
  siteId: string;
  userName: string;
  /** 锚定元素 ID（光标位于该元素之后）；null 表示文档开头 */
  anchorId: string | null;
  timestamp?: string;
}

interface Node {
  id: string;
  char: string;
  visible: boolean;
  originLeft: string | null;
}

export class RGA {
  private documentId: string;
  private actorId: string;
  private nodes: Map<string, Node> = new Map();
  private succ: Map<string, string | null> = new Map();
  private head: string | null = null;
  private seen: Set<string> = new Set();
  private version: Map<string, number> = new Map();
  private pending: Map<string, OpEnvelope> = new Map();
  /** 已压缩 tombstone → 其左侧最近幸存元素（压缩时确定，跨端一致） */
  private redirects: Map<string, string | null> = new Map();
  /** 文档级寄存器（标题、引用等），LWW 按 (actorId, seq) 全序 */
  private registers: Map<string, RegisterEntry> = new Map();

  constructor(actorId: string, documentId = 'default') {
    this.actorId = actorId;
    this.documentId = documentId;
  }

  getActorId(): string {
    return this.actorId;
  }

  getDocumentId(): string {
    return this.documentId;
  }

  /** 本 actor 已连续应用的 seq（下一个本地操作的 seq = 此值 + 1） */
  getSeq(): number {
    return this.version.get(this.actorId) ?? 0;
  }

  getVersion(): Record<string, number> {
    const v: Record<string, number> = {};
    this.version.forEach((seq, actor) => {
      v[actor] = seq;
    });
    return v;
  }

  getPendingCount(): number {
    return this.pending.size;
  }

  getPendingOps(): OpEnvelope[] {
    return [...this.pending.values()];
  }

  /** opId 已解析（seen 或被版本向量水位覆盖，如快照/压缩涵盖的旧操作） */
  has(opId: string): boolean {
    if (this.seen.has(opId)) return true;
    const idx = opId.lastIndexOf(':');
    const seq = parseInt(opId.slice(idx + 1), 10);
    return seq <= (this.version.get(opId.slice(0, idx)) ?? 0);
  }

  // ------------------------------------------------------------------ 本地操作

  localInsert(char: string, position: number): OpEnvelope {
    const visible = this.getVisibleNodes();
    const originLeft =
      position <= 0
        ? null
        : position > visible.length
          ? visible[visible.length - 1].id
          : visible[position - 1].id;
    return this.makeInsert(char, originLeft);
  }

  localInsertRange(text: string, position: number): OpEnvelope[] {
    const ops: OpEnvelope[] = [];
    let pos = position;
    for (const ch of text) {
      ops.push(this.localInsert(ch, pos));
      pos++;
    }
    return ops;
  }

  /** 在指定元素之后插入（元素 ID 锚定，避免位置换算） */
  insertAfter(char: string, originLeft: string | null): OpEnvelope {
    return this.makeInsert(char, originLeft);
  }

  private makeInsert(char: string, originLeft: string | null): OpEnvelope {
    const seq = this.getSeq() + 1;
    const opId = makeOpId(this.actorId, seq);
    const deps: string[] = [];
    if (seq > 1) deps.push(makeOpId(this.actorId, seq - 1));
    if (originLeft) deps.push(originLeft);
    const env: OpEnvelope = {
      documentId: this.documentId,
      actorId: this.actorId,
      seq,
      opId,
      deps,
      payload: { type: 'insert', nodeId: opId, char, originLeft },
    };
    this.apply(env);
    return env;
  }

  /** 删除可见位置上的元素，返回引用元素 ID 的删除操作 */
  localDelete(position: number): OpEnvelope | null {
    const visible = this.getVisibleNodes();
    if (position < 0 || position >= visible.length) return null;
    return this.deleteById(visible[position].id);
  }

  localDeleteRange(start: number, end: number): OpEnvelope[] {
    const ops: OpEnvelope[] = [];
    for (let i = end - 1; i >= start; i--) {
      const op = this.localDelete(i);
      if (op) ops.push(op);
    }
    return ops;
  }

  deleteById(targetId: string): OpEnvelope | null {
    const node = this.nodes.get(targetId);
    if (!node || !node.visible) return null;
    const seq = this.getSeq() + 1;
    const opId = makeOpId(this.actorId, seq);
    const deps: string[] = [targetId];
    if (seq > 1) deps.push(makeOpId(this.actorId, seq - 1));
    const env: OpEnvelope = {
      documentId: this.documentId,
      actorId: this.actorId,
      seq,
      opId,
      deps,
      payload: { type: 'delete', targetId },
    };
    this.apply(env);
    return env;
  }

  // ------------------------------------------------------------------ 寄存器与事务构造

  /**
   * 构造（但不应用）一个操作信封：供 TxBuilder 使用。
   * 调用方负责随后通过 apply/applyResolved 使其生效（本 actor 的下一个 seq）。
   */
  buildOp(payload: Payload, extraDeps: string[] = []): OpEnvelope {
    const seq = this.getSeq() + 1;
    const opId = makeOpId(this.actorId, seq);
    const deps: string[] = [...extraDeps];
    if (seq > 1) deps.push(makeOpId(this.actorId, seq - 1));
    // insert 的元素 ID 即 opId（nodeId 可能由 builder 留空）
    const finalPayload =
      payload.type === 'insert' ? { ...payload, nodeId: opId } : payload;
    return {
      documentId: this.documentId,
      actorId: this.actorId,
      seq,
      opId,
      deps,
      payload: finalPayload,
    };
  }

  localSetTitle(title: string): OpEnvelope {
    const env = this.buildOp({ type: 'set_title', title });
    this.apply(env);
    return env;
  }

  localSetRef(refId: string, targetDoc: string | null): OpEnvelope {
    const env = this.buildOp({ type: 'set_ref', refId, targetDoc });
    this.apply(env);
    return env;
  }

  getTitle(): string {
    return this.registers.get('__title__')?.[0] ?? '';
  }

  /** 引用关系：refId → targetDoc（null 表示已移除） */
  getRefs(): Record<string, string | null> {
    const out: Record<string, string | null> = {};
    this.registers.forEach(([value], key) => {
      if (key.startsWith('ref:')) out[key.slice(4)] = value;
    });
    return out;
  }

  getRegisterEntries(): Record<string, RegisterEntry> {
    const out: Record<string, RegisterEntry> = {};
    this.registers.forEach((v, k) => {
      out[k] = [v[0], v[1], v[2]];
    });
    return out;
  }

  // ------------------------------------------------------------------ 远端操作

  applyRemote(env: OpEnvelope): ApplyResult {
    return this.apply(env);
  }

  /**
   * 应用一个操作信封。
   * 重复（seen 或 seq 低于水位）→ duplicate；
   * 依赖未齐 → pending；依赖齐 → 立即应用并确定性释放级联 pending。
   */
  apply(env: OpEnvelope): ApplyResult {
    if (this.seen.has(env.opId) || env.seq <= (this.version.get(env.actorId) ?? 0)) {
      return { status: 'duplicate', released: [] };
    }
    this.pending.set(env.opId, env);
    const released = this.drainPending();
    const idx = released.indexOf(env.opId);
    return { status: idx >= 0 ? 'applied' : 'pending', released };
  }

  /** 反复扫描 pending，按 (actorId, seq) 升序释放依赖已齐的操作 */
  private drainPending(): string[] {
    const released: string[] = [];
    for (;;) {
      let best: OpEnvelope | null = null;
      this.pending.forEach((env) => {
        if (!this.depsSatisfied(env)) return;
        if (
          !best ||
          env.actorId < best.actorId ||
          (env.actorId === best.actorId && env.seq < best.seq)
        ) {
          best = env;
        }
      });
      if (!best) break;
      const env: OpEnvelope = best;
      this.pending.delete(env.opId);
      this.integrate(env);
      this.seen.add(env.opId);
      this.version.set(env.actorId, env.seq);
      released.push(env.opId);
    }
    return released;
  }

  private depsSatisfied(env: OpEnvelope): boolean {
    return env.deps.every((d) => this.has(d));
  }

  /** 解析 originLeft：若已被压缩，沿 redirect 链退到最近幸存元素 */
  private resolveLeft(originLeft: string | null): string | null {
    let cur = originLeft;
    const guard = new Set<string>();
    while (cur !== null && !this.nodes.has(cur)) {
      if (guard.has(cur)) return null;
      guard.add(cur);
      const r = this.redirects.get(cur);
      if (r === undefined) return null;
      cur = r;
    }
    return cur;
  }

  /** 结构性整合：位置只由 originLeft（经 redirect 解析）与 ID 全序决定 */
  private integrate(env: OpEnvelope): void {
    const payload = env.payload;
    if (payload.type === 'insert') {
      const { nodeId, char, originLeft } = payload;
      if (this.nodes.has(nodeId)) return;
      this.nodes.set(nodeId, { id: nodeId, char, visible: true, originLeft });

      let prev = this.resolveLeft(originLeft);
      let next: string | null = prev ? this.succ.get(prev) ?? null : this.head;
      while (next !== null && compareIds(next, nodeId) > 0) {
        prev = next;
        next = this.succ.get(next) ?? null;
      }
      if (prev) this.succ.set(prev, nodeId);
      else this.head = nodeId;
      this.succ.set(nodeId, next);
    } else if (payload.type === 'delete') {
      const target = this.nodes.get(payload.targetId);
      if (target) target.visible = false;
    } else if (payload.type === 'set_title') {
      this.setRegisterLWW('__title__', payload.title, env.actorId, env.seq);
    } else if (payload.type === 'set_ref') {
      this.setRegisterLWW(`ref:${payload.refId}`, payload.targetDoc, env.actorId, env.seq);
    }
    // tx_cancel：引擎层无效果（由 TxManager 处理成员 no-op）
  }

  /** 寄存器 LWW：仅当 (actorId, seq) 全序更大时覆盖，与到达顺序无关 */
  private setRegisterLWW(key: string, value: string | null, actorId: string, seq: number): void {
    const cur = this.registers.get(key);
    if (cur && (cur[1] > actorId || (cur[1] === actorId && cur[2] >= seq))) return;
    this.registers.set(key, [value, actorId, seq]);
  }

  /**
   * 由 TxManager 调用：应用一个事务已解析的操作。
   * effective=false 时只占位（seen + 版本向量推进），不产生效果（已取消事务）。
   */
  applyResolved(env: OpEnvelope, effective: boolean): void {
    if (this.seen.has(env.opId)) return;
    if (effective) this.integrate(env);
    this.seen.add(env.opId);
    this.version.set(env.actorId, env.seq);
    this.drainPending();
  }

  // ------------------------------------------------------------------ 读取

  getAllNodes(): Node[] {
    const out: Node[] = [];
    let cur = this.head;
    while (cur !== null) {
      const n = this.nodes.get(cur);
      if (!n) break;
      out.push(n);
      cur = this.succ.get(cur) ?? null;
    }
    return out;
  }

  getVisibleNodes(): Node[] {
    return this.getAllNodes().filter((n) => n.visible);
  }

  getText(): string {
    return this.getVisibleNodes()
      .map((n) => n.char)
      .join('');
  }

  getLength(): number {
    return this.getVisibleNodes().length;
  }

  isVisible(id: string): boolean {
    return this.nodes.get(id)?.visible ?? false;
  }

  hasNode(id: string): boolean {
    return this.nodes.has(id);
  }

  /** 状态哈希：版本向量 + 节点表（含 tombstone）+ redirect 表 + 寄存器，跨端可重算验证 */
  getStateHash(): string {
    return stateHash(
      this.getVersion(),
      this.getAllNodes().map((n) => [n.id, n.char, n.visible, n.originLeft]),
      this.getRedirects(),
      this.getRegisterEntries()
    );
  }

  // ------------------------------------------------------------------ 快照

  exportSnapshot(): Snapshot {
    const version = this.getVersion();
    const nodes = this.getAllNodes().map(
      (n): [string, string, boolean, string | null] => [n.id, n.char, n.visible, n.originLeft]
    );
    const redirects = this.getRedirects();
    const registers = this.getRegisterEntries();
    return {
      documentId: this.documentId,
      version,
      nodes,
      redirects,
      registers,
      hash: stateHash(version, nodes, redirects, registers),
    };
  }

  /** 导入快照；哈希不匹配时抛错，调用方必须丢弃该快照 */
  importSnapshot(snapshot: Snapshot): void {
    const version: Record<string, number> = { ...snapshot.version };
    const redirects: Record<string, string | null> = { ...(snapshot.redirects ?? {}) };
    const registers: Record<string, RegisterEntry> = { ...(snapshot.registers ?? {}) };
    const expected = stateHash(version, snapshot.nodes, redirects, registers);
    if (expected !== snapshot.hash) {
      throw new Error(`snapshot hash mismatch: expected ${expected}, got ${snapshot.hash}`);
    }
    this.nodes.clear();
    this.succ.clear();
    this.pending.clear();
    this.seen = new Set(snapshot.nodes.map(([id]) => id));
    this.version = new Map(Object.entries(version));
    this.redirects = new Map(Object.entries(redirects));
    this.registers = new Map(
      Object.entries(registers).map(([k, v]): [string, RegisterEntry] => [k, [v[0], v[1], v[2]]])
    );
    this.head = null;
    let prev: string | null = null;
    for (const [id, char, visible, originLeft] of snapshot.nodes) {
      this.nodes.set(id, { id, char, visible, originLeft });
      if (prev === null) this.head = id;
      else this.succ.set(prev, id);
      this.succ.set(id, null);
      prev = id;
    }
  }

  // ------------------------------------------------------------------ 光标锚定

  /** 光标位置 pos（0..len）→ 锚定元素 ID（pos 之前的可见元素） */
  anchorForPosition(position: number): string | null {
    const visible = this.getVisibleNodes();
    if (position <= 0 || visible.length === 0) return null;
    if (position > visible.length) return visible[visible.length - 1].id;
    return visible[position - 1].id;
  }

  /**
   * 锚定元素 ID → 光标位置。
   * 目标被删除（tombstone）时按确定性方向（向文档头）移动到最近可见元素之后；
   * 锚点未知或不存在时返回 0。
   */
  cursorPosition(anchorId: string | null): number {
    if (anchorId === null) return 0;
    if (!this.nodes.has(anchorId)) return 0;
    let visibleBefore = 0;
    let cur = this.head;
    while (cur !== null) {
      const n = this.nodes.get(cur);
      if (!n) break;
      if (cur === anchorId) {
        return n.visible ? visibleBefore + 1 : visibleBefore;
      }
      if (n.visible) visibleBefore++;
      cur = this.succ.get(cur) ?? null;
    }
    return 0;
  }

  // ------------------------------------------------------------------ 压缩

  /**
   * 物理移除 tombstone 节点（仅供服务端在压缩安全条件满足后调用）。
   * 调用方必须保证 insert 与对应 delete 均低于所有已知 actor 的确认水位。
   * 被移除元素记录 redirect → 其左侧最近幸存元素，保证后续引用它的
   * insert 在所有副本上仍落到确定性一致的位置。
   */
  removeTombstones(ids: string[]): void {
    const idSet = new Set(ids);
    const all = this.getAllNodes();
    let lastKept: string | null = null;
    for (const n of all) {
      if (idSet.has(n.id)) {
        this.redirects.set(n.id, lastKept);
      } else {
        lastKept = n.id;
      }
    }
    const kept = all.filter((n) => !idSet.has(n.id));
    idSet.forEach((id) => {
      this.nodes.delete(id);
      this.succ.delete(id);
    });
    this.head = kept.length > 0 ? kept[0].id : null;
    kept.forEach((n, i) => {
      this.succ.set(n.id, i + 1 < kept.length ? kept[i + 1].id : null);
    });
  }

  /** 已压缩 tombstone 的 redirect 表（随快照分发，供新副本解析 originLeft） */
  getRedirects(): Record<string, string | null> {
    const r: Record<string, string | null> = {};
    this.redirects.forEach((v, k) => {
      r[k] = v;
    });
    return r;
  }
}
