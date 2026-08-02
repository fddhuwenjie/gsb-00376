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
  CommentEntry,
  SuggestionEntry,
  Snapshot,
  makeOpId,
  compareIds,
  stateHash,
} from './envelope';

export type { OpEnvelope, Payload, RegisterEntry, CommentEntry, SuggestionEntry, Snapshot };
export type Operation = OpEnvelope;

export type CommentStatus = 'open' | 'orphaned' | 'resolved';
export type SuggestionStatus = 'pending' | 'accepted' | 'rejected';

export interface CommentState {
  commentId: string;
  anchorStart: string | null;
  anchorEnd: string | null;
  text: string;
  authorId: string;
  status: CommentStatus;
  startPos: number;
  endPos: number;
  /** 锚点区间当前可见文本 */
  quote: string;
}

export interface SuggestionState {
  suggestionId: string;
  anchorStart: string | null;
  anchorEnd: string | null;
  leftOf: string | null;
  replacement: string;
  authorId: string;
  status: SuggestionStatus;
  startPos: number;
  endPos: number;
  quote: string;
}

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
  /** 评论：commentId（= opId）→ 锚点/文本/解决状态 */
  private comments: Map<string, { anchorStart: string | null; anchorEnd: string | null; text: string; authorId: string; resolvedBy: [string, number] | null }> = new Map();
  /** 建议：suggestionId（= opId）→ 锚点/替换文本 */
  private suggestions: Map<string, { anchorStart: string | null; anchorEnd: string | null; leftOf: string | null; replacement: string; authorId: string }> = new Map();
  /** 接受/反对事件：suggestionId → 最大 (actorId, seq) */
  private accepts: Map<string, [string, number]> = new Map();
  private rejects: Map<string, [string, number]> = new Map();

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

  /** opId/元素 ID 已解析（seen、版本向量水位覆盖，或元素已存在——originLeft 类依赖） */
  has(opId: string): boolean {
    if (this.seen.has(opId)) return true;
    if (this.nodes.has(opId)) return true;
    const idx = opId.lastIndexOf(':');
    const seq = parseInt(opId.slice(idx + 1), 10);
    // 版本向量只覆盖 seq >= 1（seq=0 的共享节点 id 不得被水位误判为已覆盖）
    return seq >= 1 && seq <= (this.version.get(opId.slice(0, idx)) ?? 0);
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
    // insert 的元素 ID 默认取 opId（接受建议等场景会传入共享确定性 nodeId）
    const finalPayload =
      payload.type === 'insert' && !payload.nodeId ? { ...payload, nodeId: opId } : payload;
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

  // ------------------------------------------------------------------ 评论与建议

  /** 评论锚点（含区间端点元素 ID）；commentId 即该操作的 opId，全局唯一 */
  localAddComment(anchorStart: string | null, anchorEnd: string | null, text: string): OpEnvelope {
    const seq = this.getSeq() + 1;
    const commentId = makeOpId(this.actorId, seq);
    const env = this.buildOp(
      { type: 'add_comment', commentId, anchorStart, anchorEnd, text },
      [anchorStart, anchorEnd].filter((x): x is string => x !== null)
    );
    this.apply(env);
    return env;
  }

  localResolveComment(commentId: string): OpEnvelope | null {
    if (!this.comments.has(commentId)) return null;
    const env = this.buildOp({ type: 'resolve_comment', commentId }, [commentId]);
    this.apply(env);
    return env;
  }

  /**
   * 建议修改：锚定 [anchorStart, anchorEnd]（含），leftOf 为 anchorStart
   * 左侧邻居（接受建议时替换文本的确定性插入锚点，跨客户端共享）。
   * suggestionId 即该操作的 opId。
   */
  localPropose(
    anchorStart: string | null,
    anchorEnd: string | null,
    replacement: string
  ): OpEnvelope {
    const seq = this.getSeq() + 1;
    const suggestionId = makeOpId(this.actorId, seq);
    // leftOf：anchorStart 在链表中的直接前驱（含 tombstone）
    let leftOf: string | null = null;
    if (anchorStart !== null) {
      let cur = this.head;
      let prev: string | null = null;
      while (cur !== null) {
        if (cur === anchorStart) {
          leftOf = prev;
          break;
        }
        prev = cur;
        cur = this.succ.get(cur) ?? null;
      }
    }
    const env = this.buildOp(
      { type: 'propose_suggestion', suggestionId, anchorStart, anchorEnd, leftOf, replacement },
      [anchorStart, anchorEnd].filter((x): x is string => x !== null)
    );
    this.apply(env);
    return env;
  }

  localReject(suggestionId: string): OpEnvelope | null {
    if (!this.suggestions.has(suggestionId)) return null;
    const env = this.buildOp({ type: 'reject_suggestion', suggestionId }, [suggestionId]);
    this.apply(env);
    return env;
  }

  getSuggestion(suggestionId: string) {
    return this.suggestions.get(suggestionId) ?? null;
  }

  /** [anchorStart, anchorEnd] 区间（含）内当前可见元素 ID（链表顺序） */
  visibleIdsInRange(anchorStart: string | null, anchorEnd: string | null): string[] {
    const out: string[] = [];
    let cur = this.head;
    let inRange = anchorStart === null;
    while (cur !== null) {
      const n = this.nodes.get(cur);
      if (!n) break;
      if (cur === anchorStart) inRange = true;
      if (inRange && n.visible) out.push(cur);
      if (cur === anchorEnd) break;
      cur = this.succ.get(cur) ?? null;
    }
    return out;
  }

  /**
   * 锚点区间解析：返回 {startPos, endPos, empty, anchorsDeleted}。
   * 起点：anchorStart（含）向右最近可见元素的可见下标；终点：anchorEnd（含）
   * 向左最近可见元素下标 +1。已删除（tombstone 或已压缩 redirect）的锚点
   * 参与 orphaned 判定：区间解析为空且锚点已删除 → orphaned。
   */
  private resolveAnchorRange(anchorStart: string | null, anchorEnd: string | null) {
    const all = this.getAllNodes();
    const visibleIdx: number[] = [];
    let total = 0;
    all.forEach((n) => {
      visibleIdx.push(n.visible ? total++ : -1);
    });

    const positionOf = (id: string | null, fallback: number, isStart: boolean): number => {
      if (id === null) return fallback;
      if (this.nodes.has(id)) return all.findIndex((n) => n.id === id);
      // 已压缩 tombstone：起点取其 redirect 目标之后，终点取其 redirect 目标
      const r = this.resolveLeft(id);
      if (r === null) return fallback;
      const idx = all.findIndex((n) => n.id === r);
      return isStart ? idx + 1 : idx;
    };
    const isDeleted = (id: string | null): boolean => {
      if (id === null) return false;
      if (this.nodes.has(id)) return !this.nodes.get(id)!.visible;
      return this.redirects.has(id);
    };

    const startIdx = positionOf(anchorStart, 0, true);
    const endIdx = positionOf(anchorEnd, all.length - 1, false);

    let startPos = total;
    for (let i = Math.max(0, startIdx); i < all.length; i++) {
      if (visibleIdx[i] >= 0) {
        startPos = visibleIdx[i];
        break;
      }
    }
    let endPos = 0;
    for (let i = Math.min(endIdx, all.length - 1); i >= 0; i--) {
      if (visibleIdx[i] >= 0) {
        endPos = visibleIdx[i] + 1;
        break;
      }
    }
    return {
      startPos,
      endPos,
      empty: startPos >= endPos,
      anchorsDeleted: isDeleted(anchorStart) || isDeleted(anchorEnd),
    };
  }

  /** 评论状态：resolved（显式解决）> orphaned（区间完全删除）> open */
  getCommentState(commentId: string): CommentState | null {
    const c = this.comments.get(commentId);
    if (!c) return null;
    const range = this.resolveAnchorRange(c.anchorStart, c.anchorEnd);
    const status: CommentStatus = c.resolvedBy
      ? 'resolved'
      : range.empty && range.anchorsDeleted
        ? 'orphaned'
        : 'open';
    return {
      commentId,
      anchorStart: c.anchorStart,
      anchorEnd: c.anchorEnd,
      text: c.text,
      authorId: c.authorId,
      status,
      startPos: range.startPos,
      endPos: Math.max(range.startPos, range.endPos),
      quote: this.getText().slice(range.startPos, Math.max(range.startPos, range.endPos)),
    };
  }

  listComments(): CommentState[] {
    return [...this.comments.keys()]
      .sort()
      .map((id) => this.getCommentState(id)!)
      .filter(Boolean);
  }

  /** 建议状态：取 accept/reject 中 (actorId, seq) 较大一方；平手优先 accepted */
  getSuggestionStatus(suggestionId: string): SuggestionStatus {
    const acc = this.accepts.get(suggestionId);
    const rej = this.rejects.get(suggestionId);
    if (!acc && !rej) return 'pending';
    if (acc && (!rej || acc[0] > rej[0] || (acc[0] === rej[0] && acc[1] >= rej[1]))) {
      return 'accepted';
    }
    return 'rejected';
  }

  getSuggestionState(suggestionId: string): SuggestionState | null {
    const s = this.suggestions.get(suggestionId);
    if (!s) return null;
    const range = this.resolveAnchorRange(s.anchorStart, s.anchorEnd);
    return {
      suggestionId,
      anchorStart: s.anchorStart,
      anchorEnd: s.anchorEnd,
      leftOf: s.leftOf,
      replacement: s.replacement,
      authorId: s.authorId,
      status: this.getSuggestionStatus(suggestionId),
      startPos: range.startPos,
      endPos: Math.max(range.startPos, range.endPos),
      quote: this.getText().slice(range.startPos, Math.max(range.startPos, range.endPos)),
    };
  }

  listSuggestions(): SuggestionState[] {
    return [...this.suggestions.keys()]
      .sort()
      .map((id) => this.getSuggestionState(id)!)
      .filter(Boolean);
  }

  getCommentEntries(): Record<string, CommentEntry> {
    const out: Record<string, CommentEntry> = {};
    this.comments.forEach((c, id) => {
      out[id] = [c.anchorStart, c.anchorEnd, c.text, c.authorId, c.resolvedBy?.[0] ?? '', c.resolvedBy?.[1] ?? 0];
    });
    return out;
  }

  getSuggestionEntries(): Record<string, SuggestionEntry> {
    const out: Record<string, SuggestionEntry> = {};
    this.suggestions.forEach((s, id) => {
      const status = this.getSuggestionStatus(id);
      const by: [string, number] =
        status === 'accepted'
          ? this.accepts.get(id)!
          : status === 'rejected'
            ? this.rejects.get(id)!
            : ['', 0];
      out[id] = [s.anchorStart, s.anchorEnd, s.leftOf, s.replacement, s.authorId, by[0], by[1], status];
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
    } else if (payload.type === 'add_comment') {
      if (!this.comments.has(payload.commentId)) {
        this.comments.set(payload.commentId, {
          anchorStart: payload.anchorStart,
          anchorEnd: payload.anchorEnd,
          text: payload.text,
          authorId: env.actorId,
          resolvedBy: null,
        });
      }
    } else if (payload.type === 'resolve_comment') {
      const c = this.comments.get(payload.commentId);
      if (c) {
        c.resolvedBy = this.maxActorSeq(c.resolvedBy, [env.actorId, env.seq]);
      }
    } else if (payload.type === 'propose_suggestion') {
      if (!this.suggestions.has(payload.suggestionId)) {
        this.suggestions.set(payload.suggestionId, {
          anchorStart: payload.anchorStart,
          anchorEnd: payload.anchorEnd,
          leftOf: payload.leftOf,
          replacement: payload.replacement,
          authorId: env.actorId,
        });
      }
    } else if (payload.type === 'accept_suggestion') {
      this.accepts.set(
        payload.suggestionId,
        this.maxActorSeq(this.accepts.get(payload.suggestionId) ?? null, [env.actorId, env.seq])
      );
    } else if (payload.type === 'reject_suggestion') {
      this.rejects.set(
        payload.suggestionId,
        this.maxActorSeq(this.rejects.get(payload.suggestionId) ?? null, [env.actorId, env.seq])
      );
    }
    // tx_cancel：引擎层无效果（由 TxManager 处理成员 no-op）
  }

  private maxActorSeq(cur: [string, number] | null, next: [string, number]): [string, number] {
    if (!cur || next[0] > cur[0] || (next[0] === cur[0] && next[1] > cur[1])) return next;
    return cur;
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

  /** 状态哈希：版本向量+节点表+redirect+寄存器+评论+建议，跨端可重算验证 */
  getStateHash(): string {
    return stateHash(
      this.getVersion(),
      this.getAllNodes().map((n) => [n.id, n.char, n.visible, n.originLeft]),
      this.getRedirects(),
      this.getRegisterEntries(),
      this.getCommentEntries(),
      this.getSuggestionEntries()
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
    const comments = this.getCommentEntries();
    const suggestions = this.getSuggestionEntries();
    return {
      documentId: this.documentId,
      version,
      nodes,
      redirects,
      registers,
      comments,
      suggestions,
      hash: stateHash(version, nodes, redirects, registers, comments, suggestions),
    };
  }

  /** 导入快照；哈希不匹配时抛错，调用方必须丢弃该快照 */
  importSnapshot(snapshot: Snapshot): void {
    const version: Record<string, number> = { ...snapshot.version };
    const redirects: Record<string, string | null> = { ...(snapshot.redirects ?? {}) };
    const registers: Record<string, RegisterEntry> = { ...(snapshot.registers ?? {}) };
    const comments: Record<string, CommentEntry> = { ...(snapshot.comments ?? {}) };
    const suggestions: Record<string, SuggestionEntry> = { ...(snapshot.suggestions ?? {}) };
    const expected = stateHash(version, snapshot.nodes, redirects, registers, comments, suggestions);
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
    this.comments = new Map(
      Object.entries(comments).map(([id, v]) => [
        id,
        {
          anchorStart: v[0],
          anchorEnd: v[1],
          text: v[2],
          authorId: v[3],
          resolvedBy: v[4] ? ([v[4], v[5]] as [string, number]) : null,
        },
      ])
    );
    this.suggestions = new Map(
      Object.entries(suggestions).map(([id, v]) => [
        id,
        { anchorStart: v[0], anchorEnd: v[1], leftOf: v[2], replacement: v[3], authorId: v[4] },
      ])
    );
    this.accepts = new Map();
    this.rejects = new Map();
    Object.entries(suggestions).forEach(([id, v]) => {
      if (v[7] === 'accepted') this.accepts.set(id, [v[5], v[6]]);
      else if (v[7] === 'rejected') this.rejects.set(id, [v[5], v[6]]);
    });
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
