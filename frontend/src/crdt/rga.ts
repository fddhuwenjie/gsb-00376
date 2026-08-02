/**
 * RGA CRDT engine — TypeScript port of backend/rga.py.
 *
 * The document is a tree: each element's parent is its originLeft (HEAD = "").
 * Document order is pre-order DFS with siblings visited by compareIds
 * descending (higher id first).  This makes integration order-independent, so
 * any replica that has applied the same op set has identical text, version
 * vector and hash.
 *
 * MUST stay behaviourally identical to the Python reference.
 */

import { compareIds, ElemId, Envelope } from './envelope';
import { sha256Hex } from './sha256';

const HEAD: ElemId = '';

export interface Element {
  id: ElemId;
  char: string;
  originLeft: ElemId | null;
  visible: boolean;
  deleted: boolean;
}

const encoder = new TextEncoder();

export class RGA {
  private byId = new Map<ElemId, Element>();
  private children = new Map<ElemId, ElemId[]>();
  private applied = new Set<ElemId>();
  private version = new Map<string, number>();
  private pending = new Map<ElemId, Envelope>();
  private orphanDeletes = new Set<ElemId>();
  private orderCache: Element[] | null = null;

  constructor() {
    this.children.set(HEAD, []);
  }

  hasApplied(opId: ElemId): boolean {
    return this.applied.has(opId);
  }

  apply(env: Envelope): boolean {
    const changed = this.applyOne(env);
    const drained = this.drainPending();
    return changed || drained;
  }

  private depsMet(env: Envelope): boolean {
    for (const dep of env.deps) {
      if (dep && !this.byId.has(dep)) return false;
    }
    return true;
  }

  private applyOne(env: Envelope): boolean {
    if (this.applied.has(env.opId)) return false; // global dedup
    if (!this.depsMet(env)) {
      this.pending.set(env.opId, env);
      return false;
    }
    if (env.payload.type === 'insert') this.integrateInsert(env);
    else if (env.payload.type === 'delete') this.integrateDelete(env);
    else throw new Error(`unknown op type`);

    this.applied.add(env.opId);
    this.bumpVersion(env.actorId, env.seq);
    this.pending.delete(env.opId);
    return true;
  }

  private drainPending(): boolean {
    let changed = false;
    let progress = true;
    while (progress) {
      progress = false;
      for (const opId of Array.from(this.pending.keys())) {
        const env = this.pending.get(opId);
        if (!env) continue;
        if (this.depsMet(env)) {
          if (this.applyOne(env)) {
            changed = true;
            progress = true;
          }
        }
      }
    }
    return changed;
  }

  private integrateInsert(env: Envelope): void {
    if (env.payload.type !== 'insert') return;
    const elemId = env.opId;
    const originLeft = env.payload.originLeft || null;
    const element: Element = {
      id: elemId,
      char: env.payload.char,
      originLeft,
      visible: true,
      deleted: false,
    };
    if (this.orphanDeletes.delete(elemId)) {
      element.visible = false;
      element.deleted = true;
    }
    this.byId.set(elemId, element);
    this.insertChild(originLeft ? originLeft : HEAD, elemId);
    this.orderCache = null;
  }

  private insertChild(parent: ElemId, child: ElemId): void {
    let siblings = this.children.get(parent);
    if (!siblings) {
      siblings = [];
      this.children.set(parent, siblings);
    }
    let pos = 0;
    while (pos < siblings.length && compareIds(siblings[pos], child) > 0) pos++;
    siblings.splice(pos, 0, child);
    if (!this.children.has(child)) this.children.set(child, []);
  }

  private integrateDelete(env: Envelope): void {
    if (env.payload.type !== 'delete') return;
    const target = env.payload.target;
    const element = this.byId.get(target);
    if (!element) {
      this.orphanDeletes.add(target);
      return;
    }
    if (element.visible) {
      element.visible = false;
      element.deleted = true;
      this.orderCache = null;
    } else {
      element.deleted = true;
    }
  }

  private bumpVersion(actorId: string, seq: number): void {
    if (seq > (this.version.get(actorId) || 0)) this.version.set(actorId, seq);
  }

  private ordered(): Element[] {
    if (this.orderCache) return this.orderCache;
    const result: Element[] = [];
    const stack: ElemId[] = [...(this.children.get(HEAD) || [])].reverse();
    while (stack.length) {
      const cur = stack.pop()!;
      const elem = this.byId.get(cur);
      if (!elem) continue;
      result.push(elem);
      const kids = this.children.get(cur) || [];
      for (let i = kids.length - 1; i >= 0; i--) stack.push(kids[i]);
    }
    this.orderCache = result;
    return result;
  }

  text(): string {
    let s = '';
    for (const e of this.ordered()) if (e.visible) s += e.char;
    return s;
  }

  visibleIds(): ElemId[] {
    return this.ordered().filter((e) => e.visible).map((e) => e.id);
  }

  /** Document-ordered view of every element (incl. tombstones); used by the
   * review layer to resolve comment/suggestion anchors against stable ids. */
  orderedElements(): Array<{ id: ElemId; char: string; visible: boolean }> {
    return this.ordered().map((e) => ({
      id: e.id,
      char: e.char,
      visible: e.visible,
    }));
  }

  hasElement(elemId: ElemId): boolean {
    return this.byId.has(elemId);
  }

  isVisible(elemId: ElemId): boolean {
    const e = this.byId.get(elemId);
    return !!(e && e.visible);
  }

  versionVector(): Record<string, number> {
    const out: Record<string, number> = {};
    this.version.forEach((v, k) => (out[k] = v));
    return out;
  }

  pendingCount(): number {
    return this.pending.size;
  }

  /** Set of opIds currently buffered awaiting dependencies. */
  pendingOpIds(): Set<ElemId> {
    return new Set(this.pending.keys());
  }

  stateHash(): string {
    const parts: number[] = [];
    for (const e of this.ordered()) {
      for (const b of encoder.encode(e.id)) parts.push(b);
      parts.push(e.visible ? 1 : 0);
      for (const b of encoder.encode(e.char)) parts.push(b);
      parts.push(0x7c); // '|'
    }
    return sha256Hex(Uint8Array.from(parts));
  }

  // ------------------------------------------------------------- cursors

  anchorForIndex(index: number): ElemId | null {
    const visible = this.ordered().filter((e) => e.visible);
    if (visible.length === 0) return null;
    if (index <= 0) return visible[0].id;
    if (index >= visible.length) return visible[visible.length - 1].id;
    return visible[index].id;
  }

  resolveCursor(anchor: ElemId | null): number {
    if (!anchor || !this.byId.has(anchor)) return 0;
    const ordered = this.ordered();
    const idx = ordered.findIndex((e) => e.id === anchor);
    if (idx < 0) return 0;
    if (ordered[idx].visible) return this.visibleIndexAt(ordered, idx);
    for (let j = idx + 1; j < ordered.length; j++) {
      if (ordered[j].visible) return this.visibleIndexAt(ordered, j);
    }
    for (let j = idx - 1; j >= 0; j--) {
      if (ordered[j].visible) return this.visibleIndexAt(ordered, j) + 1;
    }
    return 0;
  }

  private visibleIndexAt(ordered: Element[], idx: number): number {
    let count = 0;
    for (let i = 0; i < idx; i++) if (ordered[i].visible) count++;
    return count;
  }

  /** Element id of the visible char immediately left of a caret index. */
  originLeftForIndex(index: number): ElemId | null {
    const visible = this.ordered().filter((e) => e.visible);
    if (index <= 0) return null;
    if (index > visible.length) return visible.length ? visible[visible.length - 1].id : null;
    return visible[index - 1].id;
  }

  visibleElementAt(index: number): Element | null {
    const visible = this.ordered().filter((e) => e.visible);
    if (index < 0 || index >= visible.length) return null;
    return visible[index];
  }

  // ---------------------------------------------------------- snapshots

  snapshot(): any {
    return {
      elements: this.ordered().map((e) => ({
        id: e.id,
        char: e.char,
        originLeft: e.originLeft,
        visible: e.visible,
        deleted: e.deleted,
      })),
      versionVector: this.versionVector(),
      hash: this.stateHash(),
    };
  }

  static fromSnapshot(snap: any): RGA {
    const rga = new RGA();
    for (const ed of snap.elements || []) {
      const elem: Element = {
        id: ed.id,
        char: ed.char,
        originLeft: ed.originLeft || null,
        visible: ed.visible ?? true,
        deleted: ed.deleted ?? false,
      };
      rga.byId.set(elem.id, elem);
      const parent = elem.originLeft ? elem.originLeft : HEAD;
      const kids = rga.children.get(parent) || [];
      kids.push(elem.id);
      rga.children.set(parent, kids);
      if (!rga.children.has(elem.id)) rga.children.set(elem.id, []);
      rga.applied.add(elem.id);
    }
    for (const [k, v] of Object.entries(snap.versionVector || {})) {
      rga.version.set(k, v as number);
    }
    rga.orderCache = null;
    return rga;
  }

  /** Reset this replica's state to a snapshot (used on stale reconnect). */
  loadSnapshot(snap: any): void {
    this.byId = new Map();
    this.children = new Map([[HEAD, []]]);
    this.applied = new Set();
    this.version = new Map();
    this.orphanDeletes = new Set();
    this.orderCache = null;
    // keep pending: ops still awaiting deps may be satisfied by snapshot
    const rebuilt = RGA.fromSnapshot(snap);
    this.byId = (rebuilt as any).byId;
    this.children = (rebuilt as any).children;
    this.applied = (rebuilt as any).applied;
    this.version = (rebuilt as any).version;
    this.orderCache = null;
    this.drainPending();
  }
}
