import { OpEnvelope, Snapshot } from '../crdt/envelope';

const STORAGE_PREFIX = 'crdt_editor_';

export interface OfflineState {
  siteId: string;
  docId: string;
  /** 未确认操作（重连后按序重发，服务端按水位去重） */
  pendingOps: OpEnvelope[];
  /** 本地持久化快照（含版本向量与哈希，重开页面时恢复） */
  snapshot: Snapshot | null;
}

/**
 * 离线持久化：siteId、未确认操作队列、本地快照。
 * 快照通过引擎哈希校验，损坏时丢弃并从服务端重建。
 */
export class OfflineStorage {
  private docId: string;
  private storageKey: string;

  constructor(docId: string) {
    this.docId = docId;
    this.storageKey = `${STORAGE_PREFIX}${docId}`;
  }

  save(state: Partial<OfflineState>): void {
    try {
      const existing = this.load();
      const merged: OfflineState = {
        siteId: state.siteId ?? existing.siteId ?? this.generateSiteId(),
        docId: this.docId,
        pendingOps: state.pendingOps ?? existing.pendingOps ?? [],
        snapshot: state.snapshot !== undefined ? state.snapshot : existing.snapshot ?? null,
      };
      localStorage.setItem(this.storageKey, JSON.stringify(merged));
    } catch (e) {
      console.error('Error saving to localStorage:', e);
    }
  }

  load(): Partial<OfflineState> {
    try {
      const data = localStorage.getItem(this.storageKey);
      if (data) {
        return JSON.parse(data);
      }
    } catch (e) {
      console.error('Error loading from localStorage:', e);
    }
    return {};
  }

  clear(): void {
    try {
      localStorage.removeItem(this.storageKey);
    } catch (e) {
      console.error('Error clearing localStorage:', e);
    }
  }

  getSiteId(): string {
    const state = this.load();
    if (state.siteId) {
      return state.siteId;
    }
    const newSiteId = this.generateSiteId();
    this.save({ siteId: newSiteId });
    return newSiteId;
  }

  getPendingOps(): OpEnvelope[] {
    return this.load().pendingOps || [];
  }

  setPendingOps(ops: OpEnvelope[]): void {
    this.save({ pendingOps: ops });
  }

  addPendingOps(ops: OpEnvelope[]): void {
    this.save({ pendingOps: [...this.getPendingOps(), ...ops] });
  }

  removePendingOps(opIds: string[]): void {
    const idSet = new Set(opIds);
    this.setPendingOps(this.getPendingOps().filter((op) => !idSet.has(op.opId)));
  }

  getSnapshot(): Snapshot | null {
    return this.load().snapshot ?? null;
  }

  setSnapshot(snapshot: Snapshot): void {
    this.save({ snapshot });
  }

  private generateSiteId(): string {
    return `${Date.now().toString(36)}_${Math.random().toString(36).slice(2, 11)}`;
  }
}

export function getAllStoredDocs(): string[] {
  const docs: string[] = [];
  for (let i = 0; i < localStorage.length; i++) {
    const key = localStorage.key(i);
    if (key && key.startsWith(STORAGE_PREFIX)) {
      docs.push(key.slice(STORAGE_PREFIX.length));
    }
  }
  return docs;
}
