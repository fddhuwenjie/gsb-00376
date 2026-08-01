import { Operation } from '../crdt/rga';

const STORAGE_PREFIX = 'crdt_editor_';

export interface OfflineState {
  siteId: string;
  clock: number;
  pendingOps: Operation[];
  lastSyncTime: string | null;
  docId: string;
  localOps: Operation[];
}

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
        siteId: state.siteId || existing.siteId || this.generateSiteId(),
        clock: state.clock ?? existing.clock ?? 0,
        pendingOps: state.pendingOps || existing.pendingOps || [],
        lastSyncTime: state.lastSyncTime ?? existing.lastSyncTime ?? null,
        docId: this.docId,
        localOps: state.localOps || existing.localOps || []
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

  getClock(): number {
    const state = this.load();
    return state.clock ?? 0;
  }

  setClock(clock: number): void {
    this.save({ clock });
  }

  getPendingOps(): Operation[] {
    const state = this.load();
    return state.pendingOps || [];
  }

  addPendingOp(op: Operation): void {
    const ops = this.getPendingOps();
    ops.push(op);
    this.save({ pendingOps: ops });
  }

  addPendingOps(ops: Operation[]): void {
    const existing = this.getPendingOps();
    this.save({ pendingOps: [...existing, ...ops] });
  }

  removePendingOps(clocks: number[]): void {
    const clockSet = new Set(clocks);
    const ops = this.getPendingOps().filter(op => !clockSet.has(op.clock));
    this.save({ pendingOps: ops });
  }

  clearPendingOps(): void {
    this.save({ pendingOps: [] });
  }

  getLocalOps(): Operation[] {
    const state = this.load();
    return state.localOps || [];
  }

  addLocalOp(op: Operation): void {
    const ops = this.getLocalOps();
    ops.push(op);
    this.save({ localOps: ops });
  }

  addLocalOps(ops: Operation[]): void {
    const existing = this.getLocalOps();
    this.save({ localOps: [...existing, ...ops] });
  }

  getLastSyncTime(): string | null {
    const state = this.load();
    return state.lastSyncTime || null;
  }

  setLastSyncTime(time: string): void {
    this.save({ lastSyncTime: time });
  }

  private generateSiteId(): string {
    return `${Date.now().toString(36)}_${Math.random().toString(36).substr(2, 9)}`;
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
