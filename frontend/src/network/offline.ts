import { Envelope } from '../crdt/rga';

const STORAGE_PREFIX = 'crdt_editor_';

export interface OfflineState {
  actorId: string;
  seq: number;
  versionVector: Record<string, number>;
  unconfirmed: Envelope[];
}

export class OfflineStorage {
  private docId: string;
  private key: string;

  constructor(docId: string) {
    this.docId = docId;
    this.key = `${STORAGE_PREFIX}${docId}`;
  }

  load(): Partial<OfflineState> {
    try {
      const raw = localStorage.getItem(this.key);
      if (raw) return JSON.parse(raw);
    } catch (e) {
      console.error('offline load failed', e);
    }
    return {};
  }

  save(state: Partial<OfflineState>): void {
    try {
      const existing = this.load();
      const merged: OfflineState = {
        actorId: state.actorId ?? existing.actorId ?? this.generateActorId(),
        seq: state.seq ?? existing.seq ?? 0,
        versionVector: state.versionVector ?? existing.versionVector ?? {},
        unconfirmed: state.unconfirmed ?? existing.unconfirmed ?? [],
      };
      localStorage.setItem(this.key, JSON.stringify(merged));
    } catch (e) {
      console.error('offline save failed', e);
    }
  }

  clear(): void {
    localStorage.removeItem(this.key);
  }

  getActorId(): string {
    const s = this.load();
    if (s.actorId) return s.actorId;
    const id = this.generateActorId();
    this.save({ actorId: id });
    return id;
  }

  getSeq(): number {
    return this.load().seq ?? 0;
  }

  setSeq(seq: number): void {
    this.save({ seq });
  }

  getVersionVector(): Record<string, number> {
    return this.load().versionVector ?? {};
  }

  setVersionVector(vv: Record<string, number>): void {
    this.save({ versionVector: vv });
  }

  getUnconfirmed(): Envelope[] {
    return this.load().unconfirmed ?? [];
  }

  setUnconfirmed(ops: Envelope[]): void {
    this.save({ unconfirmed: ops });
  }

  private generateActorId(): string {
    return `${Date.now().toString(36)}_${Math.random().toString(36).slice(2, 10)}`;
  }
}
