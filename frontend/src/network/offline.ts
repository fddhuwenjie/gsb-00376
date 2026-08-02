import { ElemId, Envelope } from '../crdt/envelope';

const STORAGE_PREFIX = 'crdt_editor_v2_';

/**
 * Durable per-document client state.
 *
 * Stores the actor id, the actor's next seq counter, the set of already-created
 * opIds (for local de-dup on reload) and the unconfirmed operation log.  An op
 * stays in ``unconfirmed`` until the server acks it (applied *or* duplicate),
 * so a disconnect / reload can safely replay it — the server + RGA dedup by
 * opId means replays never duplicate a character.
 */
export interface PersistedState {
  actorId: string;
  seq: number;
  unconfirmed: Record<ElemId, Envelope>; // opId -> envelope
  lastSnapshotVV: Record<string, number>;
}

export class OfflineStorage {
  private key: string;

  constructor(docId: string) {
    this.key = `${STORAGE_PREFIX}${docId}`;
  }

  private read(): PersistedState {
    try {
      const raw = localStorage.getItem(this.key);
      if (raw) return JSON.parse(raw) as PersistedState;
    } catch {
      /* ignore */
    }
    return { actorId: '', seq: 0, unconfirmed: {}, lastSnapshotVV: {} };
  }

  private write(state: PersistedState): void {
    try {
      localStorage.setItem(this.key, JSON.stringify(state));
    } catch {
      /* ignore */
    }
  }

  getActorId(): string {
    const s = this.read();
    if (s.actorId) return s.actorId;
    const actorId = `actor_${Math.random().toString(36).slice(2, 8)}${Date.now().toString(36)}`;
    s.actorId = actorId;
    this.write(s);
    return actorId;
  }

  /** Allocate and persist the next monotonic seq for this actor. */
  nextSeq(): number {
    const s = this.read();
    s.seq = (s.seq || 0) + 1;
    this.write(s);
    return s.seq;
  }

  getSeq(): number {
    return this.read().seq || 0;
  }

  addUnconfirmed(env: Envelope): void {
    const s = this.read();
    s.unconfirmed[env.opId] = env;
    this.write(s);
  }

  confirm(opId: ElemId): void {
    const s = this.read();
    if (s.unconfirmed[opId]) {
      delete s.unconfirmed[opId];
      this.write(s);
    }
  }

  getUnconfirmed(): Envelope[] {
    const s = this.read();
    return Object.values(s.unconfirmed);
  }

  unconfirmedOpIds(): Set<ElemId> {
    return new Set(Object.keys(this.read().unconfirmed));
  }

  setSnapshotVV(vv: Record<string, number>): void {
    const s = this.read();
    s.lastSnapshotVV = vv;
    this.write(s);
  }

  getSnapshotVV(): Record<string, number> {
    return this.read().lastSnapshotVV || {};
  }
}
