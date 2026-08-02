import { useCallback, useEffect, useRef, useState } from 'react';
import { RGA } from '../crdt/rga';
import {
  ElemId,
  Envelope,
  makeDelete,
  makeInsert,
} from '../crdt/envelope';
import {
  AckMessage,
  ConnectionStatus,
  SyncMessage,
  WebSocketClient,
} from '../network/websocket';
import { OfflineStorage } from '../network/offline';

export type { ConnectionStatus } from '../network/websocket';

export interface UseEditorOptions {
  docId: string;
  userName: string;
}

/** Lifecycle state of each op the local actor has authored. */
export type OpState = 'unconfirmed' | 'confirmed' | 'pending' | 'deduped';

export interface RemoteCursor {
  actorId: string;
  userName: string;
  anchor: ElemId | null;
  index: number; // resolved visible index
}

export interface UseEditorReturn {
  text: string;
  insertText: (text: string, position: number) => void;
  deleteRange: (start: number, end: number) => void;
  cursors: Map<string, RemoteCursor>;
  connectedActors: Map<string, string>;
  connectionStatus: ConnectionStatus;
  opStates: Record<OpState, number>;
  versionVector: Record<string, number>;
  stateHash: string;
  watermark: Record<string, number>;
  sendCursorPosition: (index: number) => void;
  requestCompaction: () => void;
  actorId: string;
}

export function useEditor({ docId, userName }: UseEditorOptions): UseEditorReturn {
  const [text, setText] = useState('');
  const [cursors, setCursors] = useState<Map<string, RemoteCursor>>(new Map());
  const [connectedActors, setConnectedActors] = useState<Map<string, string>>(new Map());
  const [connectionStatus, setConnectionStatus] = useState<ConnectionStatus>('disconnected');
  const [opStates, setOpStates] = useState<Record<OpState, number>>({
    unconfirmed: 0,
    confirmed: 0,
    pending: 0,
    deduped: 0,
  });
  const [versionVector, setVersionVector] = useState<Record<string, number>>({});
  const [stateHash, setStateHash] = useState('');
  const [watermark, setWatermark] = useState<Record<string, number>>({});

  const rgaRef = useRef<RGA>(new RGA());
  const wsRef = useRef<WebSocketClient | null>(null);
  const storageRef = useRef<OfflineStorage | null>(null);
  const actorIdRef = useRef<string>('');
  // per-op confirmation status for the timeline (opId -> state)
  const opStatusRef = useRef<Map<ElemId, OpState>>(new Map());
  const dedupCountRef = useRef(0);

  const refreshDerived = useCallback(() => {
    const rga = rgaRef.current;
    setText(rga.text());
    setVersionVector(rga.versionVector());
    setStateHash(rga.stateHash());
    recomputeOpStates();
    recomputeCursors();
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);

  const recomputeOpStates = useCallback(() => {
    const rga = rgaRef.current;
    const pendingIds = rga.pendingOpIds();
    let unconfirmed = 0;
    let confirmed = 0;
    let pending = 0;
    opStatusRef.current.forEach((state, opId) => {
      if (pendingIds.has(opId)) {
        pending++;
      } else if (state === 'confirmed') {
        confirmed++;
      } else {
        unconfirmed++;
      }
    });
    setOpStates({
      unconfirmed,
      confirmed,
      pending,
      deduped: dedupCountRef.current,
    });
  }, []);

  const recomputeCursors = useCallback(() => {
    const rga = rgaRef.current;
    setCursors((prev) => {
      const next = new Map<string, RemoteCursor>();
      prev.forEach((c, actorId) => {
        next.set(actorId, { ...c, index: rga.resolveCursor(c.anchor) });
      });
      return next;
    });
  }, []);

  useEffect(() => {
    const storage = new OfflineStorage(docId);
    storageRef.current = storage;
    const actorId = storage.getActorId();
    actorIdRef.current = actorId;

    const rga = new RGA();
    rgaRef.current = rga;

    // Re-apply any unconfirmed local ops so offline edits survive reload.
    for (const env of storage.getUnconfirmed()) {
      rga.apply(env);
      opStatusRef.current.set(env.opId, 'unconfirmed');
    }
    refreshDerived();

    const ws = new WebSocketClient(
      docId,
      actorId,
      userName,
      () => rgaRef.current.versionVector(),
      {
        onSync: (m: SyncMessage) => {
          const rga = rgaRef.current;
          if (m.mode === 'snapshot' && m.snapshot) {
            // Stale reconnect: reset to the authoritative snapshot, then layer
            // extra ops + replay our still-unconfirmed local ops.
            rga.loadSnapshot(m.snapshot);
            storage.setSnapshotVV(m.snapshot.versionVector || {});
          }
          for (const env of m.operations) rga.apply(env);
          // Replay unconfirmed local ops (dedup by opId keeps this safe).
          for (const env of storage.getUnconfirmed()) rga.apply(env);
          setWatermark(m.watermark || {});
          refreshDerived();
          // Flush unconfirmed ops to the (new) socket.
          const unconfirmed = storage.getUnconfirmed();
          if (unconfirmed.length > 0) ws.sendBatch(unconfirmed);
        },

        onOp: (env: Envelope) => {
          rgaRef.current.apply(env);
          refreshDerived();
        },

        onAck: (m: AckMessage) => {
          if (m.status === 'duplicate') {
            if (opStatusRef.current.get(m.opId) !== 'confirmed') {
              dedupCountRef.current += 1;
            }
          }
          opStatusRef.current.set(m.opId, 'confirmed');
          storage.confirm(m.opId);
          setWatermark(m.watermark || {});
          recomputeOpStates();
        },

        onCursor: (c) => {
          setCursors((prev) => {
            const next = new Map(prev);
            next.set(c.actorId, {
              actorId: c.actorId,
              userName: c.userName,
              anchor: c.anchor,
              index: rgaRef.current.resolveCursor(c.anchor),
            });
            return next;
          });
        },

        onPresence: (actors) => {
          const map = new Map<string, string>();
          Object.entries(actors).forEach(([id, name]) => map.set(id, name));
          setConnectedActors(map);
          setCursors((prev) => {
            const next = new Map(prev);
            next.forEach((_, id) => {
              if (!map.has(id)) next.delete(id);
            });
            return next;
          });
        },

        onCompacted: (m) => {
          setVersionVector(m.versionVector || {});
        },

        onStatus: (s) => setConnectionStatus(s),
      }
    );

    ws.connect();
    wsRef.current = ws;

    return () => {
      ws.disconnect();
    };
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [docId, userName]);

  const submit = useCallback((envs: Envelope[]) => {
    const storage = storageRef.current;
    const ws = wsRef.current;
    if (!storage || envs.length === 0) return;
    for (const env of envs) {
      storage.addUnconfirmed(env);
      opStatusRef.current.set(env.opId, 'unconfirmed');
    }
    refreshDerived();
    if (ws && ws.getStatus() === 'connected') {
      ws.sendBatch(envs);
    }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);

  const insertText = useCallback((value: string, position: number) => {
    const rga = rgaRef.current;
    const storage = storageRef.current;
    if (!storage) return;
    const envs: Envelope[] = [];
    let originLeft = rga.originLeftForIndex(position);
    for (const ch of value) {
      const seq = storage.nextSeq();
      const env = makeInsert(docId, actorIdRef.current, seq, ch, originLeft);
      rga.apply(env);
      envs.push(env);
      originLeft = env.opId; // chain subsequent chars after this one
    }
    submit(envs);
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [docId, submit]);

  const deleteRange = useCallback((start: number, end: number) => {
    const rga = rgaRef.current;
    const storage = storageRef.current;
    if (!storage) return;
    const targets: ElemId[] = [];
    for (let i = start; i < end; i++) {
      const el = rga.visibleElementAt(i);
      if (el) targets.push(el.id);
    }
    const envs: Envelope[] = [];
    for (const target of targets) {
      const seq = storage.nextSeq();
      const env = makeDelete(docId, actorIdRef.current, seq, target);
      rga.apply(env);
      envs.push(env);
    }
    submit(envs);
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [docId, submit]);

  const sendCursorPosition = useCallback((index: number) => {
    const ws = wsRef.current;
    const rga = rgaRef.current;
    if (!ws || ws.getStatus() !== 'connected') return;
    ws.sendCursor(rga.anchorForIndex(index));
  }, []);

  const requestCompaction = useCallback(() => {
    wsRef.current?.requestCompaction();
  }, []);

  return {
    text,
    insertText,
    deleteRange,
    cursors,
    connectedActors,
    connectionStatus,
    opStates,
    versionVector,
    stateHash,
    watermark,
    sendCursorPosition,
    requestCompaction,
    actorId: actorIdRef.current,
  };
}
