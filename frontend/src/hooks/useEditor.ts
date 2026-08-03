import { useState, useEffect, useRef, useCallback } from 'react';
import {
  ClientDocument,
  Envelope,
  LocalOpState,
  visibleHash,
} from '../crdt/rga';
import { WebSocketClient, ConnectionStatus, RemoteCursor } from '../network/websocket';
import { OfflineStorage } from '../network/offline';

export interface UseEditorOptions {
  docId: string;
  userName: string;
}

export interface OpTimelineEntry {
  opId: string;
  type: 'insert' | 'delete' | 'set_title' | 'add_ref' | 'remove_ref'
    | 'add_comment' | 'delete_comment' | 'add_suggestion'
    | 'accept_suggestion' | 'reject_suggestion' | 'tx_commit' | 'tx_cancel';
  char?: string;
  state: LocalOpState | 'remote';
  actorId: string;
  seq: number;
  transactionId?: string | null;
}

export interface UseEditorReturn {
  text: string;
  doc: ClientDocument | null;
  insertText: (text: string, position: number) => void;
  deleteRange: (start: number, end: number) => void;
  remoteCursors: Map<string, RemoteCursor>;
  connectedSites: Map<string, string>;
  connectionStatus: ConnectionStatus;
  unconfirmedCount: number;
  pendingCount: number;
  duplicateCount: number;
  sendCursor: (anchor: string | null, anchorDir: 1 | -1,
               selAnchor: string | null, selAnchorDir: 1 | -1) => void;
  timeline: OpTimelineEntry[];
  actorId: string;
  visibleHash: string;
}

export function useEditor({ docId, userName }: UseEditorOptions): UseEditorReturn {
  const [text, setText] = useState('');
  const [, force] = useState(0);
  const [remoteCursors, setRemoteCursors] = useState<Map<string, RemoteCursor>>(new Map());
  const [connectedSites, setConnectedSites] = useState<Map<string, string>>(new Map());
  const [connectionStatus, setConnectionStatus] = useState<ConnectionStatus>('disconnected');
  const [hash, setHash] = useState('');

  const docRef = useRef<ClientDocument | null>(null);
  const wsRef = useRef<WebSocketClient | null>(null);
  const storageRef = useRef<OfflineStorage | null>(null);
  const actorIdRef = useRef<string>('');
  const cursorThrottleRef = useRef<number | null>(null);

  const refresh = useCallback(() => {
    const doc = docRef.current;
    if (!doc) return;
    setText(doc.getText());
    storageRef.current?.setSeq(doc.seq);
    storageRef.current?.setVersionVector(doc.vv.toDict());
    storageRef.current?.setUnconfirmed(Array.from(doc.unconfirmed.values()));
    visibleHash(doc.rga).then(setHash);
    force((n) => n + 1);
  }, []);

  useEffect(() => {
    const storage = new OfflineStorage(docId);
    storageRef.current = storage;
    const actorId = storage.getActorId();
    actorIdRef.current = actorId;

    const doc = new ClientDocument(docId, actorId);
    doc.setSeq(storage.getSeq());
    const savedVv = storage.getVersionVector();
    for (const [a, s] of Object.entries(savedVv)) doc.vv.observe(a, s);

    // re-apply unconfirmed local ops after reload
    const unconfirmed = storage.getUnconfirmed();
    for (const env of unconfirmed) {
      if (env.actorId === actorId && env.seq > doc.seq) doc.setSeq(env.seq);
      // re-integrate locally without going through server
      if (env.payload.type === 'insert') {
        doc.rga.localInsert(env.opId, env.payload.char, env.payload.afterId);
      } else if (env.payload.type === 'delete') {
        doc.rga.localDelete(env.opId, env.payload.targetId);
      }
      doc.rga.seen.add(env.opId);
      doc.vv.observe(env.actorId, env.seq);
      doc.log.push(env);
      doc.logById.set(env.opId, env);
      doc.unconfirmed.set(env.opId, env);
      doc.opStates.set(env.opId, 'unconfirmed');
    }

    docRef.current = doc;
    setText(doc.getText());
    visibleHash(doc.rga).then(setHash);

    const ws = new WebSocketClient(
      docId, actorId, userName,
      () => doc.vv.toDict(),
      {
        onWelcome: (data) => {
          if (data.snapshot) {
            doc.applySnapshot(data.snapshot);
          }
          for (const env of data.operations) {
            doc.receiveRemote(env);
          }
          // re-send unconfirmed envelopes
          for (const env of Array.from(doc.unconfirmed.values())) {
            ws.sendEnvelope(env);
          }
          const sites = new Map<string, string>();
          for (const [id, name] of Object.entries(data.connectedSites)) sites.set(id, name);
          setConnectedSites(sites);
          const cursors = new Map<string, RemoteCursor>();
          for (const c of data.cursors) cursors.set(c.actorId, c);
          setRemoteCursors(cursors);
          refresh();
        },
        onOperation: (env) => {
          doc.receiveRemote(env);
          refresh();
        },
        onCursor: (c) => {
          setRemoteCursors((prev) => {
            const next = new Map(prev);
            next.set(c.actorId, c);
            return next;
          });
        },
        onSiteJoined: (data) => {
          setConnectedSites((prev) => {
            const next = new Map(prev);
            next.set(data.actorId, data.userName);
            return next;
          });
        },
        onSiteLeft: (data) => {
          setConnectedSites((prev) => {
            const next = new Map(prev);
            next.delete(data.actorId);
            return next;
          });
          setRemoteCursors((prev) => {
            const next = new Map(prev);
            next.delete(data.actorId);
            return next;
          });
        },
        onOpAck: (ack) => {
          doc.handleAck(ack);
          refresh();
        },
        onStatusChange: (s) => setConnectionStatus(s),
      },
    );
    wsRef.current = ws;
    ws.connect();

    return () => {
      ws.disconnect();
      if (cursorThrottleRef.current) window.clearTimeout(cursorThrottleRef.current);
    };
  }, [docId, userName, refresh]);

  const insertText = useCallback((ins: string, position: number) => {
    const doc = docRef.current;
    const ws = wsRef.current;
    if (!doc || !ws) return;
    const ops = doc.localInsertRange(ins, position);
    for (const env of ops) ws.sendEnvelope(env);
    refresh();
  }, [refresh]);

  const deleteRange = useCallback((start: number, end: number) => {
    const doc = docRef.current;
    const ws = wsRef.current;
    if (!doc || !ws) return;
    const ops = doc.localDeleteRange(start, end);
    for (const env of ops) ws.sendEnvelope(env);
    refresh();
  }, [refresh]);

  const sendCursor = useCallback((
    anchor: string | null, anchorDir: 1 | -1,
    selAnchor: string | null, selAnchorDir: 1 | -1,
  ) => {
    const ws = wsRef.current;
    if (!ws || connectionStatus !== 'connected') return;
    if (cursorThrottleRef.current) window.clearTimeout(cursorThrottleRef.current);
    cursorThrottleRef.current = window.setTimeout(() => {
      ws.sendCursor({ anchor, anchorDir, selAnchor, selAnchorDir });
    }, 50);
  }, [connectionStatus]);

  const doc = docRef.current;
  const unconfirmedCount = doc ? doc.unconfirmed.size : 0;
  const pendingCount = doc ? doc.pending.size : 0;
  const duplicateCount = doc
    ? Array.from(doc.opStates.values()).filter((s) => s === 'duplicate').length
    : 0;

  const timeline: OpTimelineEntry[] = doc
    ? doc.log.map((env) => {
        const isLocal = env.actorId === actorIdRef.current;
        const state: OpTimelineEntry['state'] = isLocal
          ? (doc.opStates.get(env.opId) ?? 'confirmed')
          : 'remote';
        return {
          opId: env.opId,
          type: env.payload.type,
          char: env.payload.type === 'insert' ? env.payload.char : undefined,
          state,
          actorId: env.actorId,
          seq: env.seq,
          transactionId: env.transactionId,
        };
      })
    : [];

  return {
    text,
    doc,
    insertText,
    deleteRange,
    remoteCursors,
    connectedSites,
    connectionStatus,
    unconfirmedCount,
    pendingCount,
    duplicateCount,
    sendCursor,
    timeline,
    actorId: actorIdRef.current,
    visibleHash: hash,
  };
}
