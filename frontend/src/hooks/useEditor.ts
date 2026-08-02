import { useState, useEffect, useRef, useCallback } from 'react';
import { RGA, OpEnvelope, CursorInfo } from '../crdt/rga';
import { WebSocketClient, ConnectionStatus } from '../network/websocket';
import { OfflineStorage } from '../network/offline';

export interface UseEditorOptions {
  docId: string;
  userName: string;
}

/** 时间线操作状态：未确认 / 已确认 / pending（等待依赖）/ 去重 */
export type OpLogStatus = 'unconfirmed' | 'confirmed' | 'pending' | 'duplicate';

export interface OpLogEntry {
  opId: string;
  actorId: string;
  seq: number;
  kind: 'insert' | 'delete';
  detail: string;
  status: OpLogStatus;
}

export interface ResolvedCursor {
  userName: string;
  position: number;
}

export interface Caret {
  pos: number;
  token: number;
}

export interface UseEditorReturn {
  text: string;
  rga: RGA | null;
  insertText: (text: string, position: number) => void;
  deleteRange: (start: number, end: number) => void;
  cursors: Map<string, ResolvedCursor>;
  connectedSites: Map<string, string>;
  connectionStatus: ConnectionStatus;
  pendingOpsCount: number;
  sendCursorPosition: (position: number) => void;
  opLog: OpLogEntry[];
  caret: Caret | null;
  siteId: string;
  stateHash: string;
}

const OP_LOG_CAP = 200;

export function useEditor({ docId, userName }: UseEditorOptions): UseEditorReturn {
  const [text, setText] = useState('');
  const [rga, setRga] = useState<RGA | null>(null);
  const [remoteCursors, setRemoteCursors] = useState<Map<string, CursorInfo>>(new Map());
  const [connectedSites, setConnectedSites] = useState<Map<string, string>>(new Map());
  const [connectionStatus, setConnectionStatus] = useState<ConnectionStatus>('disconnected');
  const [pendingOpsCount, setPendingOpsCount] = useState(0);
  const [opLog, setOpLog] = useState<OpLogEntry[]>([]);
  const [caret, setCaret] = useState<Caret | null>(null);
  const [stateHash, setStateHash] = useState('');

  const rgaRef = useRef<RGA | null>(null);
  const wsClientRef = useRef<WebSocketClient | null>(null);
  const storageRef = useRef<OfflineStorage | null>(null);
  const siteIdRef = useRef<string>('');
  const anchorIdRef = useRef<string | null>(null);
  const caretTokenRef = useRef(0);
  const statusRef = useRef<ConnectionStatus>('disconnected');
  const cursorThrottleRef = useRef<number | null>(null);

  useEffect(() => {
    const storage = new OfflineStorage(docId);
    storageRef.current = storage;

    const siteId = storage.getSiteId();
    siteIdRef.current = siteId;

    const engine = new RGA(siteId, docId);
    rgaRef.current = engine;
    setRga(engine);

    // 从本地快照恢复（含版本向量）；哈希损坏则丢弃
    const localSnapshot = storage.getSnapshot();
    if (localSnapshot) {
      try {
        engine.importSnapshot(localSnapshot);
      } catch (e) {
        console.error('Local snapshot invalid, rebuilding from server:', e);
        storage.setSnapshot(engine.exportSnapshot());
      }
    }
    setText(engine.getText());
    setStateHash(engine.getStateHash());

    const initialLog: OpLogEntry[] = storage.getPendingOps().map((op) => ({
      opId: op.opId,
      actorId: op.actorId,
      seq: op.seq,
      kind: op.payload.type,
      detail: op.payload.type === 'insert' ? op.payload.char : op.payload.targetId,
      status: 'unconfirmed' as OpLogStatus,
    }));
    setOpLog(initialLog.slice(-OP_LOG_CAP));
    setPendingOpsCount(storage.getPendingOps().length);

    const upsertLog = (entries: OpLogEntry[]) => {
      setOpLog((prev) => {
        const map = new Map(prev.map((e) => [e.opId, e]));
        entries.forEach((e) => map.set(e.opId, e));
        return [...map.values()].slice(-OP_LOG_CAP);
      });
    };

    const logEntryFor = (env: OpEnvelope, status: OpLogStatus): OpLogEntry => ({
      opId: env.opId,
      actorId: env.actorId,
      seq: env.seq,
      kind: env.payload.type,
      detail: env.payload.type === 'insert' ? env.payload.char : env.payload.targetId,
      status,
    });

    const persist = () => {
      storage.setSnapshot(engine.exportSnapshot());
      setStateHash(engine.getStateHash());
    };

    const refreshCaret = () => {
      caretTokenRef.current++;
      setCaret({ pos: engine.cursorPosition(anchorIdRef.current), token: caretTokenRef.current });
    };

    const sendUnconfirmed = () => {
      // 按 seq 顺序重发未确认操作；服务端按水位去重，只推进连续序号
      const pending = storage
        .getPendingOps()
        .sort((a, b) => a.seq - b.seq);
      for (const op of pending) {
        wsClient.sendOperation(op);
      }
    };

    const wsClient = new WebSocketClient(
      docId,
      siteId,
      userName,
      {
        onWelcome: (data) => {
          if (data.snapshot) {
            // 本地向量过期：以服务端快照为准重置，重放未确认本地操作
            try {
              engine.importSnapshot(data.snapshot);
            } catch (e) {
              console.error('Server snapshot hash mismatch, ignored:', e);
              return;
            }
            const unconfirmed = storage
              .getPendingOps()
              .filter((op) => !engine.has(op.opId))
              .sort((a, b) => a.seq - b.seq);
            unconfirmed.forEach((op) => engine.apply(op));
          }

          const releasedAll: string[] = [];
          data.ops.forEach((env) => {
            const result = engine.applyRemote(env);
            if (result.status === 'duplicate') {
              upsertLog([logEntryFor(env, 'duplicate')]);
            } else {
              upsertLog([logEntryFor(env, result.status === 'pending' ? 'pending' : 'confirmed')]);
            }
            releasedAll.push(...result.released);
          });
          if (releasedAll.length > 0) {
            upsertLog(
              releasedAll.map((opId) => {
                const env = data.ops.find((o) => o.opId === opId);
                return env
                  ? logEntryFor(env, 'confirmed')
                  : { opId, actorId: '', seq: 0, kind: 'insert' as const, detail: '', status: 'confirmed' as OpLogStatus };
              })
            );
          }

          setText(engine.getText());
          persist();
          refreshCaret();

          const cursorMap = new Map<string, CursorInfo>();
          data.cursors.forEach((c) => cursorMap.set(c.siteId, c));
          setRemoteCursors(cursorMap);

          const sites = new Map<string, string>();
          Object.entries(data.connectedSites).forEach(([id, name]) => sites.set(id, name));
          setConnectedSites(sites);

          wsClient.sendSync(engine.getVersion());
          sendUnconfirmed();
        },

        onOperation: (env) => {
          const result = engine.applyRemote(env);
          if (result.status === 'duplicate') {
            upsertLog([logEntryFor(env, 'duplicate')]);
          } else {
            upsertLog([logEntryFor(env, result.status === 'pending' ? 'pending' : 'confirmed')]);
            if (result.released.length > 1) {
              upsertLog([logEntryFor(env, 'confirmed')]);
            }
          }
          setText(engine.getText());
          persist();
          refreshCaret();
          wsClient.sendSync(engine.getVersion());
        },

        onOpAck: (ack) => {
          if (ack.status === 'ok' || ack.status === 'duplicate') {
            upsertLog([
              {
                opId: ack.opId,
                actorId: siteId,
                seq: ack.seq,
                kind: 'insert',
                detail: '',
                status: ack.status === 'ok' ? 'confirmed' : 'duplicate',
              },
            ]);
            storage.removePendingOps([ack.opId]);
            setPendingOpsCount(storage.getPendingOps().length);
          } else if (ack.status === 'out_of_order') {
            // 服务端只推进连续序号：从水位之后按序重发
            const watermark = ack.watermark ?? 0;
            storage
              .getPendingOps()
              .filter((op) => op.seq > watermark)
              .sort((a, b) => a.seq - b.seq)
              .forEach((op) => wsClient.sendOperation(op));
          } else {
            console.error('Invalid op rejected by server:', ack);
          }
          wsClient.sendSync(engine.getVersion());
        },

        onCursor: (cursor) => {
          setRemoteCursors((prev) => {
            const next = new Map(prev);
            next.set(cursor.siteId, cursor);
            return next;
          });
        },

        onSiteJoined: (data) => {
          setConnectedSites((prev) => new Map(prev).set(data.siteId, data.userName));
        },

        onSiteLeft: (data) => {
          setConnectedSites((prev) => {
            const next = new Map(prev);
            next.delete(data.siteId);
            return next;
          });
          setRemoteCursors((prev) => {
            const next = new Map(prev);
            next.delete(data.siteId);
            return next;
          });
        },

        onStatusChange: (status) => {
          statusRef.current = status;
          setConnectionStatus(status);
        },
      },
      () => engine.getVersion()
    );

    wsClient.connect();
    wsClientRef.current = wsClient;

    return () => {
      wsClient.disconnect();
      if (cursorThrottleRef.current) {
        window.clearTimeout(cursorThrottleRef.current);
      }
    };
  }, [docId, userName]);

  const insertText = useCallback((text: string, position: number) => {
    const engine = rgaRef.current;
    const wsClient = wsClientRef.current;
    const storage = storageRef.current;
    if (!engine || !wsClient || !storage) return;

    const ops = text.length === 1
      ? [engine.localInsert(text, position)]
      : engine.localInsertRange(text, position);

    storage.addPendingOps(ops);
    setPendingOpsCount(storage.getPendingOps().length);

    setOpLog((prev) => [
      ...prev,
      ...ops.map((op): OpLogEntry => ({
        opId: op.opId,
        actorId: op.actorId,
        seq: op.seq,
        kind: 'insert',
        detail: op.payload.type === 'insert' ? op.payload.char : '',
        status: 'unconfirmed',
      })),
    ].slice(-OP_LOG_CAP));

    if (statusRef.current === 'connected') {
      ops.forEach((op) => wsClient.sendOperation(op));
    }

    // 本地插入后光标落在最后一个新元素之后（元素 ID 锚定）
    const last = ops[ops.length - 1];
    if (last && last.payload.type === 'insert') {
      anchorIdRef.current = last.payload.nodeId;
    }
    setText(engine.getText());
    storage.setSnapshot(engine.exportSnapshot());
    setStateHash(engine.getStateHash());
    caretTokenRef.current++;
    setCaret({ pos: engine.cursorPosition(anchorIdRef.current), token: caretTokenRef.current });
  }, []);

  const deleteRange = useCallback((start: number, end: number) => {
    const engine = rgaRef.current;
    const wsClient = wsClientRef.current;
    const storage = storageRef.current;
    if (!engine || !wsClient || !storage || end <= start) return;

    const ops = engine.localDeleteRange(start, end);
    if (ops.length === 0) return;

    storage.addPendingOps(ops);
    setPendingOpsCount(storage.getPendingOps().length);

    setOpLog((prev) => [
      ...prev,
      ...ops.map((op): OpLogEntry => ({
        opId: op.opId,
        actorId: op.actorId,
        seq: op.seq,
        kind: 'delete',
        detail: op.payload.type === 'delete' ? op.payload.targetId : '',
        status: 'unconfirmed',
      })),
    ].slice(-OP_LOG_CAP));

    if (statusRef.current === 'connected') {
      // localDeleteRange 逆序生成，发送前按 seq 排序保证连续序号
      [...ops].sort((a, b) => a.seq - b.seq).forEach((op) => wsClient.sendOperation(op));
    }

    // 删除后光标锚定到删除点之前最近可见元素
    anchorIdRef.current = engine.anchorForPosition(start);
    setText(engine.getText());
    storage.setSnapshot(engine.exportSnapshot());
    setStateHash(engine.getStateHash());
    caretTokenRef.current++;
    setCaret({ pos: engine.cursorPosition(anchorIdRef.current), token: caretTokenRef.current });
  }, []);

  const sendCursorPosition = useCallback((position: number) => {
    const engine = rgaRef.current;
    const wsClient = wsClientRef.current;
    if (!engine || !wsClient) return;

    const anchor = engine.anchorForPosition(position);
    anchorIdRef.current = anchor;

    if (statusRef.current !== 'connected') return;
    if (cursorThrottleRef.current) {
      window.clearTimeout(cursorThrottleRef.current);
    }
    cursorThrottleRef.current = window.setTimeout(() => {
      wsClient.sendCursor(userName, anchor);
    }, 50);
  }, [userName]);

  // 远端光标：锚定元素 ID → 本地位置（目标被删则确定性左移）
  const cursors = new Map<string, ResolvedCursor>();
  remoteCursors.forEach((cursor, siteId) => {
    if (siteId === siteIdRef.current) return;
    cursors.set(siteId, {
      userName: cursor.userName,
      position: rgaRef.current?.cursorPosition(cursor.anchorId) ?? 0,
    });
  });

  return {
    text,
    rga,
    insertText,
    deleteRange,
    cursors,
    connectedSites,
    connectionStatus,
    pendingOpsCount,
    sendCursorPosition,
    opLog,
    caret,
    siteId: siteIdRef.current,
    stateHash,
  };
}
