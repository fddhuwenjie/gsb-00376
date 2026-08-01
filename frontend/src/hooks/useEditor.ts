import { useState, useEffect, useRef, useCallback } from 'react';
import { RGA, Operation, CursorInfo, nodeIdToString } from '../crdt/rga';
import { WebSocketClient, ConnectionStatus } from '../network/websocket';
import { OfflineStorage } from '../network/offline';
import { getApiUrl } from '../config/api';

export interface UseEditorOptions {
  docId: string;
  userName: string;
}

export interface UseEditorReturn {
  text: string;
  rga: RGA | null;
  insertText: (text: string, position: number) => void;
  deleteRange: (start: number, end: number) => void;
  cursors: Map<string, CursorInfo>;
  connectedSites: Map<string, string>;
  connectionStatus: ConnectionStatus;
  pendingOpsCount: number;
  sendCursorPosition: (position: number, selectionStart?: number, selectionEnd?: number) => void;
  historyText: string | null;
  isReplaying: boolean;
  startReplay: (timestamp: string) => Promise<void>;
  stopReplay: () => void;
  getAllOperations: () => Operation[];
  siteId: string;
}

export function useEditor({ docId, userName }: UseEditorOptions): UseEditorReturn {
  const [text, setText] = useState('');
  const [rga, setRga] = useState<RGA | null>(null);
  const [cursors, setCursors] = useState<Map<string, CursorInfo>>(new Map());
  const [connectedSites, setConnectedSites] = useState<Map<string, string>>(new Map());
  const [connectionStatus, setConnectionStatus] = useState<ConnectionStatus>('disconnected');
  const [pendingOpsCount, setPendingOpsCount] = useState(0);
  const [historyText, setHistoryText] = useState<string | null>(null);
  const [isReplaying, setIsReplaying] = useState(false);

  const rgaRef = useRef<RGA | null>(null);
  const wsClientRef = useRef<WebSocketClient | null>(null);
  const storageRef = useRef<OfflineStorage | null>(null);
  const siteIdRef = useRef<string>('');
  const allOpsRef = useRef<Operation[]>([]);
  const cursorThrottleRef = useRef<number | null>(null);
  const lastCursorSentRef = useRef<{ position: number; selectionStart?: number; selectionEnd?: number } | null>(null);

  useEffect(() => {
    const storage = new OfflineStorage(docId);
    storageRef.current = storage;

    const siteId = storage.getSiteId();
    siteIdRef.current = siteId;

    const initialClock = storage.getClock();
    const rgaInstance = new RGA(siteId);
    if (initialClock > 0) {
      rgaInstance.setClock(initialClock);
    }
    rgaRef.current = rgaInstance;
    setRga(rgaInstance);

    const localOps = storage.getLocalOps();
    localOps.forEach(op => {
      rgaInstance.applyRemoteOp(op);
    });
    setText(rgaInstance.getText());
    setPendingOpsCount(storage.getPendingOps().length);

    const wsClient = new WebSocketClient(docId, siteId, userName, {
      onWelcome: (data) => {
        data.operations.forEach(op => {
          rgaInstance.applyRemoteOp(op);
          allOpsRef.current.push(op);
        });

        const pendingOps = storage.getPendingOps();
        pendingOps.forEach(op => {
          rgaInstance.applyRemoteOp(op);
        });

        setText(rgaInstance.getText());
        storage.setClock(rgaInstance.getClock());
        storage.setLastSyncTime(new Date().toISOString());

        data.cursors.forEach(cursor => {
          setCursors(prev => {
            const next = new Map(prev);
            next.set(cursor.siteId, cursor);
            return next;
          });
        });

        const sites = new Map<string, string>();
        Object.entries(data.connectedSites).forEach(([id, name]) => sites.set(id, name));
        setConnectedSites(sites);

        const opsToSend = storage.getPendingOps();
        if (opsToSend.length > 0) {
          wsClient.sendBatchOperations(opsToSend);
        }
      },

      onOperation: (op) => {
        rgaInstance.applyRemoteOp(op);
        allOpsRef.current.push(op);
        setText(rgaInstance.getText());
        storage.setClock(rgaInstance.getClock());
        storage.addLocalOp(op);
        storage.setLastSyncTime(op.timestamp || new Date().toISOString());
      },

      onCursor: (cursor) => {
        setCursors(prev => {
          const next = new Map(prev);
          next.set(cursor.siteId, cursor);
          return next;
        });
      },

      onSiteJoined: (data) => {
        setConnectedSites(prev => {
          const next = new Map(prev);
          next.set(data.siteId, data.userName);
          return next;
        });
      },

      onSiteLeft: (data) => {
        setConnectedSites(prev => {
          const next = new Map(prev);
          next.delete(data.siteId);
          return next;
        });
        setCursors(prev => {
          const next = new Map(prev);
          next.delete(data.siteId);
          return next;
        });
      },

      onBatchAck: (data) => {
        const ackClocks = data.results.filter(r => r.status === 'ok' || r.status === 'duplicate').map(r => r.clock);
        storage.removePendingOps(ackClocks);
        setPendingOpsCount(storage.getPendingOps().length);
      },

      onOpAck: (data) => {
        if (data.status === 'ok' || data.status === 'duplicate') {
          storage.removePendingOps([data.clock]);
          setPendingOpsCount(storage.getPendingOps().length);
        }
      },

      onStatusChange: (status) => {
        setConnectionStatus(status);
        if (status === 'connected') {
          const pendingOps = storage.getPendingOps();
          setPendingOpsCount(pendingOps.length);
        }
      }
    });

    const lastSync = storage.getLastSyncTime();
    if (lastSync) {
      wsClient.setLastSyncTime(lastSync);
    }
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
    const rga = rgaRef.current;
    const wsClient = wsClientRef.current;
    const storage = storageRef.current;
    if (!rga || !wsClient || !storage) return;

    let ops: Operation[];
    if (text.length === 1) {
      const op = rga.localInsert(text, position);
      ops = [op];
    } else {
      ops = rga.localInsertRange(text, position);
    }

    setText(rga.getText());
    storage.setClock(rga.getClock());

    ops.forEach(op => {
      storage.addLocalOp(op);
      storage.addPendingOp(op);
    });

    setPendingOpsCount(storage.getPendingOps().length);

    if (connectionStatus === 'connected') {
      wsClient.sendBatchOperations(ops);
    }
  }, [connectionStatus]);

  const deleteRange = useCallback((start: number, end: number) => {
    const rga = rgaRef.current;
    const wsClient = wsClientRef.current;
    const storage = storageRef.current;
    if (!rga || !wsClient || !storage) return;

    const ops = rga.localDeleteRange(start, end);
    if (ops.length === 0) return;

    setText(rga.getText());
    storage.setClock(rga.getClock());

    ops.forEach(op => {
      storage.addLocalOp(op);
      storage.addPendingOp(op);
    });

    setPendingOpsCount(storage.getPendingOps().length);

    if (connectionStatus === 'connected') {
      wsClient.sendBatchOperations(ops);
    }
  }, [connectionStatus]);

  const sendCursorPosition = useCallback((position: number, selectionStart?: number, selectionEnd?: number) => {
    const wsClient = wsClientRef.current;
    if (!wsClient || connectionStatus !== 'connected') return;

    const last = lastCursorSentRef.current;
    if (last && last.position === position && last.selectionStart === selectionStart && last.selectionEnd === selectionEnd) {
      return;
    }

    if (cursorThrottleRef.current) {
      window.clearTimeout(cursorThrottleRef.current);
    }

    cursorThrottleRef.current = window.setTimeout(() => {
      wsClient.sendCursor({
        siteId: siteIdRef.current,
        userName,
        cursorPosition: position,
        selectionStart,
        selectionEnd
      });
      lastCursorSentRef.current = { position, selectionStart, selectionEnd };
    }, 50);
  }, [connectionStatus, docId, userName]);

  const startReplay = useCallback(async (timestamp: string) => {
    const rga = rgaRef.current;
    if (!rga) return;

    setIsReplaying(true);

    try {
      const response = await fetch(getApiUrl(`/api/docs/${docId}/history?until=${encodeURIComponent(timestamp)}`));
      const data = await response.json();

      const replayRga = new RGA(siteIdRef.current);
      data.operations.forEach((op: Operation) => {
        replayRga.applyRemoteOp(op);
      });

      setHistoryText(replayRga.getText());
    } catch (e) {
      console.error('Failed to load history:', e);
      setIsReplaying(false);
    }
  }, [docId]);

  const stopReplay = useCallback(() => {
    setIsReplaying(false);
    setHistoryText(null);
  }, []);

  const getAllOperations = useCallback((): Operation[] => {
    return [...allOpsRef.current];
  }, []);

  return {
    text: isReplaying && historyText !== null ? historyText : text,
    rga,
    insertText,
    deleteRange,
    cursors,
    connectedSites,
    connectionStatus,
    pendingOpsCount,
    sendCursorPosition,
    historyText,
    isReplaying,
    startReplay,
    stopReplay,
    getAllOperations,
    siteId: siteIdRef.current
  };
}
