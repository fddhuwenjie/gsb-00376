import { useState, useEffect, useRef, useCallback } from 'react';
import { RGA, OpEnvelope, CursorInfo, CommentState, SuggestionState } from '../crdt/rga';
import { TxManager, TxBuilder, RouteStatus } from '../crdt/tx';
import { WebSocketClient, ConnectionStatus } from '../network/websocket';
import { OfflineStorage } from '../network/offline';

export interface UseEditorOptions {
  docId: string;
  userName: string;
}

/** 时间线操作状态：未确认 / 已确认 / pending（等待依赖）/ 去重 */
export type OpLogStatus = 'unconfirmed' | 'confirmed' | 'pending' | 'duplicate';

export type OpLogKind =
  | 'insert'
  | 'delete'
  | 'set_title'
  | 'set_ref'
  | 'tx_cancel'
  | 'add_comment'
  | 'resolve_comment'
  | 'propose_suggestion'
  | 'accept_suggestion'
  | 'reject_suggestion';

export interface OpLogEntry {
  opId: string;
  actorId: string;
  seq: number;
  kind: OpLogKind;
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
  title: string;
  refs: Record<string, string | null>;
  rga: RGA | null;
  insertText: (text: string, position: number) => void;
  deleteRange: (start: number, end: number) => void;
  /** 一次命令原子修改正文/标题/引用关系（跨文档事务） */
  runTransaction: (recipe: (tx: TxBuilder) => void) => void;
  /** 取消事务（以取消标记替代成员发送） */
  cancelTransaction: (recipe: (tx: TxBuilder) => void) => void;
  cursors: Map<string, ResolvedCursor>;
  connectedSites: Map<string, string>;
  connectionStatus: ConnectionStatus;
  pendingOpsCount: number;
  sendCursorPosition: (position: number) => void;
  opLog: OpLogEntry[];
  caret: Caret | null;
  siteId: string;
  stateHash: string;
  /** 评论（锚点已解析为可见区间；orphaned 为派生态） */
  comments: CommentState[];
  /** 建议修改（pending/accepted/rejected） */
  suggestions: SuggestionState[];
  /** 对可见区间 [start, end) 添加评论（锚定端点元素 ID） */
  addComment: (start: number, end: number, text: string) => void;
  resolveComment: (commentId: string) => void;
  /** 对可见区间 [start, end) 提出替换建议 */
  proposeSuggestion: (start: number, end: number, replacement: string) => void;
  /** 接受建议：生成普通 CRDT 事务（并发/重复接受幂等） */
  acceptSuggestion: (suggestionId: string) => void;
  /** 拒绝建议：只改变建议状态，不动正文 */
  rejectSuggestion: (suggestionId: string) => void;
}

const OP_LOG_CAP = 200;

export function useEditor({ docId, userName }: UseEditorOptions): UseEditorReturn {
  const [text, setText] = useState('');
  const [title, setTitle] = useState('');
  const [refs, setRefs] = useState<Record<string, string | null>>({});
  const [rga, setRga] = useState<RGA | null>(null);
  const [remoteCursors, setRemoteCursors] = useState<Map<string, CursorInfo>>(new Map());
  const [connectedSites, setConnectedSites] = useState<Map<string, string>>(new Map());
  const [connectionStatus, setConnectionStatus] = useState<ConnectionStatus>('disconnected');
  const [pendingOpsCount, setPendingOpsCount] = useState(0);
  const [opLog, setOpLog] = useState<OpLogEntry[]>([]);
  const [caret, setCaret] = useState<Caret | null>(null);
  const [stateHash, setStateHash] = useState('');
  const [comments, setComments] = useState<CommentState[]>([]);
  const [suggestions, setSuggestions] = useState<SuggestionState[]>([]);

  const rgaRef = useRef<RGA | null>(null);
  const txmRef = useRef<TxManager | null>(null);
  const wsClientRef = useRef<WebSocketClient | null>(null);
  const storageRef = useRef<OfflineStorage | null>(null);
  const siteIdRef = useRef<string>('');
  const anchorIdRef = useRef<string | null>(null);
  const caretTokenRef = useRef(0);
  const statusRef = useRef<ConnectionStatus>('disconnected');
  const cursorThrottleRef = useRef<number | null>(null);
  const detailForRef = useRef<(env: OpEnvelope) => string>(() => '');

  useEffect(() => {
    const storage = new OfflineStorage(docId);
    storageRef.current = storage;

    const siteId = storage.getSiteId();
    siteIdRef.current = siteId;

    const engine = new RGA(siteId, docId);
    rgaRef.current = engine;
    setRga(engine);
    // 事务管理器：主文档共享引擎，跨文档成员路由到对应引擎
    const txm = new TxManager(siteId, (d) => (d === docId ? engine : new RGA(siteId, d)));
    txmRef.current = txm;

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
    setComments(engine.listComments());
    setSuggestions(engine.listSuggestions());

    const detailFor = (env: OpEnvelope): string => {
      const p = env.payload;
      switch (p.type) {
        case 'insert':
          return p.char;
        case 'delete':
          return p.targetId;
        case 'set_title':
          return `标题:${p.title}`;
        case 'set_ref':
          return `引用:${p.refId}→${p.targetDoc ?? '∅'}`;
        case 'tx_cancel':
          return `取消事务:${p.txId}`;
        case 'add_comment':
          return `评论:${p.text}`;
        case 'resolve_comment':
          return `解决评论:${p.commentId}`;
        case 'propose_suggestion':
          return `建议→${p.replacement}`;
        case 'accept_suggestion':
          return `接受建议:${p.suggestionId}`;
        case 'reject_suggestion':
          return `拒绝建议:${p.suggestionId}`;
      }
    };
    detailForRef.current = detailFor;

    const initialLog: OpLogEntry[] = storage.getPendingOps().map((op) => ({
      opId: op.opId,
      actorId: op.actorId,
      seq: op.seq,
      kind: op.payload.type,
      detail: detailFor(op),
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
      detail: detailFor(env),
      status,
    });

    const persist = () => {
      storage.setSnapshot(engine.exportSnapshot());
      setStateHash(engine.getStateHash());
    };

    const refreshDocState = () => {
      setText(engine.getText());
      setTitle(engine.getTitle());
      setRefs(engine.getRefs());
      setComments(engine.listComments());
      setSuggestions(engine.listSuggestions());
      persist();
    };

    const routeStatusToLog = (s: RouteStatus): OpLogStatus =>
      s === 'duplicate'
        ? 'duplicate'
        : s === 'applied' || s === 'tx_applied'
          ? 'confirmed'
          : 'pending';

    const routeRemote = (env: OpEnvelope) => {
      const result = txm.route(env);
      upsertLog([logEntryFor(env, routeStatusToLog(result.status))]);
      result.released.forEach((r) => {
        if (r.env.opId !== env.opId) {
          upsertLog([logEntryFor(r.env, r.effective ? 'confirmed' : 'duplicate')]);
        }
      });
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

          data.ops.forEach((env) => routeRemote(env));

          refreshDocState();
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
          routeRemote(env);
          refreshDocState();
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

  /** 提交多文档原子事务：正文/标题/引用关系一次命令生效 */
  const runTransaction = useCallback((recipe: (tx: TxBuilder) => void) => {
    const txm = txmRef.current;
    const engine = rgaRef.current;
    const wsClient = wsClientRef.current;
    const storage = storageRef.current;
    if (!txm || !engine || !wsClient || !storage) return;

    const builder = txm.beginTx();
    recipe(builder);
    if (builder.count === 0) return;

    const envs = txm.commitLocal(builder);
    storage.addPendingOps(envs);
    setPendingOpsCount(storage.getPendingOps().length);
    setOpLog((prev) => [
      ...prev,
      ...envs.map((env): OpLogEntry => ({
        opId: env.opId,
        actorId: env.actorId,
        seq: env.seq,
        kind: env.payload.type === 'delete' ? 'delete' : 'insert',
        detail:
          env.payload.type === 'insert'
            ? env.payload.char
            : env.payload.type === 'set_title'
              ? `标题:${env.payload.title}`
              : env.payload.type === 'set_ref'
                ? `引用:${env.payload.refId}→${env.payload.targetDoc ?? '∅'}`
                : env.payload.type === 'delete'
                  ? env.payload.targetId
                  : 'tx',
        status: 'unconfirmed',
      })),
    ].slice(-OP_LOG_CAP));

    if (statusRef.current === 'connected') {
      envs.forEach((env) => wsClient.sendOperation(env));
    }

    const last = envs[envs.length - 1];
    if (last.documentId === docId && last.payload.type === 'insert') {
      anchorIdRef.current = last.payload.nodeId;
    }
    setText(engine.getText());
    setTitle(engine.getTitle());
    setRefs(engine.getRefs());
    storage.setSnapshot(engine.exportSnapshot());
    setStateHash(engine.getStateHash());
    caretTokenRef.current++;
    setCaret({ pos: engine.cursorPosition(anchorIdRef.current), token: caretTokenRef.current });
  }, [docId]);

  /** 取消事务：以取消标记替代成员发送（成员从未产生，状态无任何变化） */
  const cancelTransaction = useCallback((recipe: (tx: TxBuilder) => void) => {
    const txm = txmRef.current;
    const engine = rgaRef.current;
    const wsClient = wsClientRef.current;
    const storage = storageRef.current;
    if (!txm || !engine || !wsClient || !storage) return;

    const builder = txm.beginTx();
    recipe(builder);
    if (builder.count === 0) return;

    const marker = txm.commitCancelLocal(builder, docId);
    storage.addPendingOps([marker]);
    setPendingOpsCount(storage.getPendingOps().length);
    setOpLog((prev) => [
      ...prev,
      {
        opId: marker.opId,
        actorId: marker.actorId,
        seq: marker.seq,
        kind: 'delete' as const,
        detail: `取消事务:${builder.id}`,
        status: 'unconfirmed' as OpLogStatus,
      },
    ].slice(-OP_LOG_CAP));

    if (statusRef.current === 'connected') {
      wsClient.sendOperation(marker);
    }
    storage.setSnapshot(engine.exportSnapshot());
    setStateHash(engine.getStateHash());
  }, [docId]);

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

  /**
   * 评论/建议公共发送路径：登记未确认 + 时间线 + 发送 + 刷新。
   * 本地操作已即时生效（含派生的评论/建议状态与锚点解析）。
   */
  const shipOps = useCallback((ops: (OpEnvelope | null)[]) => {
    const envs = ops.filter((e): e is OpEnvelope => e !== null);
    const engine = rgaRef.current;
    const wsClient = wsClientRef.current;
    const storage = storageRef.current;
    if (!engine || !wsClient || !storage || envs.length === 0) return;

    storage.addPendingOps(envs);
    setPendingOpsCount(storage.getPendingOps().length);
    setOpLog((prev) => [
      ...prev,
      ...envs.map((op): OpLogEntry => ({
        opId: op.opId,
        actorId: op.actorId,
        seq: op.seq,
        kind: op.payload.type,
        detail: detailForRef.current(op),
        status: 'unconfirmed',
      })),
    ].slice(-OP_LOG_CAP));

    if (statusRef.current === 'connected') {
      [...envs].sort((a, b) => a.seq - b.seq).forEach((op) => wsClient.sendOperation(op));
    }

    setText(engine.getText());
    setComments(engine.listComments());
    setSuggestions(engine.listSuggestions());
    storage.setSnapshot(engine.exportSnapshot());
    setStateHash(engine.getStateHash());
  }, []);

  /** 可见区间 [start, end) → 锚点端点元素 ID（端点删除后由 redirect/邻居确定性解析） */
  const anchorsForRange = (start: number, end: number): [string | null, string | null] | null => {
    const engine = rgaRef.current;
    if (!engine) return null;
    const visible = engine.getVisibleNodes();
    if (visible.length === 0) return null;
    const s = Math.max(0, Math.min(start, visible.length - 1));
    const e = Math.max(s, Math.min(end - 1, visible.length - 1));
    return [visible[s].id, visible[e].id];
  };

  const addComment = useCallback((start: number, end: number, text: string) => {
    const engine = rgaRef.current;
    if (!engine || !text.trim()) return;
    const range = anchorsForRange(start, end);
    if (!range) return;
    shipOps([engine.localAddComment(range[0], range[1], text.trim())]);
  }, [shipOps]);

  const resolveComment = useCallback((commentId: string) => {
    const engine = rgaRef.current;
    if (!engine) return;
    shipOps([engine.localResolveComment(commentId)]);
  }, [shipOps]);

  const proposeSuggestion = useCallback((start: number, end: number, replacement: string) => {
    const engine = rgaRef.current;
    if (!engine || !replacement) return;
    const range = anchorsForRange(start, end);
    if (!range) return;
    shipOps([engine.localPropose(range[0], range[1], replacement)]);
  }, [shipOps]);

  const acceptSuggestion = useCallback((suggestionId: string) => {
    const txm = txmRef.current;
    if (!txm) return;
    shipOps(txm.acceptSuggestionLocal(docId, suggestionId) ?? []);
  }, [docId, shipOps]);

  const rejectSuggestion = useCallback((suggestionId: string) => {
    const engine = rgaRef.current;
    if (!engine) return;
    shipOps([engine.localReject(suggestionId)]);
  }, [shipOps]);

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
    title,
    refs,
    rga,
    insertText,
    deleteRange,
    runTransaction,
    cancelTransaction,
    cursors,
    connectedSites,
    connectionStatus,
    pendingOpsCount,
    sendCursorPosition,
    opLog,
    caret,
    siteId: siteIdRef.current,
    stateHash,
    comments,
    suggestions,
    addComment,
    resolveComment,
    proposeSuggestion,
    acceptSuggestion,
    rejectSuggestion,
  };
}
