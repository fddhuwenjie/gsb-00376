import { useCallback, useEffect, useRef, useState } from 'react';
import { Workspace } from '../crdt/workspace';
import {
  Envelope,
  linkTransaction,
  makeInsert,
  makeReference,
} from '../crdt/envelope';
import {
  ConnectionStatus,
  WorkspaceClient,
  WsAckMessage,
  WsSyncMessage,
} from '../network/workspaceClient';

export type { ConnectionStatus } from '../network/workspaceClient';

const STORAGE_PREFIX = 'crdt_workspace_';

interface PersistedWs {
  actorId: string;
  seq: number;
}

export interface AtomicCommandInput {
  bodyDocId: string;
  bodyText: string;
  titleDocId: string;
  titleText: string;
  referenceLabel?: string;
}

export interface UseWorkspaceReturn {
  documents: Record<string, string>;
  references: any[];
  connectionStatus: ConnectionStatus;
  connectedActors: Map<string, string>;
  documentSetHash: string;
  transactionHashes: Record<string, string>;
  pendingTransactions: string[];
  committedCount: number;
  submitAtomicCommand: (input: AtomicCommandInput) => string;
  cancelTransaction: (transactionId: string) => void;
  actorId: string;
}

export function useWorkspace(
  workspaceId: string,
  userName: string
): UseWorkspaceReturn {
  const [documents, setDocuments] = useState<Record<string, string>>({});
  const [references, setReferences] = useState<any[]>([]);
  const [connectionStatus, setConnectionStatus] =
    useState<ConnectionStatus>('disconnected');
  const [connectedActors, setConnectedActors] = useState<Map<string, string>>(new Map());
  const [documentSetHash, setDocumentSetHash] = useState('');
  const [transactionHashes, setTransactionHashes] = useState<Record<string, string>>({});
  const [pendingTransactions, setPendingTransactions] = useState<string[]>([]);
  const [committedCount, setCommittedCount] = useState(0);

  const wsRef = useRef<Workspace>(new Workspace());
  const clientRef = useRef<WorkspaceClient | null>(null);
  const actorIdRef = useRef<string>('');

  const storageKey = `${STORAGE_PREFIX}${workspaceId}`;

  const readState = useCallback((): PersistedWs => {
    try {
      const raw = localStorage.getItem(storageKey);
      if (raw) return JSON.parse(raw);
    } catch {
      /* ignore */
    }
    return { actorId: '', seq: 0 };
  }, [storageKey]);

  const writeState = useCallback(
    (s: PersistedWs) => {
      try {
        localStorage.setItem(storageKey, JSON.stringify(s));
      } catch {
        /* ignore */
      }
    },
    [storageKey]
  );

  const nextSeq = useCallback((): number => {
    const s = readState();
    s.seq = (s.seq || 0) + 1;
    writeState(s);
    return s.seq;
  }, [readState, writeState]);

  const refresh = useCallback(() => {
    const ws = wsRef.current;
    setDocuments(ws.documentTexts());
    setReferences(ws.references());
    setDocumentSetHash(ws.documentSetHash());
    setTransactionHashes(ws.allTransactionHashes());
    setPendingTransactions(ws.pendingTransactions());
    setCommittedCount(ws.committedTransactions().size);
  }, []);

  useEffect(() => {
    const s = readState();
    if (!s.actorId) {
      s.actorId = `actor_${Math.random().toString(36).slice(2, 8)}${Date.now().toString(36)}`;
      writeState(s);
    }
    actorIdRef.current = s.actorId;

    const ws = new Workspace();
    wsRef.current = ws;
    refresh();

    const client = new WorkspaceClient(
      workspaceId,
      s.actorId,
      userName,
      () => wsRef.current.versionVector(),
      {
        onSync: (m: WsSyncMessage) => {
          for (const env of m.operations) wsRef.current.add(env);
          for (const txid of m.cancellations) wsRef.current.cancel(txid);
          refresh();
        },
        onTxn: (operations: Envelope[]) => {
          for (const env of operations) wsRef.current.add(env);
          refresh();
        },
        onTxnCancelled: (m) => {
          wsRef.current.cancel(m.transactionId);
          refresh();
        },
        onAck: (_m: WsAckMessage) => {
          refresh();
        },
        onPresence: (actors) => {
          const map = new Map<string, string>();
          Object.entries(actors).forEach(([id, name]) => map.set(id, name));
          setConnectedActors(map);
        },
        onStatus: (st) => setConnectionStatus(st),
      }
    );
    client.connect();
    clientRef.current = client;

    return () => {
      client.disconnect();
    };
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [workspaceId, userName]);

  const submitAtomicCommand = useCallback(
    (input: AtomicCommandInput): string => {
      const ws = wsRef.current;
      const actorId = actorIdRef.current;
      const members: Envelope[] = [];

      // Body text (chained inserts).
      let origin: string | null = null;
      for (const ch of input.bodyText) {
        const env = makeInsert(input.bodyDocId, actorId, nextSeq(), ch, origin);
        members.push(env);
        origin = env.opId;
      }
      // Title text (chained inserts), remembering the first title element so the
      // reference can anchor to it.
      let titleOrigin: string | null = null;
      let titleAnchor: string | null = null;
      for (const ch of input.titleText) {
        const env = makeInsert(input.titleDocId, actorId, nextSeq(), ch, titleOrigin);
        members.push(env);
        if (titleAnchor === null) titleAnchor = env.opId;
        titleOrigin = env.opId;
      }
      // Cross-document reference: body -> title, anchored at the title's start.
      const ref = makeReference(
        input.bodyDocId,
        actorId,
        nextSeq(),
        input.titleDocId,
        titleAnchor,
        input.referenceLabel || 'references'
      );
      members.push(ref);

      const transactionId = `${actorId}:tx:${Date.now().toString(36)}`;
      linkTransaction(transactionId, members);

      for (const env of members) ws.add(env);
      refresh();

      const client = clientRef.current;
      if (client && client.getStatus() === 'connected') {
        client.sendTransaction(members);
      }
      return transactionId;
    },
    [nextSeq, refresh]
  );

  const cancelTransaction = useCallback(
    (transactionId: string) => {
      wsRef.current.cancel(transactionId);
      refresh();
      clientRef.current?.cancelTransaction(transactionId);
    },
    [refresh]
  );

  return {
    documents,
    references,
    connectionStatus,
    connectedActors,
    documentSetHash,
    transactionHashes,
    pendingTransactions,
    committedCount,
    submitAtomicCommand,
    cancelTransaction,
    actorId: actorIdRef.current,
  };
}
