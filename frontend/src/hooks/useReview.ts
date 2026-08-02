import { useCallback, useEffect, useRef, useState } from 'react';
import { ReviewWorkspace, CommentView, SuggestionView } from '../crdt/review';
import {
  Envelope,
  makeComment,
  makeInsert,
  makeSuggestion,
  makeSuggestionStatus,
  makeCommentStatus,
} from '../crdt/envelope';
import {
  ConnectionStatus,
  ReviewAckMessage,
  ReviewClient,
  ReviewSyncMessage,
} from '../network/reviewClient';

export type { ConnectionStatus } from '../network/reviewClient';

const STORAGE_PREFIX = 'crdt_review_';

interface PersistedReview {
  actorId: string;
  seq: number;
  unconfirmed: Record<string, Envelope>;
}

export interface UseReviewReturn {
  bodyText: string;
  bodyElements: Array<{ id: string; char: string; visible: boolean }>;
  comments: CommentView[];
  suggestions: SuggestionView[];
  connectionStatus: ConnectionStatus;
  connectedActors: Map<string, string>;
  reviewHash: string;
  versionVector: Record<string, number>;
  addComment: (anchorStart: string, anchorEnd: string, body: string) => void;
  addSuggestion: (anchorStart: string, anchorEnd: string, replacement: string) => void;
  acceptSuggestion: (suggestionId: string) => void;
  rejectSuggestion: (suggestionId: string) => void;
  resolveComment: (commentId: string) => void;
  seedBody: (text: string) => void;
  actorId: string;
}

export function useReview(reviewId: string, userName: string): UseReviewReturn {
  const [bodyText, setBodyText] = useState('');
  const [bodyElements, setBodyElements] = useState<
    Array<{ id: string; char: string; visible: boolean }>
  >([]);
  const [comments, setComments] = useState<CommentView[]>([]);
  const [suggestions, setSuggestions] = useState<SuggestionView[]>([]);
  const [connectionStatus, setConnectionStatus] = useState<ConnectionStatus>('disconnected');
  const [connectedActors, setConnectedActors] = useState<Map<string, string>>(new Map());
  const [reviewHash, setReviewHash] = useState('');
  const [versionVector, setVersionVector] = useState<Record<string, number>>({});

  const rwRef = useRef<ReviewWorkspace>(new ReviewWorkspace('body'));
  const clientRef = useRef<ReviewClient | null>(null);
  const actorIdRef = useRef<string>('');
  const storageKey = `${STORAGE_PREFIX}${reviewId}`;

  const read = useCallback((): PersistedReview => {
    try {
      const raw = localStorage.getItem(storageKey);
      if (raw) return JSON.parse(raw);
    } catch {
      /* ignore */
    }
    return { actorId: '', seq: 0, unconfirmed: {} };
  }, [storageKey]);

  const write = useCallback(
    (s: PersistedReview) => {
      try {
        localStorage.setItem(storageKey, JSON.stringify(s));
      } catch {
        /* ignore */
      }
    },
    [storageKey]
  );

  const nextSeq = useCallback((): number => {
    const s = read();
    s.seq = (s.seq || 0) + 1;
    write(s);
    return s.seq;
  }, [read, write]);

  const refresh = useCallback(() => {
    const rw = rwRef.current;
    setBodyText(rw.bodyText());
    setBodyElements(rw.bodyElements());
    setComments(rw.comments());
    setSuggestions(rw.suggestions());
    setReviewHash(rw.reviewHash());
    setVersionVector(rw.versionVector());
  }, []);

  useEffect(() => {
    const s = read();
    if (!s.actorId) {
      s.actorId = `actor_${Math.random().toString(36).slice(2, 8)}${Date.now().toString(36)}`;
      write(s);
    }
    actorIdRef.current = s.actorId;

    const rw = new ReviewWorkspace('body');
    rwRef.current = rw;
    // Re-apply unconfirmed local ops so offline comments/suggestions survive.
    for (const env of Object.values(s.unconfirmed)) rw.add(env);
    refresh();

    const client = new ReviewClient(
      reviewId,
      s.actorId,
      userName,
      () => rwRef.current.versionVector(),
      {
        onSync: (m: ReviewSyncMessage) => {
          for (const env of m.operations) rwRef.current.add(env);
          // replay still-unconfirmed local ops (opId dedup makes this safe)
          const st = read();
          const unconfirmed = Object.values(st.unconfirmed);
          for (const env of unconfirmed) rwRef.current.add(env);
          refresh();
          if (unconfirmed.length > 0) client.sendReview(unconfirmed);
        },
        onReview: (operations: Envelope[]) => {
          for (const env of operations) rwRef.current.add(env);
          refresh();
        },
        onAck: (m: ReviewAckMessage) => {
          const st = read();
          for (const r of m.results) delete st.unconfirmed[r.opId];
          write(st);
          refresh();
        },
        onCompacted: () => refresh(),
        onPresence: (actors) => {
          const map = new Map<string, string>();
          Object.entries(actors).forEach(([id, name]) => map.set(id, name));
          setConnectedActors(map);
        },
        onStatus: (stx) => setConnectionStatus(stx),
      }
    );
    client.connect();
    clientRef.current = client;

    return () => {
      client.disconnect();
    };
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [reviewId, userName]);

  const submit = useCallback(
    (env: Envelope) => {
      const st = read();
      st.unconfirmed[env.opId] = env;
      write(st);
      rwRef.current.add(env);
      refresh();
      const client = clientRef.current;
      if (client && client.getStatus() === 'connected') {
        client.sendReview([env]);
      }
    },
    [read, write, refresh]
  );

  const addComment = useCallback(
    (anchorStart: string, anchorEnd: string, body: string) => {
      const id = `${actorIdRef.current}:cm:${Date.now().toString(36)}`;
      submit(makeComment('body', actorIdRef.current, nextSeq(), id, anchorStart, anchorEnd, body));
    },
    [nextSeq, submit]
  );

  const addSuggestion = useCallback(
    (anchorStart: string, anchorEnd: string, replacement: string) => {
      const id = `${actorIdRef.current}:sg:${Date.now().toString(36)}`;
      submit(
        makeSuggestion('body', actorIdRef.current, nextSeq(), id, anchorStart, anchorEnd, replacement)
      );
    },
    [nextSeq, submit]
  );

  const acceptSuggestion = useCallback(
    (suggestionId: string) => {
      submit(makeSuggestionStatus('body', actorIdRef.current, nextSeq(), suggestionId, 'accepted'));
    },
    [nextSeq, submit]
  );

  const rejectSuggestion = useCallback(
    (suggestionId: string) => {
      submit(makeSuggestionStatus('body', actorIdRef.current, nextSeq(), suggestionId, 'rejected'));
    },
    [nextSeq, submit]
  );

  const resolveComment = useCallback(
    (commentId: string) => {
      submit(makeCommentStatus('body', actorIdRef.current, nextSeq(), commentId, 'resolved'));
    },
    [nextSeq, submit]
  );

  const seedBody = useCallback(
    (text: string) => {
      // Append text to the body as chained inserts after the current last elem.
      const rw = rwRef.current;
      const els = rw.bodyElements();
      let origin: string | null = els.length ? els[els.length - 1].id : null;
      for (const ch of text) {
        const env = makeInsert('body', actorIdRef.current, nextSeq(), ch, origin);
        origin = env.opId;
        submit(env);
      }
    },
    [nextSeq, submit]
  );

  return {
    bodyText,
    bodyElements,
    comments,
    suggestions,
    connectionStatus,
    connectedActors,
    reviewHash,
    versionVector,
    addComment,
    addSuggestion,
    acceptSuggestion,
    rejectSuggestion,
    resolveComment,
    seedBody,
    actorId: actorIdRef.current,
  };
}
