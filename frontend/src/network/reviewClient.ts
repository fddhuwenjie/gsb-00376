import { Envelope } from '../crdt/envelope';

export type ConnectionStatus =
  | 'connecting'
  | 'connected'
  | 'disconnected'
  | 'reconnecting';

export interface ReviewSyncMessage {
  type: 'sync';
  operations: Envelope[];
  bodyText: string;
  comments: any[];
  suggestions: any[];
  versionVector: Record<string, number>;
  reviewHash: string;
  watermark: Record<string, number>;
  epoch: number;
}

export interface ReviewAckMessage {
  type: 'ack';
  results: Array<{ opId: string; status: 'applied' | 'duplicate' }>;
  watermark: Record<string, number>;
  reviewHash: string;
}

export interface ReviewCallbacks {
  onSync?: (m: ReviewSyncMessage) => void;
  onReview?: (operations: Envelope[]) => void;
  onAck?: (m: ReviewAckMessage) => void;
  onCompacted?: (m: any) => void;
  onPresence?: (actors: Record<string, string>) => void;
  onStatus?: (s: ConnectionStatus) => void;
}

/**
 * Review WebSocket client — same single-active-socket / epoch discipline as the
 * other clients; messages from a superseded generation are ignored.
 */
export class ReviewClient {
  private ws: WebSocket | null = null;
  private status: ConnectionStatus = 'disconnected';
  private url: string;
  private reconnectAttempts = 0;
  private maxReconnectAttempts = 15;
  private reconnectTimer: number | null = null;
  private pingTimer: number | null = null;
  private generation = 0;
  private closedByUs = false;

  constructor(
    private reviewId: string,
    private actorId: string,
    private userName: string,
    private getVersionVector: () => Record<string, number>,
    private callbacks: ReviewCallbacks = {}
  ) {
    const protocol = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
    const isDev = import.meta.env.DEV;
    const host = isDev ? 'localhost:8000' : window.location.host;
    this.url = `${protocol}//${host}/ws/review/${reviewId}`;
  }

  getStatus(): ConnectionStatus {
    return this.status;
  }

  connect(): void {
    if (this.ws) {
      try {
        this.ws.onclose = null;
        this.ws.onmessage = null;
        this.ws.close();
      } catch {
        /* ignore */
      }
      this.ws = null;
    }
    this.closedByUs = false;
    const myGen = ++this.generation;
    this.setStatus('connecting');

    let socket: WebSocket;
    try {
      socket = new WebSocket(this.url);
    } catch {
      this.scheduleReconnect();
      return;
    }
    this.ws = socket;

    socket.onopen = () => {
      if (myGen !== this.generation) {
        try { socket.close(); } catch { /* ignore */ }
        return;
      }
      this.reconnectAttempts = 0;
      this.setStatus('connected');
      this.sendRaw(socket, {
        type: 'hello',
        actorId: this.actorId,
        userName: this.userName,
        versionVector: this.getVersionVector(),
      });
      this.startPing(socket, myGen);
    };

    socket.onmessage = (event) => {
      if (myGen !== this.generation) return;
      try {
        this.dispatch(JSON.parse(event.data));
      } catch {
        /* ignore */
      }
    };

    socket.onclose = () => {
      if (myGen !== this.generation) return;
      this.stopPing();
      if (!this.closedByUs) {
        this.setStatus('disconnected');
        this.scheduleReconnect();
      }
    };

    socket.onerror = () => {
      /* onclose follows */
    };
  }

  disconnect(): void {
    this.closedByUs = true;
    this.generation++;
    if (this.reconnectTimer) {
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }
    this.stopPing();
    if (this.ws) {
      try { this.ws.close(); } catch { /* ignore */ }
      this.ws = null;
    }
    this.setStatus('disconnected');
  }

  private dispatch(data: any): void {
    switch (data.type) {
      case 'sync':
        this.callbacks.onSync?.(data as ReviewSyncMessage);
        break;
      case 'review':
        this.callbacks.onReview?.(data.operations as Envelope[]);
        break;
      case 'ack':
        this.callbacks.onAck?.(data as ReviewAckMessage);
        break;
      case 'compacted':
        this.callbacks.onCompacted?.(data);
        break;
      case 'presence':
        this.callbacks.onPresence?.(data.actors || {});
        break;
      case 'pong':
        break;
    }
  }

  /** Submit one or more review envelopes (comment / suggestion / status). */
  sendReview(operations: Envelope[]): boolean {
    if (operations.length === 0) return true;
    return this.sendRaw(this.ws, { type: 'review', operations });
  }

  requestCompaction(): boolean {
    return this.sendRaw(this.ws, { type: 'compact' });
  }

  private sendRaw(socket: WebSocket | null, data: any): boolean {
    if (!socket || socket.readyState !== WebSocket.OPEN) return false;
    try {
      socket.send(JSON.stringify(data));
      return true;
    } catch {
      return false;
    }
  }

  private setStatus(s: ConnectionStatus): void {
    if (this.status !== s) {
      this.status = s;
      this.callbacks.onStatus?.(s);
    }
  }

  private scheduleReconnect(): void {
    if (this.closedByUs) return;
    if (this.reconnectAttempts >= this.maxReconnectAttempts) {
      this.setStatus('disconnected');
      return;
    }
    this.reconnectAttempts++;
    this.setStatus('reconnecting');
    const delay = Math.min(1000 * Math.pow(1.5, this.reconnectAttempts - 1), 15000);
    this.reconnectTimer = window.setTimeout(() => this.connect(), delay);
  }

  private startPing(socket: WebSocket, myGen: number): void {
    this.stopPing();
    this.pingTimer = window.setInterval(() => {
      if (myGen === this.generation && socket.readyState === WebSocket.OPEN) {
        this.sendRaw(socket, { type: 'ping', t: Date.now() });
      }
    }, 25000);
  }

  private stopPing(): void {
    if (this.pingTimer) {
      clearInterval(this.pingTimer);
      this.pingTimer = null;
    }
  }
}
