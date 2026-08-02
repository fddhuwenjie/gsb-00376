import { Envelope } from '../crdt/envelope';

export type ConnectionStatus =
  | 'connecting'
  | 'connected'
  | 'disconnected'
  | 'reconnecting';

export interface SyncMessage {
  type: 'sync';
  mode: 'snapshot' | 'incremental';
  snapshot?: any;
  operations: Envelope[];
  versionVector: Record<string, number>;
  hash: string;
  watermark: Record<string, number>;
  epoch: number;
}

export interface AckMessage {
  type: 'ack';
  opId: string;
  status: 'applied' | 'duplicate';
  watermark: Record<string, number>;
}

export interface WSCallbacks {
  onSync?: (m: SyncMessage) => void;
  onOp?: (env: Envelope) => void;
  onAck?: (m: AckMessage) => void;
  onCursor?: (m: { actorId: string; userName: string; anchor: string | null }) => void;
  onPresence?: (actors: Record<string, string>) => void;
  onCompacted?: (m: any) => void;
  onStatus?: (s: ConnectionStatus) => void;
}

/**
 * WebSocket client enforcing a single active socket.
 *
 * Only one socket is ever open at a time (a reconnect closes the previous one
 * first).  Each opened socket is stamped with a client-side generation; when
 * the server hands back its ``epoch`` in the sync message we record it, and any
 * message that arrives on a socket that is no longer the active generation is
 * ignored.  This is what stops a straggling old connection from overwriting a
 * client that has already resynced.
 */
export class WebSocketClient {
  private ws: WebSocket | null = null;
  private status: ConnectionStatus = 'disconnected';
  private url: string;
  private reconnectAttempts = 0;
  private maxReconnectAttempts = 15;
  private reconnectTimer: number | null = null;
  private pingTimer: number | null = null;
  private generation = 0; // increments each connect(); identifies active socket
  private closedByUs = false;

  constructor(
    private docId: string,
    private actorId: string,
    private userName: string,
    private getVersionVector: () => Record<string, number>,
    private callbacks: WSCallbacks = {}
  ) {
    const protocol = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
    const isDev = import.meta.env.DEV;
    const host = isDev ? 'localhost:8000' : window.location.host;
    this.url = `${protocol}//${host}/ws/${docId}`;
  }

  getStatus(): ConnectionStatus {
    return this.status;
  }

  connect(): void {
    // Enforce single active socket: tear down any previous one first.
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
      if (myGen !== this.generation) return; // stale socket: ignore
      try {
        this.dispatch(JSON.parse(event.data));
      } catch {
        /* ignore malformed */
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
      /* onclose will follow */
    };
  }

  disconnect(): void {
    this.closedByUs = true;
    this.generation++; // invalidate any in-flight socket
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
        this.callbacks.onSync?.(data as SyncMessage);
        break;
      case 'op':
        this.callbacks.onOp?.(data.envelope as Envelope);
        break;
      case 'ack':
        this.callbacks.onAck?.(data as AckMessage);
        break;
      case 'cursor':
        this.callbacks.onCursor?.(data);
        break;
      case 'presence':
        this.callbacks.onPresence?.(data.actors || {});
        break;
      case 'compacted':
        this.callbacks.onCompacted?.(data);
        break;
      case 'pong':
        break;
    }
  }

  sendOp(env: Envelope): boolean {
    return this.sendRaw(this.ws, { type: 'op', envelope: env });
  }

  sendBatch(ops: Envelope[]): boolean {
    if (ops.length === 0) return true;
    return this.sendRaw(this.ws, { type: 'batch', operations: ops });
  }

  sendCursor(anchor: string | null): boolean {
    return this.sendRaw(this.ws, { type: 'cursor', anchor });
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
