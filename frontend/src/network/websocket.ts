import { Envelope } from '../crdt/rga';

export type ConnectionStatus =
  | 'connecting' | 'connected' | 'disconnected' | 'reconnecting';

export interface RemoteCursor {
  actorId: string;
  userName: string;
  anchor: string | null;
  anchorDir: 1 | -1;
  selAnchor: string | null;
  selAnchorDir: 1 | -1;
}

export interface WelcomeData {
  documentId: string;
  actorId: string;
  epoch: number;
  versionVector: Record<string, number>;
  operations: Envelope[];
  snapshot?: {
    documentId: string;
    versionVector: Record<string, number>;
    baseVersionVector: Record<string, number>;
    rga: any;
    visibleHash: string;
    structureHash: string;
  };
  cursors: RemoteCursor[];
  connectedSites: Record<string, string>;
}

export interface WSCallbacks {
  onWelcome?: (data: WelcomeData) => void;
  onOperation?: (env: Envelope) => void;
  onCursor?: (cursor: RemoteCursor) => void;
  onSiteJoined?: (data: { actorId: string; userName: string }) => void;
  onSiteLeft?: (data: { actorId: string }) => void;
  onOpAck?: (ack: { opId: string; status: string; watermark: number; epoch: number }) => void;
  onStatusChange?: (status: ConnectionStatus) => void;
  onError?: (error: Event) => void;
}

/**
 * Exactly one active socket per document at any time. Every connection is
 * tagged with an increasing ``epoch``. Any message received from an old
 * connection is ignored so that late arrivals can never overwrite a newer
 * snapshot or document state.
 */
export class WebSocketClient {
  private ws: WebSocket | null = null;
  private docId: string;
  private actorId: string;
  private userName: string;
  private callbacks: WSCallbacks;
  private status: ConnectionStatus = 'disconnected';
  private reconnectAttempts = 0;
  private maxReconnectAttempts = 20;
  private reconnectDelay = 500;
  private reconnectTimer: number | null = null;
  private pingTimer: number | null = null;
  private ackTimer: number | null = null;
  private epoch = 0;
  private currentConnectionId = 0;
  private url: string;
  private clientVV: () => Record<string, number>;

  constructor(
    docId: string,
    actorId: string,
    userName: string,
    clientVV: () => Record<string, number>,
    callbacks: WSCallbacks = {},
  ) {
    this.docId = docId;
    this.actorId = actorId;
    this.userName = userName;
    this.clientVV = clientVV;
    this.callbacks = callbacks;
    const protocol = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
    const host = import.meta.env.DEV ? 'localhost:8000' : window.location.host;
    this.url = `${protocol}//${host}/ws/${docId}`;
  }

  getStatus(): ConnectionStatus { return this.status; }
  getEpoch(): number { return this.epoch; }

  connect(): void {
    if (this.ws && (this.status === 'connected' || this.status === 'connecting')) {
      return;
    }
    this.setStatus('connecting');
    try {
      this.ws = new WebSocket(this.url);
    } catch (e) {
      this.handleError(e as Event);
      return;
    }
    const connId = ++this.currentConnectionId;
    this.ws.onopen = () => this.handleOpen(connId);
    this.ws.onmessage = (ev) => this.handleMessage(connId, ev);
    this.ws.onclose = (ev) => this.handleClose(connId, ev);
    this.ws.onerror = (ev) => this.handleError(ev);
  }

  disconnect(): void {
    if (this.reconnectTimer) { clearTimeout(this.reconnectTimer); this.reconnectTimer = null; }
    if (this.pingTimer) { clearInterval(this.pingTimer); this.pingTimer = null; }
    if (this.ackTimer) { clearInterval(this.ackTimer); this.ackTimer = null; }
    if (this.ws) {
      try { this.ws.close(); } catch { /* noop */ }
      this.ws = null;
    }
    this.setStatus('disconnected');
    this.reconnectAttempts = 0;
  }

  private setStatus(status: ConnectionStatus): void {
    if (this.status !== status) {
      this.status = status;
      this.callbacks.onStatusChange?.(status);
    }
  }

  private handleOpen(connId: number): void {
    if (connId !== this.currentConnectionId) return;
    this.reconnectAttempts = 0;
    this.reconnectDelay = 500;
    this.setStatus('connected');
    this.sendRaw({
      type: 'hello',
      actorId: this.actorId,
      userName: this.userName,
      documentId: this.docId,
      versionVector: this.clientVV(),
    });
    this.startPing();
    this.startAckLoop();
  }

  private handleMessage(connId: number, event: MessageEvent): void {
    if (connId !== this.currentConnectionId) return; // stale connection
    let data: any;
    try { data = JSON.parse(event.data); } catch { return; }

    if (data.epoch !== undefined && data.epoch !== this.epoch && data.type !== 'welcome') {
      // welcome establishes the epoch
    }

    switch (data.type) {
      case 'welcome':
        this.epoch = data.epoch;
        this.callbacks.onWelcome?.(data as WelcomeData);
        break;
      case 'op':
        this.callbacks.onOperation?.(data as Envelope);
        break;
      case 'cursor':
        this.callbacks.onCursor?.(data as RemoteCursor);
        break;
      case 'site_joined':
        this.callbacks.onSiteJoined?.({ actorId: data.actorId, userName: data.userName });
        break;
      case 'site_left':
        this.callbacks.onSiteLeft?.({ actorId: data.actorId });
        break;
      case 'op_ack':
        this.callbacks.onOpAck?.({
          opId: data.opId,
          status: data.status,
          watermark: data.watermark,
          epoch: data.epoch,
        });
        break;
      case 'pong':
        break;
    }
  }

  private handleClose(connId: number, _ev: CloseEvent): void {
    if (connId !== this.currentConnectionId) return;
    if (this.pingTimer) { clearInterval(this.pingTimer); this.pingTimer = null; }
    if (this.ackTimer) { clearInterval(this.ackTimer); this.ackTimer = null; }
    if (this.status === 'connected' || this.status === 'connecting') {
      this.setStatus('reconnecting');
      this.attemptReconnect();
    }
  }

  private handleError(error: Event): void {
    console.error('WebSocket error:', error);
    this.callbacks.onError?.(error);
  }

  private startPing(): void {
    this.pingTimer = window.setInterval(() => {
      if (this.status === 'connected' && this.ws?.readyState === WebSocket.OPEN) {
        this.sendRaw({ type: 'ping', timestamp: Date.now() });
      }
    }, 30000);
  }

  private startAckLoop(): void {
    this.ackTimer = window.setInterval(() => {
      if (this.status === 'connected' && this.ws?.readyState === WebSocket.OPEN) {
        this.sendRaw({ type: 'ack', versionVector: this.clientVV() });
      }
    }, 5000);
  }

  private attemptReconnect(): void {
    if (this.reconnectAttempts >= this.maxReconnectAttempts) {
      this.setStatus('disconnected');
      return;
    }
    this.reconnectAttempts++;
    const delay = Math.min(this.reconnectDelay * Math.pow(1.5, this.reconnectAttempts - 1), 15000);
    this.reconnectTimer = window.setTimeout(() => {
      if (this.status === 'reconnecting') this.connect();
    }, delay);
  }

  sendRaw(data: Record<string, unknown>): boolean {
    if (!this.ws || this.ws.readyState !== WebSocket.OPEN) return false;
    try { this.ws.send(JSON.stringify(data)); return true; }
    catch { return false; }
  }

  sendEnvelope(env: Envelope): boolean {
    return this.sendRaw({ type: 'op', epoch: this.epoch, ...env });
  }

  sendCursor(cursor: {
    anchor: string | null; anchorDir: 1 | -1;
    selAnchor: string | null; selAnchorDir: 1 | -1;
  }): boolean {
    return this.sendRaw({ type: 'cursor', ...cursor });
  }
}
