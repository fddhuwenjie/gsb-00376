import { Operation, CursorInfo } from '../crdt/rga';

export type ConnectionStatus = 'connecting' | 'connected' | 'disconnected' | 'reconnecting';

export interface WSMessage {
  type: string;
  [key: string]: any;
}

export interface WSCallbacks {
  onWelcome?: (data: {
    docId: string;
    siteId: string;
    operations: Operation[];
    cursors: CursorInfo[];
    connectedSites: Record<string, string>;
  }) => void;
  onOperation?: (op: Operation) => void;
  onCursor?: (cursor: CursorInfo) => void;
  onSiteJoined?: (data: { siteId: string; userName: string; connectedSites: Record<string, string> }) => void;
  onSiteLeft?: (data: { siteId: string; connectedSites: Record<string, string> }) => void;
  onOpAck?: (data: { clock: number; status: string; nodeId: string }) => void;
  onBatchAck?: (data: { results: Array<{ clock: number; status: string; nodeId: string }> }) => void;
  onStatusChange?: (status: ConnectionStatus) => void;
  onError?: (error: Event) => void;
}

export class WebSocketClient {
  private ws: WebSocket | null = null;
  private docId: string;
  private siteId: string;
  private userName: string;
  private callbacks: WSCallbacks;
  private status: ConnectionStatus = 'disconnected';
  private reconnectAttempts = 0;
  private maxReconnectAttempts = 10;
  private reconnectDelay = 1000;
  private reconnectTimer: number | null = null;
  private pingTimer: number | null = null;
  private lastSyncTime: string | null = null;
  private pendingOps: Operation[] = [];
  private url: string;

  constructor(docId: string, siteId: string, userName: string, callbacks: WSCallbacks = {}) {
    this.docId = docId;
    this.siteId = siteId;
    this.userName = userName;
    this.callbacks = callbacks;
    const protocol = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
    const isDev = import.meta.env.DEV;
    const host = isDev ? 'localhost:8000' : window.location.host;
    this.url = `${protocol}//${host}/ws/${docId}`;
  }

  getStatus(): ConnectionStatus {
    return this.status;
  }

  getLastSyncTime(): string | null {
    return this.lastSyncTime;
  }

  setLastSyncTime(time: string): void {
    this.lastSyncTime = time;
  }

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

    this.ws.onopen = this.handleOpen.bind(this);
    this.ws.onmessage = this.handleMessage.bind(this);
    this.ws.onclose = this.handleClose.bind(this);
    this.ws.onerror = this.handleError.bind(this);
  }

  disconnect(): void {
    if (this.reconnectTimer) {
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }
    if (this.pingTimer) {
      clearInterval(this.pingTimer);
      this.pingTimer = null;
    }
    if (this.ws) {
      this.ws.close();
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

  private handleOpen(): void {
    this.reconnectAttempts = 0;
    this.reconnectDelay = 1000;
    this.setStatus('connected');

    this.send({
      type: 'hello',
      siteId: this.siteId,
      userName: this.userName,
      docId: this.docId,
      lastSyncTime: this.lastSyncTime
    });

    this.startPing();
  }

  private handleMessage(event: MessageEvent): void {
    try {
      const data = JSON.parse(event.data);
      this.handleIncomingMessage(data);
    } catch (e) {
      console.error('Error parsing message:', e);
    }
  }

  private handleIncomingMessage(data: WSMessage): void {
    switch (data.type) {
      case 'welcome':
        this.lastSyncTime = new Date().toISOString();
        this.callbacks.onWelcome?.({
          docId: data.docId,
          siteId: data.siteId,
          operations: data.operations || [],
          cursors: data.cursors || [],
          connectedSites: data.connectedSites || {}
        });
        this.flushPendingOps();
        break;
      case 'op':
        this.lastSyncTime = data.timestamp || new Date().toISOString();
        this.callbacks.onOperation?.(data as unknown as Operation);
        break;
      case 'cursor':
        this.callbacks.onCursor?.(data as unknown as CursorInfo);
        break;
      case 'site_joined':
        this.callbacks.onSiteJoined?.({
          siteId: data.siteId,
          userName: data.userName,
          connectedSites: data.connectedSites || {}
        });
        break;
      case 'site_left':
        this.callbacks.onSiteLeft?.({
          siteId: data.siteId,
          connectedSites: data.connectedSites || {}
        });
        break;
      case 'op_ack':
        this.callbacks.onOpAck?.({
          clock: data.clock,
          status: data.status,
          nodeId: data.nodeId
        });
        break;
      case 'batch_ack':
        this.callbacks.onBatchAck?.({
          results: data.results || []
        });
        break;
      case 'pong':
        break;
    }
  }

  private handleClose(event: CloseEvent): void {
    if (this.pingTimer) {
      clearInterval(this.pingTimer);
      this.pingTimer = null;
    }

    if (this.status === 'connected' || this.status === 'connecting') {
      this.setStatus('disconnected');
      this.attemptReconnect();
    }
  }

  private handleError(error: Event): void {
    console.error('WebSocket error:', error);
    if (error instanceof ErrorEvent) {
      console.error('Error message:', error.message);
      console.error('Error filename:', error.filename);
      console.error('Error lineno:', error.lineno);
    }
    this.callbacks.onError?.(error);
  }

  private startPing(): void {
    this.pingTimer = window.setInterval(() => {
      if (this.status === 'connected' && this.ws?.readyState === WebSocket.OPEN) {
        this.send({ type: 'ping', timestamp: Date.now() });
      }
    }, 30000);
  }

  private attemptReconnect(): void {
    if (this.reconnectAttempts >= this.maxReconnectAttempts) {
      console.error('Max reconnect attempts reached');
      this.setStatus('disconnected');
      return;
    }

    this.reconnectAttempts++;
    this.setStatus('reconnecting');

    const delay = Math.min(this.reconnectDelay * Math.pow(1.5, this.reconnectAttempts - 1), 30000);

    this.reconnectTimer = window.setTimeout(() => {
      if (this.status === 'reconnecting') {
        this.connect();
      }
    }, delay);
  }

  send(data: WSMessage): boolean {
    if (!this.ws || this.ws.readyState !== WebSocket.OPEN) {
      return false;
    }
    try {
      this.ws.send(JSON.stringify(data));
      return true;
    } catch (e) {
      console.error('Error sending message:', e);
      return false;
    }
  }

  sendOperation(op: Operation): boolean {
    const success = this.send({
      ...op,
      type: 'op'
    });
    if (!success) {
      this.pendingOps.push(op);
    }
    return success;
  }

  sendBatchOperations(ops: Operation[]): boolean {
    const success = this.send({
      type: 'batch_ops',
      siteId: this.siteId,
      docId: this.docId,
      operations: ops
    });
    if (!success) {
      this.pendingOps.push(...ops);
    }
    return success;
  }

  sendCursor(cursor: Omit<CursorInfo, 'timestamp'>): boolean {
    return this.send({
      type: 'cursor',
      ...cursor
    });
  }

  queueOperation(op: Operation): void {
    this.pendingOps.push(op);
  }

  getPendingOperations(): Operation[] {
    return [...this.pendingOps];
  }

  clearPendingOperations(clocks: number[] = []): void {
    if (clocks.length === 0) {
      this.pendingOps = [];
    } else {
      const clockSet = new Set(clocks);
      this.pendingOps = this.pendingOps.filter(op => !clockSet.has(op.clock));
    }
  }

  private flushPendingOps(): void {
    if (this.pendingOps.length === 0) return;

    const ops = [...this.pendingOps];
    this.pendingOps = [];

    if (ops.length > 1) {
      this.sendBatchOperations(ops);
    } else {
      this.sendOperation(ops[0]);
    }
  }
}
