import { OpEnvelope, Snapshot } from '../crdt/envelope';
import { CursorInfo } from '../crdt/rga';

export type ConnectionStatus = 'connecting' | 'connected' | 'disconnected' | 'reconnecting';

export interface WelcomeData {
  docId: string;
  siteId: string;
  version: Record<string, number>;
  horizon: Record<string, number>;
  /** 非空表示本地向量已过期，必须用快照重置（旧状态一律作废） */
  snapshot: Snapshot | null;
  ops: OpEnvelope[];
  cursors: CursorInfo[];
  connectedSites: Record<string, string>;
}

export interface OpAck {
  opId: string;
  seq: number;
  status: 'ok' | 'duplicate' | 'out_of_order' | 'invalid';
  watermark?: number;
  reason?: string;
}

export interface WSCallbacks {
  onWelcome?: (data: WelcomeData) => void;
  onOperation?: (env: OpEnvelope) => void;
  onOpAck?: (ack: OpAck) => void;
  onCursor?: (cursor: CursorInfo) => void;
  onSiteJoined?: (data: { siteId: string; userName: string; connectedSites: Record<string, string> }) => void;
  onSiteLeft?: (data: { siteId: string; connectedSites: Record<string, string> }) => void;
  onStatusChange?: (status: ConnectionStatus) => void;
}

/**
 * WebSocket 客户端。
 * 单活动 socket 保证：每次 connect 递增 epoch，旧 epoch 的连接收到任何
 * 消息（包括迟到的 welcome/快照）一律丢弃，不会覆盖新连接状态。
 */
export class WebSocketClient {
  private ws: WebSocket | null = null;
  private epoch = 0;
  private docId: string;
  private actorId: string;
  private userName: string;
  private callbacks: WSCallbacks;
  private status: ConnectionStatus = 'disconnected';
  private reconnectAttempts = 0;
  private maxReconnectAttempts = 10;
  private reconnectTimer: number | null = null;
  private pingTimer: number | null = null;
  private getVersion: () => Record<string, number>;
  private url: string;

  constructor(
    docId: string,
    actorId: string,
    userName: string,
    callbacks: WSCallbacks = {},
    getVersion: () => Record<string, number> = () => ({})
  ) {
    this.docId = docId;
    this.actorId = actorId;
    this.userName = userName;
    this.callbacks = callbacks;
    this.getVersion = getVersion;
    const protocol = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
    const isDev = import.meta.env.DEV;
    const host = isDev ? 'localhost:8000' : window.location.host;
    this.url = `${protocol}//${host}/ws/${docId}`;
  }

  getStatus(): ConnectionStatus {
    return this.status;
  }

  connect(): void {
    const myEpoch = ++this.epoch;

    // 关闭旧 socket（其回调绑定旧 epoch，迟到消息会被丢弃）
    if (this.ws) {
      try {
        this.ws.onopen = this.ws.onmessage = this.ws.onclose = this.ws.onerror = null;
        this.ws.close();
      } catch {
        /* ignore */
      }
      this.ws = null;
    }

    this.setStatus('connecting');

    let ws: WebSocket;
    try {
      ws = new WebSocket(this.url);
    } catch {
      this.scheduleReconnect(myEpoch);
      return;
    }
    this.ws = ws;

    ws.onopen = () => {
      if (myEpoch !== this.epoch || this.ws !== ws) return;
      this.reconnectAttempts = 0;
      this.setStatus('connected');
      this.send({
        type: 'hello',
        actorId: this.actorId,
        userName: this.userName,
        version: this.getVersion(),
      });
      this.startPing(myEpoch);
    };

    ws.onmessage = (event: MessageEvent) => {
      if (myEpoch !== this.epoch || this.ws !== ws) return;
      try {
        this.handleIncomingMessage(JSON.parse(event.data));
      } catch (e) {
        console.error('Error parsing message:', e);
      }
    };

    ws.onclose = () => {
      if (myEpoch !== this.epoch || this.ws !== ws) return;
      this.stopPing();
      this.setStatus('disconnected');
      this.scheduleReconnect(myEpoch);
    };

    ws.onerror = () => {
      if (myEpoch !== this.epoch || this.ws !== ws) return;
      // onclose 会随后触发重连
    };
  }

  disconnect(): void {
    this.epoch++;
    if (this.reconnectTimer) {
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }
    this.stopPing();
    if (this.ws) {
      try {
        this.ws.onopen = this.ws.onmessage = this.ws.onclose = this.ws.onerror = null;
        this.ws.close();
      } catch {
        /* ignore */
      }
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

  private handleIncomingMessage(data: any): void {
    switch (data.type) {
      case 'welcome':
        this.callbacks.onWelcome?.({
          docId: data.docId,
          siteId: data.siteId,
          version: data.version || {},
          horizon: data.horizon || {},
          snapshot: data.snapshot ?? null,
          ops: data.ops || [],
          cursors: data.cursors || [],
          connectedSites: data.connectedSites || {},
        });
        break;
      case 'op':
        this.callbacks.onOperation?.({
          documentId: data.documentId,
          actorId: data.actorId,
          seq: data.seq,
          opId: data.opId,
          deps: data.deps || [],
          payload: data.payload,
        });
        break;
      case 'op_ack':
        this.callbacks.onOpAck?.({
          opId: data.opId,
          seq: data.seq,
          status: data.status,
          watermark: data.watermark,
          reason: data.reason,
        });
        break;
      case 'cursor':
        this.callbacks.onCursor?.({
          siteId: data.siteId,
          userName: data.userName,
          anchorId: data.anchorId ?? null,
        });
        break;
      case 'site_joined':
        this.callbacks.onSiteJoined?.({
          siteId: data.siteId,
          userName: data.userName,
          connectedSites: data.connectedSites || {},
        });
        break;
      case 'site_left':
        this.callbacks.onSiteLeft?.({
          siteId: data.siteId,
          connectedSites: data.connectedSites || {},
        });
        break;
      case 'pong':
        break;
    }
  }

  private startPing(epoch: number): void {
    this.stopPing();
    this.pingTimer = window.setInterval(() => {
      if (epoch !== this.epoch) return;
      if (this.status === 'connected' && this.ws?.readyState === WebSocket.OPEN) {
        this.send({ type: 'ping', timestamp: Date.now() });
      }
    }, 30000);
  }

  private stopPing(): void {
    if (this.pingTimer) {
      clearInterval(this.pingTimer);
      this.pingTimer = null;
    }
  }

  private scheduleReconnect(epoch: number): void {
    if (this.reconnectAttempts >= this.maxReconnectAttempts) {
      this.setStatus('disconnected');
      return;
    }
    this.reconnectAttempts++;
    this.setStatus('reconnecting');
    const delay = Math.min(1000 * Math.pow(1.5, this.reconnectAttempts - 1), 30000);
    this.reconnectTimer = window.setTimeout(() => {
      if (epoch === this.epoch && this.status === 'reconnecting') {
        this.connect();
      }
    }, delay);
  }

  send(data: Record<string, unknown>): boolean {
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

  /** 发送操作信封；未连接时返回 false（调用方负责入离线队列） */
  sendOperation(env: OpEnvelope): boolean {
    return this.send({ type: 'op', ...env });
  }

  /** 上报版本向量（服务端用于压缩安全判断） */
  sendSync(version: Record<string, number>): boolean {
    return this.send({ type: 'sync', version });
  }

  sendCursor(userName: string, anchorId: string | null): boolean {
    return this.send({ type: 'cursor', userName, anchorId });
  }
}
