import React from 'react';
import { ConnectionStatus } from '../network/websocket';

interface ToolbarProps {
  docId: string;
  connectionStatus: ConnectionStatus;
  unconfirmedCount: number;
  pendingCount: number;
  duplicateCount: number;
  connectedSites: Map<string, string>;
  actorId: string;
  userName: string;
  visibleHash: string;
}

const statusConfig: Record<ConnectionStatus, { label: string; color: string }> = {
  connected: { label: '已连接', color: 'bg-green-500' },
  connecting: { label: '连接中', color: 'bg-yellow-500' },
  disconnected: { label: '已断开', color: 'bg-red-500' },
  reconnecting: { label: '重连中', color: 'bg-orange-500' },
};

const SITE_COLORS = [
  '#FF6B6B', '#4ECDC4', '#45B7D1', '#96CEB4',
  '#FFEAA7', '#DDA0DD', '#98D8C8', '#F7DC6F',
  '#BB8FCE', '#85C1E9', '#F8B500', '#00CED1',
];

function getSiteColor(id: string): string {
  let hash = 0;
  for (let i = 0; i < id.length; i++) {
    hash = id.charCodeAt(i) + ((hash << 5) - hash);
  }
  return SITE_COLORS[Math.abs(hash) % SITE_COLORS.length];
}

export const Toolbar: React.FC<ToolbarProps> = ({
  docId, connectionStatus, unconfirmedCount, pendingCount, duplicateCount,
  connectedSites, actorId, userName, visibleHash,
}) => {
  const status = statusConfig[connectionStatus];
  return (
    <div className="bg-white rounded-lg shadow p-4 mb-4">
      <div className="flex items-center justify-between flex-wrap gap-2">
        <div className="flex items-center gap-4">
          <h1 className="text-xl font-bold text-gray-800">CRDT 协同编辑器</h1>
          <div className="text-sm text-gray-500">
            文档 ID: <code className="bg-gray-100 px-2 py-1 rounded">{docId}</code>
          </div>
        </div>
        <div className="flex items-center gap-4 text-sm">
          <div className="flex items-center gap-2">
            <div className={`w-2 h-2 rounded-full ${status.color} animate-pulse`} />
            <span className="text-gray-600">{status.label}</span>
          </div>
          {unconfirmedCount > 0 && (
            <span className="text-orange-600" title="已本地应用、等待服务端确认">
              未确认 {unconfirmedCount}
            </span>
          )}
          {pendingCount > 0 && (
            <span className="text-yellow-600" title="依赖未到达、等待释放">
              pending {pendingCount}
            </span>
          )}
          {duplicateCount > 0 && (
            <span className="text-gray-400" title="重复操作已去重">
              去重 {duplicateCount}
            </span>
          )}
        </div>
      </div>
      <div className="mt-3 pt-3 border-t border-gray-100 flex items-center justify-between flex-wrap gap-2">
        <div className="flex items-center gap-2 flex-wrap">
          <span className="text-sm text-gray-500">在线:</span>
          <div className="flex items-center gap-2">
            <div className="w-3 h-3 rounded-full" style={{ backgroundColor: getSiteColor(actorId) }} />
            <span className="text-sm text-gray-700">{userName} (你)</span>
          </div>
          {Array.from(connectedSites.entries()).map(([id, name]) => (
            <div key={id} className="flex items-center gap-2 ml-2">
              <div className="w-3 h-3 rounded-full" style={{ backgroundColor: getSiteColor(id) }} />
              <span className="text-sm text-gray-600">{name}</span>
            </div>
          ))}
        </div>
        <div className="text-xs text-gray-400 font-mono" title="可见内容哈希 (SHA-256)">
          hash: {visibleHash.slice(0, 12) || '—'}
        </div>
      </div>
    </div>
  );
};
