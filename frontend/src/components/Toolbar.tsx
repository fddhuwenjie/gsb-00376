import React from 'react';
import { ConnectionStatus, OpState } from '../hooks/useEditor';

interface ToolbarProps {
  docId: string;
  connectionStatus: ConnectionStatus;
  opStates: Record<OpState, number>;
  connectedActors: Map<string, string>;
  actorId: string;
  userName: string;
}

const statusConfig: Record<ConnectionStatus, { label: string; color: string }> = {
  connected: { label: '已连接', color: 'bg-green-500' },
  connecting: { label: '连接中', color: 'bg-yellow-500' },
  disconnected: { label: '已断开', color: 'bg-red-500' },
  reconnecting: { label: '重连中', color: 'bg-orange-500' },
};

const ACTOR_COLORS = [
  '#FF6B6B', '#4ECDC4', '#45B7D1', '#96CEB4',
  '#FFEAA7', '#DDA0DD', '#98D8C8', '#F7DC6F',
  '#BB8FCE', '#85C1E9', '#F8B500', '#00CED1',
];

function getActorColor(actorId: string): string {
  let hash = 0;
  for (let i = 0; i < actorId.length; i++) {
    hash = actorId.charCodeAt(i) + ((hash << 5) - hash);
  }
  return ACTOR_COLORS[Math.abs(hash) % ACTOR_COLORS.length];
}

export const Toolbar: React.FC<ToolbarProps> = ({
  docId,
  connectionStatus,
  opStates,
  connectedActors,
  actorId,
  userName,
}) => {
  const status = statusConfig[connectionStatus];
  const unsynced = opStates.unconfirmed + opStates.pending;

  return (
    <div className="bg-white rounded-lg shadow p-4 mb-4">
      <div className="flex items-center justify-between">
        <div className="flex items-center gap-4">
          <h1 className="text-xl font-bold text-gray-800">CRDT 协同编辑器</h1>
          <div className="text-sm text-gray-500">
            文档 ID: <code className="bg-gray-100 px-2 py-1 rounded">{docId}</code>
          </div>
        </div>

        <div className="flex items-center gap-6">
          <div className="flex items-center gap-2">
            <div className={`w-2 h-2 rounded-full ${status.color} animate-pulse`} />
            <span className="text-sm text-gray-600">{status.label}</span>
          </div>
          {unsynced > 0 && (
            <div className="text-sm text-orange-600">待同步: {unsynced} 条</div>
          )}
        </div>
      </div>

      <div className="mt-3 pt-3 border-t border-gray-100">
        <div className="flex items-center justify-between">
          <div className="flex items-center gap-2 flex-wrap">
            <span className="text-sm text-gray-500">在线用户:</span>
            <div className="flex items-center gap-2">
              <div
                className="w-3 h-3 rounded-full"
                style={{ backgroundColor: getActorColor(actorId) }}
              />
              <span className="text-sm text-gray-700">{userName} (你)</span>
            </div>
            {Array.from(connectedActors.entries()).map(([id, name]) => {
              if (id === actorId) return null;
              return (
                <div key={id} className="flex items-center gap-2 ml-2">
                  <div
                    className="w-3 h-3 rounded-full"
                    style={{ backgroundColor: getActorColor(id) }}
                  />
                  <span className="text-sm text-gray-600">{name}</span>
                </div>
              );
            })}
          </div>
          <div className="text-xs text-gray-400">
            你的 actorId: <code>{actorId.slice(0, 12)}…</code>
          </div>
        </div>
      </div>
    </div>
  );
};
