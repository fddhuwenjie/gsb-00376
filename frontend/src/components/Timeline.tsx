import React from 'react';
import { OpState } from '../hooks/useEditor';

interface StatusPanelProps {
  opStates: Record<OpState, number>;
  versionVector: Record<string, number>;
  watermark: Record<string, number>;
  stateHash: string;
  onCompact: () => void;
}

const STATE_META: Array<{ key: OpState; label: string; color: string }> = [
  { key: 'unconfirmed', label: '未确认', color: 'bg-orange-100 text-orange-700' },
  { key: 'confirmed', label: '已确认', color: 'bg-green-100 text-green-700' },
  { key: 'pending', label: 'Pending（缺依赖）', color: 'bg-purple-100 text-purple-700' },
  { key: 'deduped', label: '去重', color: 'bg-gray-100 text-gray-600' },
];

export const StatusPanel: React.FC<StatusPanelProps> = ({
  opStates,
  versionVector,
  watermark,
  stateHash,
  onCompact,
}) => {
  return (
    <div className="bg-white rounded-lg shadow p-4 mb-4">
      <div className="flex items-center justify-between mb-3">
        <h3 className="text-sm font-medium text-gray-700">操作时间线 / 收敛状态</h3>
        <button
          onClick={onCompact}
          className="px-3 py-1 text-sm bg-indigo-500 text-white rounded hover:bg-indigo-600 transition-colors"
          title="仅当所有已知 actor 的确认水位越过 tombstone 时才会压缩"
        >
          请求快照压缩
        </button>
      </div>

      <div className="flex flex-wrap gap-2 mb-3">
        {STATE_META.map((m) => (
          <span key={m.key} className={`text-xs px-2 py-1 rounded ${m.color}`}>
            {m.label}: {opStates[m.key]}
          </span>
        ))}
      </div>

      <div className="grid grid-cols-1 md:grid-cols-2 gap-3 text-xs text-gray-600">
        <div>
          <div className="font-medium text-gray-700 mb-1">版本向量</div>
          <code className="block bg-gray-50 p-2 rounded break-all">
            {JSON.stringify(versionVector)}
          </code>
        </div>
        <div>
          <div className="font-medium text-gray-700 mb-1">确认水位</div>
          <code className="block bg-gray-50 p-2 rounded break-all">
            {JSON.stringify(watermark)}
          </code>
        </div>
      </div>

      <div className="mt-3 text-xs text-gray-600">
        <span className="font-medium text-gray-700">状态哈希: </span>
        <code className="bg-gray-50 px-1 rounded">{stateHash.slice(0, 16)}…</code>
      </div>
    </div>
  );
};
