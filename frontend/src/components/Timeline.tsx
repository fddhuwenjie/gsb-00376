import React from 'react';
import { OpTimelineEntry } from '../hooks/useEditor';

interface TimelineProps {
  entries: OpTimelineEntry[];
}

const STATE_LABELS: Record<OpTimelineEntry['state'], { label: string; color: string }> = {
  unconfirmed: { label: '未确认', color: 'bg-orange-100 text-orange-700' },
  pending: { label: 'pending', color: 'bg-yellow-100 text-yellow-700' },
  confirmed: { label: '已确认', color: 'bg-green-100 text-green-700' },
  duplicate: { label: '去重', color: 'bg-gray-100 text-gray-500' },
  remote: { label: '远端', color: 'bg-blue-100 text-blue-700' },
};

export const Timeline: React.FC<TimelineProps> = ({ entries }) => {
  const recent = entries.slice(-80).reverse();
  return (
    <div className="bg-white rounded-lg shadow p-4 mb-4">
      <h3 className="text-sm font-medium text-gray-700 mb-2">操作时间线</h3>
      {recent.length === 0 ? (
        <p className="text-xs text-gray-400">暂无操作</p>
      ) : (
        <div className="max-h-48 overflow-y-auto flex flex-col gap-1 text-xs font-mono">
          {recent.map((e) => {
            const s = STATE_LABELS[e.state];
            return (
              <div key={e.opId} className="flex items-center gap-2">
                <span className={`px-1.5 py-0.5 rounded ${s.color}`}>{s.label}</span>
                <span className="text-gray-400 w-28 truncate" title={e.opId}>{e.opId}</span>
                <span className="text-gray-500">
                  {e.type === 'insert' ? `ins "${e.char}"` : `del ${e.opId}`}
                </span>
              </div>
            );
          })}
        </div>
      )}
    </div>
  );
};
