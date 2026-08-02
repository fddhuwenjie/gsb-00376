import React, { useMemo } from 'react';
import { OpLogEntry, OpLogKind, OpLogStatus } from '../hooks/useEditor';

interface TimelineProps {
  opLog: OpLogEntry[];
  localSiteId: string;
  stateHash: string;
}

const statusConfig: Record<OpLogStatus, { label: string; className: string }> = {
  unconfirmed: { label: '未确认', className: 'bg-yellow-100 text-yellow-800 border-yellow-300' },
  confirmed: { label: '已确认', className: 'bg-green-100 text-green-800 border-green-300' },
  pending: { label: 'pending', className: 'bg-blue-100 text-blue-800 border-blue-300' },
  duplicate: { label: '去重', className: 'bg-gray-100 text-gray-500 border-gray-300' },
};

const kindLabels: Record<OpLogKind, string> = {
  insert: '插入',
  delete: '删除',
  set_title: '标题',
  set_ref: '引用',
  tx_cancel: '取消',
  add_comment: '评论',
  resolve_comment: '解决评论',
  propose_suggestion: '建议',
  accept_suggestion: '接受建议',
  reject_suggestion: '拒绝建议',
};

/**
 * 操作时间线：区分 未确认 / 已确认 / pending / 去重 四种状态。
 */
export const Timeline: React.FC<TimelineProps> = ({ opLog, localSiteId, stateHash }) => {
  const counts = useMemo(() => {
    const c: Record<OpLogStatus, number> = {
      unconfirmed: 0,
      confirmed: 0,
      pending: 0,
      duplicate: 0,
    };
    opLog.forEach((e) => {
      c[e.status]++;
    });
    return c;
  }, [opLog]);

  const recent = useMemo(() => [...opLog].reverse().slice(0, 30), [opLog]);

  return (
    <div className="bg-white rounded-lg shadow p-4 mb-4">
      <div className="flex items-center justify-between mb-3">
        <h3 className="text-sm font-medium text-gray-700">操作时间线</h3>
        <div className="flex gap-3 text-xs">
          {(Object.keys(statusConfig) as OpLogStatus[]).map((s) => (
            <span
              key={s}
              className={`px-2 py-0.5 rounded border ${statusConfig[s].className}`}
            >
              {statusConfig[s].label} {counts[s]}
            </span>
          ))}
        </div>
      </div>

      {recent.length === 0 ? (
        <div className="text-xs text-gray-400">暂无操作</div>
      ) : (
        <div className="max-h-40 overflow-y-auto">
          <table className="w-full text-xs">
            <thead>
              <tr className="text-left text-gray-400 border-b">
                <th className="py-1 pr-2 font-normal">opId</th>
                <th className="py-1 pr-2 font-normal">类型</th>
                <th className="py-1 pr-2 font-normal">内容</th>
                <th className="py-1 pr-2 font-normal">来源</th>
                <th className="py-1 font-normal">状态</th>
              </tr>
            </thead>
            <tbody>
              {recent.map((entry) => (
                <tr key={entry.opId} className="border-b border-gray-50">
                  <td className="py-1 pr-2 font-mono text-gray-600">{entry.opId}</td>
                  <td className="py-1 pr-2 text-gray-600">{kindLabels[entry.kind]}</td>
                  <td className="py-1 pr-2 font-mono text-gray-800 max-w-[120px] truncate">
                    {entry.kind === 'insert' ? entry.detail : `→ ${entry.detail}`}
                  </td>
                  <td className="py-1 pr-2 text-gray-500">
                    {entry.actorId === localSiteId ? '本地' : '远端'}
                  </td>
                  <td className="py-1">
                    <span
                      className={`px-1.5 py-0.5 rounded border ${statusConfig[entry.status].className}`}
                    >
                      {statusConfig[entry.status].label}
                    </span>
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}

      <div className="mt-2 text-xs text-gray-400 font-mono truncate">
        状态哈希: {stateHash || '-'}
      </div>
    </div>
  );
};
