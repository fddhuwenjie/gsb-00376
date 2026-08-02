import React, { useState } from 'react';
import { useWorkspace } from '../hooks/useWorkspace';

interface WorkspacePanelProps {
  workspaceId: string;
  userName: string;
}

const statusColor: Record<string, string> = {
  connected: 'bg-green-500',
  connecting: 'bg-yellow-500',
  disconnected: 'bg-red-500',
  reconnecting: 'bg-orange-500',
};

/**
 * Demo panel for multi-document atomic transactions.  A single "提交事务" click
 * emits one command that atomically edits the body document, the title document
 * and adds a cross-document reference — all sharing one transactionId.  A client
 * only ever sees the whole command or none of it.
 */
export const WorkspacePanel: React.FC<WorkspacePanelProps> = ({
  workspaceId,
  userName,
}) => {
  const {
    documents,
    references,
    connectionStatus,
    documentSetHash,
    transactionHashes,
    pendingTransactions,
    committedCount,
    submitAtomicCommand,
    cancelTransaction,
    actorId,
  } = useWorkspace(workspaceId, userName);

  const [title, setTitle] = useState('会议纪要');
  const [body, setBody] = useState('讨论要点');
  const [lastTxn, setLastTxn] = useState<string | null>(null);

  const handleSubmit = () => {
    const txid = submitAtomicCommand({
      bodyDocId: `${workspaceId}:body`,
      bodyText: body,
      titleDocId: `${workspaceId}:title`,
      titleText: title,
      referenceLabel: 'title-of',
    });
    setLastTxn(txid);
  };

  return (
    <div className="bg-white rounded-lg shadow p-4 mb-4">
      <div className="flex items-center justify-between mb-3">
        <h3 className="text-sm font-medium text-gray-700">
          多文档原子事务（正文 + 标题 + 引用）
        </h3>
        <div className="flex items-center gap-2">
          <div
            className={`w-2 h-2 rounded-full ${statusColor[connectionStatus]} animate-pulse`}
          />
          <span className="text-sm text-gray-600">{connectionStatus}</span>
        </div>
      </div>

      <div className="grid grid-cols-1 md:grid-cols-2 gap-3 mb-3">
        <label className="text-xs text-gray-600">
          标题文档内容
          <input
            className="mt-1 w-full px-2 py-1 border border-gray-300 rounded text-sm"
            value={title}
            onChange={(e) => setTitle(e.target.value)}
          />
        </label>
        <label className="text-xs text-gray-600">
          正文文档内容
          <input
            className="mt-1 w-full px-2 py-1 border border-gray-300 rounded text-sm"
            value={body}
            onChange={(e) => setBody(e.target.value)}
          />
        </label>
      </div>

      <div className="flex gap-2 mb-3">
        <button
          onClick={handleSubmit}
          className="px-3 py-1 text-sm bg-blue-500 text-white rounded hover:bg-blue-600"
        >
          提交事务（原子）
        </button>
        {lastTxn && (
          <button
            onClick={() => cancelTransaction(lastTxn)}
            className="px-3 py-1 text-sm bg-red-500 text-white rounded hover:bg-red-600"
          >
            取消上一个事务
          </button>
        )}
      </div>

      <div className="space-y-2 text-xs text-gray-700">
        <div>
          <span className="font-medium">文档集合：</span>
          {Object.keys(documents).length === 0 ? (
            <span className="text-gray-400"> （空 / 事务尚未整体到达）</span>
          ) : (
            <ul className="ml-4 list-disc">
              {Object.entries(documents).map(([id, text]) => (
                <li key={id}>
                  <code>{id}</code>: {text || '（空）'}
                </li>
              ))}
            </ul>
          )}
        </div>

        <div>
          <span className="font-medium">跨文档引用：</span>
          {references.length === 0 ? (
            <span className="text-gray-400"> 无</span>
          ) : (
            <ul className="ml-4 list-disc">
              {references.map((r) => (
                <li key={r.opId}>
                  <code>{r.sourceDocument}</code> → <code>{r.targetDocument}</code>
                  {r.label ? ` (${r.label})` : ''}
                </li>
              ))}
            </ul>
          )}
        </div>

        <div className="flex flex-wrap gap-2">
          <span className="px-2 py-1 rounded bg-green-100 text-green-700">
            已提交事务: {committedCount}
          </span>
          <span className="px-2 py-1 rounded bg-purple-100 text-purple-700">
            待整体到达: {pendingTransactions.length}
          </span>
        </div>

        <div>
          <span className="font-medium">文档集合哈希：</span>
          <code className="bg-gray-50 px-1 rounded break-all">
            {documentSetHash.slice(0, 24)}…
          </code>
        </div>

        {Object.keys(transactionHashes).length > 0 && (
          <div>
            <span className="font-medium">事务哈希：</span>
            <ul className="ml-4 list-disc">
              {Object.entries(transactionHashes).map(([txid, h]) => (
                <li key={txid}>
                  <code>{txid.slice(-12)}</code>: {h.slice(0, 16)}…
                </li>
              ))}
            </ul>
          </div>
        )}

        <div className="text-gray-400">actorId: {actorId.slice(0, 12)}…</div>
      </div>
    </div>
  );
};
