import React, { useState } from 'react';
import { useReview } from '../hooks/useReview';

interface ReviewPanelProps {
  reviewId: string;
  userName: string;
}

const statusColor: Record<string, string> = {
  connected: 'bg-green-500',
  connecting: 'bg-yellow-500',
  disconnected: 'bg-red-500',
  reconnecting: 'bg-orange-500',
};

const anchorBadge: Record<string, string> = {
  anchored: 'bg-green-100 text-green-700',
  pending: 'bg-yellow-100 text-yellow-700',
  orphaned: 'bg-red-100 text-red-700',
};

/**
 * Demo panel for comments & suggested edits.  Comments/suggestions anchor to a
 * character-id range of the body; accepting a suggestion materialises a
 * deterministic CRDT edit exactly once even under repeat/concurrent accepts.
 */
export const ReviewPanel: React.FC<ReviewPanelProps> = ({ reviewId, userName }) => {
  const {
    bodyText,
    bodyElements,
    comments,
    suggestions,
    connectionStatus,
    reviewHash,
    addComment,
    addSuggestion,
    acceptSuggestion,
    rejectSuggestion,
    resolveComment,
    seedBody,
    actorId,
  } = useReview(reviewId, userName);

  const visible = bodyElements.filter((e) => e.visible);
  const [seed, setSeed] = useState('Hello world');
  const [startIdx, setStartIdx] = useState(0);
  const [endIdx, setEndIdx] = useState(0);
  const [commentBody, setCommentBody] = useState('needs work');
  const [replacement, setReplacement] = useState('there');

  const rangeIds = (): [string, string] | null => {
    if (visible.length === 0) return null;
    const s = Math.max(0, Math.min(startIdx, visible.length - 1));
    const e = Math.max(0, Math.min(endIdx, visible.length - 1));
    const lo = Math.min(s, e);
    const hi = Math.max(s, e);
    return [visible[lo].id, visible[hi].id];
  };

  const onComment = () => {
    const r = rangeIds();
    if (r) addComment(r[0], r[1], commentBody);
  };
  const onSuggest = () => {
    const r = rangeIds();
    if (r) addSuggestion(r[0], r[1], replacement);
  };

  return (
    <div className="bg-white rounded-lg shadow p-4 mb-4">
      <div className="flex items-center justify-between mb-3">
        <h3 className="text-sm font-medium text-gray-700">评论与建议修改（Review）</h3>
        <div className="flex items-center gap-2">
          <div className={`w-2 h-2 rounded-full ${statusColor[connectionStatus]} animate-pulse`} />
          <span className="text-sm text-gray-600">{connectionStatus}</span>
        </div>
      </div>

      <div className="mb-3">
        <div className="text-xs text-gray-500 mb-1">正文（评论/建议锚定字符 ID 区间）</div>
        <div className="font-mono text-sm p-2 bg-gray-50 rounded min-h-[2rem] break-all">
          {bodyText || <span className="text-gray-400">（空，先注入正文）</span>}
        </div>
      </div>

      <div className="flex flex-wrap gap-2 mb-3 items-end">
        <label className="text-xs text-gray-600">
          注入正文
          <input
            className="mt-1 block px-2 py-1 border border-gray-300 rounded text-sm"
            value={seed}
            onChange={(e) => setSeed(e.target.value)}
          />
        </label>
        <button onClick={() => seedBody(seed)} className="px-2 py-1 text-sm bg-gray-600 text-white rounded">
          追加正文
        </button>
        <label className="text-xs text-gray-600">
          起始#
          <input
            type="number"
            className="mt-1 block w-16 px-2 py-1 border border-gray-300 rounded text-sm"
            value={startIdx}
            onChange={(e) => setStartIdx(parseInt(e.target.value || '0', 10))}
          />
        </label>
        <label className="text-xs text-gray-600">
          结束#
          <input
            type="number"
            className="mt-1 block w-16 px-2 py-1 border border-gray-300 rounded text-sm"
            value={endIdx}
            onChange={(e) => setEndIdx(parseInt(e.target.value || '0', 10))}
          />
        </label>
      </div>

      <div className="flex flex-wrap gap-2 mb-3 items-end">
        <label className="text-xs text-gray-600">
          评论内容
          <input
            className="mt-1 block px-2 py-1 border border-gray-300 rounded text-sm"
            value={commentBody}
            onChange={(e) => setCommentBody(e.target.value)}
          />
        </label>
        <button onClick={onComment} className="px-2 py-1 text-sm bg-blue-500 text-white rounded">
          添加评论
        </button>
        <label className="text-xs text-gray-600">
          建议替换为
          <input
            className="mt-1 block px-2 py-1 border border-gray-300 rounded text-sm"
            value={replacement}
            onChange={(e) => setReplacement(e.target.value)}
          />
        </label>
        <button onClick={onSuggest} className="px-2 py-1 text-sm bg-indigo-500 text-white rounded">
          添加建议
        </button>
      </div>

      <div className="grid grid-cols-1 md:grid-cols-2 gap-3 text-xs">
        <div>
          <div className="font-medium text-gray-700 mb-1">评论 ({comments.length})</div>
          <ul className="space-y-1">
            {comments.map((c) => (
              <li key={c.commentId} className="flex items-center gap-2">
                <span className={`px-1.5 py-0.5 rounded ${anchorBadge[c.anchorState]}`}>
                  {c.anchorState}
                </span>
                <span className="text-gray-700">{c.body}</span>
                <span className="text-gray-400">[{c.status}]</span>
                {c.status !== 'resolved' && (
                  <button
                    onClick={() => resolveComment(c.commentId)}
                    className="text-blue-500 underline"
                  >
                    解决
                  </button>
                )}
              </li>
            ))}
          </ul>
        </div>
        <div>
          <div className="font-medium text-gray-700 mb-1">建议 ({suggestions.length})</div>
          <ul className="space-y-1">
            {suggestions.map((s) => (
              <li key={s.suggestionId} className="flex items-center gap-2">
                <span className={`px-1.5 py-0.5 rounded ${anchorBadge[s.anchorState]}`}>
                  {s.anchorState}
                </span>
                <span className="text-gray-700">→ "{s.replacement}"</span>
                <span className="text-gray-400">[{s.status}]</span>
                {s.status === 'pending' && (
                  <>
                    <button
                      onClick={() => acceptSuggestion(s.suggestionId)}
                      className="text-green-600 underline"
                    >
                      接受
                    </button>
                    <button
                      onClick={() => rejectSuggestion(s.suggestionId)}
                      className="text-red-600 underline"
                    >
                      拒绝
                    </button>
                  </>
                )}
              </li>
            ))}
          </ul>
        </div>
      </div>

      <div className="mt-3 text-xs text-gray-600">
        <span className="font-medium text-gray-700">review 哈希: </span>
        <code className="bg-gray-50 px-1 rounded">{reviewHash.slice(0, 16)}…</code>
        <span className="text-gray-400 ml-2">actorId: {actorId.slice(0, 12)}…</span>
      </div>
    </div>
  );
};
