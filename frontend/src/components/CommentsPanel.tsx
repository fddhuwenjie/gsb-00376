import React, { useState } from 'react';
import { CommentState, SuggestionState, CommentStatus, SuggestionStatus } from '../crdt/rga';

interface CommentsPanelProps {
  comments: CommentState[];
  suggestions: SuggestionState[];
  /** 当前编辑器选区（可见位置 [start, end)）；null 或空选区时禁止新建 */
  selection: { start: number; end: number } | null;
  onAddComment: (start: number, end: number, text: string) => void;
  onResolveComment: (commentId: string) => void;
  onProposeSuggestion: (start: number, end: number, replacement: string) => void;
  onAcceptSuggestion: (suggestionId: string) => void;
  onRejectSuggestion: (suggestionId: string) => void;
}

const commentStatusConfig: Record<CommentStatus, { label: string; className: string }> = {
  open: { label: '进行中', className: 'bg-blue-100 text-blue-800 border-blue-300' },
  orphaned: { label: '孤立', className: 'bg-orange-100 text-orange-800 border-orange-300' },
  resolved: { label: '已解决', className: 'bg-green-100 text-green-800 border-green-300' },
};

const suggestionStatusConfig: Record<SuggestionStatus, { label: string; className: string }> = {
  pending: { label: '待处理', className: 'bg-yellow-100 text-yellow-800 border-yellow-300' },
  accepted: { label: '已接受', className: 'bg-green-100 text-green-800 border-green-300' },
  rejected: { label: '已拒绝', className: 'bg-gray-100 text-gray-500 border-gray-300' },
};

/**
 * 评论与建议修改面板。
 * 评论锚定字符 ID 区间：并发编辑后确定性定位；区间完全删除 → 孤立。
 * 接受建议 = 普通 CRDT 事务（幂等）；拒绝只改状态。
 */
export const CommentsPanel: React.FC<CommentsPanelProps> = ({
  comments,
  suggestions,
  selection,
  onAddComment,
  onResolveComment,
  onProposeSuggestion,
  onAcceptSuggestion,
  onRejectSuggestion,
}) => {
  const [commentText, setCommentText] = useState('');
  const [replacement, setReplacement] = useState('');

  const hasSelection = selection !== null && selection.end > selection.start;

  const submitComment = () => {
    if (!hasSelection || !commentText.trim()) return;
    onAddComment(selection.start, selection.end, commentText);
    setCommentText('');
  };

  const submitSuggestion = () => {
    if (!hasSelection || !replacement) return;
    onProposeSuggestion(selection.start, selection.end, replacement);
    setReplacement('');
  };

  return (
    <div className="bg-white rounded-lg shadow p-4 mb-4">
      <h3 className="text-sm font-medium text-gray-700 mb-3">
        评论与建议修改
        <span className="ml-2 text-xs font-normal text-gray-400">
          {hasSelection
            ? `选区 [${selection.start}, ${selection.end})`
            : '在编辑器中选中文本后可添加评论或建议'}
        </span>
      </h3>

      <div className="flex flex-wrap items-center gap-2 mb-4">
        <input
          type="text"
          value={commentText}
          onChange={(e) => setCommentText(e.target.value)}
          placeholder="评论内容"
          className="px-3 py-1.5 text-sm border border-gray-300 rounded focus:outline-none focus:ring-1 focus:ring-blue-500 w-48"
        />
        <button
          onClick={submitComment}
          disabled={!hasSelection || !commentText.trim()}
          className="px-3 py-1.5 text-sm bg-blue-500 text-white rounded hover:bg-blue-600 transition-colors disabled:bg-gray-300 disabled:cursor-not-allowed"
        >
          添加评论
        </button>
        <input
          type="text"
          value={replacement}
          onChange={(e) => setReplacement(e.target.value)}
          placeholder="替换为..."
          className="px-3 py-1.5 text-sm border border-gray-300 rounded focus:outline-none focus:ring-1 focus:ring-blue-500 w-40"
        />
        <button
          onClick={submitSuggestion}
          disabled={!hasSelection || !replacement}
          className="px-3 py-1.5 text-sm bg-purple-500 text-white rounded hover:bg-purple-600 transition-colors disabled:bg-gray-300 disabled:cursor-not-allowed"
        >
          建议修改
        </button>
      </div>

      <div className="grid grid-cols-1 md:grid-cols-2 gap-4">
        <div>
          <h4 className="text-xs font-medium text-gray-500 mb-2">评论（{comments.length}）</h4>
          {comments.length === 0 ? (
            <div className="text-xs text-gray-400">暂无评论</div>
          ) : (
            <ul className="space-y-2 max-h-48 overflow-y-auto">
              {comments.map((c) => (
                <li key={c.commentId} className="text-xs border border-gray-200 rounded p-2">
                  <div className="flex items-center justify-between mb-1">
                    <span
                      className={`px-1.5 py-0.5 rounded border ${commentStatusConfig[c.status].className}`}
                    >
                      {commentStatusConfig[c.status].label}
                    </span>
                    <span className="text-gray-400">
                      {c.authorId} · [{c.startPos}, {c.endPos})
                    </span>
                  </div>
                  {c.quote && (
                    <div className="font-mono text-gray-500 truncate mb-1">「{c.quote}」</div>
                  )}
                  <div className="text-gray-800">{c.text}</div>
                  {c.status !== 'resolved' && (
                    <button
                      onClick={() => onResolveComment(c.commentId)}
                      className="mt-1 px-2 py-0.5 text-green-700 border border-green-300 rounded hover:bg-green-50"
                    >
                      解决
                    </button>
                  )}
                </li>
              ))}
            </ul>
          )}
        </div>

        <div>
          <h4 className="text-xs font-medium text-gray-500 mb-2">建议（{suggestions.length}）</h4>
          {suggestions.length === 0 ? (
            <div className="text-xs text-gray-400">暂无建议</div>
          ) : (
            <ul className="space-y-2 max-h-48 overflow-y-auto">
              {suggestions.map((s) => (
                <li key={s.suggestionId} className="text-xs border border-gray-200 rounded p-2">
                  <div className="flex items-center justify-between mb-1">
                    <span
                      className={`px-1.5 py-0.5 rounded border ${suggestionStatusConfig[s.status].className}`}
                    >
                      {suggestionStatusConfig[s.status].label}
                    </span>
                    <span className="text-gray-400">
                      {s.authorId} · [{s.startPos}, {s.endPos})
                    </span>
                  </div>
                  <div className="font-mono text-gray-600 mb-1">
                    <span className="line-through text-gray-400">{s.quote || '（空区间）'}</span>
                    {' → '}
                    <span className="text-purple-700">{s.replacement}</span>
                  </div>
                  {s.status === 'pending' && (
                    <div className="flex gap-2">
                      <button
                        onClick={() => onAcceptSuggestion(s.suggestionId)}
                        className="px-2 py-0.5 text-green-700 border border-green-300 rounded hover:bg-green-50"
                      >
                        接受
                      </button>
                      <button
                        onClick={() => onRejectSuggestion(s.suggestionId)}
                        className="px-2 py-0.5 text-gray-600 border border-gray-300 rounded hover:bg-gray-50"
                      >
                        拒绝
                      </button>
                    </div>
                  )}
                </li>
              ))}
            </ul>
          )}
        </div>
      </div>
    </div>
  );
};
