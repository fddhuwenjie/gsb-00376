import React, { useState, useMemo, useEffect } from 'react';
import { useEditor } from './hooks/useEditor';
import { Editor } from './components/Editor';
import { Toolbar } from './components/Toolbar';
import { Timeline } from './components/Timeline';
import { CommentsPanel } from './components/CommentsPanel';

const App: React.FC = () => {
  const urlParams = new URLSearchParams(window.location.search);
  const docId = urlParams.get('doc') || 'default';
  const [userName, setUserName] = useState(() => {
    const saved = localStorage.getItem('crdt_user_name');
    return saved || `用户${Math.floor(Math.random() * 10000)}`;
  });
  const [showNameInput, setShowNameInput] = useState(!localStorage.getItem('crdt_user_name'));
  const [tempName, setTempName] = useState(userName);

  const {
    text,
    title,
    refs,
    insertText,
    deleteRange,
    runTransaction,
    cancelTransaction,
    cursors,
    connectedSites,
    connectionStatus,
    pendingOpsCount,
    sendCursorPosition,
    opLog,
    caret,
    stateHash,
    siteId,
    comments,
    suggestions,
    addComment,
    resolveComment,
    proposeSuggestion,
    acceptSuggestion,
    rejectSuggestion
  } = useEditor({ docId, userName });

  const [selection, setSelection] = useState<{ start: number; end: number } | null>(null);

  const [txTitle, setTxTitle] = useState('');
  const [txRefTarget, setTxRefTarget] = useState('notes');
  useEffect(() => {
    setTxTitle(title);
  }, [title]);

  // 一次命令：同时修改标题 + 正文 + 引用关系（原子事务）
  const handleApplyTransaction = () => {
    const refTarget = txRefTarget.trim();
    runTransaction((tx) => {
      if (txTitle !== title) tx.setTitle(docId, txTitle);
      if (refTarget) {
        const pos = text.length;
        tx.insert(docId, `${text.length === 0 || text.endsWith('\n') ? '' : '\n'}[ref→${refTarget}]`, pos)
          .setRef(docId, 'link', refTarget);
      }
    });
  };

  // 取消事务：以取消标记替代成员（演示原子取消）
  const handleCancelTransaction = () => {
    cancelTransaction((tx) => {
      tx.setTitle(docId, txTitle)
        .insert(docId, '[cancelled]', text.length)
        .setRef(docId, 'link', txRefTarget.trim() || null);
    });
  };

  const handleNameSubmit = (e: React.FormEvent) => {
    e.preventDefault();
    if (tempName.trim()) {
      setUserName(tempName.trim());
      localStorage.setItem('crdt_user_name', tempName.trim());
      setShowNameInput(false);
    }
  };

  const wordCount = useMemo(() => {
    const t = text.trim();
    if (!t) return 0;
    return t.length;
  }, [text]);

  const lineCount = useMemo(() => {
    return text.split('\n').length;
  }, [text]);

  if (showNameInput) {
    return (
      <div className="min-h-screen bg-gray-100 flex items-center justify-center">
        <div className="bg-white rounded-lg shadow-lg p-8 max-w-md w-full">
          <h1 className="text-2xl font-bold text-center mb-6 text-gray-800">
            欢迎使用 CRDT 协同编辑器
          </h1>
          <form onSubmit={handleNameSubmit}>
            <label className="block text-sm font-medium text-gray-700 mb-2">
              请输入你的昵称
            </label>
            <input
              type="text"
              value={tempName}
              onChange={(e) => setTempName(e.target.value)}
              className="w-full px-4 py-2 border border-gray-300 rounded-lg focus:outline-none focus:ring-2 focus:ring-blue-500 focus:border-transparent mb-4"
              placeholder="输入昵称..."
              autoFocus
            />
            <button
              type="submit"
              className="w-full bg-blue-500 text-white py-2 px-4 rounded-lg hover:bg-blue-600 transition-colors font-medium"
            >
              进入编辑器
            </button>
          </form>
          <p className="mt-4 text-sm text-gray-500 text-center">
            文档 ID: {docId}
          </p>
        </div>
      </div>
    );
  }

  return (
    <div className="min-h-screen bg-gray-100 p-4">
      <div className="max-w-5xl mx-auto">
        <Toolbar
          docId={docId}
          connectionStatus={connectionStatus}
          pendingOpsCount={pendingOpsCount}
          connectedSites={connectedSites}
          siteId={siteId}
          userName={userName}
        />

        <Timeline opLog={opLog} localSiteId={siteId} stateHash={stateHash} />

        <div className="bg-white rounded-lg shadow p-4 mb-4">
          <div className="flex items-center justify-between mb-3">
            <h2 className="text-lg font-medium text-gray-700">
              {title || '（未命名文档）'}
            </h2>
            <div className="text-sm text-gray-500">
              {wordCount} 字 | {lineCount} 行
            </div>
          </div>
          <Editor
            text={text}
            onInsert={insertText}
            onDelete={deleteRange}
            onCursorChange={sendCursorPosition}
            cursors={cursors}
            localSiteId={siteId}
            caret={caret}
            onSelectionChange={(start, end) => setSelection({ start, end })}
          />
        </div>

        <CommentsPanel
          comments={comments}
          suggestions={suggestions}
          selection={selection}
          onAddComment={addComment}
          onResolveComment={resolveComment}
          onProposeSuggestion={proposeSuggestion}
          onAcceptSuggestion={acceptSuggestion}
          onRejectSuggestion={rejectSuggestion}
        />

        <div className="bg-white rounded-lg shadow p-4 mb-4">
          <h3 className="text-sm font-medium text-gray-700 mb-3">原子事务（标题 + 正文 + 引用一次生效）</h3>
          <div className="flex flex-wrap items-center gap-2">
            <input
              type="text"
              value={txTitle}
              onChange={(e) => setTxTitle(e.target.value)}
              placeholder="文档标题"
              className="px-3 py-1.5 text-sm border border-gray-300 rounded focus:outline-none focus:ring-1 focus:ring-blue-500 w-48"
            />
            <input
              type="text"
              value={txRefTarget}
              onChange={(e) => setTxRefTarget(e.target.value)}
              placeholder="引用目标文档 ID"
              className="px-3 py-1.5 text-sm border border-gray-300 rounded focus:outline-none focus:ring-1 focus:ring-blue-500 w-40"
            />
            <button
              onClick={handleApplyTransaction}
              className="px-3 py-1.5 text-sm bg-blue-500 text-white rounded hover:bg-blue-600 transition-colors"
            >
              应用事务
            </button>
            <button
              onClick={handleCancelTransaction}
              className="px-3 py-1.5 text-sm bg-gray-500 text-white rounded hover:bg-gray-600 transition-colors"
            >
              取消事务
            </button>
          </div>
          <div className="mt-2 text-xs text-gray-500">
            引用关系: {Object.keys(refs).length === 0
              ? '（无）'
              : Object.entries(refs).map(([k, v]) => `${k} → ${v ?? '已移除'}`).join('，')}
          </div>
        </div>

        <div className="bg-white rounded-lg shadow p-4">
          <h3 className="text-sm font-medium text-gray-700 mb-2">使用说明</h3>
          <ul className="text-xs text-gray-500 space-y-1">
            <li>• 在两个浏览器窗口打开同一文档 URL 即可体验多人协同编辑</li>
            <li>• 断网后可继续编辑，恢复连接后自动按序重发未确认操作（服务端按水位去重）</li>
            <li>• 操作时间线区分 未确认 / 已确认 / pending / 去重 四种状态</li>
            <li>• 光标锚定元素 ID，目标被删除后自动移动到最近可见元素</li>
            <li>• 删除的字符以 tombstone 标记保留；所有客户端确认水位越过后服务端压缩为快照</li>
            <li>• 选中文本可添加评论或建议修改；评论区间被完全删除后标记为孤立，接受建议生成普通事务（幂等），拒绝只改状态</li>
          </ul>
        </div>
      </div>
    </div>
  );
};

export default App;
