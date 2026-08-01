import React, { useState, useMemo } from 'react';
import { useEditor } from './hooks/useEditor';
import { Editor } from './components/Editor';
import { Toolbar } from './components/Toolbar';
import { Timeline } from './components/Timeline';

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
    insertText,
    deleteRange,
    cursors,
    connectedSites,
    connectionStatus,
    pendingOpsCount,
    sendCursorPosition,
    isReplaying,
    startReplay,
    stopReplay,
    getAllOperations,
    siteId
  } = useEditor({ docId, userName });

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

        <Timeline
          docId={docId}
          onReplay={startReplay}
          onStopReplay={stopReplay}
          isReplaying={isReplaying}
          allOperations={getAllOperations()}
        />

        {isReplaying && (
          <div className="bg-yellow-50 border-l-4 border-yellow-400 p-4 mb-4 rounded">
            <div className="flex items-center">
              <div className="flex-shrink-0">
                <svg className="h-5 w-5 text-yellow-400" viewBox="0 0 20 20" fill="currentColor">
                  <path fillRule="evenodd" d="M8.257 3.099c.765-1.36 2.722-1.36 3.486 0l5.58 9.92c.75 1.334-.213 2.98-1.742 2.98H4.42c-1.53 0-2.493-1.646-1.743-2.98l5.58-9.92zM11 13a1 1 0 11-2 0 1 1 0 012 0zm-1-8a1 1 0 00-1 1v3a1 1 0 002 0V6a1 1 0 00-1-1z" clipRule="evenodd" />
                </svg>
              </div>
              <div className="ml-3">
                <p className="text-sm text-yellow-700">
                  <strong>历史回放模式</strong> - 你正在查看历史版本，无法编辑。
                </p>
              </div>
              <button
                onClick={stopReplay}
                className="ml-auto px-3 py-1 text-sm bg-yellow-500 text-white rounded hover:bg-yellow-600"
              >
                返回编辑
              </button>
            </div>
          </div>
        )}

        <div className="bg-white rounded-lg shadow p-4 mb-4">
          <div className="flex items-center justify-between mb-3">
            <h2 className="text-lg font-medium text-gray-700">文档内容</h2>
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
            isReplaying={isReplaying}
          />
        </div>

        <div className="bg-white rounded-lg shadow p-4">
          <h3 className="text-sm font-medium text-gray-700 mb-2">使用说明</h3>
          <ul className="text-xs text-gray-500 space-y-1">
            <li>• 在两个浏览器窗口打开同一文档 URL 即可体验多人协同编辑</li>
            <li>• 断网后可继续编辑，恢复连接后会自动同步所有修改</li>
            <li>• 拖动时间轴滑块可以查看任意历史时刻的文档状态</li>
            <li>• 不同颜色的光标表示不同用户的输入位置和选区</li>
            <li>• 删除的字符以 tombstone 标记（visible=false）保留，确保合并正确性</li>
          </ul>
        </div>
      </div>
    </div>
  );
};

export default App;
