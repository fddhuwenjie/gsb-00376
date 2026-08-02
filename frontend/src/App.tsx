import React, { useState, useMemo } from 'react';
import { useEditor } from './hooks/useEditor';
import { Editor } from './components/Editor';
import { Toolbar } from './components/Toolbar';
import { StatusPanel } from './components/Timeline';
import { WorkspacePanel } from './components/WorkspacePanel';
import { ReviewPanel } from './components/ReviewPanel';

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
    connectedActors,
    connectionStatus,
    opStates,
    versionVector,
    stateHash,
    watermark,
    sendCursorPosition,
    requestCompaction,
    actorId,
  } = useEditor({ docId, userName });

  const handleNameSubmit = (e: React.FormEvent) => {
    e.preventDefault();
    if (tempName.trim()) {
      setUserName(tempName.trim());
      localStorage.setItem('crdt_user_name', tempName.trim());
      setShowNameInput(false);
    }
  };

  const wordCount = useMemo(() => text.trim().length, [text]);
  const lineCount = useMemo(() => text.split('\n').length, [text]);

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
          <p className="mt-4 text-sm text-gray-500 text-center">文档 ID: {docId}</p>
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
          opStates={opStates}
          connectedActors={connectedActors}
          actorId={actorId}
          userName={userName}
        />

        <StatusPanel
          opStates={opStates}
          versionVector={versionVector}
          watermark={watermark}
          stateHash={stateHash}
          onCompact={requestCompaction}
        />

        <WorkspacePanel workspaceId={docId} userName={userName} />

        <ReviewPanel reviewId={docId} userName={userName} />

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
            localActorId={actorId}
          />
        </div>

        <div className="bg-white rounded-lg shadow p-4">
          <h3 className="text-sm font-medium text-gray-700 mb-2">使用说明</h3>
          <ul className="text-xs text-gray-500 space-y-1">
            <li>• 在两个浏览器窗口打开同一文档 URL 即可体验多人协同编辑</li>
            <li>• 断网后可继续编辑，恢复连接后会按操作信封自动增量补齐</li>
            <li>• 每个操作都携带 {'{documentId, actorId, seq, opId, deps, payload}'} 信封</li>
            <li>• 光标锚定元素 ID，目标被删后会确定性地移动到最近可见元素</li>
            <li>• 删除以 tombstone 保留，仅当所有 actor 的确认水位越过后才压缩</li>
          </ul>
        </div>
      </div>
    </div>
  );
};

export default App;
