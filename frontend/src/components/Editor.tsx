import React, { useRef, useEffect, useState, useCallback } from 'react';
import { ClientDocument } from '../crdt/rga';
import { RemoteCursor } from '../network/websocket';

interface EditorProps {
  text: string;
  doc: ClientDocument | null;
  onInsert: (text: string, position: number) => void;
  onDelete: (start: number, end: number) => void;
  onCursorChange: (
    anchor: string | null, anchorDir: 1 | -1,
    selAnchor: string | null, selAnchorDir: 1 | -1,
  ) => void;
  remoteCursors: Map<string, RemoteCursor>;
  localActorId: string;
  disabled?: boolean;
}

const SITE_COLORS = [
  '#FF6B6B', '#4ECDC4', '#45B7D1', '#96CEB4',
  '#FFEAA7', '#DDA0DD', '#98D8C8', '#F7DC6F',
  '#BB8FCE', '#85C1E9', '#F8B500', '#00CED1',
];

function getSiteColor(id: string): string {
  let hash = 0;
  for (let i = 0; i < id.length; i++) {
    hash = id.charCodeAt(i) + ((hash << 5) - hash);
  }
  return SITE_COLORS[Math.abs(hash) % SITE_COLORS.length];
}

export const Editor: React.FC<EditorProps> = ({
  text, doc, onInsert, onDelete, onCursorChange,
  remoteCursors, localActorId, disabled = false,
}) => {
  const textareaRef = useRef<HTMLTextAreaElement>(null);
  const overlayRef = useRef<HTMLDivElement>(null);
  const [compositionStart, setCompositionStart] = useState<number | null>(null);
  const [textareaHeight, setTextareaHeight] = useState(0);
  const lastTextRef = useRef(text);

  useEffect(() => {
    if (textareaRef.current && lastTextRef.current !== text) {
      const textarea = textareaRef.current;
      const start = textarea.selectionStart;
      const end = textarea.selectionEnd;
      lastTextRef.current = text;
      textarea.value = text;
      const len = text.length;
      textarea.selectionStart = Math.min(start, len);
      textarea.selectionEnd = Math.min(end, len);
    }
  }, [text]);

  useEffect(() => {
    const update = () => {
      if (textareaRef.current) setTextareaHeight(textareaRef.current.scrollHeight);
    };
    update();
    window.addEventListener('resize', update);
    return () => window.removeEventListener('resize', update);
  }, [text]);

  const getCaretCoordinates = useCallback((el: HTMLTextAreaElement, position: number) => {
    const mirror = document.createElement('div');
    mirror.style.position = 'absolute';
    mirror.style.top = '-9999px';
    mirror.style.left = '-9999px';
    mirror.style.visibility = 'hidden';
    mirror.style.whiteSpace = 'pre-wrap';
    mirror.style.wordWrap = 'break-word';
    const computed = window.getComputedStyle(el);
    mirror.style.font = computed.font;
    mirror.style.padding = computed.padding;
    mirror.style.width = el.offsetWidth + 'px';
    mirror.textContent = el.value.substring(0, position);
    const marker = document.createElement('span');
    marker.textContent = '|';
    mirror.appendChild(marker);
    document.body.appendChild(mirror);
    const mr = marker.getBoundingClientRect();
    const fr = mirror.getBoundingClientRect();
    document.body.removeChild(mirror);
    return { top: mr.top - fr.top, left: mr.left - fr.left, height: mr.height };
  }, []);

  const emitCursor = useCallback(() => {
    if (!doc || !textareaRef.current) return;
    const ta = textareaRef.current;
    const vis = doc.rga.visibleList();
    const startPos = Math.min(ta.selectionStart, ta.selectionEnd);
    const endPos = Math.max(ta.selectionStart, ta.selectionEnd);
    const anchor = startPos === 0 ? null : (vis[startPos - 1]?.id ?? null);
    const anchorDir: 1 | -1 = startPos === 0 ? 1 : -1;
    const selAnchor = endPos === 0 ? null : (vis[endPos - 1]?.id ?? null);
    const selDir: 1 | -1 = endPos === 0 ? 1 : -1;
    onCursorChange(anchor, anchorDir, selAnchor, selDir);
  }, [doc, onCursorChange]);

  const handleInput = useCallback((e: React.FormEvent<HTMLTextAreaElement>) => {
    if (disabled || compositionStart !== null) return;
    const textarea = e.currentTarget;
    const newValue = textarea.value;
    const oldValue = lastTextRef.current;
    let start = 0;
    while (start < oldValue.length && start < newValue.length && oldValue[start] === newValue[start]) start++;
    let oldEnd = oldValue.length, newEnd = newValue.length;
    while (oldEnd > start && newEnd > start && oldValue[oldEnd - 1] === newValue[newEnd - 1]) {
      oldEnd--; newEnd--;
    }
    if (oldEnd > start) onDelete(start, oldEnd);
    if (newEnd > start) onInsert(newValue.substring(start, newEnd), start);
  }, [onDelete, onInsert, compositionStart, disabled]);

  const handleCompositionEnd = useCallback((e: React.CompositionEvent<HTMLTextAreaElement>) => {
    if (disabled) { setCompositionStart(null); return; }
    const textarea = e.currentTarget;
    const newValue = textarea.value;
    const oldValue = lastTextRef.current;
    const start = compositionStart ?? textarea.selectionStart;
    let oldEnd = oldValue.length, newEnd = newValue.length;
    while (oldEnd > start && newEnd > start && oldValue[oldEnd - 1] === newValue[newEnd - 1]) {
      oldEnd--; newEnd--;
    }
    if (oldEnd > start) onDelete(start, oldEnd);
    if (newEnd > start) onInsert(newValue.substring(start, newEnd), start);
    setCompositionStart(null);
  }, [onDelete, onInsert, compositionStart, disabled]);

  const handleSelect = useCallback(() => {
    if (!textareaRef.current || disabled) return;
    emitCursor();
  }, [emitCursor, disabled]);

  const handleKeyDown = useCallback((e: React.KeyboardEvent<HTMLTextAreaElement>) => {
    if (disabled) return;
    const textarea = e.currentTarget;
    if (e.key === 'Tab') {
      e.preventDefault();
      const { selectionStart } = textarea;
      onInsert('  ', selectionStart);
      setTimeout(() => {
        textarea.selectionStart = textarea.selectionEnd = selectionStart + 2;
        emitCursor();
      }, 0);
      return;
    }
    if ((e.metaKey || e.ctrlKey) && (e.key === 'z' || e.key === 'y')) {
      e.preventDefault();
      return;
    }
    setTimeout(handleSelect, 0);
  }, [onInsert, handleSelect, emitCursor, disabled]);

  const renderRemoteCursors = () => {
    if (!doc || !textareaRef.current) return null;
    const ta = textareaRef.current;
    const elements: React.ReactNode[] = [];
    const lineHeight = 24;
    remoteCursors.forEach((cursor, actorId) => {
      if (actorId === localActorId) return;
      const pos = doc.rga.resolveCursor(cursor.anchor, cursor.anchorDir);
      const selPos = doc.rga.resolveCursor(cursor.selAnchor, cursor.selAnchorDir);
      if (pos < 0 || pos > text.length) return;
      const coords = getCaretCoordinates(ta, Math.min(pos, text.length));
      const color = getSiteColor(actorId);
      const userName = cursor.userName;
      const a = Math.min(pos, selPos);
      const b = Math.max(pos, selPos);
      if (a !== b) {
        let p = a;
        while (p < b) {
          const lineStart = text.lastIndexOf('\n', p - 1) + 1;
          const lineEnd = text.indexOf('\n', p);
          const actualEnd = lineEnd === -1 ? text.length : lineEnd;
          const segEnd = Math.min(b, actualEnd);
          const sc = getCaretCoordinates(ta, p);
          const ec = getCaretCoordinates(ta, segEnd);
          elements.push(
            <div key={`sel-${actorId}-${p}`}
              className="absolute pointer-events-none opacity-30 rounded"
              style={{ left: sc.left + 8, top: sc.top + 8, width: Math.max(ec.left - sc.left, 2), height: lineHeight, backgroundColor: color }} />
          );
          p = segEnd + 1;
        }
      }
      elements.push(
        <div key={`cur-${actorId}`} className="absolute pointer-events-none"
          style={{ left: coords.left + 8, top: coords.top + 8, width: 2, height: coords.height || lineHeight, backgroundColor: color }}>
          <div className="absolute -top-5 left-0 px-1.5 py-0.5 text-xs text-white rounded whitespace-nowrap"
            style={{ backgroundColor: color }}>{userName}</div>
        </div>
      );
    });
    return elements;
  };

  return (
    <div className="relative w-full h-full">
      <div ref={overlayRef}
        className="absolute top-0 left-0 w-full pointer-events-none z-10 overflow-hidden"
        style={{ height: textareaHeight }}>
        {renderRemoteCursors()}
      </div>
      <textarea
        ref={textareaRef}
        className="w-full h-full p-2 font-mono text-base leading-6 resize-none border border-gray-300 rounded focus:outline-none focus:border-blue-500 focus:ring-1 focus:ring-blue-500"
        style={{ minHeight: '400px' }}
        value={text}
        onChange={handleInput}
        onCompositionStart={() => textareaRef.current && setCompositionStart(textareaRef.current.selectionStart)}
        onCompositionEnd={handleCompositionEnd}
        onSelect={handleSelect}
        onKeyDown={handleKeyDown}
        onClick={handleSelect}
        onMouseUp={handleSelect}
        spellCheck={false}
        disabled={disabled}
        placeholder="开始输入..."
      />
    </div>
  );
};
