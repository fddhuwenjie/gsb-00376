import React, { useRef, useEffect, useState, useCallback } from 'react';
import { CursorInfo } from '../crdt/rga';

interface EditorProps {
  text: string;
  onInsert: (text: string, position: number) => void;
  onDelete: (start: number, end: number) => void;
  onCursorChange: (position: number, selectionStart?: number, selectionEnd?: number) => void;
  cursors: Map<string, CursorInfo>;
  localSiteId: string;
  disabled?: boolean;
  isReplaying?: boolean;
}

const SITE_COLORS = [
  '#FF6B6B', '#4ECDC4', '#45B7D1', '#96CEB4',
  '#FFEAA7', '#DDA0DD', '#98D8C8', '#F7DC6F',
  '#BB8FCE', '#85C1E9', '#F8B500', '#00CED1'
];

function getSiteColor(siteId: string): string {
  let hash = 0;
  for (let i = 0; i < siteId.length; i++) {
    hash = siteId.charCodeAt(i) + ((hash << 5) - hash);
  }
  const index = Math.abs(hash) % SITE_COLORS.length;
  return SITE_COLORS[index];
}

export const Editor: React.FC<EditorProps> = ({
  text,
  onInsert,
  onDelete,
  onCursorChange,
  cursors,
  localSiteId,
  disabled = false,
  isReplaying = false
}) => {
  const textareaRef = useRef<HTMLTextAreaElement>(null);
  const overlayRef = useRef<HTMLDivElement>(null);
  const containerRef = useRef<HTMLDivElement>(null);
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

      if (!isReplaying) {
        const len = text.length;
        textarea.selectionStart = Math.min(start, len);
        textarea.selectionEnd = Math.min(end, len);
      }
    }
  }, [text, isReplaying]);

  useEffect(() => {
    const updateHeight = () => {
      if (textareaRef.current) {
        setTextareaHeight(textareaRef.current.scrollHeight);
      }
    };
    updateHeight();
    window.addEventListener('resize', updateHeight);
    return () => window.removeEventListener('resize', updateHeight);
  }, [text]);

  const getCaretCoordinates = useCallback((element: HTMLTextAreaElement, position: number) => {
    const mirror = document.createElement('div');
    mirror.style.position = 'absolute';
    mirror.style.top = '-9999px';
    mirror.style.left = '-9999px';
    mirror.style.visibility = 'hidden';
    mirror.style.whiteSpace = 'pre-wrap';
    mirror.style.wordWrap = 'break-word';

    const computed = window.getComputedStyle(element);
    mirror.style.font = computed.font;
    mirror.style.fontSize = computed.fontSize;
    mirror.style.fontFamily = computed.fontFamily;
    mirror.style.lineHeight = computed.lineHeight;
    mirror.style.padding = computed.padding;
    mirror.style.width = element.offsetWidth + 'px';

    const textBefore = element.value.substring(0, position);
    mirror.textContent = textBefore;

    const marker = document.createElement('span');
    marker.textContent = '|';
    mirror.appendChild(marker);

    document.body.appendChild(mirror);

    const markerRect = marker.getBoundingClientRect();
    const mirrorRect = mirror.getBoundingClientRect();

    document.body.removeChild(mirror);

    return {
      top: markerRect.top - mirrorRect.top,
      left: markerRect.left - mirrorRect.left,
      height: markerRect.height
    };
  }, []);

  const handleInput = useCallback((e: React.FormEvent<HTMLTextAreaElement>) => {
    if (isReplaying || disabled) return;
    if (compositionStart !== null) return;

    const textarea = e.currentTarget;
    const newValue = textarea.value;
    const oldValue = lastTextRef.current;

    let start = 0;
    while (start < oldValue.length && start < newValue.length && oldValue[start] === newValue[start]) {
      start++;
    }

    let oldEnd = oldValue.length;
    let newEnd = newValue.length;
    while (oldEnd > start && newEnd > start && oldValue[oldEnd - 1] === newValue[newEnd - 1]) {
      oldEnd--;
      newEnd--;
    }

    if (oldEnd > start) {
      onDelete(start, oldEnd);
    }

    if (newEnd > start) {
      const insertedText = newValue.substring(start, newEnd);
      onInsert(insertedText, start);
    }
  }, [onDelete, onInsert, compositionStart, isReplaying, disabled]);

  const handleCompositionStart = useCallback(() => {
    if (textareaRef.current) {
      setCompositionStart(textareaRef.current.selectionStart);
    }
  }, []);

  const handleCompositionEnd = useCallback((e: React.CompositionEvent<HTMLTextAreaElement>) => {
    if (isReplaying || disabled) {
      setCompositionStart(null);
      return;
    }

    const textarea = e.currentTarget;
    const newValue = textarea.value;
    const oldValue = lastTextRef.current;

    const start = compositionStart ?? textarea.selectionStart;

    let oldEnd = oldValue.length;
    let newEnd = newValue.length;
    while (oldEnd > start && newEnd > start && oldValue[oldEnd - 1] === newValue[newEnd - 1]) {
      oldEnd--;
      newEnd--;
    }

    if (oldEnd > start) {
      onDelete(start, oldEnd);
    }

    if (newEnd > start) {
      const insertedText = newValue.substring(start, newEnd);
      onInsert(insertedText, start);
    }

    setCompositionStart(null);
  }, [onDelete, onInsert, compositionStart, isReplaying, disabled]);

  const handleSelect = useCallback(() => {
    if (!textareaRef.current || isReplaying || disabled) return;

    const { selectionStart, selectionEnd } = textareaRef.current;
    onCursorChange(selectionEnd, selectionStart, selectionEnd);
  }, [onCursorChange, isReplaying, disabled]);

  const handleKeyDown = useCallback((e: React.KeyboardEvent<HTMLTextAreaElement>) => {
    if (isReplaying || disabled) return;

    const textarea = e.currentTarget;

    if (e.key === 'Tab') {
      e.preventDefault();
      const { selectionStart, selectionEnd } = textarea;
      onInsert('  ', selectionStart);
      setTimeout(() => {
        textarea.selectionStart = textarea.selectionEnd = selectionStart + 2;
      }, 0);
      return;
    }

    if ((e.metaKey || e.ctrlKey) && e.key === 'z' && !e.shiftKey) {
      e.preventDefault();
      return;
    }

    setTimeout(handleSelect, 0);
  }, [onInsert, handleSelect, isReplaying, disabled]);

  const handleClick = useCallback(() => {
    setTimeout(handleSelect, 0);
  }, [handleSelect]);

  const renderRemoteCursors = () => {
    const textarea = textareaRef.current;
    if (!textarea) return null;

    const elements: React.ReactNode[] = [];
    const lineHeight = 24;

    cursors.forEach((cursor, siteId) => {
      if (siteId === localSiteId) return;
      if (cursor.cursorPosition < 0 || cursor.cursorPosition > text.length) return;

      const coords = getCaretCoordinates(textarea, cursor.cursorPosition);
      const color = getSiteColor(siteId);
      const userName = cursors.get(siteId)?.userName || 'Anonymous';

      if (cursor.selectionStart !== undefined && cursor.selectionEnd !== undefined &&
          cursor.selectionStart !== cursor.selectionEnd) {
        const selStart = Math.min(cursor.selectionStart, cursor.selectionEnd);
        const selEnd = Math.max(cursor.selectionStart, cursor.selectionEnd);

        let currentPos = selStart;
        while (currentPos < selEnd) {
          const lineStart = text.lastIndexOf('\n', currentPos - 1) + 1;
          const lineEnd = text.indexOf('\n', currentPos);
          const actualLineEnd = lineEnd === -1 ? text.length : lineEnd;
          const segmentEnd = Math.min(selEnd, actualLineEnd);

          const startCoords = getCaretCoordinates(textarea, currentPos);
          const endCoords = getCaretCoordinates(textarea, segmentEnd);

          elements.push(
            <div
              key={`selection-${siteId}-${currentPos}`}
              className="absolute pointer-events-none opacity-30 rounded"
              style={{
                left: startCoords.left + 8,
                top: startCoords.top + 8,
                width: Math.max(endCoords.left - startCoords.left, 2),
                height: lineHeight,
                backgroundColor: color
              }}
            />
          );

          currentPos = segmentEnd + 1;
        }
      }

      elements.push(
        <div
          key={`cursor-${siteId}`}
          className="absolute pointer-events-none"
          style={{
            left: coords.left + 8,
            top: coords.top + 8,
            width: 2,
            height: coords.height || lineHeight,
            backgroundColor: color
          }}
        >
          <div
            className="absolute -top-5 left-0 px-1.5 py-0.5 text-xs text-white rounded whitespace-nowrap"
            style={{ backgroundColor: color }}
          >
            {userName}
          </div>
        </div>
      );
    });

    return elements;
  };

  return (
    <div ref={containerRef} className="relative w-full h-full">
      <div
        ref={overlayRef}
        className="absolute top-0 left-0 w-full pointer-events-none z-10 overflow-hidden"
        style={{ height: textareaHeight }}
      >
        {renderRemoteCursors()}
      </div>

      <textarea
        ref={textareaRef}
        className="w-full h-full p-2 font-mono text-base leading-6 resize-none border border-gray-300 rounded focus:outline-none focus:border-blue-500 focus:ring-1 focus:ring-blue-500"
        style={{ minHeight: '400px' }}
        value={text}
        onChange={handleInput}
        onCompositionStart={handleCompositionStart}
        onCompositionEnd={handleCompositionEnd}
        onSelect={handleSelect}
        onKeyDown={handleKeyDown}
        onClick={handleClick}
        onMouseUp={handleClick}
        spellCheck={false}
        disabled={disabled || isReplaying}
        placeholder={isReplaying ? "历史回放模式..." : "开始输入..."}
      />
    </div>
  );
};
