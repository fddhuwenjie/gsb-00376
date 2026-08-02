import React, { useRef, useEffect, useState, useCallback } from 'react';
import { RemoteCursor } from '../hooks/useEditor';

interface EditorProps {
  text: string;
  onInsert: (text: string, position: number) => void;
  onDelete: (start: number, end: number) => void;
  onCursorChange: (index: number) => void;
  cursors: Map<string, RemoteCursor>;
  localActorId: string;
  disabled?: boolean;
}

const ACTOR_COLORS = [
  '#FF6B6B', '#4ECDC4', '#45B7D1', '#96CEB4',
  '#FFEAA7', '#DDA0DD', '#98D8C8', '#F7DC6F',
  '#BB8FCE', '#85C1E9', '#F8B500', '#00CED1',
];

function getActorColor(actorId: string): string {
  let hash = 0;
  for (let i = 0; i < actorId.length; i++) {
    hash = actorId.charCodeAt(i) + ((hash << 5) - hash);
  }
  return ACTOR_COLORS[Math.abs(hash) % ACTOR_COLORS.length];
}

export const Editor: React.FC<EditorProps> = ({
  text,
  onInsert,
  onDelete,
  onCursorChange,
  cursors,
  localActorId,
  disabled = false,
}) => {
  const textareaRef = useRef<HTMLTextAreaElement>(null);
  const [compositionStart, setCompositionStart] = useState<number | null>(null);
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

  const diffAndEmit = useCallback(
    (newValue: string) => {
      const oldValue = lastTextRef.current;
      let start = 0;
      while (
        start < oldValue.length &&
        start < newValue.length &&
        oldValue[start] === newValue[start]
      ) {
        start++;
      }
      let oldEnd = oldValue.length;
      let newEnd = newValue.length;
      while (
        oldEnd > start &&
        newEnd > start &&
        oldValue[oldEnd - 1] === newValue[newEnd - 1]
      ) {
        oldEnd--;
        newEnd--;
      }
      if (oldEnd > start) onDelete(start, oldEnd);
      if (newEnd > start) onInsert(newValue.substring(start, newEnd), start);
    },
    [onDelete, onInsert]
  );

  const handleInput = useCallback(
    (e: React.FormEvent<HTMLTextAreaElement>) => {
      if (disabled || compositionStart !== null) return;
      diffAndEmit(e.currentTarget.value);
    },
    [diffAndEmit, compositionStart, disabled]
  );

  const handleCompositionStart = useCallback(() => {
    if (textareaRef.current) setCompositionStart(textareaRef.current.selectionStart);
  }, []);

  const handleCompositionEnd = useCallback(
    (e: React.CompositionEvent<HTMLTextAreaElement>) => {
      if (disabled) {
        setCompositionStart(null);
        return;
      }
      diffAndEmit(e.currentTarget.value);
      setCompositionStart(null);
    },
    [diffAndEmit, disabled]
  );

  const handleSelect = useCallback(() => {
    if (!textareaRef.current || disabled) return;
    onCursorChange(textareaRef.current.selectionStart);
  }, [onCursorChange, disabled]);

  return (
    <div className="relative w-full h-full">
      <div className="flex flex-wrap gap-2 mb-2 min-h-[20px]">
        {Array.from(cursors.values())
          .filter((c) => c.actorId !== localActorId)
          .map((c) => (
            <span
              key={c.actorId}
              className="text-xs px-2 py-0.5 rounded text-white"
              style={{ backgroundColor: getActorColor(c.actorId) }}
              title={`光标锚定可见位置 ${c.index}`}
            >
              {c.userName} @ {c.index}
            </span>
          ))}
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
        onClick={handleSelect}
        onKeyUp={handleSelect}
        spellCheck={false}
        disabled={disabled}
        placeholder="开始输入..."
      />
    </div>
  );
};
