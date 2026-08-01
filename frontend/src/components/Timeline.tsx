import React, { useState, useEffect, useRef } from 'react';
import { Operation } from '../crdt/rga';
import { getApiUrl } from '../config/api';

interface TimelineProps {
  docId: string;
  onReplay: (timestamp: string) => Promise<void>;
  onStopReplay: () => void;
  isReplaying: boolean;
  allOperations: Operation[];
}

export const Timeline: React.FC<TimelineProps> = ({
  docId,
  onReplay,
  onStopReplay,
  isReplaying,
  allOperations
}) => {
  const [timelinePoints, setTimelinePoints] = useState<Array<{ timestamp: string; opCount: number }>>([]);
  const [currentTime, setCurrentTime] = useState<string>('');
  const [isDragging, setIsDragging] = useState(false);
  const [replayTime, setReplayTime] = useState<string>('');
  const timelineRef = useRef<HTMLDivElement>(null);

  useEffect(() => {
    const fetchTimeline = async () => {
      try {
        const response = await fetch(getApiUrl(`/api/docs/${docId}/timeline`));
        const data = await response.json();
        setTimelinePoints(data.timeline || []);
      } catch (e) {
        console.error('Failed to fetch timeline:', e);
      }
    };
    fetchTimeline();
  }, [docId]);

  useEffect(() => {
    const updateTime = () => {
      const now = new Date();
      setCurrentTime(now.toISOString());
    };
    updateTime();
    const timer = setInterval(updateTime, 1000);
    return () => clearInterval(timer);
  }, []);

  const getMinMaxTimes = () => {
    const now = new Date();
    if (timelinePoints.length === 0) {
      return {
        min: new Date(now.getTime() - 3600000),
        max: now
      };
    }
    let min = new Date(timelinePoints[0].timestamp);
    let max = new Date(timelinePoints[timelinePoints.length - 1].timestamp);
    
    if (isNaN(min.getTime())) min = new Date(now.getTime() - 3600000);
    if (isNaN(max.getTime())) max = now;
    
    if (min.getTime() >= max.getTime()) {
      min = new Date(now.getTime() - 3600000);
      max = now;
    }
    
    return { min, max };
  };

  const { min, max } = getMinMaxTimes();

  const handleSliderChange = async (e: React.ChangeEvent<HTMLInputElement>) => {
    const value = parseInt(e.target.value, 10);
    const minTime = min.getTime();
    const maxTime = max.getTime();
    const targetTime = new Date(minTime + (value / 100) * (maxTime - minTime));
    const isoTime = targetTime.toISOString();
    setReplayTime(isoTime);

    if (!isDragging) {
      await onReplay(isoTime);
    }
  };

  const handleMouseDown = () => {
    setIsDragging(true);
  };

  const handleMouseUp = async () => {
    setIsDragging(false);
    if (replayTime) {
      await onReplay(replayTime);
    }
  };

  const handlePlayback = async () => {
    if (timelinePoints.length === 0) return;

    const startTime = min.getTime();
    const endTime = max.getTime();
    const duration = 5000;
    const steps = 100;
    const stepDuration = duration / steps;

    let currentStep = 0;

    const playStep = async () => {
      if (currentStep > steps) {
        onStopReplay();
        return;
      }

      const progress = currentStep / steps;
      const targetTime = new Date(startTime + progress * (endTime - startTime));
      await onReplay(targetTime.toISOString());
      setReplayTime(targetTime.toISOString());

      currentStep++;
      setTimeout(playStep, stepDuration);
    };

    playStep();
  };

  const formatTime = (isoString: string) => {
    try {
      const d = new Date(isoString);
      return d.toLocaleString('zh-CN', {
        month: '2-digit',
        day: '2-digit',
        hour: '2-digit',
        minute: '2-digit',
        second: '2-digit'
      });
    } catch {
      return isoString;
    }
  };

  const getSliderValue = () => {
    const minTime = min.getTime();
    const maxTime = max.getTime();
    
    if (minTime >= maxTime) return 100;
    
    if (isReplaying && replayTime) {
      const replayT = new Date(replayTime).getTime();
      if (isNaN(replayT)) return 100;
      return Math.min(100, Math.max(0, ((replayT - minTime) / (maxTime - minTime)) * 100));
    }
    return 100;
  };

  return (
    <div className="bg-white rounded-lg shadow p-4 mb-4">
      <div className="flex items-center justify-between mb-3">
        <h3 className="text-sm font-medium text-gray-700">历史时间轴</h3>
        <div className="flex gap-2">
          {isReplaying ? (
            <button
              onClick={onStopReplay}
              className="px-3 py-1 text-sm bg-red-500 text-white rounded hover:bg-red-600 transition-colors"
            >
              退出回放
            </button>
          ) : (
            <button
              onClick={handlePlayback}
              disabled={timelinePoints.length === 0}
              className="px-3 py-1 text-sm bg-blue-500 text-white rounded hover:bg-blue-600 transition-colors disabled:bg-gray-300 disabled:cursor-not-allowed"
            >
              播放历史
            </button>
          )}
        </div>
      </div>

      <div ref={timelineRef} className="relative">
        <div className="h-2 bg-gray-200 rounded-full relative overflow-hidden">
          <div
            className="absolute top-0 left-0 h-full bg-blue-500 rounded-full transition-all"
            style={{ width: `${getSliderValue()}%` }}
          />
          {timelinePoints.map((point, index) => {
            const minTime = min.getTime();
            const maxTime = max.getTime();
            const pointTime = new Date(point.timestamp).getTime();
            
            if (minTime >= maxTime || isNaN(pointTime)) return null;
            
            const pos = ((pointTime - minTime) / (maxTime - minTime)) * 100;
            return (
              <div
                key={index}
                className="absolute top-0 w-1 h-full bg-blue-700 opacity-50"
                style={{ left: `${Math.min(100, Math.max(0, pos))}%` }}
                title={`${formatTime(point.timestamp)} - ${point.opCount} 次操作`}
              />
            );
          })}
        </div>

        <input
          type="range"
          min="0"
          max="100"
          value={getSliderValue()}
          onChange={handleSliderChange}
          onMouseDown={handleMouseDown}
          onMouseUp={handleMouseUp}
          onTouchStart={handleMouseDown}
          onTouchEnd={handleMouseUp}
          className="absolute top-0 left-0 w-full h-full opacity-0 cursor-pointer"
          style={{ height: '8px' }}
        />
      </div>

      <div className="flex justify-between mt-2 text-xs text-gray-500">
        <span>{formatTime(min.toISOString())}</span>
        {isReplaying && replayTime && (
          <span className="text-blue-600 font-medium">
            回放中: {formatTime(replayTime)}
          </span>
        )}
        <span>{formatTime(max.toISOString())}</span>
      </div>

      <div className="mt-3 text-xs text-gray-500">
        总操作数: {allOperations.length} | 时间点: {timelinePoints.length}
      </div>
    </div>
  );
};
