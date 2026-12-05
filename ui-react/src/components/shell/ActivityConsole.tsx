import { useState, useRef, useEffect } from 'react';
import type { LogEntry } from '../../types';
import { formatTimeOnly } from '../../utils/format';
import { ChevronDown, ChevronUp, Terminal, Trash2 } from 'lucide-react';

export interface ActivityConsoleProps {
    logs: LogEntry[];
    onClearLogs: () => void;
}

type LogFilterLevel = 'ALL' | 'INFO' | 'SUCCESS' | 'WARN' | 'ERROR';

export function ActivityConsole({ logs, onClearLogs }: ActivityConsoleProps) {
    const [expanded, setExpanded] = useState(false);
    const [filter, setFilter] = useState<LogFilterLevel>('ALL');
    const [search, setSearch] = useState('');
    const [autoScroll, setAutoScroll] = useState(true);
    const [confirmingClear, setConfirmingClear] = useState(false);

    const bodyRef = useRef<HTMLDivElement>(null);
    const clearTimerRef = useRef<ReturnType<typeof setTimeout> | null>(null);

    // Auto-scroll to bottom when new logs arrive (if auto-scroll is active)
    useEffect(() => {
        if (expanded && autoScroll && bodyRef.current) {
            bodyRef.current.scrollTop = bodyRef.current.scrollHeight;
        }
    }, [logs, expanded, autoScroll]);

    // Clean up confirmation timer
    useEffect(() => {
        return () => {
            if (clearTimerRef.current) clearTimeout(clearTimerRef.current);
        };
    }, []);

    const filteredLogs = logs.filter((entry) => {
        if (filter === 'INFO' && entry.level !== 'info') return false;
        if (filter === 'SUCCESS' && entry.level !== 'success') return false;
        if (filter === 'WARN' && entry.level !== 'warning') return false;
        if (filter === 'ERROR' && entry.level !== 'error') return false;

        if (search.trim()) {
            const query = search.trim().toLowerCase();
            const matchesMsg = entry.message.toLowerCase().includes(query);
            const matchesAction = entry.action.toLowerCase().includes(query);
            if (!matchesMsg && !matchesAction) return false;
        }

        return true;
    });

    const handleClearClick = () => {
        if (confirmingClear) {
            onClearLogs();
            setConfirmingClear(false);
            if (clearTimerRef.current) clearTimeout(clearTimerRef.current);
        } else {
            setConfirmingClear(true);
            if (clearTimerRef.current) clearTimeout(clearTimerRef.current);
            clearTimerRef.current = setTimeout(() => {
                setConfirmingClear(false);
            }, 3000);
        }
    };

    return (
        <div
            className="activity-console"
            style={{ height: expanded ? 196 : 36 }}
        >
            <div
                className="console-bar"
                onClick={() => setExpanded((prev) => !prev)}
                role="button"
                tabIndex={0}
                onKeyDown={(e) => {
                    if (e.key === 'Enter' || e.key === ' ') {
                        e.preventDefault();
                        setExpanded((prev) => !prev);
                    }
                }}
            >
                <div style={{ display: 'flex', alignItems: 'center', gap: 10, minWidth: 0, flex: 1, overflow: 'hidden' }}>
                    <div style={{ display: 'flex', alignItems: 'center', gap: 6, flexShrink: 0 }}>
                        <Terminal size={14} style={{ color: 'var(--accent-primary)', flexShrink: 0 }} />
                        <span
                            style={{
                                fontWeight: 600,
                                fontSize: 12,
                                textTransform: 'uppercase',
                                letterSpacing: '0.04em',
                                whiteSpace: 'nowrap',
                            }}
                        >
                            Activity Console
                        </span>
                        <span
                            className="rail-badge tabular-nums"
                            title={`${logs.length} total entries`}
                        >
                            {logs.length}
                        </span>
                    </div>

                    {/* Log level filter chips */}
                    <div
                        className="console-filters"
                        onClick={(e) => e.stopPropagation()}
                    >
                        {(['ALL', 'INFO', 'SUCCESS', 'WARN', 'ERROR'] as const).map((lvl) => (
                            <button
                                key={lvl}
                                type="button"
                                className={`console-chip ${filter === lvl ? 'active' : ''}`}
                                onClick={() => setFilter(lvl)}
                            >
                                {lvl}
                            </button>
                        ))}
                    </div>
                </div>

                <div
                    style={{ display: 'flex', alignItems: 'center', gap: 6, flexShrink: 0 }}
                    onClick={(e) => e.stopPropagation()}
                >
                    {/* Search Input */}
                    <input
                        type="text"
                        placeholder="Search logs..."
                        value={search}
                        onChange={(e) => setSearch(e.target.value)}
                        className="form-input console-search-input"
                        style={{
                            padding: '2px 8px',
                            fontSize: 11,
                            height: 24,
                            borderRadius: 4,
                        }}
                    />

                    {/* Auto-scroll toggle */}
                    <button
                        type="button"
                        className={`btn btn-sm ${autoScroll ? 'btn-secondary' : 'btn-ghost'}`}
                        onClick={() => setAutoScroll((prev) => !prev)}
                        title={autoScroll ? 'Auto-scroll is ON' : 'Auto-scroll is paused'}
                        style={{
                            padding: '2px 8px',
                            fontSize: 11,
                            height: 24,
                            gap: 4,
                            color: autoScroll ? 'var(--accent-primary)' : 'var(--text-muted)',
                        }}
                    >
                        Auto-scroll
                    </button>

                    {/* Clear Logs with 2-step confirmation */}
                    {confirmingClear ? (
                        <button
                            type="button"
                            className="btn btn-danger btn-sm"
                            onClick={handleClearClick}
                            title="Confirm clear all logs"
                            style={{ padding: '2px 8px', fontSize: 11, height: 24 }}
                        >
                            Confirm?
                        </button>
                    ) : (
                        <button
                            type="button"
                            className="btn btn-ghost btn-icon"
                            onClick={handleClearClick}
                            title="Clear logs"
                            style={{ width: 24, height: 24, minWidth: 24, minHeight: 24, padding: 2 }}
                        >
                            <Trash2 size={13} />
                        </button>
                    )}

                    {/* Expand/Collapse Toggle */}
                    <button
                        type="button"
                        className="btn btn-ghost btn-icon"
                        onClick={() => setExpanded((prev) => !prev)}
                        title={expanded ? 'Collapse console' : 'Expand console'}
                        style={{ width: 24, height: 24, minWidth: 24, minHeight: 24, padding: 2 }}
                    >
                        {expanded ? <ChevronDown size={14} /> : <ChevronUp size={14} />}
                    </button>
                </div>
            </div>

            {/* Monospace scrolling log list */}
            {expanded && (
                <div className="console-body" ref={bodyRef}>
                    {filteredLogs.length === 0 ? (
                        <div
                            style={{
                                padding: '24px 16px',
                                textAlign: 'center',
                                color: 'var(--text-muted)',
                                fontSize: 12,
                                fontStyle: 'italic',
                            }}
                        >
                            {logs.length === 0
                                ? 'No logs recorded yet.'
                                : 'No logs match the current filter.'}
                        </div>
                    ) : (
                        filteredLogs.map((entry) => (
                            <div className="log-entry" key={entry.id}>
                                <span className="log-time tabular-nums">
                                    {formatTimeOnly(entry.timestamp)}
                                </span>
                                <span className={`log-level ${entry.level}`}>
                                    {entry.level}
                                </span>
                                <span className="log-action">[{entry.action}]</span>
                                <span className="log-message">{entry.message}</span>
                            </div>
                        ))
                    )}
                </div>
            )}
        </div>
    );
}
