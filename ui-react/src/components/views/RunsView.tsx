import { useState, useEffect, useMemo, useRef, Fragment } from 'react';
import type { ReactNode } from 'react';
import type { ExtractionRun, TableResult, Strategy } from '../../types';
import { StrategyBadge } from '../common/StrategyBadge';
import {
    formatDuration,
    formatTableDuration,
    formatTimestamp,
} from '../../utils/format';
import {
    Zap,
    RefreshCw,
    Trash2,
    CheckCircle2,
    AlertCircle,
    Clock,
    ChevronDown,
    ChevronRight,
    Copy,
    Check,
    Terminal,
    AlertTriangle,
} from 'lucide-react';

export interface RunsViewProps {
    runs: ExtractionRun[];
    currentRunId: number | null;
    onRefreshRuns: () => Promise<void> | void;
    onClearRuns: () => Promise<void> | void;
}

// SQL keywords for lightweight syntax highlighting
const SQL_KEYWORDS = new Set([
    'SELECT', 'FROM', 'WHERE', 'JOIN', 'INNER', 'LEFT', 'RIGHT', 'OUTER', 'FULL', 'CROSS',
    'ON', 'AND', 'OR', 'NOT', 'IN', 'IS', 'NULL', 'LIKE', 'BETWEEN', 'EXISTS',
    'GROUP', 'BY', 'HAVING', 'ORDER', 'ASC', 'DESC', 'TOP', 'DISTINCT',
    'UNION', 'ALL', 'AS', 'WITH', 'NOLOCK', 'TABLESAMPLE', 'OVER', 'PARTITION',
    'ROW_NUMBER', 'CASE', 'WHEN', 'THEN', 'ELSE', 'END', 'CAST', 'CONVERT',
    'MIN', 'MAX', 'COUNT', 'SUM', 'AVG', 'COALESCE', 'DATEADD', 'DATEDIFF',
    'SYS_CHANGE_VERSION', 'SYS_CHANGE_OPERATION', 'CHANGETABLE', 'CHANGES',
    'CDC', 'FN_CDC_GET_ALL_CHANGES', 'HASHBYTES', 'CONCAT_WS'
]);

function highlightSql(query: string): ReactNode[] {
    const regex = /('(?:''|[^'])*'|--[^\n]*|\/\*[\s\S]*?\*\/|\b\d+(?:\.\d+)?\b|\b[A-Za-z_][A-Za-z0-9_]*\b|[^\s\w]+|\s+)/g;
    const parts = query.match(regex) || [query];

    return parts.map((part, idx) => {
        if (part.startsWith("'") && part.endsWith("'")) {
            return <span key={idx} className="sql-token-string">{part}</span>;
        }
        if (part.startsWith('--') || part.startsWith('/*')) {
            return <span key={idx} className="sql-token-comment">{part}</span>;
        }
        if (/^\d+(?:\.\d+)?$/.test(part)) {
            return <span key={idx} className="sql-token-number">{part}</span>;
        }
        if (SQL_KEYWORDS.has(part.toUpperCase())) {
            return <span key={idx} className="sql-token-keyword">{part}</span>;
        }
        return <span key={idx}>{part}</span>;
    });
}

/**
 * Normalizes TableResult string strategy into Strategy object for StrategyBadge
 */
function parseTableStrategy(strategyStr: string | null): {
    strategy: Strategy | null;
    use_hashing: boolean;
} {
    if (!strategyStr) {
        return { strategy: null, use_hashing: false };
    }
    const lower = strategyStr.toLowerCase();
    if (lower.includes('hash')) {
        return { strategy: 'FullExtract', use_hashing: true };
    }
    if (strategyStr === 'Cdc' || strategyStr === 'CDC') {
        return { strategy: { Cdc: {} }, use_hashing: false };
    }
    if (strategyStr === 'ChangeTracking' || strategyStr === 'CT') {
        return { strategy: { ChangeTracking: {} }, use_hashing: false };
    }
    if (strategyStr.startsWith('Watermark') || strategyStr.startsWith('WM')) {
        const match = strategyStr.match(/\((.*?)\)/);
        return {
            strategy: { Watermark: { column: match ? match[1] : '' } },
            use_hashing: false,
        };
    }
    return { strategy: 'FullExtract', use_hashing: false };
}

function getStatusIcon(status: string) {
    switch (status) {
        case 'completed':
            return <CheckCircle2 size={13} />;
        case 'running':
            return <Zap size={13} className="spinning" />;
        case 'failed':
            return <AlertCircle size={13} />;
        case 'pending':
        default:
            return <Clock size={13} />;
    }
}

export function RunsView({
    runs,
    currentRunId,
    onRefreshRuns,
    onClearRuns,
}: RunsViewProps) {
    // ─── Local State ───────────────────────────────────────────
    const [isRefreshing, setIsRefreshing] = useState(false);
    const [confirmingClear, setConfirmingClear] = useState(false);
    const confirmClearTimer = useRef<ReturnType<typeof setTimeout> | null>(null);

    // Live clock for active run elapsed calculation
    const [now, setNow] = useState<number>(() => Date.now());

    // Set of run IDs that are expanded, plus overrides for active runs collapsed by user
    const [expandedRuns, setExpandedRuns] = useState<Set<number>>(() => {
        const initial = new Set<number>();
        if (runs.length > 0) {
            // Latest run expanded by default
            initial.add(runs[0].id);
            for (const r of runs) {
                if (r.status === 'running' || r.status === 'pending') {
                    initial.add(r.id);
                }
            }
        }
        return initial;
    });
    const [collapsedActiveRuns, setCollapsedActiveRuns] = useState<Set<number>>(() => new Set());

    // Set of open SQL query viewers: `${runId}:${schema}.${table}`
    const [openQueries, setOpenQueries] = useState<Set<string>>(new Set());
    // Key of query recently copied to clipboard
    const [copiedQueryKey, setCopiedQueryKey] = useState<string | null>(null);
    const copyTimeoutRef = useRef<ReturnType<typeof setTimeout> | null>(null);

    // ─── Active Run Telemetry ───────────────────────────────────
    const activeRun = useMemo(() => {
        if (currentRunId != null) {
            const matching = runs.find((r) => r.id === currentRunId);
            if (matching && (matching.status === 'running' || matching.status === 'pending')) {
                return matching;
            }
        }
        return runs.find((r) => r.status === 'running' || r.status === 'pending') ?? null;
    }, [runs, currentRunId]);

    // Interval ticker for live elapsed timer during active run
    useEffect(() => {
        if (!activeRun) return;
        const timer = setInterval(() => {
            setNow(Date.now());
        }, 1000);
        return () => clearInterval(timer);
    }, [activeRun]);

    const activeRunIds = useMemo(() => {
        const ids = new Set<number>();
        if (currentRunId != null) ids.add(currentRunId);
        for (const r of runs) {
            if (r.status === 'running' || r.status === 'pending') {
                ids.add(r.id);
            }
        }
        return ids;
    }, [runs, currentRunId]);

    // Cleanup timers on unmount
    useEffect(() => {
        return () => {
            if (confirmClearTimer.current) clearTimeout(confirmClearTimer.current);
            if (copyTimeoutRef.current) clearTimeout(copyTimeoutRef.current);
        };
    }, []);

    // ─── Actions ───────────────────────────────────────────────
    const handleRefresh = async () => {
        try {
            setIsRefreshing(true);
            await onRefreshRuns();
        } finally {
            setIsRefreshing(false);
        }
    };

    const handleClearClick = async () => {
        if (!confirmingClear) {
            setConfirmingClear(true);
            if (confirmClearTimer.current) clearTimeout(confirmClearTimer.current);
            confirmClearTimer.current = setTimeout(() => {
                setConfirmingClear(false);
            }, 3000);
        } else {
            if (confirmClearTimer.current) clearTimeout(confirmClearTimer.current);
            setConfirmingClear(false);
            await onClearRuns();
        }
    };

    const toggleRunExpanded = (runId: number) => {
        const currentlyExpanded =
            expandedRuns.has(runId) || (activeRunIds.has(runId) && !collapsedActiveRuns.has(runId));
        setExpandedRuns((prev) => {
            const next = new Set(prev);
            if (currentlyExpanded) {
                next.delete(runId);
            } else {
                next.add(runId);
            }
            return next;
        });
        if (activeRunIds.has(runId)) {
            setCollapsedActiveRuns((prev) => {
                const next = new Set(prev);
                if (currentlyExpanded) {
                    next.add(runId);
                } else {
                    next.delete(runId);
                }
                return next;
            });
        }
    };

    const toggleQuery = (queryKey: string) => {
        setOpenQueries((prev) => {
            const next = new Set(prev);
            if (next.has(queryKey)) {
                next.delete(queryKey);
            } else {
                next.add(queryKey);
            }
            return next;
        });
    };

    const handleCopyQuery = async (key: string, queryText: string) => {
        try {
            if (navigator.clipboard && navigator.clipboard.writeText) {
                await navigator.clipboard.writeText(queryText);
            } else {
                const textarea = document.createElement('textarea');
                textarea.value = queryText;
                textarea.style.position = 'fixed';
                textarea.style.opacity = '0';
                document.body.appendChild(textarea);
                textarea.select();
                document.execCommand('copy');
                document.body.removeChild(textarea);
            }
            if (copyTimeoutRef.current) clearTimeout(copyTimeoutRef.current);
            setCopiedQueryKey(key);
            copyTimeoutRef.current = setTimeout(() => {
                setCopiedQueryKey(null);
            }, 2000);
        } catch {
            /* ignore copy errors */
        }
    };

    // ─── Computed Values ───────────────────────────────────────
    const liveElapsed = useMemo(() => {
        if (!activeRun) return '';
        const startMs = new Date(activeRun.started_at).getTime();
        if (isNaN(startMs)) return '—';
        const totalSec = Math.max(0, Math.floor((now - startMs) / 1000));
        const mins = Math.floor(totalSec / 60);
        const secs = totalSec % 60;
        if (mins >= 60) {
            const hours = Math.floor(mins / 60);
            return `${hours}h ${mins % 60}m ${secs}s`;
        }
        return mins > 0 ? `${mins}m ${secs}s` : `${secs}s`;
    }, [activeRun, now]);

    const activeProgressPct = useMemo(() => {
        if (!activeRun || activeRun.tables_total === 0) return 0;
        return Math.min(100, Math.round((activeRun.tables_completed / activeRun.tables_total) * 100));
    }, [activeRun]);

    const activeRunningTable = useMemo(() => {
        return activeRun?.table_results?.find((t) => t.status === 'running') ?? null;
    }, [activeRun]);

    return (
        <div className="runs-view workspace-view">
            {/* View Header */}
            <div className="runs-view-header">
                <div className="runs-header-title-group">
                    <div className="runs-header-title">
                        <Zap size={18} className="runs-title-icon" />
                        <span>Extraction Runs</span>
                        {activeRun && (
                            <span className="runs-active-indicator-badge">
                                <span className="runs-pulse-dot" />
                                LIVE
                            </span>
                        )}
                    </div>
                    <p className="runs-header-subtitle">
                        Real-time execution telemetry, table progress metrics, and compiled SQL query inspection.
                    </p>
                </div>

                <div className="runs-header-actions">
                    <button
                        type="button"
                        className="btn btn-secondary runs-action-btn"
                        onClick={handleRefresh}
                        disabled={isRefreshing}
                        title="Refresh run history"
                    >
                        <RefreshCw size={14} className={isRefreshing ? 'spinning' : ''} />
                        <span>Refresh</span>
                    </button>

                    <button
                        type="button"
                        className={`btn runs-action-btn ${confirmingClear ? 'btn-danger runs-clear-confirm-active' : 'btn-secondary'}`}
                        onClick={handleClearClick}
                        disabled={runs.length === 0}
                        title={confirmingClear ? 'Click again to permanently clear run history' : 'Clear all run history'}
                    >
                        {confirmingClear ? (
                            <>
                                <AlertTriangle size={14} />
                                <span>Confirm Clear (3s)</span>
                            </>
                        ) : (
                            <>
                                <Trash2 size={14} />
                                <span>Clear History</span>
                            </>
                        )}
                    </button>
                </div>
            </div>

            {/* Main Content Area */}
            <div className="runs-content">
                {/* Live Active Run Banner */}
                {activeRun && (
                    <div className="runs-live-banner">
                        <div className="runs-live-banner-top">
                            <div className="runs-live-badge-group">
                                <span className="runs-pulse-dot" />
                                <span className={`run-status-badge status-${activeRun.status}`}>
                                    {getStatusIcon(activeRun.status)}
                                    <span>{activeRun.status.toUpperCase()}</span>
                                </span>
                                <span className="runs-live-id font-mono">Run #{activeRun.id}</span>
                                <span className="runs-live-timestamp">
                                    <Clock size={13} />
                                    Started {formatTimestamp(activeRun.started_at)}
                                </span>
                            </div>

                            <div className="runs-live-timer font-mono">
                                <span className="runs-timer-label">Elapsed:</span>
                                <strong className="runs-timer-val">
                                    {activeRun.status === 'running' ? liveElapsed : 'Queued'}
                                </strong>
                            </div>
                        </div>

                        {/* Overall Progress Bar */}
                        <div className="runs-live-progress-section">
                            <div className="runs-live-progress-labels">
                                <span className="runs-live-progress-title">Overall Pipeline Progress</span>
                                <span className="runs-live-progress-ratio font-mono">
                                    {activeRun.tables_completed} of {activeRun.tables_total} tables ({activeProgressPct}%)
                                </span>
                            </div>
                            <div className="runs-progress-track">
                                <div
                                    className="runs-progress-fill"
                                    style={{ width: `${activeProgressPct}%` }}
                                />
                            </div>
                        </div>

                        {/* Live Metrics Cards */}
                        <div className="runs-live-metrics-row">
                            <div className="runs-live-metric-card">
                                <span className="metric-label">Tables Progress</span>
                                <span className="metric-value font-mono">
                                    {activeRun.tables_completed} / {activeRun.tables_total}
                                </span>
                            </div>

                            <div className="runs-live-metric-card">
                                <span className="metric-label">Rows Extracted</span>
                                <span className="metric-value font-mono">
                                    {activeRun.rows_total.toLocaleString()}
                                </span>
                            </div>

                            {activeRun.tables_failed > 0 && (
                                <div className="runs-live-metric-card metric-error">
                                    <span className="metric-label">Failed Tables</span>
                                    <span className="metric-value font-mono">
                                        {activeRun.tables_failed}
                                    </span>
                                </div>
                            )}

                            {activeRunningTable && (
                                <div className="runs-live-metric-card metric-active-table">
                                    <span className="metric-label">Active Table</span>
                                    <div className="active-table-details">
                                        <span className="font-mono active-table-name">
                                            {activeRunningTable.schema}.{activeRunningTable.table}
                                        </span>
                                        {activeRunningTable.total_rows != null && activeRunningTable.total_rows > 0 && (
                                            <span className="active-table-progress-text font-mono">
                                                {activeRunningTable.rows_processed.toLocaleString()} / {activeRunningTable.total_rows.toLocaleString()}
                                                {' '}({Math.min(100, Math.round((activeRunningTable.rows_processed / activeRunningTable.total_rows) * 100))}%)
                                            </span>
                                        )}
                                    </div>
                                </div>
                            )}
                        </div>
                    </div>
                )}

                {/* Runs List or Empty State */}
                {runs.length === 0 ? (
                    <div className="runs-empty-container">
                        <div className="runs-empty-card">
                            <div className="runs-empty-icon">
                                <Zap size={32} />
                            </div>
                            <h3 className="runs-empty-title">No Extraction Runs Yet</h3>
                            <p className="runs-empty-desc">
                                Trigger an extraction from the Catalog Explorer or execute a scheduled job to inspect real-time execution telemetry, throughput, and compiled SQL queries.
                            </p>
                            <button
                                type="button"
                                className="btn btn-secondary runs-empty-refresh-btn"
                                onClick={handleRefresh}
                                disabled={isRefreshing}
                            >
                                <RefreshCw size={14} className={isRefreshing ? 'spinning' : ''} />
                                <span>Check for Runs</span>
                            </button>
                        </div>
                    </div>
                ) : (
                    <div className="runs-cards-list">
                        {runs.map((run) => {
                            const isExpanded =
                                expandedRuns.has(run.id) ||
                                (activeRunIds.has(run.id) && !collapsedActiveRuns.has(run.id));
                            const isActive = run.status === 'running' || run.status === 'pending';

                            return (
                                <div
                                    key={run.id}
                                    className={`run-card ${isActive ? 'is-active' : ''}`}
                                >
                                    {/* Run Card Header */}
                                    <div
                                        className="run-card-header"
                                        onClick={() => toggleRunExpanded(run.id)}
                                        role="button"
                                        tabIndex={0}
                                        onKeyDown={(e) => {
                                            if (e.key === 'Enter' || e.key === ' ') {
                                                e.preventDefault();
                                                toggleRunExpanded(run.id);
                                            }
                                        }}
                                        aria-expanded={isExpanded}
                                    >
                                        <div className="run-card-header-left">
                                            <span className="run-expand-chevron">
                                                {isExpanded ? (
                                                    <ChevronDown size={16} />
                                                ) : (
                                                    <ChevronRight size={16} />
                                                )}
                                            </span>
                                            <span className="run-card-id font-mono">Run #{run.id}</span>
                                            <span className={`run-status-badge status-${run.status}`}>
                                                {getStatusIcon(run.status)}
                                                <span>{run.status.toUpperCase()}</span>
                                            </span>
                                            <span className="run-card-time font-mono">
                                                <Clock size={13} />
                                                {formatTimestamp(run.started_at)}
                                            </span>
                                            {run.options && (
                                                <span style={{ display: 'inline-flex', gap: 4, flexWrap: 'wrap' }}>
                                                    {run.options.force_full && (
                                                        <span className="run-card-stats-pill" style={{ color: 'var(--status-warning)' }}>
                                                            Force Full
                                                        </span>
                                                    )}
                                                    {run.options.track_deletes && (
                                                        <span className="run-card-stats-pill">Track Deletes</span>
                                                    )}
                                                    {run.options.auto_reseed_on_gap && (
                                                        <span className="run-card-stats-pill">Auto-Reseed</span>
                                                    )}
                                                    {run.options.batch_size !== undefined && (
                                                        <span className="run-card-stats-pill font-mono">
                                                            Batch: {run.options.batch_size.toLocaleString()}
                                                        </span>
                                                    )}
                                                    {run.options.concurrency !== undefined && (
                                                        <span className="run-card-stats-pill font-mono">
                                                            Concurrency: {run.options.concurrency}
                                                        </span>
                                                    )}
                                                </span>
                                            )}
                                        </div>

                                        <div className="run-card-header-right">
                                            <div className="run-card-stats-pill">
                                                <span className="stat-label">Tables:</span>
                                                <strong className="font-mono">
                                                    {run.tables_completed}/{run.tables_total}
                                                </strong>
                                            </div>

                                            <div className="run-card-stats-pill">
                                                <span className="stat-label">Rows:</span>
                                                <strong className="font-mono">
                                                    {run.rows_total.toLocaleString()}
                                                </strong>
                                            </div>

                                            {run.tables_failed > 0 && (
                                                <div className="run-card-stats-pill pill-error">
                                                    <AlertCircle size={12} />
                                                    <span className="stat-label">Failed:</span>
                                                    <strong className="font-mono">
                                                        {run.tables_failed}
                                                    </strong>
                                                </div>
                                            )}

                                            <div className="run-card-duration font-mono">
                                                <Clock size={12} />
                                                <span>{formatDuration(run.started_at, run.completed_at)}</span>
                                            </div>
                                        </div>
                                    </div>

                                    {/* Expanded Table Results Breakdown */}
                                    {isExpanded && (
                                        <div className="run-card-body">
                                            {run.table_results?.length > 0 ? (
                                                <div className="run-details-wrapper">
                                                    <table className="run-details-table">
                                                        <thead>
                                                            <tr>
                                                                <th style={{ width: '40px' }}>#</th>
                                                                <th>Table</th>
                                                                <th>Strategy</th>
                                                                <th>Status</th>
                                                                <th style={{ textAlign: 'right' }}>Rows Extracted</th>
                                                                <th style={{ textAlign: 'right' }}>Duration</th>
                                                                <th style={{ textAlign: 'center', width: '90px' }}>SQL Query</th>
                                                            </tr>
                                                        </thead>
                                                        <tbody>
                                                            {run.table_results.map((t: TableResult, idx: number) => {
                                                                const queryKey = `${run.id}:${t.schema}.${t.table}`;
                                                                const isQueryOpen = openQueries.has(queryKey);
                                                                const parsed = parseTableStrategy(t.strategy);
                                                                const errorMsg = (t as { error?: string | null }).error;

                                                                return (
                                                                    <Fragment key={idx}>
                                                                        <tr>
                                                                            <td className="table-row-num font-mono">
                                                                                {idx + 1}
                                                                            </td>
                                                                            <td>
                                                                                <span className="font-mono table-full-name">
                                                                                    {t.schema}.{t.table}
                                                                                </span>
                                                                            </td>
                                                                            <td>
                                                                                <StrategyBadge
                                                                                    strategy={parsed.strategy}
                                                                                    use_hashing={parsed.use_hashing}
                                                                                    hasPK={true}
                                                                                    short={true}
                                                                                />
                                                                            </td>
                                                                            <td>
                                                                                <div className="table-status-cell">
                                                                                    <span className={`table-status-pill status-${t.status}`}>
                                                                                        {getStatusIcon(t.status)}
                                                                                        <span>{t.status}</span>
                                                                                    </span>
                                                                                    {t.status === 'running' && t.total_rows != null && t.total_rows > 0 && (
                                                                                        <div className="table-progress-mini">
                                                                                            <div
                                                                                                className="table-progress-mini-bar"
                                                                                                style={{
                                                                                                    width: `${Math.min(100, Math.round((t.rows_processed / t.total_rows) * 100))}%`
                                                                                                }}
                                                                                            />
                                                                                        </div>
                                                                                    )}
                                                                                </div>
                                                                            </td>
                                                                            <td style={{ textAlign: 'right', whiteSpace: 'nowrap' }} className="font-mono">
                                                                                {t.status === 'running' ? (
                                                                                    <span>
                                                                                        {t.rows_processed.toLocaleString()}
                                                                                        {t.total_rows ? ` / ${t.total_rows.toLocaleString()}` : ''}
                                                                                    </span>
                                                                                ) : (
                                                                                    t.rows_extracted != null
                                                                                        ? t.rows_extracted.toLocaleString()
                                                                                        : (t.rows_processed > 0 ? t.rows_processed.toLocaleString() : '—')
                                                                                )}
                                                                            </td>
                                                                            <td style={{ textAlign: 'right', color: 'var(--text-secondary)' }} className="font-mono">
                                                                                {formatTableDuration(t.duration_seconds)}
                                                                            </td>
                                                                            <td style={{ textAlign: 'center' }}>
                                                                                {t.query ? (
                                                                                    <button
                                                                                        type="button"
                                                                                        className={`btn-query-toggle ${isQueryOpen ? 'active' : ''}`}
                                                                                        onClick={(e) => {
                                                                                            e.stopPropagation();
                                                                                            toggleQuery(queryKey);
                                                                                        }}
                                                                                        title={isQueryOpen ? 'Hide SQL query' : 'Inspect compiled SQL query'}
                                                                                    >
                                                                                        <Terminal size={12} />
                                                                                        <span>SQL</span>
                                                                                    </button>
                                                                                ) : (
                                                                                    <span className="text-muted font-mono">—</span>
                                                                                )}
                                                                            </td>
                                                                        </tr>

                                                                        {/* SQL Query Drawer */}
                                                                        {isQueryOpen && t.query && (
                                                                            <tr className="query-drawer-row">
                                                                                <td colSpan={7}>
                                                                                    <div className="query-drawer-content">
                                                                                        <div className="query-drawer-header">
                                                                                            <div className="query-drawer-title">
                                                                                                <Terminal size={13} className="text-accent" />
                                                                                                <span>Compiled Extraction Query:</span>
                                                                                                <span className="font-mono query-drawer-table-tag">
                                                                                                    {t.schema}.{t.table}
                                                                                                </span>
                                                                                            </div>

                                                                                            <button
                                                                                                type="button"
                                                                                                className="btn btn-sm btn-secondary copy-query-btn"
                                                                                                onClick={(e) => {
                                                                                                    e.stopPropagation();
                                                                                                    handleCopyQuery(queryKey, t.query!);
                                                                                                }}
                                                                                                title="Copy query to clipboard"
                                                                                            >
                                                                                                {copiedQueryKey === queryKey ? (
                                                                                                    <>
                                                                                                        <Check size={12} className="text-success" />
                                                                                                        <span className="text-success font-semibold">Copied!</span>
                                                                                                    </>
                                                                                                ) : (
                                                                                                    <>
                                                                                                        <Copy size={12} />
                                                                                                        <span>Copy Query</span>
                                                                                                    </>
                                                                                                )}
                                                                                            </button>
                                                                                        </div>

                                                                                        <pre className="query-drawer-code font-mono">
                                                                                            <code>{highlightSql(t.query)}</code>
                                                                                        </pre>
                                                                                    </div>
                                                                                </td>
                                                                            </tr>
                                                                        )}

                                                                        {/* Error Row (if table failed with error message) */}
                                                                        {errorMsg && (
                                                                            <tr className="table-error-row">
                                                                                <td colSpan={7}>
                                                                                    <div className="table-error-message">
                                                                                        <AlertCircle size={13} />
                                                                                        <span>Table Extraction Error: {errorMsg}</span>
                                                                                    </div>
                                                                                </td>
                                                                            </tr>
                                                                        )}
                                                                    </Fragment>
                                                                );
                                                            })}
                                                        </tbody>
                                                    </table>
                                                </div>
                                            ) : (
                                                <div className="runs-no-tables-msg">
                                                    No table extraction details recorded for this run.
                                                </div>
                                            )}
                                        </div>
                                    )}
                                </div>
                            );
                        })}
                    </div>
                )}
            </div>
        </div>
    );
}

export default RunsView;
