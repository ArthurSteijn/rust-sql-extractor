import { Fragment, useCallback, useEffect, useState } from 'react';
import { AlertTriangle, ChevronDown, ChevronRight, Copy, History, Play, RefreshCw } from 'lucide-react';
import type { CatalogEntry, TableRunHistoryItem } from '../../types';
import { api } from '../../api';
import { formatExactCount, formatTableDuration, formatTimestamp } from '../../utils/format';

interface TableHistoryTabProps {
    entry: CatalogEntry;
    onExtractSingleTable: (schema: string, table: string) => void;
}

function formatStrategy(strategy: string | null | undefined): string {
    if (!strategy) return '—';
    return strategy;
}

export function TableHistoryTab({ entry, onExtractSingleTable }: TableHistoryTabProps) {
    const key = `${entry.schema}.${entry.table}`;
    const [state, setState] = useState<{ key: string; runs: TableRunHistoryItem[]; error: string | null } | null>(
        null,
    );
    const [nonce, setNonce] = useState(0);
    const [expanded, setExpanded] = useState<number | null>(null);

    // Re-fetch on table change, manual refresh / polling (nonce), and whenever the table's
    // last_extracted timestamp changes (the catalog is reloaded automatically when a run completes).
    const reqKey = `${key}:${entry.last_extracted ?? ''}:${nonce}`;
    const load = useCallback(() => setNonce((n) => n + 1), []);

    useEffect(() => {
        let cancelled = false;
        api.getTableRuns(entry.schema, entry.table)
            .then((res) => {
                if (!cancelled) setState({ key: reqKey, runs: res.runs, error: null });
            })
            .catch((err: unknown) => {
                if (!cancelled)
                    setState({
                        key: reqKey,
                        runs: [],
                        error: err instanceof Error ? err.message : 'Failed to load run history',
                    });
            });
        return () => {
            cancelled = true;
        };
    }, [entry.schema, entry.table, reqKey]);

    const [lastGood, setLastGood] = useState<{ key: string; runs: TableRunHistoryItem[] } | null>(null);
    if (state?.key === reqKey && !state.error && lastGood?.runs !== state.runs) {
        setLastGood({ key, runs: state.runs });
    }
    const loading = state?.key !== reqKey;
    // Keep showing the previous result for this table while refreshing
    const runs = state?.key === reqKey ? state.runs : lastGood?.key === key ? lastGood.runs : [];
    const error = state?.key === reqKey ? state.error : null;
    const lastRun = runs[0];
    const lastSuccess = runs.find((r) => r.status === 'completed');
    const anyActive = runs.some((r) => r.status === 'running' || r.status === 'pending');

    // Poll while a run for this table is in progress
    useEffect(() => {
        if (!anyActive) return;
        const id = window.setInterval(load, 3000);
        return () => window.clearInterval(id);
    }, [anyActive, load]);

    return (
        <div>
            <div
                style={{
                    display: 'flex',
                    alignItems: 'center',
                    justifyContent: 'space-between',
                    marginBottom: 14,
                    gap: 12,
                    flexWrap: 'wrap',
                }}
            >
                <div>
                    <h3 style={{ fontSize: 14, fontWeight: 600, margin: 0, color: 'var(--text-primary)' }}>
                        Extraction History
                    </h3>
                    <div style={{ fontSize: 12, color: 'var(--text-secondary)', marginTop: 2 }}>
                        All extraction runs that included [{entry.schema}].[{entry.table}], newest first.
                    </div>
                </div>
                <div style={{ display: 'flex', gap: 8 }}>
                    <button type="button" className="btn btn-secondary btn-sm" onClick={load} disabled={loading}>
                        <RefreshCw size={13} className={loading ? 'spinning' : ''} />
                        <span>Refresh</span>
                    </button>
                    <button
                        type="button"
                        className="btn btn-primary btn-sm"
                        onClick={() => onExtractSingleTable(entry.schema, entry.table)}
                    >
                        <Play size={13} />
                        <span>Extract Now</span>
                    </button>
                </div>
            </div>

            <div className="validation-grid" style={{ gridTemplateColumns: 'repeat(auto-fit, minmax(150px, 1fr))', marginBottom: 16 }}>
                <div className="validation-card">
                    <div className="validation-label">Last Run</div>
                    <div style={{ marginTop: 4 }}>
                        {lastRun ? (
                            <span className={`run-status-badge status-${lastRun.status}`}>{lastRun.status}</span>
                        ) : (
                            <span style={{ color: 'var(--text-muted)' }}>Never</span>
                        )}
                    </div>
                </div>
                <div className="validation-card">
                    <div className="validation-label">Last Successful</div>
                    <div className="validation-value tabular-nums" style={{ fontSize: 13 }}>
                        {lastSuccess ? formatTimestamp(lastSuccess.completed_at ?? lastSuccess.run_started_at) : '—'}
                    </div>
                </div>
                <div className="validation-card">
                    <div className="validation-label">Last Extracted (catalog)</div>
                    <div className="validation-value tabular-nums" style={{ fontSize: 13 }}>
                        {formatTimestamp(entry.last_extracted)}
                    </div>
                </div>
                <div className="validation-card">
                    <div className="validation-label">Runs Recorded</div>
                    <div className="validation-value tabular-nums">{runs.length}</div>
                </div>
            </div>

            {error ? (
                <div
                    style={{
                        padding: 16,
                        borderRadius: 8,
                        background: 'rgba(239, 68, 68, 0.1)',
                        border: '1px solid rgba(239, 68, 68, 0.25)',
                        color: 'var(--status-error)',
                        display: 'flex',
                        gap: 8,
                        alignItems: 'center',
                    }}
                >
                    <AlertTriangle size={16} />
                    <span>{error}</span>
                </div>
            ) : runs.length === 0 ? (
                <div className="empty-state" style={{ padding: 32 }}>
                    <History size={32} style={{ color: 'var(--text-muted)', opacity: 0.6 }} />
                    <div style={{ color: 'var(--text-secondary)' }}>
                        {loading ? 'Loading history...' : 'This table has not been extracted yet.'}
                    </div>
                </div>
            ) : (
                <div className="preview-table-wrapper" style={{ border: '1px solid var(--border-default)', borderRadius: 8 }}>
                    <table className="preview-table">
                        <thead>
                            <tr>
                                <th style={{ width: 28 }} />
                                <th>Run</th>
                                <th>Started</th>
                                <th>Status</th>
                                <th>Method</th>
                                <th>Rows</th>
                                <th>Duration</th>
                            </tr>
                        </thead>
                        <tbody>
                            {runs.map((r) => {
                                const isOpen = expanded === r.run_id;
                                const rows = r.rows_extracted ?? r.rows_processed;
                                return (
                                    <Fragment key={r.run_id}>
                                        <tr
                                            style={{ cursor: 'pointer' }}
                                            onClick={() => setExpanded(isOpen ? null : r.run_id)}
                                        >
                                            <td>{isOpen ? <ChevronDown size={14} /> : <ChevronRight size={14} />}</td>
                                            <td className="tabular-nums">#{r.run_id}</td>
                                            <td className="tabular-nums">{formatTimestamp(r.started_at ?? r.run_started_at)}</td>
                                            <td>
                                                <span className={`run-status-badge status-${r.status}`}>{r.status}</span>
                                            </td>
                                            <td>{formatStrategy(r.strategy)}</td>
                                            <td className="tabular-nums">
                                                {formatExactCount(rows)}
                                                {r.total_rows != null && r.status === 'running'
                                                    ? ` / ${formatExactCount(r.total_rows)}`
                                                    : ''}
                                            </td>
                                            <td className="tabular-nums">{formatTableDuration(r.duration_seconds)}</td>
                                        </tr>
                                        {isOpen && (
                                            <tr>
                                                <td />
                                                <td colSpan={6} style={{ whiteSpace: 'normal' }}>
                                                    {r.error && (
                                                        <div style={{ color: 'var(--status-error)', marginBottom: 8, fontSize: 12 }}>
                                                            <strong>Error:</strong> {r.error}
                                                        </div>
                                                    )}
                                                    {r.query ? (
                                                        <div style={{ display: 'flex', gap: 8, alignItems: 'flex-start' }}>
                                                            <code className="sql-preview-badge" style={{ whiteSpace: 'pre-wrap', flex: 1 }}>
                                                                {r.query}
                                                            </code>
                                                            <button
                                                                type="button"
                                                                className="btn btn-secondary btn-sm"
                                                                title="Copy query"
                                                                onClick={(e) => {
                                                                    e.stopPropagation();
                                                                    void navigator.clipboard?.writeText(r.query ?? '');
                                                                }}
                                                            >
                                                                <Copy size={12} />
                                                            </button>
                                                        </div>
                                                    ) : (
                                                        <span style={{ color: 'var(--text-muted)', fontSize: 12 }}>No query recorded.</span>
                                                    )}
                                                </td>
                                            </tr>
                                        )}
                                    </Fragment>
                                );
                            })}
                        </tbody>
                    </table>
                </div>
            )}
        </div>
    );
}

export default TableHistoryTab;
