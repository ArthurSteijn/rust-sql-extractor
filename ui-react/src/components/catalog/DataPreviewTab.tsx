import { useCallback, useEffect, useMemo, useState } from 'react';
import { AlertTriangle, ArrowDown, ArrowUp, Copy, Database, Filter, HardDrive, RefreshCw, Search, X } from 'lucide-react';
import type { CatalogEntry, PreviewResponse, PreviewSide } from '../../types';
import { api } from '../../api';

interface DataPreviewTabProps {
    entry: CatalogEntry;
}

const LIMIT_OPTIONS = [50, 100, 250, 500, 1000];

function cellToString(val: unknown): string {
    if (val === null || val === undefined) return 'NULL';
    return typeof val === 'object' ? JSON.stringify(val) : String(val);
}

export function DataPreviewTab({ entry }: DataPreviewTabProps) {
    const tableKey = `${entry.schema}.${entry.table}`;
    const [side, setSide] = useState<PreviewSide>('source');
    const [limit, setLimit] = useState<number>(100);
    const [filterDraft, setFilterDraft] = useState<string>('');
    const [appliedFilter, setAppliedFilter] = useState<string>('');
    const [quickSearch, setQuickSearch] = useState<string>('');
    const [sort, setSort] = useState<{ col: string; dir: 'asc' | 'desc' } | null>(null);
    const [result, setResult] = useState<{ key: string; data: PreviewResponse | null; error: string | null } | null>(
        null,
    );
    const [nonce, setNonce] = useState(0);

    // Reset filter state when switching tables
    const [lastTableKey, setLastTableKey] = useState(tableKey);
    if (lastTableKey !== tableKey) {
        setLastTableKey(tableKey);
        setFilterDraft('');
        setAppliedFilter('');
        setQuickSearch('');
        setSort(null);
    }

    const requestKey = `${tableKey}:${side}:${limit}:${appliedFilter}:${nonce}`;
    const load = useCallback(() => setNonce((n) => n + 1), []);

    useEffect(() => {
        let cancelled = false;
        api.previewTable(entry.schema, entry.table, { side, filter: appliedFilter, limit })
            .then((data) => {
                if (!cancelled) setResult({ key: requestKey, data, error: null });
            })
            .catch((err: unknown) => {
                if (!cancelled)
                    setResult({
                        key: requestKey,
                        data: null,
                        error: err instanceof Error ? err.message : 'Failed to preview table data',
                    });
            });
        return () => {
            cancelled = true;
        };
    }, [entry.schema, entry.table, side, appliedFilter, limit, requestKey]);

    const data = result?.key === requestKey ? result.data : null;
    const error = result?.key === requestKey ? result.error : null;
    const isLoading = result?.key !== requestKey;

    const visibleRows = useMemo(() => {
        if (!data) return [];
        let rows = data.rows;
        const term = quickSearch.trim().toLowerCase();
        if (term) {
            rows = rows.filter((row) =>
                data.columns.some((c) => cellToString(row[c]).toLowerCase().includes(term)),
            );
        }
        if (sort) {
            const { col, dir } = sort;
            rows = [...rows].sort((a, b) => {
                const av = a[col];
                const bv = b[col];
                if (av == null && bv == null) return 0;
                if (av == null) return 1;
                if (bv == null) return -1;
                const cmp =
                    typeof av === 'number' && typeof bv === 'number'
                        ? av - bv
                        : cellToString(av).localeCompare(cellToString(bv), undefined, { numeric: true });
                return dir === 'asc' ? cmp : -cmp;
            });
        }
        return rows;
    }, [data, quickSearch, sort]);

    const applyFilter = () => setAppliedFilter(filterDraft.trim());
    const clearFilter = () => {
        setFilterDraft('');
        setAppliedFilter('');
    };
    const toggleSort = (col: string) =>
        setSort((s) => (s?.col !== col ? { col, dir: 'asc' } : s.dir === 'asc' ? { col, dir: 'desc' } : null));

    const isTargetMissing = side === 'target' && !!error && /not been extracted|no _delta_log|Not a Delta table/i.test(error);

    return (
        <div>
            {/* Controls row: side toggle + limit + refresh */}
            <div style={{ display: 'flex', alignItems: 'center', justifyContent: 'space-between', gap: 12, flexWrap: 'wrap', marginBottom: 12 }}>
                <div role="tablist" aria-label="Preview side" style={{ display: 'inline-flex', border: '1px solid var(--border-default)', borderRadius: 6, overflow: 'hidden' }}>
                    {(['source', 'target'] as PreviewSide[]).map((s) => (
                        <button
                            key={s}
                            type="button"
                            role="tab"
                            aria-selected={side === s}
                            className={`btn btn-sm ${side === s ? 'btn-primary' : 'btn-secondary'}`}
                            style={{ borderRadius: 0, border: 'none' }}
                            onClick={() => setSide(s)}
                        >
                            {s === 'source' ? <Database size={13} /> : <HardDrive size={13} />}
                            <span>{s === 'source' ? 'Source (SQL Server)' : 'Target (Extracted Delta)'}</span>
                        </button>
                    ))}
                </div>

                <div style={{ display: 'flex', alignItems: 'center', gap: 10 }}>
                    <label style={{ fontSize: 12, color: 'var(--text-secondary)' }} htmlFor="preview-limit">
                        Rows
                    </label>
                    <select
                        id="preview-limit"
                        className="form-input"
                        style={{ width: 90, padding: '4px 8px' }}
                        value={limit}
                        onChange={(e) => setLimit(parseInt(e.target.value, 10))}
                    >
                        {LIMIT_OPTIONS.map((n) => (
                            <option key={n} value={n}>
                                {n}
                            </option>
                        ))}
                    </select>
                    <button type="button" className="btn btn-secondary btn-sm" onClick={load} disabled={isLoading}>
                        <RefreshCw size={13} className={isLoading ? 'spinning' : ''} />
                        <span>{isLoading ? 'Loading...' : 'Refresh'}</span>
                    </button>
                </div>
            </div>

            {/* [source] reference */}
            <div style={{ display: 'flex', alignItems: 'center', gap: 8, flexWrap: 'wrap', marginBottom: 10, fontSize: 12 }}>
                <span style={{ fontSize: 11, fontWeight: 600, textTransform: 'uppercase', letterSpacing: 0.5, color: 'var(--text-secondary)' }}>
                    {side === 'source' ? 'Source' : 'Target'}
                </span>
                <code className="sql-preview-badge" title="Data reference">
                    {data?.source_ref ?? (side === 'source' ? `[${entry.schema}].[${entry.table}]` : `${entry.schema}/${entry.table}`)}
                </code>
                {data?.query && (
                    <>
                        <span style={{ fontSize: 11, fontWeight: 600, textTransform: 'uppercase', letterSpacing: 0.5, color: 'var(--text-secondary)', marginLeft: 6 }}>
                            Query
                        </span>
                        <code className="sql-preview-badge" style={{ maxWidth: '100%', overflow: 'hidden', textOverflow: 'ellipsis' }} title={data.query}>
                            {data.query}
                        </code>
                        <button
                            type="button"
                            className="btn btn-secondary btn-sm"
                            title="Copy query"
                            onClick={() => void navigator.clipboard?.writeText(data.query)}
                        >
                            <Copy size={12} />
                        </button>
                    </>
                )}
            </div>

            {/* Filter bar */}
            <form
                onSubmit={(e) => {
                    e.preventDefault();
                    applyFilter();
                }}
                style={{ display: 'flex', gap: 8, alignItems: 'center', flexWrap: 'wrap', marginBottom: 10 }}
            >
                <div style={{ position: 'relative', flex: 1, minWidth: 260 }}>
                    <Filter size={14} style={{ position: 'absolute', left: 10, top: '50%', transform: 'translateY(-50%)', color: 'var(--text-muted)' }} />
                    <input
                        type="text"
                        className="form-input font-mono"
                        style={{ paddingLeft: 30 }}
                        placeholder="WHERE predicate, e.g. CustomerID > 100 AND LastName LIKE 'A%'"
                        value={filterDraft}
                        onChange={(e) => setFilterDraft(e.target.value)}
                        aria-label="Filter predicate"
                    />
                </div>
                <button type="submit" className="btn btn-primary btn-sm" disabled={filterDraft.trim() === appliedFilter}>
                    Apply
                </button>
                {appliedFilter && (
                    <button type="button" className="btn btn-secondary btn-sm" onClick={clearFilter}>
                        <X size={13} />
                        <span>Clear</span>
                    </button>
                )}
                {entry.custom_filter && (
                    <button
                        type="button"
                        className="btn btn-secondary btn-sm"
                        title="Use the table's configured extraction filter"
                        onClick={() => setFilterDraft(entry.custom_filter ?? '')}
                    >
                        Use table filter
                    </button>
                )}
            </form>
            <div style={{ fontSize: 11, color: 'var(--text-muted)', marginBottom: 12 }}>
                Supports column comparisons (=, &lt;&gt;, &lt;, &gt;, …), IS [NOT] NULL, [NOT] IN, BETWEEN, LIKE combined with AND / OR / NOT.
                The same predicate is applied server-side to the source (T-SQL) or the target (Delta).
            </div>

            {/* Results */}
            {isLoading ? (
                <div style={{ padding: 48, textAlign: 'center', color: 'var(--text-secondary)' }}>
                    <RefreshCw size={24} className="spinning" style={{ margin: '0 auto 12px', display: 'block' }} />
                    <div>{side === 'source' ? 'Querying source database...' : 'Reading extracted Delta table...'}</div>
                </div>
            ) : isTargetMissing ? (
                <div className="empty-state" style={{ padding: 32 }}>
                    <HardDrive size={32} style={{ color: 'var(--text-muted)', opacity: 0.6 }} />
                    <div style={{ color: 'var(--text-secondary)' }}>
                        No extracted data found for this table yet. Run an extraction to populate the target.
                    </div>
                </div>
            ) : error ? (
                <div style={{ padding: 20, borderRadius: 8, background: 'rgba(239, 68, 68, 0.1)', border: '1px solid rgba(239, 68, 68, 0.25)', color: 'var(--status-error)' }}>
                    <div style={{ display: 'flex', alignItems: 'center', gap: 8, fontWeight: 600, marginBottom: 4 }}>
                        <AlertTriangle size={16} />
                        <span>Failed to fetch preview</span>
                    </div>
                    <div style={{ fontSize: 13, marginBottom: 12 }}>{error}</div>
                    <button type="button" className="btn btn-secondary btn-sm" onClick={load}>
                        Retry
                    </button>
                </div>
            ) : data ? (
                <>
                    <div style={{ display: 'flex', alignItems: 'center', justifyContent: 'space-between', gap: 12, marginBottom: 8, flexWrap: 'wrap' }}>
                        <div style={{ position: 'relative', width: 260 }}>
                            <Search size={13} style={{ position: 'absolute', left: 9, top: '50%', transform: 'translateY(-50%)', color: 'var(--text-muted)' }} />
                            <input
                                type="text"
                                className="form-input"
                                style={{ paddingLeft: 28, padding: '4px 8px 4px 28px', fontSize: 12 }}
                                placeholder="Quick search loaded rows"
                                value={quickSearch}
                                onChange={(e) => setQuickSearch(e.target.value)}
                            />
                        </div>
                        <span className="tabular-nums" style={{ fontSize: 12, color: 'var(--text-secondary)' }}>
                            {quickSearch ? `${visibleRows.length} of ` : ''}
                            {data.rows.length} rows{appliedFilter ? ' (filtered)' : ''}
                            {data.rows.length >= data.limit ? ` · limit ${data.limit} reached` : ''}
                        </span>
                    </div>
                    {visibleRows.length > 0 ? (
                        <div className="preview-table-wrapper" style={{ border: '1px solid var(--border-default)', borderRadius: 8 }}>
                            <table className="preview-table">
                                <thead>
                                    <tr>
                                        <th className="preview-row-num">#</th>
                                        {data.columns.map((col) => (
                                            <th key={col} onClick={() => toggleSort(col)} style={{ cursor: 'pointer', userSelect: 'none' }} title="Sort loaded rows">
                                                <span style={{ display: 'inline-flex', alignItems: 'center', gap: 4 }}>
                                                    {col}
                                                    {sort?.col === col && (sort.dir === 'asc' ? <ArrowUp size={11} /> : <ArrowDown size={11} />)}
                                                </span>
                                            </th>
                                        ))}
                                    </tr>
                                </thead>
                                <tbody>
                                    {visibleRows.map((row, idx) => (
                                        <tr key={idx}>
                                            <td className="preview-row-num tabular-nums">{idx + 1}</td>
                                            {data.columns.map((col) => {
                                                const val = row[col];
                                                const isNull = val === null || val === undefined;
                                                const display = cellToString(val);
                                                return (
                                                    <td key={col} title={display}>
                                                        {isNull ? <span className="badge-null">NULL</span> : <span className="preview-cell">{display}</span>}
                                                    </td>
                                                );
                                            })}
                                        </tr>
                                    ))}
                                </tbody>
                            </table>
                        </div>
                    ) : (
                        <div style={{ padding: 32, textAlign: 'center', color: 'var(--text-muted)' }}>
                            {data.rows.length === 0 ? 'Query returned 0 rows.' : `No loaded rows match "${quickSearch}".`}
                        </div>
                    )}
                </>
            ) : null}
        </div>
    );
}

export default DataPreviewTab;
