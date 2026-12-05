import { useState, useEffect, useMemo, useCallback } from 'react';
import { api } from '../../api';
import { formatExactCount, formatRowCount } from '../../utils/format';
import {
    CheckCircle2,
    AlertTriangle,
    HelpCircle,
    MinusCircle,
    RefreshCw,
    Zap,
    Search,
    ArrowRight,
    ArrowUpDown,
    ChevronUp,
    ChevronDown,
    X,
    Database,
    Scale,
} from 'lucide-react';

export interface ValidationViewProps {
    onExtractTables: (tables: string[]) => void;
    onSelectTable: (key: string) => void;
}

export interface CompareRow {
    schema: string;
    table: string;
    source_count: number | null;
    target_count: number | null;
    match_status: string;
}

export interface CompareSummary {
    total: number;
    matched: number;
    mismatched: number;
    partial: number;
    no_data: number;
}

type StatusFilter = 'all' | 'match' | 'mismatch' | 'partial' | 'no_data';
type SortField = 'name' | 'source' | 'target' | 'delta' | 'status';
type SortDirection = 'asc' | 'desc';

const STATUS_ORDER: Record<string, number> = {
    mismatch: 0,
    partial: 1,
    no_data: 2,
    match: 3,
};

export function ValidationView({ onExtractTables, onSelectTable }: ValidationViewProps) {
    const [tables, setTables] = useState<CompareRow[]>([]);
    const [summary, setSummary] = useState<CompareSummary | null>(null);
    const [loading, setLoading] = useState<boolean>(true);
    const [isRefreshing, setIsRefreshing] = useState<boolean>(false);
    const [error, setError] = useState<string | null>(null);
    const [searchQuery, setSearchQuery] = useState<string>('');
    const [statusFilter, setStatusFilter] = useState<StatusFilter>('all');
    const [sortField, setSortField] = useState<SortField>('status');
    const [sortDirection, setSortDirection] = useState<SortDirection>('asc');

    const fetchData = useCallback(async (isManual = false) => {
        if (isManual) {
            setIsRefreshing(true);
        } else {
            setLoading(true);
        }
        setError(null);
        try {
            const data = await api.compareAll();
            setTables(data.tables ?? []);
            setSummary(data.summary ?? null);
        } catch (err) {
            setError(err instanceof Error ? err.message : 'Failed to load validation parity data');
        } finally {
            setLoading(false);
            setIsRefreshing(false);
        }
    }, []);

    useEffect(() => {
        let cancelled = false;
        api.compareAll()
            .then((data) => {
                if (cancelled) return;
                setTables(data.tables ?? []);
                setSummary(data.summary ?? null);
                setError(null);
            })
            .catch((err) => {
                if (!cancelled) {
                    setError(err instanceof Error ? err.message : 'Failed to load validation parity data');
                }
            })
            .finally(() => {
                if (!cancelled) {
                    setLoading(false);
                    setIsRefreshing(false);
                }
            });
        return () => {
            cancelled = true;
        };
    }, []);

    // Out-of-sync recovery targets: mismatch + partial
    const outOfSyncTables = useMemo(() => {
        return tables.filter(
            (t) => t.match_status === 'mismatch' || t.match_status === 'partial'
        );
    }, [tables]);

    const outOfSyncKeys = useMemo(() => {
        return outOfSyncTables.map((t) => `${t.schema}.${t.table}`);
    }, [outOfSyncTables]);

    const outOfSyncCount = outOfSyncKeys.length;

    // Filter by search query and active status KPI filter
    const filteredTables = useMemo(() => {
        const q = searchQuery.trim().toLowerCase();
        return tables.filter((row) => {
            if (statusFilter !== 'all' && row.match_status !== statusFilter) {
                return false;
            }
            if (q) {
                const fullKey = `${row.schema}.${row.table}`.toLowerCase();
                const matchesSchema = row.schema.toLowerCase().includes(q);
                const matchesTable = row.table.toLowerCase().includes(q);
                const matchesFull = fullKey.includes(q);
                if (!matchesSchema && !matchesTable && !matchesFull) {
                    return false;
                }
            }
            return true;
        });
    }, [tables, statusFilter, searchQuery]);

    // Sorting
    const handleSort = (field: SortField) => {
        if (sortField === field) {
            setSortDirection((prev) => (prev === 'asc' ? 'desc' : 'asc'));
        } else {
            setSortField(field);
            setSortDirection(
                field === 'source' || field === 'target' || field === 'delta' ? 'desc' : 'asc'
            );
        }
    };

    const sortedTables = useMemo(() => {
        return [...filteredTables].sort((a, b) => {
            const dir = sortDirection === 'asc' ? 1 : -1;
            switch (sortField) {
                case 'name': {
                    const nameA = `${a.schema}.${a.table}`.toLowerCase();
                    const nameB = `${b.schema}.${b.table}`.toLowerCase();
                    return dir * nameA.localeCompare(nameB);
                }
                case 'source': {
                    const sA = a.source_count;
                    const sB = b.source_count;
                    if (sA == null && sB == null) return 0;
                    if (sA == null) return 1;
                    if (sB == null) return -1;
                    return dir * (sA - sB);
                }
                case 'target': {
                    const tA = a.target_count;
                    const tB = b.target_count;
                    if (tA == null && tB == null) return 0;
                    if (tA == null) return 1;
                    if (tB == null) return -1;
                    return dir * (tA - tB);
                }
                case 'delta': {
                    const deltaA =
                        a.source_count != null && a.target_count != null
                            ? a.target_count - a.source_count
                            : null;
                    const deltaB =
                        b.source_count != null && b.target_count != null
                            ? b.target_count - b.source_count
                            : null;
                    if (deltaA == null && deltaB == null) return 0;
                    if (deltaA == null) return 1;
                    if (deltaB == null) return -1;
                    return dir * (deltaA - deltaB);
                }
                case 'status': {
                    const rankA = STATUS_ORDER[a.match_status] ?? 99;
                    const rankB = STATUS_ORDER[b.match_status] ?? 99;
                    if (rankA !== rankB) {
                        return dir * (rankA - rankB);
                    }
                    const nameA = `${a.schema}.${a.table}`.toLowerCase();
                    const nameB = `${b.schema}.${b.table}`.toLowerCase();
                    return nameA.localeCompare(nameB);
                }
                default:
                    return 0;
            }
        });
    }, [filteredTables, sortField, sortDirection]);

    const handleKpiClick = (target: StatusFilter) => {
        if (target === 'all') {
            setStatusFilter('all');
        } else {
            setStatusFilter((prev) => (prev === target ? 'all' : target));
        }
    };

    const handleReSyncAll = () => {
        if (outOfSyncCount === 0) return;
        onExtractTables(outOfSyncKeys);
    };

    const renderSortHeader = (
        label: string,
        field: SortField,
        align: 'left' | 'right' | 'center' = 'left',
        width?: string | number
    ) => {
        const isActive = sortField === field;
        return (
            <th
                className={`sortable-th ${isActive ? 'active' : ''}`}
                style={{ textAlign: align, width }}
                onClick={() => handleSort(field)}
                role="button"
                tabIndex={0}
                onKeyDown={(e) => {
                    if (e.key === 'Enter' || e.key === ' ') {
                        e.preventDefault();
                        handleSort(field);
                    }
                }}
                aria-sort={
                    isActive
                        ? sortDirection === 'asc'
                            ? 'ascending'
                            : 'descending'
                        : 'none'
                }
            >
                <div
                    className="sortable-th-content"
                    style={{
                        justifyContent:
                            align === 'right'
                                ? 'flex-end'
                                : align === 'center'
                                ? 'center'
                                : 'flex-start',
                    }}
                >
                    <span>{label}</span>
                    <span className="sort-icon-box">
                        {isActive ? (
                            sortDirection === 'asc' ? (
                                <ChevronUp size={12} />
                            ) : (
                                <ChevronDown size={12} />
                            )
                        ) : (
                            <ArrowUpDown size={12} className="sort-icon-idle" />
                        )}
                    </span>
                </div>
            </th>
        );
    };

    const renderStatusBadge = (status: string) => {
        switch (status) {
            case 'match':
                return (
                    <span className="validation-badge validation-match">
                        <CheckCircle2 size={13} />
                        <span>Matched</span>
                    </span>
                );
            case 'mismatch':
                return (
                    <span className="validation-badge validation-mismatch">
                        <AlertTriangle size={13} />
                        <span>Mismatch</span>
                    </span>
                );
            case 'partial':
                return (
                    <span className="validation-badge validation-partial">
                        <HelpCircle size={13} />
                        <span>One Side Missing</span>
                    </span>
                );
            case 'no_data':
                return (
                    <span className="validation-badge validation-no_data">
                        <MinusCircle size={13} />
                        <span>No Data</span>
                    </span>
                );
            default:
                return (
                    <span className="validation-badge validation-no_data">
                        <MinusCircle size={13} />
                        <span>{status}</span>
                    </span>
                );
        }
    };

    const renderDelta = (source: number | null, target: number | null) => {
        if (source == null || target == null) {
            return <span className="delta-missing">—</span>;
        }
        const delta = target - source;
        if (delta === 0) {
            return <span className="delta-match">0</span>;
        }
        const sign = delta > 0 ? '+' : '';
        return (
            <span className="delta-diff">
                {sign}{formatExactCount(delta)}
            </span>
        );
    };

    const totalCount = summary?.total ?? tables.length;
    const matchedCount = summary?.matched ?? 0;
    const mismatchedCount = summary?.mismatched ?? 0;
    const partialCount = summary?.partial ?? 0;
    const noDataCount = summary?.no_data ?? 0;

    return (
        <div className="validation-view workspace-view">
            {/* View Header */}
            <div className="validation-view-header">
                <div className="validation-header-title-group">
                    <div className="validation-header-title">
                        <Scale size={18} className="validation-title-icon" />
                        <span>Row Count Parity Matrix</span>
                    </div>
                    <div className="validation-header-subtitle">
                        Continuous row count verification between SQL Server source tables and Delta Lake targets
                    </div>
                </div>

                <div className="validation-header-actions">
                    <button
                        type="button"
                        className="btn btn-secondary validation-action-btn"
                        onClick={() => fetchData(true)}
                        disabled={loading || isRefreshing}
                        title="Re-run row count validation across all catalog tables"
                    >
                        <RefreshCw size={13} className={isRefreshing ? 'spinning' : ''} />
                        <span>{isRefreshing ? 'Validating...' : 'Re-Validate All'}</span>
                    </button>

                    <button
                        type="button"
                        className={`btn validation-sync-cta ${
                            outOfSyncCount > 0 ? 'has-drift' : 'synced'
                        }`}
                        onClick={handleReSyncAll}
                        disabled={outOfSyncCount === 0 || loading || isRefreshing}
                        title={
                            outOfSyncCount > 0
                                ? `Extract and sync ${outOfSyncCount} drifted and unextracted tables`
                                : 'All catalog tables are in sync with target Delta Lake storage'
                        }
                    >
                        <Zap size={14} />
                        <span>
                            {outOfSyncCount > 0
                                ? `Re-Sync Out-of-Sync Tables (${outOfSyncCount})`
                                : 'All Tables In Sync'}
                        </span>
                    </button>
                </div>
            </div>

            {/* View Content Body */}
            <div className="validation-content">
                {/* 5 KPI Summary Cards */}
                <div className="validation-kpi-grid">
                    {/* 1. Total Tables */}
                    <div
                        className={`validation-kpi-card ${statusFilter === 'all' ? 'active' : ''}`}
                        onClick={() => handleKpiClick('all')}
                        role="button"
                        tabIndex={0}
                        onKeyDown={(e) => {
                            if (e.key === 'Enter' || e.key === ' ') {
                                e.preventDefault();
                                handleKpiClick('all');
                            }
                        }}
                    >
                        <div className="validation-kpi-header">
                            <span className="validation-kpi-label">Total Tables</span>
                            <Database size={14} className="text-muted" />
                        </div>
                        <div className="validation-kpi-count tabular-nums">
                            {formatRowCount(totalCount)}
                        </div>
                        <div className="validation-kpi-sub">All catalog tables</div>
                    </div>

                    {/* 2. Matched */}
                    <div
                        className={`validation-kpi-card kpi-matched ${
                            statusFilter === 'match' ? 'active' : ''
                        }`}
                        onClick={() => handleKpiClick('match')}
                        role="button"
                        tabIndex={0}
                        onKeyDown={(e) => {
                            if (e.key === 'Enter' || e.key === ' ') {
                                e.preventDefault();
                                handleKpiClick('match');
                            }
                        }}
                    >
                        <div className="validation-kpi-header">
                            <span className="validation-kpi-label">Matched</span>
                            <CheckCircle2 size={14} style={{ color: 'var(--status-success)' }} />
                        </div>
                        <div className="validation-kpi-count tabular-nums">
                            {formatRowCount(matchedCount)}
                        </div>
                        <div className="validation-kpi-sub">Source == Target count</div>
                    </div>

                    {/* 3. Mismatch (Drifted) */}
                    <div
                        className={`validation-kpi-card kpi-mismatch ${
                            statusFilter === 'mismatch' ? 'active' : ''
                        }`}
                        onClick={() => handleKpiClick('mismatch')}
                        role="button"
                        tabIndex={0}
                        onKeyDown={(e) => {
                            if (e.key === 'Enter' || e.key === ' ') {
                                e.preventDefault();
                                handleKpiClick('mismatch');
                            }
                        }}
                    >
                        <div className="validation-kpi-header">
                            <span className="validation-kpi-label">Mismatch (Drifted)</span>
                            <AlertTriangle size={14} style={{ color: 'var(--status-warning)' }} />
                        </div>
                        <div className="validation-kpi-count tabular-nums">
                            {formatRowCount(mismatchedCount)}
                        </div>
                        <div className="validation-kpi-sub">Row count discrepancy</div>
                    </div>

                    {/* 4. One Side Missing (Partial) */}
                    <div
                        className={`validation-kpi-card kpi-partial ${
                            statusFilter === 'partial' ? 'active' : ''
                        }`}
                        onClick={() => handleKpiClick('partial')}
                        role="button"
                        tabIndex={0}
                        onKeyDown={(e) => {
                            if (e.key === 'Enter' || e.key === ' ') {
                                e.preventDefault();
                                handleKpiClick('partial');
                            }
                        }}
                    >
                        <div className="validation-kpi-header">
                            <span className="validation-kpi-label">One Side Missing</span>
                            <HelpCircle size={14} style={{ color: 'var(--accent-primary)' }} />
                        </div>
                        <div className="validation-kpi-count tabular-nums">
                            {formatRowCount(partialCount)}
                        </div>
                        <div className="validation-kpi-sub">Target not extracted yet</div>
                    </div>

                    {/* 5. No Data */}
                    <div
                        className={`validation-kpi-card kpi-no-data ${
                            statusFilter === 'no_data' ? 'active' : ''
                        }`}
                        onClick={() => handleKpiClick('no_data')}
                        role="button"
                        tabIndex={0}
                        onKeyDown={(e) => {
                            if (e.key === 'Enter' || e.key === ' ') {
                                e.preventDefault();
                                handleKpiClick('no_data');
                            }
                        }}
                    >
                        <div className="validation-kpi-header">
                            <span className="validation-kpi-label">No Data</span>
                            <MinusCircle size={14} className="text-muted" />
                        </div>
                        <div className="validation-kpi-count tabular-nums">
                            {formatRowCount(noDataCount)}
                        </div>
                        <div className="validation-kpi-sub">Both counts missing</div>
                    </div>
                </div>

                {/* Filter & Search Toolbar */}
                <div className="validation-toolbar">
                    <div className="validation-search-box">
                        <Search size={14} className="validation-search-icon" />
                        <input
                            type="text"
                            className="validation-search-input"
                            placeholder="Filter by schema or table..."
                            value={searchQuery}
                            onChange={(e) => setSearchQuery(e.target.value)}
                        />
                        {searchQuery && (
                            <button
                                type="button"
                                className="validation-search-clear"
                                onClick={() => setSearchQuery('')}
                                title="Clear search"
                            >
                                <X size={13} />
                            </button>
                        )}
                    </div>

                    <div className="validation-filter-indicator">
                        {statusFilter !== 'all' && (
                            <div className="validation-filter-pill">
                                <span>
                                    Filtered by:{' '}
                                    <strong>
                                        {statusFilter === 'match'
                                            ? 'Matched'
                                            : statusFilter === 'mismatch'
                                            ? 'Mismatch (Drifted)'
                                            : statusFilter === 'partial'
                                            ? 'One Side Missing'
                                            : 'No Data'}
                                    </strong>
                                </span>
                                <button
                                    type="button"
                                    className="validation-filter-pill-clear"
                                    onClick={() => setStatusFilter('all')}
                                    title="Show all tables"
                                >
                                    <X size={12} />
                                </button>
                            </div>
                        )}
                        <span className="validation-count-meta">
                            Showing {sortedTables.length} of {tables.length} tables
                        </span>
                    </div>
                </div>

                {/* Main Parity Data Matrix */}
                <div className="validation-table-wrapper">
                    {loading ? (
                        <div className="validation-state-box">
                            <RefreshCw size={26} className="spinning" style={{ color: 'var(--accent-primary)' }} />
                            <span>Comparing SQL Server tables against Delta Lake partition metadata...</span>
                        </div>
                    ) : error ? (
                        <div className="validation-state-box validation-state-error">
                            <AlertTriangle size={26} />
                            <div>{error}</div>
                            <button
                                type="button"
                                className="btn btn-secondary btn-sm"
                                onClick={() => fetchData(true)}
                                style={{ marginTop: 8 }}
                            >
                                Retry Validation
                            </button>
                        </div>
                    ) : tables.length === 0 ? (
                        <div className="validation-state-box">
                            <Database size={26} className="text-muted" />
                            <div>No tables found in catalog. Connect to a database and sync metadata first.</div>
                        </div>
                    ) : sortedTables.length === 0 ? (
                        <div className="validation-no-results">
                            <Search size={24} className="text-muted" />
                            <div>No tables match your current filter criteria.</div>
                            <button
                                type="button"
                                className="btn btn-secondary btn-sm"
                                onClick={() => {
                                    setSearchQuery('');
                                    setStatusFilter('all');
                                }}
                            >
                                Clear All Filters
                            </button>
                        </div>
                    ) : (
                        <table className="validation-table">
                            <thead>
                                <tr>
                                    {renderSortHeader('Table', 'name', 'left')}
                                    {renderSortHeader('Source Rows', 'source', 'right', '115px')}
                                    {renderSortHeader('Target Rows', 'target', 'right', '115px')}
                                    {renderSortHeader('Row Delta', 'delta', 'right', '120px')}
                                    {renderSortHeader('Parity Status', 'status', 'center', '145px')}
                                    <th style={{ textAlign: 'right', width: '165px' }}>Actions</th>
                                </tr>
                            </thead>
                            <tbody>
                                {sortedTables.map((row) => {
                                    const key = `${row.schema}.${row.table}`;
                                    const isDrifted = row.match_status === 'mismatch';
                                    const isPartial = row.match_status === 'partial';

                                    let rowClass = 'validation-row';
                                    if (isDrifted) rowClass += ' validation-row-mismatch';
                                    else if (isPartial) rowClass += ' validation-row-partial';

                                    return (
                                        <tr key={key} className={rowClass}>
                                            {/* Table Name */}
                                            <td>
                                                <span className="validation-schema">{row.schema}</span>
                                                <span className="validation-schema-dot">.</span>
                                                <span className="validation-table-bold">{row.table}</span>
                                            </td>

                                            {/* Source Rows */}
                                            <td style={{ textAlign: 'right' }} className="tabular-nums">
                                                {row.source_count != null
                                                    ? formatExactCount(row.source_count)
                                                    : '—'}
                                            </td>

                                            {/* Target Rows */}
                                            <td style={{ textAlign: 'right' }} className="tabular-nums">
                                                {row.target_count != null ? (
                                                    formatExactCount(row.target_count)
                                                ) : isPartial ? (
                                                    <span style={{ color: 'var(--text-muted)', fontSize: 12 }}>
                                                        Not extracted
                                                    </span>
                                                ) : (
                                                    '—'
                                                )}
                                            </td>

                                            {/* Delta */}
                                            <td style={{ textAlign: 'right' }} className="tabular-nums">
                                                {renderDelta(row.source_count, row.target_count)}
                                            </td>

                                            {/* Parity Status */}
                                            <td style={{ textAlign: 'center' }}>
                                                {renderStatusBadge(row.match_status)}
                                            </td>

                                            {/* Actions */}
                                            <td style={{ textAlign: 'right' }}>
                                                <div className="validation-actions-cell">
                                                    <button
                                                        type="button"
                                                        className="btn btn-secondary btn-sm validation-row-btn"
                                                        onClick={() => onExtractTables([key])}
                                                        title={`Re-extract ${key}`}
                                                    >
                                                        <Zap size={12} />
                                                        <span>Re-Sync</span>
                                                    </button>
                                                    <button
                                                        type="button"
                                                        className="btn btn-secondary btn-sm validation-row-btn"
                                                        onClick={() => onSelectTable(key)}
                                                        title={`Inspect ${key} in Catalog Explorer`}
                                                    >
                                                        <span>Inspect</span>
                                                        <ArrowRight size={12} />
                                                    </button>
                                                </div>
                                            </td>
                                        </tr>
                                    );
                                })}
                            </tbody>
                        </table>
                    )}
                </div>
            </div>
        </div>
    );
}
