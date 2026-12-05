import { useState, useEffect, useCallback, useMemo } from 'react';
import type { CatalogEntry, Strategy, InspectorTab } from '../../types';
import { api } from '../../api';
import { formatRowCount, formatExactCount, formatTimestamp } from '../../utils/format';
import { StrategyBadge } from '../common/StrategyBadge';
import { DataPreviewTab } from './DataPreviewTab';
import { TableHistoryTab } from './TableHistoryTab';
import {
    AlertTriangle,
    ArrowRight,
    Check,
    Database,
    Key,
    Play,
    RefreshCw,
    Search,
    ShieldCheck,
    X,
} from 'lucide-react';

export interface TableInspectorProps {
    entry: CatalogEntry | null;
    totalEntriesCount: number;
    connected: boolean;
    onNavigateToTopology: () => void;
    onRefreshCatalog: () => void;
    onUpdateEntry: (
        schema: string,
        table: string,
        updates: Partial<CatalogEntry> & { watermark_column?: string | null }
    ) => Promise<void>;
    onExtractSingleTable: (schema: string, table: string) => void;
}

type StrategyType = 'FullExtract' | 'Cdc' | 'ChangeTracking' | 'Watermark';

function getStrategyType(strategy: Strategy | null): StrategyType {
    if (!strategy || strategy === 'FullExtract') return 'FullExtract';
    if (typeof strategy === 'object') {
        if ('Cdc' in strategy) return 'Cdc';
        if ('ChangeTracking' in strategy) return 'ChangeTracking';
        if ('Watermark' in strategy) return 'Watermark';
    }
    return 'FullExtract';
}

function getInitialWatermarkColumn(entry: CatalogEntry | null): string {
    if (!entry) return '';
    if (entry.watermark_column) return entry.watermark_column;
    if (entry.strategy && typeof entry.strategy === 'object' && 'Watermark' in entry.strategy) {
        return entry.strategy.Watermark.column || '';
    }
    return '';
}

export function TableInspector({
    entry,
    totalEntriesCount,
    connected,
    onNavigateToTopology,
    onRefreshCatalog,
    onUpdateEntry,
    onExtractSingleTable,
}: TableInspectorProps) {
    // ─── Unconditional React Hooks (Hook Hygiene) ──────────────────────
    // All hooks must be defined at the top level before any conditional returns.

    // Active sub-tab state
    const [activeTab, setActiveTab] = useState<InspectorTab>('config');

    // Schema & Columns tab: column search filter
    const [columnSearch, setColumnSearch] = useState<string>('');

    // Strategy & Filter tab: Local draft state to avoid keystroke-by-keystroke PATCH calls
    const [draftPriority, setDraftPriority] = useState<number>(0);
    const [draftFilter, setDraftFilter] = useState<string>('');
    const [draftHashing, setDraftHashing] = useState<boolean>(false);
    const [draftStrategyType, setDraftStrategyType] = useState<StrategyType>('FullExtract');
    const [draftWatermarkCol, setDraftWatermarkCol] = useState<string>('');
    const [isSaving, setIsSaving] = useState<boolean>(false);
    const [saveError, setSaveError] = useState<string | null>(null);

    // Row Validation tab: Lazy-loaded parity comparison state keyed by schema.table
    const [compareResult, setCompareResult] = useState<{
        key: string;
        data: {
            schema: string;
            table: string;
            source_count: number | null;
            target_count: number | null;
            match_status: string;
        } | null;
        error: string | null;
    } | null>(null);
    const [isCompareFetching, setIsCompareFetching] = useState<boolean>(false);

    // Current entry baseline values
    const currentStrategyType = getStrategyType(entry?.strategy ?? null);
    const currentWatermarkCol = getInitialWatermarkColumn(entry);
    const currentPriority = entry?.priority ?? 0;
    const currentFilter = entry?.custom_filter ?? '';
    const currentHashing = entry?.use_hashing ?? false;
    const entryKey = entry ? `${entry.schema}.${entry.table}` : null;
    const entrySyncKey = entry
        ? `${entry.schema}.${entry.table}:${entry.priority ?? 0}:${entry.custom_filter ?? ''}:${entry.use_hashing ?? false}:${JSON.stringify(entry.strategy)}:${entry.watermark_column ?? ''}`
        : null;
    const [syncedEntryKey, setSyncedEntryKey] = useState<string | null>(null);

    // Reset and sync draft state whenever the selected table changes or entry updates from server
    if (entry && entrySyncKey !== syncedEntryKey) {
        setSyncedEntryKey(entrySyncKey);
        setDraftPriority(entry.priority ?? 0);
        setDraftFilter(entry.custom_filter ?? '');
        setDraftHashing(entry.use_hashing ?? false);
        setDraftStrategyType(getStrategyType(entry.strategy));
        setDraftWatermarkCol(getInitialWatermarkColumn(entry));
        setSaveError(null);
    }

    // Calculate dirty state: does draft differ from current table config?
    const isDirty = useMemo(() => {
        if (!entry) return false;
        if (draftPriority !== currentPriority) return true;
        if (draftFilter !== currentFilter) return true;
        if (draftHashing !== currentHashing) return true;
        if (draftStrategyType !== currentStrategyType) return true;
        if (draftStrategyType === 'Watermark' && draftWatermarkCol !== currentWatermarkCol) return true;
        return false;
    }, [
        entry,
        draftPriority,
        currentPriority,
        draftFilter,
        currentFilter,
        draftHashing,
        currentHashing,
        draftStrategyType,
        currentStrategyType,
        draftWatermarkCol,
        currentWatermarkCol,
    ]);

    // Revert draft changes back to current entry values
    const handleRevert = useCallback(() => {
        if (!entry) return;
        setDraftPriority(entry.priority ?? 0);
        setDraftFilter(entry.custom_filter ?? '');
        setDraftHashing(entry.use_hashing ?? false);
        setDraftStrategyType(getStrategyType(entry.strategy));
        setDraftWatermarkCol(getInitialWatermarkColumn(entry));
        setSaveError(null);
    }, [entry]);

    // Save changes: send diffs to onUpdateEntry
    const handleSave = useCallback(async () => {
        if (!entry) return;
        setIsSaving(true);
        setSaveError(null);
        try {
            const updates: Partial<CatalogEntry> & { watermark_column?: string | null } = {};

            if (draftPriority !== currentPriority) {
                updates.priority = draftPriority;
            }

            if (draftFilter !== currentFilter) {
                updates.custom_filter = draftFilter.trim() ? draftFilter.trim() : null;
            }

            if (draftHashing !== currentHashing) {
                updates.use_hashing = draftHashing;
            }

            const strategyChanged = draftStrategyType !== currentStrategyType;
            const watermarkColChanged = draftWatermarkCol !== currentWatermarkCol;

            if (strategyChanged || (draftStrategyType === 'Watermark' && watermarkColChanged)) {
                if (draftStrategyType === 'FullExtract') {
                    updates.strategy = 'FullExtract';
                    updates.watermark_column = null;
                } else if (draftStrategyType === 'Cdc') {
                    const existingCaptureInstance =
                        entry.strategy && typeof entry.strategy === 'object' && 'Cdc' in entry.strategy
                            ? (entry.strategy.Cdc as { capture_instance?: string })?.capture_instance
                            : undefined;
                    updates.strategy = {
                        Cdc: { capture_instance: existingCaptureInstance || `${entry.schema}_${entry.table}` },
                    };
                    updates.watermark_column = null;
                } else if (draftStrategyType === 'ChangeTracking') {
                    const existingMinVersion =
                        entry.strategy && typeof entry.strategy === 'object' && 'ChangeTracking' in entry.strategy
                            ? (entry.strategy.ChangeTracking as { min_valid_version?: number })?.min_valid_version
                            : undefined;
                    updates.strategy = { ChangeTracking: { min_valid_version: existingMinVersion ?? 0 } };
                    updates.watermark_column = null;
                } else if (draftStrategyType === 'Watermark') {
                    updates.strategy = { Watermark: { column: draftWatermarkCol } };
                    updates.watermark_column = draftWatermarkCol || null;
                }
            }

            await onUpdateEntry(entry.schema, entry.table, updates);
        } catch (err: unknown) {
            setSaveError(err instanceof Error ? err.message : 'Failed to save changes');
        } finally {
            setIsSaving(false);
        }
    }, [
        entry,
        draftPriority,
        currentPriority,
        draftFilter,
        currentFilter,
        draftHashing,
        currentHashing,
        draftStrategyType,
        currentStrategyType,
        draftWatermarkCol,
        currentWatermarkCol,
        onUpdateEntry,
    ]);

    const compareData = entryKey && compareResult?.key === entryKey ? compareResult.data : null;
    const compareError = entryKey && compareResult?.key === entryKey ? compareResult.error : null;
    const compareLoading =
        isCompareFetching ||
        (activeTab === 'validation' && !!entryKey && compareResult?.key !== entryKey);

    // Row Validation manual refresh
    const fetchCompare = useCallback(async () => {
        if (!entry) return;
        const requestKey = `${entry.schema}.${entry.table}`;
        setIsCompareFetching(true);
        try {
            const data = await api.compareTable(entry.schema, entry.table);
            setCompareResult({ key: requestKey, data, error: null });
        } catch (err: unknown) {
            setCompareResult({
                key: requestKey,
                data: null,
                error: err instanceof Error ? err.message : 'Failed to validate row counts',
            });
        } finally {
            setIsCompareFetching(false);
        }
    }, [entry]);

    useEffect(() => {
        if (activeTab !== 'validation' || !entry) return;
        const requestKey = `${entry.schema}.${entry.table}`;
        if (compareResult?.key === requestKey) return;
        let cancelled = false;
        api.compareTable(entry.schema, entry.table)
            .then((data) => {
                if (!cancelled) {
                    setCompareResult({ key: requestKey, data, error: null });
                }
            })
            .catch((err: unknown) => {
                if (!cancelled) {
                    setCompareResult({
                        key: requestKey,
                        data: null,
                        error: err instanceof Error ? err.message : 'Failed to validate row counts',
                    });
                }
            });
        return () => {
            cancelled = true;
        };
    }, [activeTab, entry, compareResult?.key]);

    // Filter columns for Schema & Columns tab
    const entryColumns = entry?.columns;
    const filteredColumns = useMemo(() => {
        if (!entryColumns) return [];
        if (!columnSearch.trim()) return entryColumns;
        const term = columnSearch.toLowerCase().trim();
        return entryColumns.filter(
            (col) => col.name.toLowerCase().includes(term) || col.data_type.toLowerCase().includes(term),
        );
    }, [entryColumns, columnSearch]);

    // ─── Conditional Renders (All hooks are already mounted above) ─────

    // Clean Empty States if no table is selected
    if (!entry) {
        if (!connected) {
            return (
                <div className="table-inspector-pane">
                    <div className="empty-state" style={{ padding: 40 }}>
                        <Database size={44} style={{ color: 'var(--status-error)', opacity: 0.8 }} />
                        <div>
                            <div style={{ fontSize: 18, fontWeight: 600, color: 'var(--text-primary)', marginBottom: 8 }}>
                                No Database Connected
                            </div>
                            <div style={{ color: 'var(--text-secondary)', maxWidth: 440, lineHeight: 1.5 }}>
                                Connect to a SQL Server database in Pipeline Topology to inspect tables, configure extraction strategies, and execute extractions.
                            </div>
                        </div>
                        <button type="button" className="btn btn-primary" onClick={onNavigateToTopology}>
                            <ArrowRight size={14} />
                            <span>Configure Connection</span>
                        </button>
                    </div>
                </div>
            );
        }

        if (totalEntriesCount === 0) {
            return (
                <div className="table-inspector-pane">
                    <div className="empty-state" style={{ padding: 40 }}>
                        <RefreshCw size={44} style={{ color: 'var(--accent-primary)', opacity: 0.8 }} />
                        <div>
                            <div style={{ fontSize: 18, fontWeight: 600, color: 'var(--text-primary)', marginBottom: 8 }}>
                                Catalog Empty
                            </div>
                            <div style={{ color: 'var(--text-secondary)', maxWidth: 440, lineHeight: 1.5 }}>
                                Your database is connected, but metadata has not been scanned. Run a catalog scan to discover schemas and tables.
                            </div>
                        </div>
                        <button type="button" className="btn btn-primary" onClick={onRefreshCatalog}>
                            <RefreshCw size={14} />
                            <span>Sync Metadata</span>
                        </button>
                    </div>
                </div>
            );
        }

        return (
            <div className="table-inspector-pane">
                <div className="empty-state" style={{ padding: 40 }}>
                    <Database size={44} style={{ color: 'var(--text-muted)', opacity: 0.5 }} />
                    <div>
                        <div style={{ fontSize: 18, fontWeight: 600, color: 'var(--text-primary)', marginBottom: 8 }}>
                            No Table Selected
                        </div>
                        <div style={{ color: 'var(--text-secondary)', maxWidth: 440, lineHeight: 1.5 }}>
                            Select a table from the catalog tree on the left to configure extraction strategies, inspect schema columns, preview sample data, and validate row parity.
                        </div>
                    </div>
                </div>
            </div>
        );
    }

    const hasPK = !!entry.primary_key_columns?.length;
    const totalColumnsCount = entry.columns?.length ?? 0;

    return (
        <section className="table-inspector-pane" aria-label={`Inspector for ${entry.schema}.${entry.table}`}>
            {/* Inspector Header */}
            <div className="inspector-header-bar">
                <div className="inspector-header-left">
                    <h2 className="inspector-title tabular-nums">
                        <span style={{ color: 'var(--text-secondary)', fontWeight: 400 }}>{entry.schema} / </span>
                        <span>{entry.table}</span>
                    </h2>

                    <StrategyBadge
                        strategy={entry.strategy}
                        use_hashing={entry.use_hashing}
                        hasPK={hasPK}
                    />

                    <div className="toggle-container" style={{ marginLeft: 6 }}>
                        <div
                            className={`toggle ${entry.enabled ? 'active' : ''}`}
                            onClick={() => onUpdateEntry(entry.schema, entry.table, { enabled: !entry.enabled })}
                            role="button"
                            tabIndex={0}
                            aria-label="Toggle extraction enabled"
                            title={entry.enabled ? 'Click to disable extraction' : 'Click to enable extraction'}
                            onKeyDown={(e) => {
                                if (e.key === 'Enter' || e.key === ' ') {
                                    e.preventDefault();
                                    onUpdateEntry(entry.schema, entry.table, { enabled: !entry.enabled });
                                }
                            }}
                        />
                        <span
                            style={{
                                fontSize: 13,
                                color: entry.enabled ? 'var(--text-primary)' : 'var(--text-muted)',
                                fontWeight: 500,
                            }}
                        >
                            {entry.enabled ? 'Enabled' : 'Disabled'}
                        </span>
                    </div>
                </div>

                <div className="inspector-header-actions">
                    <button
                        type="button"
                        className="btn btn-primary btn-sm"
                        onClick={() => onExtractSingleTable(entry.schema, entry.table)}
                        title={`Extract ${entry.schema}.${entry.table} now`}
                    >
                        <Play size={14} />
                        <span>Extract Table</span>
                    </button>
                </div>
            </div>

            {/* Sub-Tab Navigation Bar */}
            <div className="inspector-tabs-bar" role="tablist">
                <button
                    type="button"
                    role="tab"
                    aria-selected={activeTab === 'config'}
                    className={`inspector-tab-item ${activeTab === 'config' ? 'active' : ''}`}
                    onClick={() => setActiveTab('config')}
                >
                    <span>Strategy & Filter</span>
                    {isDirty && (
                        <span
                            style={{
                                width: 6,
                                height: 6,
                                borderRadius: '50%',
                                background: 'var(--status-warning)',
                                flexShrink: 0,
                            }}
                            title="Unsaved changes"
                        />
                    )}
                </button>
                <button
                    type="button"
                    role="tab"
                    aria-selected={activeTab === 'columns'}
                    className={`inspector-tab-item ${activeTab === 'columns' ? 'active' : ''}`}
                    onClick={() => setActiveTab('columns')}
                >
                    <span>Schema & Columns ({totalColumnsCount})</span>
                </button>
                <button
                    type="button"
                    role="tab"
                    aria-selected={activeTab === 'preview'}
                    className={`inspector-tab-item ${activeTab === 'preview' ? 'active' : ''}`}
                    onClick={() => setActiveTab('preview')}
                >
                    <span>Data Preview</span>
                </button>
                <button
                    type="button"
                    role="tab"
                    aria-selected={activeTab === 'validation'}
                    className={`inspector-tab-item ${activeTab === 'validation' ? 'active' : ''}`}
                    onClick={() => setActiveTab('validation')}
                >
                    <span>Row Validation</span>
                </button>
                <button
                    type="button"
                    role="tab"
                    aria-selected={activeTab === 'history'}
                    className={`inspector-tab-item ${activeTab === 'history' ? 'active' : ''}`}
                    onClick={() => setActiveTab('history')}
                >
                    <span>Extractions</span>
                </button>
            </div>

            {/* Inspector Tab Content */}
            <div className="inspector-content-scroll">
                {/* ─── Sub-Tab 1: Strategy & Filter ───────────────────── */}
                {activeTab === 'config' && (
                    <div>
                        {/* Dirty State Action Bar */}
                        {isDirty && (
                            <div className="dirty-save-bar" role="alert">
                                <div className="dirty-save-bar-text">
                                    <AlertTriangle size={16} />
                                    <span>You have unsaved configuration changes for this table.</span>
                                </div>
                                <div style={{ display: 'flex', gap: 8, alignItems: 'center' }}>
                                    <button
                                        type="button"
                                        className="btn btn-secondary btn-sm"
                                        onClick={handleRevert}
                                        disabled={isSaving}
                                    >
                                        <X size={13} />
                                        <span>Revert</span>
                                    </button>
                                    <button
                                        type="button"
                                        className="btn btn-primary btn-sm"
                                        onClick={handleSave}
                                        disabled={isSaving}
                                    >
                                        <Check size={13} />
                                        <span>{isSaving ? 'Saving...' : 'Save Changes'}</span>
                                    </button>
                                </div>
                            </div>
                        )}

                        {saveError && (
                            <div
                                style={{
                                    padding: '10px 14px',
                                    background: 'rgba(239, 68, 68, 0.12)',
                                    border: '1px solid rgba(239, 68, 68, 0.3)',
                                    borderRadius: 6,
                                    color: 'var(--status-error)',
                                    marginBottom: 16,
                                    display: 'flex',
                                    alignItems: 'center',
                                    gap: 8,
                                    fontSize: 13,
                                }}
                            >
                                <AlertTriangle size={15} />
                                <span>{saveError}</span>
                            </div>
                        )}

                        {/* Execution Settings Form */}
                        <div className="detail-section">
                            <div className="section-title">Extraction Strategy Override</div>

                            <div className="form-group">
                                <label className="form-label" htmlFor="strategy-override-select">
                                    Strategy Override
                                </label>
                                <select
                                    id="strategy-override-select"
                                    className="form-input"
                                    style={{ maxWidth: 360 }}
                                    value={draftStrategyType}
                                    onChange={(e) => {
                                        const nextType = e.target.value as StrategyType;
                                        setDraftStrategyType(nextType);
                                        if (nextType === 'Watermark' && !draftWatermarkCol && entry.columns?.length) {
                                            const candidate =
                                                entry.columns.find(
                                                    (c) =>
                                                        ['datetime', 'datetime2', 'datetimeoffset', 'timestamp'].includes(
                                                            c.data_type.toLowerCase(),
                                                        ) || c.is_identity,
                                                ) || entry.columns[0];
                                            if (candidate) {
                                                setDraftWatermarkCol(candidate.name);
                                            }
                                        }
                                    }}
                                >
                                    <option value="FullExtract">Full Extract (Complete Snapshot)</option>
                                    <option value="Cdc">Change Data Capture (CDC)</option>
                                    <option value="ChangeTracking">Change Tracking (CT)</option>
                                    <option value="Watermark">Watermark (Incremental Column)</option>
                                </select>
                                <div style={{ fontSize: 12, color: 'var(--text-secondary)', marginTop: 4 }}>
                                    Override the advisor recommendation with a custom extraction strategy.
                                </div>
                            </div>

                            {/* Watermark Column Selector (visible when Watermark strategy is active) */}
                            {draftStrategyType === 'Watermark' && (
                                <div className="form-group">
                                    <label className="form-label" htmlFor="watermark-column-select">
                                        Watermark Column
                                    </label>
                                    {entry.columns && entry.columns.length > 0 ? (
                                        <select
                                            id="watermark-column-select"
                                            className="form-input"
                                            style={{ maxWidth: 360 }}
                                            value={draftWatermarkCol}
                                            onChange={(e) => setDraftWatermarkCol(e.target.value)}
                                        >
                                            <option value="">Select a column...</option>
                                            {entry.columns.map((col) => (
                                                <option key={col.name} value={col.name}>
                                                    {col.name} ({col.data_type}
                                                    {col.is_identity ? ' · identity' : ''})
                                                </option>
                                            ))}
                                        </select>
                                    ) : (
                                        <input
                                            type="text"
                                            id="watermark-column-select"
                                            className="form-input font-mono"
                                            style={{ maxWidth: 360 }}
                                            placeholder="Enter watermark column name"
                                            value={draftWatermarkCol}
                                            onChange={(e) => setDraftWatermarkCol(e.target.value)}
                                        />
                                    )}
                                    <div style={{ fontSize: 12, color: 'var(--text-secondary)', marginTop: 4 }}>
                                        Rows where this column is greater than the previous high-water mark will be extracted incrementally.
                                    </div>
                                </div>
                            )}

                            <div className="form-group">
                                <label className="form-label" htmlFor="table-priority-input">
                                    Priority
                                </label>
                                <input
                                    id="table-priority-input"
                                    type="number"
                                    className="form-input"
                                    style={{ width: 120 }}
                                    value={draftPriority}
                                    onChange={(e) => setDraftPriority(parseInt(e.target.value, 10) || 0)}
                                />
                                <div style={{ fontSize: 12, color: 'var(--text-secondary)', marginTop: 4 }}>
                                    Execution priority order. Higher priority tables are queued and extracted first.
                                </div>
                            </div>

                            <div className="form-group">
                                <label className="form-label" htmlFor="custom-filter-input">
                                    Custom Filter (SQL WHERE clause)
                                </label>
                                <input
                                    id="custom-filter-input"
                                    type="text"
                                    className="form-input font-mono"
                                    placeholder="e.g. ModifiedDate > '2024-01-01' AND Status = 'Active'"
                                    value={draftFilter}
                                    onChange={(e) => setDraftFilter(e.target.value)}
                                />
                                <div style={{ fontSize: 12, color: 'var(--text-secondary)', marginTop: 4 }}>
                                    Optional SQL predicate applied to extraction queries (omit the &apos;WHERE&apos; keyword).
                                </div>
                            </div>

                            <div className="form-group">
                                <div className="toggle-container">
                                    <div
                                        className={`toggle ${draftHashing && hasPK ? 'active' : ''} ${!hasPK ? 'disabled-toggle' : ''}`}
                                        onClick={() => {
                                            if (hasPK) {
                                                setDraftHashing(!draftHashing);
                                            }
                                        }}
                                        role="button"
                                        tabIndex={0}
                                        aria-label="Toggle row hashing"
                                        onKeyDown={(e) => {
                                            if ((e.key === 'Enter' || e.key === ' ') && hasPK) {
                                                e.preventDefault();
                                                setDraftHashing(!draftHashing);
                                            }
                                        }}
                                    />
                                    <span
                                        style={{
                                            fontSize: 13,
                                            color: !hasPK ? 'var(--text-muted)' : 'var(--text-primary)',
                                            fontWeight: 500,
                                        }}
                                    >
                                        Enable Row Hashing (for hash-based merge)
                                    </span>
                                </div>
                                <div
                                    style={{
                                        fontSize: 12,
                                        color: !hasPK ? 'var(--status-warning)' : 'var(--text-secondary)',
                                        marginTop: 4,
                                    }}
                                >
                                    {!hasPK
                                        ? 'Primary Key columns required: row hashing uses the primary key for Delta merge operations.'
                                        : 'Adds a deterministic _hash column to detect row-level changes in Full extracts.'}
                                </div>
                            </div>
                        </div>

                        {/* Diagnostic Advisor Card */}
                        <div className="detail-section" style={{ marginTop: 20 }}>
                            <div className="section-title">Diagnostic Advisor & Metadata</div>
                            <div className="advisor-grid">
                                <div className="advisor-stat" style={{ gridColumn: '1 / -1' }}>
                                    <span className="advisor-stat-label">Advisor Recommendation</span>
                                    <span className="advisor-stat-value" style={{ fontWeight: 500 }}>
                                        {entry.recommendation_summary || 'No recommendation available'}
                                    </span>
                                </div>

                                <div className="advisor-stat">
                                    <span className="advisor-stat-label">Primary Key Columns</span>
                                    <span className="advisor-stat-value font-mono">
                                        {entry.primary_key_columns?.length ? entry.primary_key_columns.join(', ') : 'None'}
                                    </span>
                                </div>

                                <div className="advisor-stat">
                                    <span className="advisor-stat-label">Estimated Source Rows</span>
                                    <span className="advisor-stat-value font-mono tabular-nums">
                                        {formatRowCount(entry.row_count)} ({formatExactCount(entry.row_count)} rows)
                                    </span>
                                </div>

                                <div className="advisor-stat">
                                    <span className="advisor-stat-label">Last Refreshed</span>
                                    <span className="advisor-stat-value font-mono tabular-nums">
                                        {formatTimestamp(entry.last_refreshed)}
                                    </span>
                                </div>

                                <div className="advisor-stat">
                                    <span className="advisor-stat-label">Last Extracted</span>
                                    <span className="advisor-stat-value font-mono tabular-nums">
                                        {formatTimestamp(entry.last_extracted)}
                                    </span>
                                </div>
                            </div>
                        </div>
                    </div>
                )}

                {/* ─── Sub-Tab 2: Schema & Columns ─────────────────────── */}
                {activeTab === 'columns' && (
                    <div>
                        <div
                            style={{
                                marginBottom: 14,
                                display: 'flex',
                                alignItems: 'center',
                                justifyContent: 'space-between',
                                gap: 12,
                            }}
                        >
                            <div style={{ position: 'relative', flex: 1, maxWidth: 360 }}>
                                <Search
                                    size={14}
                                    style={{
                                        position: 'absolute',
                                        left: 10,
                                        top: '50%',
                                        transform: 'translateY(-50%)',
                                        color: 'var(--text-muted)',
                                    }}
                                />
                                <input
                                    type="text"
                                    className="form-input"
                                    style={{ paddingLeft: 32 }}
                                    placeholder="Filter columns by name or type..."
                                    value={columnSearch}
                                    onChange={(e) => setColumnSearch(e.target.value)}
                                />
                            </div>
                            <div style={{ fontSize: 12, color: 'var(--text-secondary)' }} className="tabular-nums">
                                Showing {filteredColumns.length} of {totalColumnsCount} columns
                            </div>
                        </div>

                        {filteredColumns.length > 0 ? (
                            <div
                                style={{
                                    overflowX: 'auto',
                                    border: '1px solid var(--border-default)',
                                    borderRadius: 8,
                                }}
                            >
                                <table className="column-table">
                                    <thead>
                                        <tr>
                                            <th>Column Name</th>
                                            <th>Data Type</th>
                                            <th>Role</th>
                                            <th>Nullable</th>
                                            <th>Identity</th>
                                        </tr>
                                    </thead>
                                    <tbody>
                                        {filteredColumns.map((col) => {
                                            const isPK = entry.primary_key_columns?.includes(col.name);
                                            return (
                                                <tr key={col.name}>
                                                    <td>
                                                        <div
                                                            style={{
                                                                display: 'inline-flex',
                                                                alignItems: 'center',
                                                                gap: 6,
                                                            }}
                                                        >
                                                            {isPK && (
                                                                <Key
                                                                    size={13}
                                                                    style={{
                                                                        color: 'var(--status-warning)',
                                                                        flexShrink: 0,
                                                                    }}
                                                                />
                                                            )}
                                                            <span className={`font-mono ${isPK ? 'column-pk' : ''}`}>
                                                                {col.name}
                                                            </span>
                                                        </div>
                                                    </td>
                                                    <td className="font-mono text-muted">{col.data_type}</td>
                                                    <td>
                                                        {isPK ? (
                                                            <span
                                                                style={{
                                                                    fontSize: 11,
                                                                    fontWeight: 600,
                                                                    color: 'var(--status-warning)',
                                                                }}
                                                            >
                                                                Primary Key
                                                            </span>
                                                        ) : (
                                                            <span style={{ fontSize: 11, color: 'var(--text-muted)' }}>
                                                                Standard
                                                            </span>
                                                        )}
                                                    </td>
                                                    <td>
                                                        <span className="column-nullable">
                                                            {col.is_nullable ? 'Yes' : 'No'}
                                                        </span>
                                                    </td>
                                                    <td>
                                                        <span className="column-nullable">
                                                            {col.is_identity ? 'Yes' : 'No'}
                                                        </span>
                                                    </td>
                                                </tr>
                                            );
                                        })}
                                    </tbody>
                                </table>
                            </div>
                        ) : (
                            <div style={{ padding: 32, textAlign: 'center', color: 'var(--text-muted)' }}>
                                No columns matching &quot;{columnSearch}&quot;
                            </div>
                        )}
                    </div>
                )}

                {/* ─── Sub-Tab 3: Data Preview ───────────────────────── */}
                {activeTab === 'preview' && <DataPreviewTab entry={entry} />}

                {/* ─── Sub-Tab 4: Row Validation ───────────────────────── */}
                {activeTab === 'validation' && (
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
                                <h3
                                    style={{
                                        fontSize: 14,
                                        fontWeight: 600,
                                        margin: 0,
                                        color: 'var(--text-primary)',
                                    }}
                                >
                                    Row Parity & Count Validation
                                </h3>
                                <div style={{ fontSize: 12, color: 'var(--text-secondary)', marginTop: 2 }}>
                                    Compares row count in SQL Server against extracted Delta Lake partition metadata.
                                </div>
                            </div>

                            <div style={{ display: 'flex', alignItems: 'center', gap: 8 }}>
                                <button
                                    type="button"
                                    className="btn btn-secondary btn-sm"
                                    onClick={fetchCompare}
                                    disabled={compareLoading}
                                >
                                    <RefreshCw size={13} className={compareLoading ? 'spinning' : ''} />
                                    <span>{compareLoading ? 'Checking...' : 'Re-Check'}</span>
                                </button>
                                {compareData && compareData.match_status !== 'match' && (
                                    <button
                                        type="button"
                                        className="btn btn-primary btn-sm"
                                        onClick={() => onExtractSingleTable(entry.schema, entry.table)}
                                    >
                                        <Play size={13} />
                                        <span>Re-Sync Table</span>
                                    </button>
                                )}
                            </div>
                        </div>

                        {compareLoading ? (
                            <div style={{ padding: 48, textAlign: 'center', color: 'var(--text-secondary)' }}>
                                <RefreshCw
                                    size={24}
                                    className="spinning"
                                    style={{ margin: '0 auto 12px', display: 'block' }}
                                />
                                <div>Comparing source table with Delta target...</div>
                            </div>
                        ) : compareError ? (
                            <div
                                style={{
                                    padding: 20,
                                    borderRadius: 8,
                                    background: 'rgba(239, 68, 68, 0.1)',
                                    border: '1px solid rgba(239, 68, 68, 0.25)',
                                    color: 'var(--status-error)',
                                }}
                            >
                                <div
                                    style={{
                                        display: 'flex',
                                        alignItems: 'center',
                                        gap: 8,
                                        fontWeight: 600,
                                        marginBottom: 4,
                                    }}
                                >
                                    <AlertTriangle size={16} />
                                    <span>Failed to validate row counts</span>
                                </div>
                                <div style={{ fontSize: 13, marginBottom: 12 }}>{compareError}</div>
                                <button type="button" className="btn btn-secondary btn-sm" onClick={fetchCompare}>
                                    Retry Validation
                                </button>
                            </div>
                        ) : compareData ? (
                            <>
                                <div className="validation-grid" style={{ gridTemplateColumns: 'repeat(auto-fit, minmax(150px, 1fr))' }}>
                                    <div className="validation-card">
                                        <div className="validation-label">Source Rows</div>
                                        <div className="validation-value tabular-nums">
                                            {compareData.source_count != null
                                                ? formatExactCount(compareData.source_count)
                                                : '—'}
                                        </div>
                                    </div>

                                    <div className="validation-card">
                                        <div className="validation-label">Target Rows</div>
                                        <div className="validation-value tabular-nums">
                                            {compareData.target_count != null
                                                ? formatExactCount(compareData.target_count)
                                                : 'Not extracted'}
                                        </div>
                                    </div>

                                    <div className="validation-card">
                                        <div className="validation-label">Row Delta</div>
                                        <div
                                            className="validation-value tabular-nums"
                                            style={{
                                                color:
                                                    compareData.source_count != null &&
                                                    compareData.target_count != null
                                                        ? compareData.target_count - compareData.source_count === 0
                                                            ? 'var(--status-success)'
                                                            : 'var(--status-warning)'
                                                        : 'var(--text-muted)',
                                            }}
                                        >
                                            {compareData.source_count != null && compareData.target_count != null
                                                ? `${compareData.target_count - compareData.source_count >= 0 ? '+' : ''}${formatExactCount(
                                                      compareData.target_count - compareData.source_count,
                                                  )}`
                                                : '—'}
                                        </div>
                                    </div>

                                    <div className="validation-card">
                                        <div className="validation-label">Parity Status</div>
                                        <div style={{ marginTop: 4 }}>
                                            {compareData.match_status === 'match' && (
                                                <span className="validation-badge validation-match">
                                                    <ShieldCheck size={13} />
                                                    <span>Matched</span>
                                                </span>
                                            )}
                                            {compareData.match_status === 'mismatch' && (
                                                <span className="validation-badge validation-mismatch">
                                                    <AlertTriangle size={13} />
                                                    <span>Mismatch</span>
                                                </span>
                                            )}
                                            {compareData.match_status === 'partial' && (
                                                <span className="validation-badge validation-partial">
                                                    <AlertTriangle size={13} />
                                                    <span>One Side Missing</span>
                                                </span>
                                            )}
                                            {compareData.match_status === 'no_data' && (
                                                <span className="validation-badge validation-no_data">
                                                    <Database size={13} />
                                                    <span>No Data</span>
                                                </span>
                                            )}
                                        </div>
                                    </div>
                                </div>

                                {compareData.match_status !== 'match' && (
                                    <div
                                        style={{
                                            marginTop: 18,
                                            padding: 16,
                                            borderRadius: 8,
                                            background: 'var(--bg-elevated)',
                                            border: '1px solid var(--border-default)',
                                            display: 'flex',
                                            alignItems: 'center',
                                            justifyContent: 'space-between',
                                            gap: 16,
                                            flexWrap: 'wrap',
                                        }}
                                    >
                                        <div>
                                            <div
                                                style={{
                                                    fontSize: 13,
                                                    fontWeight: 600,
                                                    color: 'var(--text-primary)',
                                                }}
                                            >
                                                {compareData.match_status === 'partial'
                                                    ? 'Target Table Not Extracted Yet'
                                                    : 'Row Count Discrepancy Detected'}
                                            </div>
                                            <div style={{ fontSize: 12, color: 'var(--text-secondary)', marginTop: 4 }}>
                                                {compareData.match_status === 'partial'
                                                    ? 'The target Delta table has not been extracted yet. Run an extraction to initialize target parity.'
                                                    : 'Source and target Delta row counts do not match. Re-syncing will extract the latest changes.'}
                                            </div>
                                        </div>
                                        <button
                                            type="button"
                                            className="btn btn-primary btn-sm"
                                            onClick={() => onExtractSingleTable(entry.schema, entry.table)}
                                        >
                                            <Play size={13} />
                                            <span>Re-Sync Now</span>
                                        </button>
                                    </div>
                                )}
                            </>
                        ) : null}
                    </div>
                )}

                {/* ─── Sub-Tab 5: Extraction History ─────────────────── */}
                {activeTab === 'history' && (
                    <TableHistoryTab entry={entry} onExtractSingleTable={onExtractSingleTable} />
                )}
            </div>
        </section>
    );
}

export default TableInspector;
