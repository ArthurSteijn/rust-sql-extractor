import { useState, useMemo, useCallback } from 'react';
import type { CatalogEntry } from '../../types';
import { formatRowCount, formatTimestamp, getStrategyDetails } from '../../utils/format';
import { StrategyBadge } from '../common/StrategyBadge';
import {
    ArrowRight,
    ArrowUpDown,
    Check,
    ChevronDown,
    ChevronUp,
    Database,
    Play,
    X,
} from 'lucide-react';

export interface CatalogBulkGridProps {
    entries: CatalogEntry[];
    selectedKeys: Set<string>;
    onToggleSelect: (key: string) => void;
    onSelectAll: (select: boolean) => void;
    onInspectTable: (key: string) => void;
    onToggleEntryEnabled: (schema: string, table: string, enabled: boolean) => Promise<void>;
    onExtractSelected: (keys: string[]) => void;
    onEnableSelected: (keys: string[]) => Promise<void>;
    onDisableSelected: (keys: string[]) => Promise<void>;
}

type SortField = 'name' | 'strategy' | 'priority' | 'rows' | 'last_extracted';
type SortDirection = 'asc' | 'desc';

export function CatalogBulkGrid({
    entries,
    selectedKeys,
    onToggleSelect,
    onSelectAll,
    onInspectTable,
    onToggleEntryEnabled,
    onExtractSelected,
    onEnableSelected,
    onDisableSelected,
}: CatalogBulkGridProps) {
    const [sortField, setSortField] = useState<SortField>('name');
    const [sortDirection, setSortDirection] = useState<SortDirection>('asc');
    const [pendingToggles, setPendingToggles] = useState<Set<string>>(new Set());
    const [isOperating, setIsOperating] = useState(false);

    // Sorting
    const handleSort = useCallback(
        (field: SortField) => {
            if (sortField === field) {
                setSortDirection((prev) => (prev === 'asc' ? 'desc' : 'asc'));
            } else {
                setSortField(field);
                setSortDirection(
                    field === 'rows' || field === 'last_extracted' || field === 'priority'
                        ? 'desc'
                        : 'asc'
                );
            }
        },
        [sortField]
    );

    const sortedEntries = useMemo(() => {
        return [...entries].sort((a, b) => {
            let cmp = 0;
            switch (sortField) {
                case 'name': {
                    const nameA = `${a.schema}.${a.table}`.toLowerCase();
                    const nameB = `${b.schema}.${b.table}`.toLowerCase();
                    cmp = nameA.localeCompare(nameB);
                    break;
                }
                case 'strategy': {
                    const stratA = getStrategyDetails(
                        a.strategy,
                        a.use_hashing,
                        !!a.primary_key_columns?.length
                    ).shortLabel;
                    const stratB = getStrategyDetails(
                        b.strategy,
                        b.use_hashing,
                        !!b.primary_key_columns?.length
                    ).shortLabel;
                    cmp = stratA.localeCompare(stratB);
                    break;
                }
                case 'priority': {
                    cmp = (a.priority ?? 0) - (b.priority ?? 0);
                    break;
                }
                case 'rows': {
                    const countA = a.row_count ?? -1;
                    const countB = b.row_count ?? -1;
                    cmp = countA - countB;
                    break;
                }
                case 'last_extracted': {
                    const getTime = (iso?: string | null) => {
                        if (!iso) return 0;
                        const t = new Date(iso).getTime();
                        return Number.isNaN(t) ? 0 : t;
                    };
                    cmp = getTime(a.last_extracted) - getTime(b.last_extracted);
                    break;
                }
            }
            return sortDirection === 'asc' ? cmp : -cmp;
        });
    }, [entries, sortField, sortDirection]);

    // Checkbox header state
    const allSelected =
        entries.length > 0 &&
        entries.every((e) => selectedKeys.has(`${e.schema}.${e.table}`));
    const someSelected =
        entries.length > 0 &&
        entries.some((e) => selectedKeys.has(`${e.schema}.${e.table}`));

    const handleEnableSelected = async () => {
        if (selectedKeys.size === 0 || isOperating) return;
        try {
            setIsOperating(true);
            await onEnableSelected(Array.from(selectedKeys));
        } finally {
            setIsOperating(false);
        }
    };

    const handleDisableSelected = async () => {
        if (selectedKeys.size === 0 || isOperating) return;
        try {
            setIsOperating(true);
            await onDisableSelected(Array.from(selectedKeys));
        } finally {
            setIsOperating(false);
        }
    };

    const renderSortHeader = (
        label: string,
        field: SortField,
        align: 'left' | 'right' = 'left'
    ) => {
        const isActive = sortField === field;
        return (
            <th
                className={`sortable-th ${isActive ? 'active' : ''} ${
                    align === 'right' ? 'text-right' : ''
                }`}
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
                    className={`sortable-th-content ${
                        align === 'right' ? 'justify-end' : ''
                    }`}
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

    return (
        <div className="catalog-bulk-grid-container">
            <div className={`bulk-grid-scroll ${selectedKeys.size > 0 ? 'has-floating-bar' : ''}`}>
                <table className="bulk-grid-table" aria-label="Catalog Bulk Data Grid">
                    <thead>
                        <tr>
                            <th className="bulk-th-checkbox">
                                <input
                                    type="checkbox"
                                    checked={allSelected}
                                    ref={(el) => {
                                        if (el) el.indeterminate = someSelected && !allSelected;
                                    }}
                                    onChange={(e) => onSelectAll(e.target.checked)}
                                    aria-label="Select all tables"
                                    disabled={entries.length === 0}
                                />
                            </th>
                            <th className="bulk-th-toggle">Enabled</th>
                            {renderSortHeader('Schema.Table', 'name')}
                            {renderSortHeader('Strategy', 'strategy')}
                            <th className="bulk-th-pk">Primary Key</th>
                            <th className="bulk-th-filter">Custom Filter</th>
                            {renderSortHeader('Priority', 'priority', 'right')}
                            {renderSortHeader('Source Rows', 'rows', 'right')}
                            {renderSortHeader('Last Extracted', 'last_extracted')}
                            <th className="bulk-th-actions text-right">Action</th>
                        </tr>
                    </thead>
                    <tbody>
                        {sortedEntries.map((entry) => {
                            const key = `${entry.schema}.${entry.table}`;
                            const isSelected = selectedKeys.has(key);
                            const isPending = pendingToggles.has(key);
                            const hasPK = !!entry.primary_key_columns?.length;

                            return (
                                <tr
                                    key={key}
                                    className={`bulk-grid-row ${isSelected ? 'selected' : ''}`}
                                    onClick={() => onToggleSelect(key)}
                                >
                                    <td
                                        className="bulk-td-checkbox"
                                        onClick={(e) => e.stopPropagation()}
                                    >
                                        <input
                                            type="checkbox"
                                            checked={isSelected}
                                            onChange={() => onToggleSelect(key)}
                                            aria-label={`Select ${key}`}
                                        />
                                    </td>
                                    <td
                                        className="bulk-td-toggle"
                                        onClick={(e) => e.stopPropagation()}
                                    >
                                        <button
                                            type="button"
                                            role="switch"
                                            aria-checked={entry.enabled}
                                            className={`toggle ${
                                                entry.enabled ? 'active' : ''
                                            } ${isPending ? 'disabled-toggle' : ''}`}
                                            disabled={isPending}
                                            onClick={async () => {
                                                try {
                                                    setPendingToggles((prev) =>
                                                        new Set(prev).add(key)
                                                    );
                                                    await onToggleEntryEnabled(
                                                        entry.schema,
                                                        entry.table,
                                                        !entry.enabled
                                                    );
                                                } finally {
                                                    setPendingToggles((prev) => {
                                                        const next = new Set(prev);
                                                        next.delete(key);
                                                        return next;
                                                    });
                                                }
                                            }}
                                            title={
                                                entry.enabled
                                                    ? 'Extraction enabled (click to disable)'
                                                    : 'Extraction disabled (click to enable)'
                                            }
                                            aria-label={`Toggle extraction for ${key}`}
                                        />
                                    </td>
                                    <td className="bulk-td-name" title={key}>
                                        <span className="bulk-table-schema">{entry.schema}.</span>
                                        <span className="bulk-table-name">{entry.table}</span>
                                    </td>
                                    <td className="bulk-td-strategy">
                                        <StrategyBadge
                                            strategy={entry.strategy}
                                            use_hashing={entry.use_hashing}
                                            hasPK={hasPK}
                                            short
                                        />
                                    </td>
                                    <td className="bulk-td-pk">
                                        {hasPK ? (
                                            <span
                                                className="pk-code-badge"
                                                title={entry.primary_key_columns!.join(', ')}
                                            >
                                                {entry.primary_key_columns!.join(', ')}
                                            </span>
                                        ) : (
                                            <span className="badge-null">—</span>
                                        )}
                                    </td>
                                    <td className="bulk-td-filter">
                                        {entry.custom_filter ? (
                                            <span
                                                className="bulk-filter-preview"
                                                title={entry.custom_filter}
                                            >
                                                {entry.custom_filter}
                                            </span>
                                        ) : (
                                            <span className="badge-null">—</span>
                                        )}
                                    </td>
                                    <td className="bulk-td-priority text-right tabular-nums">
                                        <span className="priority-badge">{entry.priority}</span>
                                    </td>
                                    <td
                                        className="bulk-td-rows text-right tabular-nums"
                                        title={
                                            entry.row_count != null
                                                ? entry.row_count.toLocaleString()
                                                : undefined
                                        }
                                    >
                                        {formatRowCount(entry.row_count)}
                                    </td>
                                    <td className="bulk-td-extracted tabular-nums">
                                        {formatTimestamp(entry.last_extracted)}
                                    </td>
                                    <td
                                        className="bulk-td-actions text-right"
                                        onClick={(e) => e.stopPropagation()}
                                    >
                                        <button
                                            type="button"
                                            className="btn btn-ghost btn-sm inspect-btn"
                                            onClick={() => onInspectTable(key)}
                                            title={`Inspect ${key} in Split Inspector`}
                                        >
                                            <span>Inspect</span>
                                            <ArrowRight size={13} />
                                        </button>
                                    </td>
                                </tr>
                            );
                        })}
                    </tbody>
                </table>

                {entries.length === 0 && (
                    <div className="bulk-grid-empty">
                        <Database
                            size={32}
                            style={{
                                opacity: 0.35,
                                margin: '24px auto 12px',
                                display: 'block',
                            }}
                        />
                        <div
                            style={{
                                fontSize: 14,
                                fontWeight: 600,
                                color: 'var(--text-primary)',
                            }}
                        >
                            No Tables Found
                        </div>
                        <div
                            style={{
                                fontSize: 12,
                                color: 'var(--text-secondary)',
                                marginTop: 4,
                            }}
                        >
                            No tables match the active filter or search criteria.
                        </div>
                    </div>
                )}
            </div>

            {/* Floating Bulk Action Bar */}
            {selectedKeys.size > 0 && (
                <div
                    className="floating-bulk-bar"
                    role="toolbar"
                    aria-label="Bulk actions toolbar"
                >
                    <div className="bulk-bar-badge">
                        {selectedKeys.size}{' '}
                        {selectedKeys.size === 1 ? 'table' : 'tables'} selected
                    </div>
                    <div className="bulk-bar-actions">
                        <button
                            type="button"
                            className="btn btn-primary btn-sm"
                            onClick={() => onExtractSelected(Array.from(selectedKeys))}
                            title={`Extract ${selectedKeys.size} selected tables now`}
                        >
                            <Play size={13} fill="currentColor" />
                            <span>Extract Selected ({selectedKeys.size})</span>
                        </button>
                        <button
                            type="button"
                            className="btn btn-secondary btn-sm"
                            disabled={isOperating}
                            onClick={handleEnableSelected}
                            title="Enable extraction for selected tables"
                        >
                            <Check
                                size={13}
                                style={{ color: 'var(--status-success)' }}
                            />
                            <span>Enable Selected</span>
                        </button>
                        <button
                            type="button"
                            className="btn btn-secondary btn-sm"
                            disabled={isOperating}
                            onClick={handleDisableSelected}
                            title="Disable extraction for selected tables"
                        >
                            <X
                                size={13}
                                style={{ color: 'var(--status-error)' }}
                            />
                            <span>Disable Selected</span>
                        </button>
                        <button
                            type="button"
                            className="btn btn-ghost btn-sm"
                            onClick={() => onSelectAll(false)}
                            title="Clear table selection"
                        >
                            <span>Clear</span>
                        </button>
                    </div>
                </div>
            )}
        </div>
    );
}

export default CatalogBulkGrid;
