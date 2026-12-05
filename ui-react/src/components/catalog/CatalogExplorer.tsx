import { useState, useMemo, useCallback } from 'react';
import type { CatalogEntry, CatalogMode } from '../../types';
import { SchemaTreeList } from './SchemaTreeList';
import { TableInspector } from './TableInspector';
import { CatalogBulkGrid } from './CatalogBulkGrid';
import { Columns, LayoutGrid, Search, X } from 'lucide-react';

export interface CatalogExplorerProps {
    entries: CatalogEntry[];
    selectedKey: string | null;
    catalogMode: CatalogMode;
    connected: boolean;
    onSelectKey: (key: string) => void;
    onChangeCatalogMode: (mode: CatalogMode) => void;
    onNavigateToTopology: () => void;
    onRefreshCatalog: () => void;
    onUpdateEntry: (
        schema: string,
        table: string,
        updates: Partial<CatalogEntry> & { watermark_column?: string | null }
    ) => Promise<void>;
    onToggleSchema: (schema: string, enabled: boolean) => Promise<void> | void;
    onExtractSingleTable: (schema: string, table: string) => void;
    onExtractSelectedTables: (keys: string[]) => void;
    onEnableSelectedTables: (keys: string[]) => Promise<void>;
    onDisableSelectedTables: (keys: string[]) => Promise<void>;
}

type FilterOption =
    | 'all'
    | 'enabled'
    | 'disabled'
    | 'cdc'
    | 'ct'
    | 'watermark'
    | 'hash'
    | 'full';

export function CatalogExplorer({
    entries,
    selectedKey,
    catalogMode,
    connected,
    onSelectKey,
    onChangeCatalogMode,
    onNavigateToTopology,
    onRefreshCatalog,
    onUpdateEntry,
    onToggleSchema,
    onExtractSingleTable,
    onExtractSelectedTables,
    onEnableSelectedTables,
    onDisableSelectedTables,
}: CatalogExplorerProps) {
    const [searchQuery, setSearchQuery] = useState('');
    const [strategyFilter, setStrategyFilter] = useState<FilterOption>('all');
    const [selectedKeys, setSelectedKeys] = useState<Set<string>>(new Set());

    // Calculate dynamic counts for all filter chips across the catalog
    const counts = useMemo(() => {
        let enabled = 0;
        let disabled = 0;
        let cdc = 0;
        let ct = 0;
        let wm = 0;
        let hash = 0;
        let full = 0;

        for (const e of entries) {
            if (e.enabled) enabled++;
            else disabled++;

            const hasPK = !!e.primary_key_columns?.length;
            if (e.use_hashing && hasPK) {
                hash++;
            } else if (e.strategy && typeof e.strategy === 'object') {
                if ('Cdc' in e.strategy) cdc++;
                else if ('ChangeTracking' in e.strategy) ct++;
                else if ('Watermark' in e.strategy) wm++;
                else full++;
            } else {
                full++;
            }
        }

        return {
            all: entries.length,
            enabled,
            disabled,
            cdc,
            ct,
            watermark: wm,
            hash,
            full,
        };
    }, [entries]);

    const filterOptions: { id: FilterOption; label: string; count: number }[] = [
        { id: 'all', label: 'All', count: counts.all },
        { id: 'enabled', label: 'Enabled', count: counts.enabled },
        { id: 'disabled', label: 'Disabled', count: counts.disabled },
        { id: 'cdc', label: 'CDC', count: counts.cdc },
        { id: 'ct', label: 'CT', count: counts.ct },
        { id: 'watermark', label: 'Watermark', count: counts.watermark },
        { id: 'hash', label: 'Hash', count: counts.hash },
        { id: 'full', label: 'Full', count: counts.full },
    ];

    // Filter matcher
    const matchesFilter = useCallback(
        (entry: CatalogEntry): boolean => {
            if (strategyFilter === 'all') return true;
            if (strategyFilter === 'enabled') return entry.enabled;
            if (strategyFilter === 'disabled') return !entry.enabled;

            const hasPK = !!entry.primary_key_columns?.length;
            if (strategyFilter === 'hash') {
                return entry.use_hashing && hasPK;
            }

            // Entries with hashing and PK are classified as Hash Merge
            if (entry.use_hashing && hasPK) {
                return false;
            }

            if (strategyFilter === 'cdc') {
                return !!(
                    entry.strategy &&
                    typeof entry.strategy === 'object' &&
                    'Cdc' in entry.strategy
                );
            }
            if (strategyFilter === 'ct') {
                return !!(
                    entry.strategy &&
                    typeof entry.strategy === 'object' &&
                    'ChangeTracking' in entry.strategy
                );
            }
            if (strategyFilter === 'watermark') {
                return !!(
                    entry.strategy &&
                    typeof entry.strategy === 'object' &&
                    'Watermark' in entry.strategy
                );
            }
            if (strategyFilter === 'full') {
                return (
                    !entry.strategy ||
                    entry.strategy === 'FullExtract' ||
                    (typeof entry.strategy === 'string' && entry.strategy === 'FullExtract')
                );
            }
            return true;
        },
        [strategyFilter]
    );

    // Search matcher (matches schema, table, schema.table, or column names)
    const matchesSearch = useCallback((entry: CatalogEntry, q: string): boolean => {
        if (!q) return true;
        const fullKey = `${entry.schema}.${entry.table}`.toLowerCase();
        if (
            fullKey.includes(q) ||
            entry.table.toLowerCase().includes(q) ||
            entry.schema.toLowerCase().includes(q)
        ) {
            return true;
        }
        if (
            entry.columns &&
            entry.columns.some((col) => col.name.toLowerCase().includes(q))
        ) {
            return true;
        }
        return false;
    }, []);

    // Filtered entries for both Split (tree) and Grid modes
    const filteredEntries = useMemo(() => {
        const q = searchQuery.trim().toLowerCase();
        return entries.filter((e) => matchesFilter(e) && matchesSearch(e, q));
    }, [entries, matchesFilter, matchesSearch, searchQuery]);

    // Handle search query change — resets bulk selection
    const handleSearchChange = (query: string) => {
        setSearchQuery(query);
        setSelectedKeys(new Set());
    };

    // Handle strategy filter change — resets bulk selection
    const handleFilterChange = (filter: FilterOption) => {
        setStrategyFilter(filter);
        setSelectedKeys(new Set());
    };

    // Bulk selection handlers
    const handleToggleSelect = useCallback((key: string) => {
        setSelectedKeys((prev) => {
            const next = new Set(prev);
            if (next.has(key)) {
                next.delete(key);
            } else {
                next.add(key);
            }
            return next;
        });
    }, []);

    const handleSelectAll = useCallback(
        (select: boolean) => {
            if (select) {
                setSelectedKeys(
                    new Set(filteredEntries.map((e) => `${e.schema}.${e.table}`))
                );
            } else {
                setSelectedKeys(new Set());
            }
        },
        [filteredEntries]
    );

    // When Inspect is clicked in Grid mode, select the table and switch to Split mode
    const handleInspectTable = useCallback(
        (key: string) => {
            onSelectKey(key);
            onChangeCatalogMode('split');
        },
        [onSelectKey, onChangeCatalogMode]
    );

    // Resolve currently selected table entry for TableInspector
    const selectedEntry = useMemo(() => {
        if (!selectedKey) return null;
        return (
            entries.find((e) => `${e.schema}.${e.table}` === selectedKey) ?? null
        );
    }, [entries, selectedKey]);

    return (
        <div className="catalog-explorer-view" aria-label="Catalog Explorer Workspace">
            {/* Top Toolbar */}
            <div className="catalog-toolbar">
                <div className="catalog-toolbar-left">
                    {/* Search Input */}
                    <div className="catalog-search-wrapper">
                        <Search size={14} className="catalog-search-icon" />
                        <input
                            type="text"
                            className="catalog-search-input"
                            placeholder="Search tables or columns..."
                            value={searchQuery}
                            onChange={(e) => handleSearchChange(e.target.value)}
                            aria-label="Search catalog tables and columns"
                        />
                        {searchQuery && (
                            <button
                                type="button"
                                className="catalog-search-clear"
                                onClick={() => handleSearchChange('')}
                                title="Clear search"
                                aria-label="Clear search"
                            >
                                <X size={13} />
                            </button>
                        )}
                    </div>

                    {/* Strategy & Status Filter Chips */}
                    <div
                        className="catalog-filter-chips"
                        role="group"
                        aria-label="Filter catalog tables"
                    >
                        {filterOptions.map(({ id, label, count }) => {
                            const isActive = strategyFilter === id;
                            return (
                                <button
                                    key={id}
                                    type="button"
                                    className={`catalog-filter-chip ${
                                        isActive ? 'active' : ''
                                    }`}
                                    onClick={() => handleFilterChange(id)}
                                    aria-pressed={isActive}
                                >
                                    <span>{label}</span>
                                    <span className="catalog-chip-count tabular-nums">
                                        {count}
                                    </span>
                                </button>
                            );
                        })}
                    </div>
                </div>

                {/* View Mode Switcher */}
                <div
                    className="catalog-mode-switcher"
                    role="group"
                    aria-label="Catalog view mode"
                >
                    <button
                        type="button"
                        className={`catalog-mode-btn ${
                            catalogMode === 'split' ? 'active' : ''
                        }`}
                        onClick={() => onChangeCatalogMode('split')}
                        title="Split Inspector view"
                        aria-pressed={catalogMode === 'split'}
                    >
                        <Columns size={13} />
                        <span>Split Inspector</span>
                    </button>
                    <button
                        type="button"
                        className={`catalog-mode-btn ${
                            catalogMode === 'grid' ? 'active' : ''
                        }`}
                        onClick={() => onChangeCatalogMode('grid')}
                        title="Bulk Data Grid view"
                        aria-pressed={catalogMode === 'grid'}
                    >
                        <LayoutGrid size={13} />
                        <span>Bulk Data Grid</span>
                    </button>
                </div>
            </div>

            {/* Catalog Body: Mode A (Split) or Mode B (Grid) */}
            {catalogMode === 'split' ? (
                <div className="catalog-split-view">
                    <SchemaTreeList
                        entries={filteredEntries}
                        selectedKey={selectedKey}
                        onSelect={onSelectKey}
                        onToggleSchema={onToggleSchema}
                    />
                    <TableInspector
                        entry={selectedEntry}
                        totalEntriesCount={entries.length}
                        connected={connected}
                        onNavigateToTopology={onNavigateToTopology}
                        onRefreshCatalog={onRefreshCatalog}
                        onUpdateEntry={onUpdateEntry}
                        onExtractSingleTable={onExtractSingleTable}
                    />
                </div>
            ) : (
                <CatalogBulkGrid
                    entries={filteredEntries}
                    selectedKeys={selectedKeys}
                    onToggleSelect={handleToggleSelect}
                    onSelectAll={handleSelectAll}
                    onInspectTable={handleInspectTable}
                    onToggleEntryEnabled={async (schema, table, enabled) => {
                        await onUpdateEntry(schema, table, { enabled });
                    }}
                    onExtractSelected={onExtractSelectedTables}
                    onEnableSelected={onEnableSelectedTables}
                    onDisableSelected={onDisableSelectedTables}
                />
            )}
        </div>
    );
}

export default CatalogExplorer;
