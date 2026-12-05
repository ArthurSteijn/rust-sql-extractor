import { useMemo, useState } from 'react';
import type { CatalogEntry } from '../../types';
import { formatRowCount } from '../../utils/format';
import { StrategyBadge } from '../common/StrategyBadge';
import { ChevronDown, ChevronRight, Check, X, Database } from 'lucide-react';

export interface SchemaTreeListProps {
    entries: CatalogEntry[];
    selectedKey: string | null;
    onSelect: (key: string) => void;
    onToggleSchema: (schema: string, enabled: boolean) => Promise<void> | void;
}

export function SchemaTreeList({
    entries,
    selectedKey,
    onSelect,
    onToggleSchema,
}: SchemaTreeListProps) {
    // Track collapsed state per schema (default: all expanded)
    const [collapsedSchemas, setCollapsedSchemas] = useState<Record<string, boolean>>({});

    const toggleSchemaCollapse = (schema: string) => {
        setCollapsedSchemas((prev) => ({
            ...prev,
            [schema]: !prev[schema],
        }));
    };

    // Group catalog entries by schema and sort schemas alphabetically
    const groupedSchemas = useMemo(() => {
        const map = new Map<string, CatalogEntry[]>();
        for (const entry of entries) {
            const list = map.get(entry.schema) ?? [];
            list.push(entry);
            map.set(entry.schema, list);
        }

        return Array.from(map.entries())
            .sort(([a], [b]) => a.localeCompare(b))
            .map(([schema, schemaEntries]) => {
                const total = schemaEntries.length;
                const enabled = schemaEntries.filter((e) => e.enabled).length;
                return {
                    schema,
                    entries: schemaEntries,
                    total,
                    enabled,
                };
            });
    }, [entries]);

    if (entries.length === 0) {
        return (
            <div className="schema-tree-pane" style={{ padding: 24, textAlign: 'center', color: 'var(--text-muted)' }}>
                <Database size={28} style={{ opacity: 0.35, margin: '16px auto 8px', display: 'block' }} />
                <div style={{ fontSize: 13, fontWeight: 500, color: 'var(--text-secondary)' }}>No tables found</div>
                <div style={{ fontSize: 11, marginTop: 4 }}>Try clearing active search or filters</div>
            </div>
        );
    }

    return (
        <nav className="schema-tree-pane" aria-label="Catalog Schema Explorer">
            {groupedSchemas.map(({ schema, entries: schemaEntries, total, enabled }) => {
                const isCollapsed = !!collapsedSchemas[schema];

                return (
                    <div key={schema} className="schema-group">
                        {/* Schema Header with Collapsible Toggle and Bulk Actions */}
                        <div
                            className="schema-group-header"
                            onClick={() => toggleSchemaCollapse(schema)}
                            role="button"
                            tabIndex={0}
                            aria-expanded={!isCollapsed}
                            onKeyDown={(e) => {
                                if (e.key === 'Enter' || e.key === ' ') {
                                    e.preventDefault();
                                    toggleSchemaCollapse(schema);
                                }
                            }}
                        >
                            <div className="schema-group-title">
                                {isCollapsed ? (
                                    <ChevronRight size={14} style={{ flexShrink: 0, opacity: 0.7 }} />
                                ) : (
                                    <ChevronDown size={14} style={{ flexShrink: 0, opacity: 0.7 }} />
                                )}
                                <span style={{ fontWeight: 600, color: 'var(--text-primary)' }}>{schema}</span>
                                <span className="schema-group-counts tabular-nums">
                                    ({enabled}/{total} enabled)
                                </span>
                            </div>

                            <div className="schema-group-actions" onClick={(e) => e.stopPropagation()}>
                                <button
                                    type="button"
                                    className="btn btn-ghost btn-icon btn-sm"
                                    style={{ padding: '3px 6px', fontSize: 11, height: 24, gap: 4 }}
                                    onClick={() => onToggleSchema(schema, true)}
                                    title={`Enable all tables in ${schema}`}
                                    aria-label={`Enable all tables in ${schema}`}
                                >
                                    <Check size={12} style={{ color: 'var(--status-success)' }} />
                                    <span>All</span>
                                </button>
                                <button
                                    type="button"
                                    className="btn btn-ghost btn-icon btn-sm"
                                    style={{ padding: '3px 6px', fontSize: 11, height: 24, gap: 4 }}
                                    onClick={() => onToggleSchema(schema, false)}
                                    title={`Disable all tables in ${schema}`}
                                    aria-label={`Disable all tables in ${schema}`}
                                >
                                    <X size={12} style={{ color: 'var(--text-muted)' }} />
                                    <span>None</span>
                                </button>
                            </div>
                        </div>

                        {/* Tables inside Schema */}
                        {!isCollapsed && (
                            <div className="schema-group-tables" role="list">
                                {schemaEntries.map((entry) => {
                                    const key = `${entry.schema}.${entry.table}`;
                                    const isSelected = selectedKey === key;
                                    const hasPK = !!entry.primary_key_columns?.length;

                                    return (
                                        <div
                                            key={key}
                                            className={`schema-tree-item ${isSelected ? 'selected' : ''}`}
                                            onClick={() => onSelect(key)}
                                            role="button"
                                            tabIndex={0}
                                            aria-selected={isSelected}
                                            onKeyDown={(e) => {
                                                if (e.key === 'Enter' || e.key === ' ') {
                                                    e.preventDefault();
                                                    onSelect(key);
                                                }
                                            }}
                                        >
                                            <div className="schema-tree-item-info">
                                                <div className="schema-tree-item-top">
                                                    <span
                                                        className={`status-badge ${entry.enabled ? 'enabled' : 'disabled'}`}
                                                        title={entry.enabled ? 'Extraction Enabled' : 'Extraction Disabled'}
                                                    />
                                                    <span className="schema-tree-item-name" title={entry.table}>
                                                        {entry.table}
                                                    </span>
                                                </div>
                                                <div className="schema-tree-item-sub">
                                                    {formatRowCount(entry.row_count)} rows · Prio {entry.priority}
                                                </div>
                                            </div>

                                            <div style={{ flexShrink: 0 }}>
                                                <StrategyBadge
                                                    strategy={entry.strategy}
                                                    use_hashing={entry.use_hashing}
                                                    hasPK={hasPK}
                                                    short
                                                />
                                            </div>
                                        </div>
                                    );
                                })}
                            </div>
                        )}
                    </div>
                );
            })}
        </nav>
    );
}

export default SchemaTreeList;
