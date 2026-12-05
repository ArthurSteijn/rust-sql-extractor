import { useState, useEffect, useMemo, useRef } from 'react';
import type { Schedule, CatalogEntry } from '../../types';
import { StrategyBadge } from '../common/StrategyBadge';
import { formatRowCount, formatTimestamp } from '../../utils/format';
import {
    Clock,
    Plus,
    RefreshCw,
    Trash2,
    Play,
    Pause,
    Rocket,
    Check,
    X,
    Search,
    Calendar,
    ChevronRight,
    AlertTriangle,
    Layers,
    RotateCcw,
} from 'lucide-react';

export interface SchedulesViewProps {
    schedules: Schedule[];
    catalogEntries: CatalogEntry[];
    onRefreshSchedules: () => Promise<void> | void;
    onCreateSchedule: (data: { name: string; cron_expression: string; tables: string[] }) => Promise<void>;
    onUpdateSchedule: (id: number, data: Partial<Schedule>) => Promise<void>;
    onDeleteSchedule: (id: number) => Promise<void>;
    onToggleSchedule: (id: number, enabled: boolean) => Promise<void>;
    onTriggerSchedule: (id: number) => Promise<void>;
}

interface CronPreset {
    label: string;
    value: string;
    description: string;
}

const CRON_PRESETS: CronPreset[] = [
    { label: 'Every 15m', value: '0 */15 * * * *', description: 'Every 15 minutes' },
    { label: 'Hourly', value: '0 0 * * * *', description: 'Hourly at minute 0' },
    { label: 'Every 6h', value: '0 0 */6 * * *', description: 'Every 6 hours' },
    { label: 'Daily 02:00', value: '0 0 2 * * *', description: 'Daily at 02:00 AM' },
    { label: 'Weekly Sun', value: '0 0 0 * * 0', description: 'Weekly on Sunday at midnight' },
    { label: 'Monthly 1st', value: '0 0 0 1 * *', description: '1st of month at midnight' },
];

function validateCron(cron: string): { valid: boolean; fieldCount: number; message: string } {
    const trimmed = cron.trim();
    if (!trimmed) {
        return { valid: false, fieldCount: 0, message: 'Cron expression cannot be empty' };
    }
    const parts = trimmed.split(/\s+/).filter(Boolean);
    if (parts.length === 5) {
        return { valid: true, fieldCount: 5, message: 'Valid 5-field cron format: (min hour dom month dow)' };
    }
    if (parts.length === 6) {
        return { valid: true, fieldCount: 6, message: 'Valid 6-field cron format: (sec min hour dom month dow)' };
    }
    return {
        valid: false,
        fieldCount: parts.length,
        message: `Invalid format: Expected 5 or 6 space-separated fields (found ${parts.length})`,
    };
}

function getCronPresetDescription(cron: string): string | null {
    const trimmed = cron.trim();
    const found = CRON_PRESETS.find((p) => p.value === trimmed);
    if (found) return found.description;
    if (trimmed === '0 9 * * *' || trimmed === '0 0 9 * * *') return 'Daily at 09:00 AM';
    if (trimmed === '0 0 0 * * *') return 'Daily at midnight (00:00:00)';
    return null;
}

export function SchedulesView({
    schedules,
    catalogEntries,
    onRefreshSchedules,
    onCreateSchedule,
    onUpdateSchedule,
    onDeleteSchedule,
    onToggleSchedule,
    onTriggerSchedule,
}: SchedulesViewProps) {
    // ─── Active Selection State ───────────────────────────────────────────
    const [selectedId, setSelectedId] = useState<number | 'new' | null>(() => {
        return schedules.length > 0 ? schedules[0].id : null;
    });

    // ─── Left Pane Search ─────────────────────────────────────────────────
    const [scheduleSearch, setScheduleSearch] = useState('');

    // ─── Action Progress & Inline Confirm States ──────────────────────────
    const [isRefreshing, setIsRefreshing] = useState(false);
    const [isSaving, setIsSaving] = useState(false);
    const [togglingId, setTogglingId] = useState<number | null>(null);
    const [triggeringId, setTriggeringId] = useState<number | null>(null);
    const [deletingId, setDeletingId] = useState<number | null>(null);
    const [errorMessage, setErrorMessage] = useState<string | null>(null);

    // ─── Inspector / Editor Form State ────────────────────────────────────
    const [formName, setFormName] = useState('');
    const [formCron, setFormCron] = useState('0 0 2 * * *');
    const [formTables, setFormTables] = useState<Set<string>>(new Set());

    // ─── Table Picker Filters ─────────────────────────────────────────────
    const [tableSearch, setTableSearch] = useState('');
    const [selectedSchema, setSelectedSchema] = useState<string>('all');

    // Track newly created schedule to auto-select it when schedules prop updates
    const pendingCreatedNameRef = useRef<string | null>(null);

    // ─── Selected Schedule Memo ───────────────────────────────────────────
    const selectedSchedule = useMemo(() => {
        if (selectedId === 'new' || selectedId === null) return null;
        return schedules.find((s) => s.id === selectedId) ?? null;
    }, [schedules, selectedId]);

    // ─── Keep Selection Synced with Props ──────────────────────────────────
    useEffect(() => {
        if (pendingCreatedNameRef.current) {
            const found = schedules.find((s) => s.name === pendingCreatedNameRef.current);
            if (found) {
                setSelectedId(found.id);
                pendingCreatedNameRef.current = null;
                return;
            }
        }

        if (typeof selectedId === 'number') {
            const stillExists = schedules.some((s) => s.id === selectedId);
            if (!stillExists) {
                setSelectedId(schedules.length > 0 ? schedules[0].id : null);
            }
        } else if (selectedId === null && schedules.length > 0) {
            setSelectedId(schedules[0].id);
        }
    }, [schedules, selectedId]);

    const [syncedSelectionKey, setSyncedSelectionKey] = useState<string | null>(null);
    const selectionKey =
        selectedId === 'new'
            ? 'new'
            : selectedSchedule
              ? `id:${selectedSchedule.id}`
              : null;

    if (selectionKey !== syncedSelectionKey) {
        setSyncedSelectionKey(selectionKey);
        setErrorMessage(null);
        if (selectedId === 'new') {
            setFormName('');
            setFormCron('0 0 2 * * *');
            setFormTables(new Set());
        } else if (selectedSchedule) {
            setFormName(selectedSchedule.name);
            setFormCron(selectedSchedule.cron_expression);
            setFormTables(new Set(selectedSchedule.tables));
        }
    }

    // ─── Dirty Tracking ───────────────────────────────────────────────────
    const isDirty = useMemo(() => {
        if (selectedId === 'new') {
            return (
                formName.trim().length > 0 ||
                formTables.size > 0 ||
                formCron.trim() !== '0 0 2 * * *'
            );
        }
        if (!selectedSchedule) return false;
        if (formName.trim() !== selectedSchedule.name) return true;
        if (formCron.trim() !== selectedSchedule.cron_expression) return true;
        if (formTables.size !== selectedSchedule.tables.length) return true;
        for (const t of selectedSchedule.tables) {
            if (!formTables.has(t)) return true;
        }
        return false;
    }, [selectedId, selectedSchedule, formName, formCron, formTables]);

    // ─── Cron Validation ──────────────────────────────────────────────────
    const cronValidation = useMemo(() => validateCron(formCron), [formCron]);

    // ─── Can Save Check ───────────────────────────────────────────────────
    const canSave = useMemo(() => {
        if (isSaving) return false;
        if (!formName.trim()) return false;
        if (!cronValidation.valid) return false;
        if (formTables.size === 0) return false;
        if (selectedId === 'new') return true;
        return isDirty;
    }, [isSaving, formName, cronValidation.valid, formTables.size, selectedId, isDirty]);

    // ─── Filtered Schedules for Left Pane ─────────────────────────────────
    const filteredSchedules = useMemo(() => {
        const q = scheduleSearch.trim().toLowerCase();
        if (!q) return schedules;
        return schedules.filter(
            (s) =>
                s.name.toLowerCase().includes(q) ||
                s.cron_expression.toLowerCase().includes(q) ||
                s.tables.some((t) => t.toLowerCase().includes(q))
        );
    }, [schedules, scheduleSearch]);

    // ─── Schemas for Table Filter Dropdown ─────────────────────────────────
    const schemas = useMemo(() => {
        const set = new Set<string>();
        for (const e of catalogEntries) {
            if (e.schema) set.add(e.schema);
        }
        return Array.from(set).sort();
    }, [catalogEntries]);

    // ─── Filtered Catalog Entries for Picker ──────────────────────────────
    const filteredEntries = useMemo(() => {
        const q = tableSearch.trim().toLowerCase();
        return catalogEntries.filter((e) => {
            if (selectedSchema !== 'all' && e.schema !== selectedSchema) {
                return false;
            }
            if (!q) return true;
            const fullName = `${e.schema}.${e.table}`.toLowerCase();
            return (
                fullName.includes(q) ||
                e.table.toLowerCase().includes(q) ||
                e.schema.toLowerCase().includes(q)
            );
        });
    }, [catalogEntries, selectedSchema, tableSearch]);

    const filteredSelectedCount = useMemo(() => {
        return filteredEntries.filter((e) => formTables.has(`${e.schema}.${e.table}`)).length;
    }, [filteredEntries, formTables]);

    const allFilteredSelected =
        filteredEntries.length > 0 && filteredSelectedCount === filteredEntries.length;
    const someFilteredSelected =
        filteredSelectedCount > 0 && filteredSelectedCount < filteredEntries.length;

    // ─── Actions ──────────────────────────────────────────────────────────
    const handleSelectAllFiltered = () => {
        setFormTables((prev) => {
            const next = new Set(prev);
            for (const e of filteredEntries) {
                next.add(`${e.schema}.${e.table}`);
            }
            return next;
        });
    };

    const handleClearAll = () => {
        setFormTables(new Set());
    };

    const toggleTable = (fullName: string) => {
        setFormTables((prev) => {
            const next = new Set(prev);
            if (next.has(fullName)) {
                next.delete(fullName);
            } else {
                next.add(fullName);
            }
            return next;
        });
    };

    const handleRefresh = async () => {
        setIsRefreshing(true);
        try {
            await onRefreshSchedules();
        } finally {
            setIsRefreshing(false);
        }
    };

    const handleToggle = async (id: number, currentEnabled: boolean) => {
        setTogglingId(id);
        try {
            await onToggleSchedule(id, !currentEnabled);
        } catch (err) {
            setErrorMessage(err instanceof Error ? err.message : 'Failed to toggle schedule');
        } finally {
            setTogglingId(null);
        }
    };

    const handleTrigger = async (id: number) => {
        setTriggeringId(id);
        try {
            await onTriggerSchedule(id);
        } catch (err) {
            setErrorMessage(err instanceof Error ? err.message : 'Failed to trigger schedule');
        } finally {
            setTimeout(() => {
                setTriggeringId((prev) => (prev === id ? null : prev));
            }, 1500);
        }
    };

    const handleDelete = async (id: number) => {
        setDeletingId(null);
        try {
            await onDeleteSchedule(id);
            if (selectedId === id) {
                const remaining = schedules.filter((s) => s.id !== id);
                setSelectedId(remaining.length > 0 ? remaining[0].id : null);
            }
        } catch (err) {
            setErrorMessage(err instanceof Error ? err.message : 'Failed to delete schedule');
        }
    };

    const handleRevert = () => {
        if (selectedSchedule) {
            setFormName(selectedSchedule.name);
            setFormCron(selectedSchedule.cron_expression);
            setFormTables(new Set(selectedSchedule.tables));
            setErrorMessage(null);
        }
    };

    const handleSave = async () => {
        if (!canSave) return;
        setIsSaving(true);
        setErrorMessage(null);
        try {
            const payload = {
                name: formName.trim(),
                cron_expression: formCron.trim(),
                tables: Array.from(formTables),
            };
            if (selectedId === 'new') {
                pendingCreatedNameRef.current = payload.name;
                await onCreateSchedule(payload);
            } else if (selectedSchedule) {
                await onUpdateSchedule(selectedSchedule.id, payload);
            }
        } catch (err) {
            setErrorMessage(err instanceof Error ? err.message : 'Failed to save schedule');
        } finally {
            setIsSaving(false);
        }
    };

    // ─── Render ───────────────────────────────────────────────────────────
    return (
        <div className="schedules-view workspace-view">
            {/* ── Left Pane: Schedule Master List (360px) ── */}
            <div className="schedules-list-pane">
                {/* Left Pane Toolbar */}
                <div className="schedules-list-toolbar">
                    <div className="schedules-list-title-wrap">
                        <Clock size={16} className="text-accent" />
                        <span>Schedules</span>
                        <span className="schedules-list-badge">{schedules.length}</span>
                    </div>
                    <div className="schedules-list-toolbar-actions">
                        <button
                            type="button"
                            className="btn btn-secondary btn-sm btn-icon"
                            onClick={handleRefresh}
                            disabled={isRefreshing}
                            title="Refresh schedules"
                        >
                            <RefreshCw size={13} className={isRefreshing ? 'spinning' : ''} />
                        </button>
                        <button
                            type="button"
                            className="btn btn-primary btn-sm"
                            onClick={() => {
                                setSelectedId('new');
                                setDeletingId(null);
                            }}
                            title="Create new schedule"
                        >
                            <Plus size={13} />
                            <span>New</span>
                        </button>
                    </div>
                </div>

                {/* Left Pane Search */}
                {schedules.length > 2 && (
                    <div className="schedules-list-search-wrap">
                        <div className="search-wrap">
                            <Search size={13} className="search-icon" />
                            <input
                                type="text"
                                className="form-input search-input"
                                placeholder="Search schedules..."
                                value={scheduleSearch}
                                onChange={(e) => setScheduleSearch(e.target.value)}
                            />
                            {scheduleSearch && (
                                <button
                                    type="button"
                                    className="search-clear-btn"
                                    onClick={() => setScheduleSearch('')}
                                >
                                    <X size={12} />
                                </button>
                            )}
                        </div>
                    </div>
                )}

                {/* Left Pane Cards List */}
                <div className="schedules-list-content">
                    {schedules.length === 0 ? (
                        <div className="schedules-empty-list">
                            <Clock size={32} className="empty-clock-icon" />
                            <span className="empty-title">No Schedules</span>
                            <span className="empty-subtitle">
                                Automate periodic data extractions using cron expressions.
                            </span>
                            <button
                                type="button"
                                className="btn btn-primary btn-sm"
                                onClick={() => setSelectedId('new')}
                            >
                                <Plus size={13} />
                                <span>Create First Schedule</span>
                            </button>
                        </div>
                    ) : filteredSchedules.length === 0 ? (
                        <div className="schedules-empty-filter">
                            <Search size={20} className="text-muted" />
                            <span>No schedules match "{scheduleSearch}"</span>
                        </div>
                    ) : (
                        filteredSchedules.map((s) => {
                            const isSelected = selectedId === s.id;
                            const isDeleting = deletingId === s.id;
                            const isToggling = togglingId === s.id;
                            const isTriggering = triggeringId === s.id;

                            return (
                                <div
                                    key={s.id}
                                    className={`schedule-card-item ${isSelected ? 'selected' : ''}`}
                                    onClick={() => {
                                        setSelectedId(s.id);
                                        setDeletingId(null);
                                    }}
                                >
                                    {/* Card Header */}
                                    <div className="schedule-card-item-header">
                                        <div className="schedule-card-item-title-row">
                                            <span className="schedule-card-item-title" title={s.name}>
                                                {s.name}
                                            </span>
                                            <ChevronRight
                                                size={14}
                                                className={`schedule-card-chevron ${
                                                    isSelected ? 'selected' : ''
                                                }`}
                                            />
                                        </div>
                                        <span
                                            className={`schedule-badge ${s.enabled ? 'enabled' : 'disabled'}`}
                                        >
                                            {s.enabled ? 'Active' : 'Paused'}
                                        </span>
                                    </div>

                                    {/* Card Middle: Cron & Table Count */}
                                    <div className="schedule-card-item-middle">
                                        <span className="schedule-card-item-cron" title="Cron expression">
                                            <Clock size={11} />
                                            <span>{s.cron_expression}</span>
                                        </span>
                                        <span className="schedule-card-item-tables" title="Configured tables">
                                            <Layers size={11} />
                                            <span>
                                                {s.tables.length} {s.tables.length === 1 ? 'table' : 'tables'}
                                            </span>
                                        </span>
                                    </div>

                                    {/* Card Timing */}
                                    <div className="schedule-card-item-timing">
                                        <span>Last: {formatTimestamp(s.last_run_at)}</span>
                                        <span>
                                            Next: {s.enabled ? formatTimestamp(s.next_run_at) : 'Paused'}
                                        </span>
                                    </div>

                                    {/* Card Quick Actions / Inline Delete Confirm */}
                                    <div
                                        className="schedule-card-item-actions"
                                        onClick={(e) => e.stopPropagation()}
                                    >
                                        {isDeleting ? (
                                            <div className="schedule-delete-confirm">
                                                <span className="schedule-delete-confirm-text">
                                                    Delete schedule?
                                                </span>
                                                <div className="schedule-delete-confirm-btns">
                                                    <button
                                                        type="button"
                                                        className="btn btn-danger btn-sm"
                                                        onClick={() => handleDelete(s.id)}
                                                        title="Confirm deletion"
                                                    >
                                                        <Check size={12} />
                                                        <span>Delete</span>
                                                    </button>
                                                    <button
                                                        type="button"
                                                        className="btn btn-secondary btn-sm"
                                                        onClick={() => setDeletingId(null)}
                                                        title="Cancel"
                                                    >
                                                        <X size={12} />
                                                    </button>
                                                </div>
                                            </div>
                                        ) : (
                                            <>
                                                <button
                                                    type="button"
                                                    className="btn btn-secondary btn-sm btn-icon"
                                                    onClick={() => handleToggle(s.id, s.enabled)}
                                                    disabled={isToggling}
                                                    title={s.enabled ? 'Pause schedule' : 'Enable schedule'}
                                                >
                                                    {s.enabled ? <Pause size={12} /> : <Play size={12} />}
                                                </button>
                                                <button
                                                    type="button"
                                                    className="btn btn-secondary btn-sm btn-icon"
                                                    onClick={() => handleTrigger(s.id)}
                                                    disabled={isTriggering}
                                                    title="Trigger now"
                                                >
                                                    <Rocket
                                                        size={12}
                                                        className={isTriggering ? 'spinning' : ''}
                                                    />
                                                </button>
                                                <button
                                                    type="button"
                                                    className="btn btn-secondary btn-sm btn-icon text-danger"
                                                    onClick={() => setDeletingId(s.id)}
                                                    title="Delete schedule"
                                                >
                                                    <Trash2 size={12} />
                                                </button>
                                            </>
                                        )}
                                    </div>
                                </div>
                            );
                        })
                    )}
                </div>
            </div>

            {/* ── Right Pane: Schedule Inspector & Visual Editor ── */}
            <div className="schedules-editor-pane">
                {selectedId === null ? (
                    <div className="schedules-empty-inspector">
                        <Calendar size={48} className="empty-icon text-muted" />
                        <h3>No Schedule Selected</h3>
                        <p>
                            Select a schedule from the list to view or edit its settings, or create a new
                            automated extraction schedule.
                        </p>
                        <button
                            type="button"
                            className="btn btn-primary"
                            onClick={() => setSelectedId('new')}
                        >
                            <Plus size={14} />
                            <span>Create New Schedule</span>
                        </button>
                    </div>
                ) : (
                    <>
                        {/* Editor Header Bar */}
                        <div className="schedules-editor-header">
                            <div className="schedules-editor-header-left">
                                <h2 className="schedules-editor-header-title">
                                    {selectedId === 'new'
                                        ? 'New Schedule'
                                        : formName || selectedSchedule?.name || 'Untitled Schedule'}
                                </h2>
                                {selectedId === 'new' ? (
                                    <span className="schedule-badge draft">Draft</span>
                                ) : (
                                    <span
                                        className={`schedule-badge ${
                                            selectedSchedule?.enabled ? 'enabled' : 'disabled'
                                        }`}
                                    >
                                        {selectedSchedule?.enabled ? 'Active' : 'Paused'}
                                    </span>
                                )}
                                {isDirty && (
                                    <span className="unsaved-badge">
                                        <AlertTriangle size={12} />
                                        <span>Unsaved Changes</span>
                                    </span>
                                )}
                            </div>

                            <div className="schedules-editor-header-actions">
                                {selectedSchedule && (
                                    <button
                                        type="button"
                                        className="btn btn-secondary btn-sm"
                                        onClick={() => handleTrigger(selectedSchedule.id)}
                                        disabled={triggeringId === selectedSchedule.id}
                                        title="Trigger schedule extraction now"
                                    >
                                        <Rocket
                                            size={13}
                                            className={triggeringId === selectedSchedule.id ? 'spinning' : ''}
                                        />
                                        <span>
                                            {triggeringId === selectedSchedule.id
                                                ? 'Triggered!'
                                                : 'Trigger Now'}
                                        </span>
                                    </button>
                                )}
                                {selectedId === 'new' ? (
                                    <button
                                        type="button"
                                        className="btn btn-secondary btn-sm"
                                        onClick={() => {
                                            setSelectedId(schedules.length > 0 ? schedules[0].id : null);
                                            setErrorMessage(null);
                                        }}
                                    >
                                        <X size={13} />
                                        <span>Cancel</span>
                                    </button>
                                ) : isDirty ? (
                                    <button
                                        type="button"
                                        className="btn btn-secondary btn-sm"
                                        onClick={handleRevert}
                                        title="Revert all unsaved changes"
                                    >
                                        <RotateCcw size={13} />
                                        <span>Revert</span>
                                    </button>
                                ) : null}
                                <button
                                    type="button"
                                    className="btn btn-primary btn-sm"
                                    onClick={handleSave}
                                    disabled={!canSave}
                                >
                                    {isSaving ? (
                                        <RefreshCw size={13} className="spinning" />
                                    ) : (
                                        <Check size={13} />
                                    )}
                                    <span>
                                        {selectedId === 'new' ? 'Create Schedule' : 'Save Changes'}
                                    </span>
                                </button>
                            </div>
                        </div>

                        {/* Editor Body */}
                        <div className="schedules-editor-body">
                            {/* Error Banner */}
                            {errorMessage && (
                                <div className="schedules-error-banner">
                                    <div className="schedules-error-banner-content">
                                        <AlertTriangle size={14} />
                                        <span>{errorMessage}</span>
                                    </div>
                                    <button
                                        type="button"
                                        className="banner-close-btn"
                                        onClick={() => setErrorMessage(null)}
                                    >
                                        <X size={13} />
                                    </button>
                                </div>
                            )}

                            {/* Section 1: General Details */}
                            <div className="schedules-card-section">
                                <span className="schedules-section-title">Schedule Identity</span>
                                <div className="form-group">
                                    <label className="form-label">Name</label>
                                    <input
                                        type="text"
                                        className="form-input"
                                        placeholder="e.g. Nightly Full Sync"
                                        value={formName}
                                        onChange={(e) => setFormName(e.target.value)}
                                    />
                                </div>
                            </div>

                            {/* Section 2: Cron Schedule & Presets */}
                            <div className="schedules-card-section">
                                <span className="schedules-section-title">Execution Cadence</span>
                                <div className="form-group">
                                    <label className="form-label">Cron Expression (5 or 6 fields)</label>
                                    <input
                                        type="text"
                                        className="form-input font-mono"
                                        placeholder="0 0 2 * * *"
                                        value={formCron}
                                        onChange={(e) => setFormCron(e.target.value)}
                                    />

                                    {/* Live Validation & Meaning */}
                                    <div
                                        className={`cron-validation-banner ${
                                            cronValidation.valid ? 'valid' : 'invalid'
                                        }`}
                                    >
                                        {cronValidation.valid ? (
                                            <Check size={14} />
                                        ) : (
                                            <AlertTriangle size={14} />
                                        )}
                                        <span>{cronValidation.message}</span>
                                        {cronValidation.valid && getCronPresetDescription(formCron) && (
                                            <strong className="cron-desc">
                                                — {getCronPresetDescription(formCron)}
                                            </strong>
                                        )}
                                    </div>

                                    {/* 6-Field Presets */}
                                    <div className="cron-presets-container">
                                        <span className="cron-presets-label">
                                            Quick 6-field Presets:
                                        </span>
                                        <div className="cron-presets-row">
                                            {CRON_PRESETS.map((preset) => {
                                                const isActive = formCron.trim() === preset.value;
                                                return (
                                                    <button
                                                        key={preset.value}
                                                        type="button"
                                                        className={`cron-preset-pill ${
                                                            isActive ? 'active' : ''
                                                        }`}
                                                        onClick={() => setFormCron(preset.value)}
                                                        title={`${preset.description} (${preset.value})`}
                                                    >
                                                        <span className="preset-name">{preset.label}</span>
                                                        <span className="preset-val">{preset.value}</span>
                                                    </button>
                                                );
                                            })}
                                        </div>
                                    </div>
                                </div>
                            </div>

                            {/* Section 3: Target Tables Multi-Select */}
                            <div className="schedules-card-section">
                                <div className="schedules-tables-header">
                                    <div>
                                        <span className="schedules-section-title">Target Tables</span>
                                        <span className="schedules-tables-sub">
                                            Configure which tables are extracted during this scheduled run
                                        </span>
                                    </div>
                                    <span
                                        className={`selected-tables-counter ${
                                            formTables.size === 0 ? 'empty-warn' : ''
                                        }`}
                                    >
                                        {formTables.size} of {catalogEntries.length} tables selected
                                    </span>
                                </div>

                                {/* Table Search and Filter Bar */}
                                <div className="schedules-tables-toolbar">
                                    <div className="search-wrap table-search-wrap">
                                        <Search size={13} className="search-icon" />
                                        <input
                                            type="text"
                                            className="form-input search-input"
                                            placeholder="Search tables..."
                                            value={tableSearch}
                                            onChange={(e) => setTableSearch(e.target.value)}
                                        />
                                        {tableSearch && (
                                            <button
                                                type="button"
                                                className="search-clear-btn"
                                                onClick={() => setTableSearch('')}
                                            >
                                                <X size={12} />
                                            </button>
                                        )}
                                    </div>

                                    <select
                                        className="form-select schema-select"
                                        value={selectedSchema}
                                        onChange={(e) => setSelectedSchema(e.target.value)}
                                    >
                                        <option value="all">All Schemas ({schemas.length})</option>
                                        {schemas.map((s) => (
                                            <option key={s} value={s}>
                                                {s}
                                            </option>
                                        ))}
                                    </select>

                                    <div className="table-bulk-actions">
                                        <button
                                            type="button"
                                            className="btn btn-secondary btn-sm"
                                            onClick={handleSelectAllFiltered}
                                            disabled={filteredEntries.length === 0}
                                            title="Add all filtered tables to selection"
                                        >
                                            <Check size={12} />
                                            <span>Select All Filtered</span>
                                        </button>
                                        <button
                                            type="button"
                                            className="btn btn-secondary btn-sm"
                                            onClick={handleClearAll}
                                            disabled={formTables.size === 0}
                                            title="Clear table selection"
                                        >
                                            <X size={12} />
                                            <span>Clear All</span>
                                        </button>
                                    </div>
                                </div>

                                {/* Table Checklist */}
                                <div className="schedule-table-picker">
                                    <div className="schedule-table-picker-header">
                                        <span className="col-chk">
                                            <input
                                                type="checkbox"
                                                checked={allFilteredSelected}
                                                ref={(el) => {
                                                    if (el) el.indeterminate = someFilteredSelected;
                                                }}
                                                onChange={(e) => {
                                                    if (e.target.checked) {
                                                        handleSelectAllFiltered();
                                                    } else {
                                                        setFormTables((prev) => {
                                                            const next = new Set(prev);
                                                            for (const entry of filteredEntries) {
                                                                next.delete(
                                                                    `${entry.schema}.${entry.table}`
                                                                );
                                                            }
                                                            return next;
                                                        });
                                                    }
                                                }}
                                                title="Toggle select all filtered"
                                            />
                                        </span>
                                        <span className="col-tbl">Table</span>
                                        <span className="col-strat">Strategy</span>
                                        <span className="col-cnt">Row Count</span>
                                    </div>

                                    <div className="schedule-table-picker-rows">
                                        {catalogEntries.length === 0 ? (
                                            <div className="schedule-table-none">
                                                No catalog entries found. Connect to a database and sync
                                                metadata first.
                                            </div>
                                        ) : filteredEntries.length === 0 ? (
                                            <div className="schedule-table-none">
                                                No tables match "{tableSearch}"
                                            </div>
                                        ) : (
                                            filteredEntries.map((entry) => {
                                                const fullName = `${entry.schema}.${entry.table}`;
                                                const isSelected = formTables.has(fullName);
                                                return (
                                                    <div
                                                        key={fullName}
                                                        className={`schedule-table-picker-row ${
                                                            isSelected ? 'row-selected' : ''
                                                        }`}
                                                        onClick={() => toggleTable(fullName)}
                                                    >
                                                        <span
                                                            className="col-chk"
                                                            onClick={(e) => e.stopPropagation()}
                                                        >
                                                            <input
                                                                type="checkbox"
                                                                checked={isSelected}
                                                                onChange={() => toggleTable(fullName)}
                                                            />
                                                        </span>
                                                        <span className="col-tbl">
                                                            <span className="tbl-schema">
                                                                {entry.schema}.
                                                            </span>
                                                            <strong className="tbl-name">
                                                                {entry.table}
                                                            </strong>
                                                            {!entry.enabled && (
                                                                <span
                                                                    className="tbl-disabled-chip"
                                                                    title="Table is disabled in catalog explorer"
                                                                >
                                                                    disabled in catalog
                                                                </span>
                                                            )}
                                                        </span>
                                                        <span className="col-strat">
                                                            <StrategyBadge
                                                                strategy={entry.strategy}
                                                                use_hashing={entry.use_hashing}
                                                                hasPK={
                                                                    !!entry.primary_key_columns?.length
                                                                }
                                                                short
                                                            />
                                                        </span>
                                                        <span className="col-cnt">
                                                            {formatRowCount(entry.row_count)}
                                                        </span>
                                                    </div>
                                                );
                                            })
                                        )}
                                    </div>
                                </div>
                            </div>
                        </div>
                    </>
                )}
            </div>
        </div>
    );
}
