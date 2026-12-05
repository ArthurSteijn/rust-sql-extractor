import { useState, useEffect, useCallback, useRef, useMemo } from 'react';
import type {
    CatalogEntry,
    LogEntry,
    ExtractionRun,
    Schedule,
    ActiveView,
    CatalogMode,
    ThemeMode,
    ExtractionOptionsInput,
} from './types';
import { api } from './api';
import { cleanRunOptions } from './utils/format';
import { TopHeader } from './components/shell/TopHeader';
import { LeftRail } from './components/shell/LeftRail';
import { ActivityConsole } from './components/shell/ActivityConsole';
import { CatalogExplorer } from './components/catalog/CatalogExplorer';
import { RunsView } from './components/views/RunsView';
import { ValidationView } from './components/views/ValidationView';
import { SchedulesView } from './components/views/SchedulesView';
import { TopologyView } from './components/views/TopologyView';
import { Toast } from './components/Toast';

const VALID_VIEWS: ActiveView[] = ['catalog', 'runs', 'validation', 'schedules', 'topology'];

function getInitialView(): ActiveView {
    const hash = window.location.hash.replace(/^#/, '');
    if (VALID_VIEWS.includes(hash as ActiveView)) {
        return hash as ActiveView;
    }
    return 'catalog';
}

function getInitialTheme(): ThemeMode {
    const saved = localStorage.getItem('sql-extractor-theme');
    if (saved === 'light' || saved === 'dark') {
        return saved;
    }
    return 'dark';
}

export default function App() {
    // ─── Theme State ─────────────────────────────────────────────
    const [theme, setTheme] = useState<ThemeMode>(getInitialTheme);

    useEffect(() => {
        document.documentElement.dataset.theme = theme;
        localStorage.setItem('sql-extractor-theme', theme);
    }, [theme]);

    const handleToggleTheme = useCallback(() => {
        setTheme((prev) => (prev === 'dark' ? 'light' : 'dark'));
    }, []);

    // ─── Navigation State ────────────────────────────────────────
    const [activeView, setActiveView] = useState<ActiveView>(getInitialView);

    const handleNavigate = useCallback((view: ActiveView) => {
        setActiveView(view);
        if (window.location.hash !== `#${view}`) {
            window.location.hash = view;
        }
    }, []);

    // Hash sync for browser forward / back history
    useEffect(() => {
        const onHashChange = () => {
            const hash = window.location.hash.replace(/^#/, '');
            if (VALID_VIEWS.includes(hash as ActiveView)) {
                setActiveView(hash as ActiveView);
            }
        };
        window.addEventListener('hashchange', onHashChange);
        return () => window.removeEventListener('hashchange', onHashChange);
    }, []);

    // ─── Application State ───────────────────────────────────────
    const [loading, setLoading] = useState(true);
    const [connected, setConnected] = useState(false);
    const [database, setDatabase] = useState<string | null>(null);
    const [storagePath, setStoragePath] = useState<string | null>(null);
    const [isOneLake, setIsOneLake] = useState(false);

    // Catalog state
    const [entries, setEntries] = useState<CatalogEntry[]>([]);
    const [selectedKey, setSelectedKey] = useState<string | null>(null);
    const [catalogMode, setCatalogMode] = useState<CatalogMode>('split');
    const [syncingMetadata, setSyncingMetadata] = useState(false);

    // Validation drift state
    const [driftCount, setDriftCount] = useState<number | null>(null);

    // Logs state & polling refs
    const [logs, setLogs] = useState<LogEntry[]>([]);
    const lastLogId = useRef(0);
    const logPollRef = useRef<ReturnType<typeof setInterval> | null>(null);

    // Runs state & polling refs
    const [runs, setRuns] = useState<ExtractionRun[]>([]);
    const [runOptions, setRunOptions] = useState<ExtractionOptionsInput>({});
    const [currentRunId, setCurrentRunId] = useState<number | null>(null);
    const currentRunIdRef = useRef<number | null>(null);
    const activeRunPollRef = useRef<ReturnType<typeof setInterval> | null>(null);
    const idleRunPollRef = useRef<ReturnType<typeof setInterval> | null>(null);

    // Schedules state
    const [schedules, setSchedules] = useState<Schedule[]>([]);

    // Toast state
    const [toast, setToast] = useState<{ msg: string; type: 'success' | 'error' } | null>(null);
    const toastTimer = useRef<ReturnType<typeof setTimeout> | null>(null);

    const showToast = useCallback((msg: string, type: 'success' | 'error' = 'success') => {
        if (toastTimer.current) clearTimeout(toastTimer.current);
        setToast({ msg, type });
        toastTimer.current = setTimeout(() => setToast(null), 3000);
    }, []);

    // ─── Data Loaders ────────────────────────────────────────────
    const loadConnectionStatus = useCallback(async () => {
        try {
            const data = await api.getConnection();
            setConnected(data.connected);
            setDatabase(data.database);
        } catch {
            setConnected(false);
            setDatabase(null);
        }
    }, []);

    const loadSettings = useCallback(async () => {
        try {
            const s = await api.getSettings();
            const outDir = s.output_dir || './output';
            setStoragePath(outDir);
            setIsOneLake(
                outDir.includes('onelake.dfs.fabric.microsoft.com') ||
                (s.use_fabric_endpoint ?? false)
            );
        } catch {
            setStoragePath('./output');
            setIsOneLake(false);
        }
    }, []);

    // Refresh settings whenever switching to or from topology view
    useEffect(() => {
        let cancelled = false;
        api.getSettings()
            .then((s) => {
                if (cancelled) return;
                const outDir = s.output_dir || './output';
                setStoragePath(outDir);
                setIsOneLake(
                    outDir.includes('onelake.dfs.fabric.microsoft.com') ||
                    (s.use_fabric_endpoint ?? false)
                );
            })
            .catch(() => {
                if (cancelled) return;
                setStoragePath('./output');
                setIsOneLake(false);
            });
        return () => {
            cancelled = true;
        };
    }, [activeView]);

    const loadCatalog = useCallback(async () => {
        try {
            const data = await api.getCatalog();
            setEntries(data.entries ?? []);
        } catch {
            showToast('Failed to load catalog', 'error');
        }
    }, [showToast]);

    const checkDrift = useCallback(async () => {
        try {
            const res = await api.compareAll();
            if (res.summary) {
                setDriftCount(res.summary.mismatched + res.summary.partial);
            }
        } catch {
            // Drift check is non-fatal
        }
    }, []);

    const loadLogs = useCallback(async () => {
        try {
            const data = await api.getLogs();
            setLogs(data.entries ?? []);
            lastLogId.current = data.last_id ?? 0;
        } catch {
            /* ignore */
        }
    }, []);

    const pollLogs = useCallback(async () => {
        try {
            const data = await api.getLogsSince(lastLogId.current);
            if (data.entries?.length) {
                setLogs((prev) => [...prev, ...data.entries]);
                lastLogId.current = data.last_id;
            }
        } catch {
            /* ignore */
        }
    }, []);

    const startLogPolling = useCallback(() => {
        if (logPollRef.current) clearInterval(logPollRef.current);
        logPollRef.current = setInterval(pollLogs, 500);
    }, [pollLogs]);

    const stopLogPolling = useCallback(() => {
        if (logPollRef.current) {
            clearInterval(logPollRef.current);
            logPollRef.current = null;
        }
    }, []);

    const handleClearLogs = useCallback(async () => {
        try {
            await api.clearLogs();
            setLogs([]);
            lastLogId.current = 0;
            showToast('Logs cleared');
        } catch {
            showToast('Failed to clear logs', 'error');
        }
    }, [showToast]);

    const loadRuns = useCallback(async (): Promise<ExtractionRun[]> => {
        try {
            const data = await api.getRuns();
            const list = data.runs ?? [];
            setRuns(list);
            return list;
        } catch {
            return [];
        }
    }, []);

    const handleRefreshRuns = useCallback(async () => {
        await loadRuns();
    }, [loadRuns]);

    const handleClearRuns = useCallback(async () => {
        try {
            await api.clearRuns();
            setRuns([]);
            showToast('Run history cleared');
        } catch {
            showToast('Failed to clear runs', 'error');
        }
    }, [showToast]);

    const loadSchedules = useCallback(async () => {
        try {
            const data = await api.getSchedules();
            setSchedules(data.schedules ?? []);
        } catch {
            setSchedules([]);
        }
    }, []);

    // ─── Resilient Run Telemetry & Reload Resumption ──────────────
    const stopActivePolling = useCallback(() => {
        if (activeRunPollRef.current) {
            clearInterval(activeRunPollRef.current);
            activeRunPollRef.current = null;
        }
    }, []);

    const startActivePolling = useCallback(() => {
        if (activeRunPollRef.current) clearInterval(activeRunPollRef.current);
        if (idleRunPollRef.current) {
            clearInterval(idleRunPollRef.current);
            idleRunPollRef.current = null;
        }

        activeRunPollRef.current = setInterval(async () => {
            try {
                const data = await api.getRuns();
                const list = data.runs ?? [];
                setRuns(list);

                const activeId = currentRunIdRef.current;
                if (activeId != null) {
                    const activeRun = list.find((r) => r.id === activeId);
                    if (
                        activeRun &&
                        (activeRun.status === 'completed' || activeRun.status === 'failed')
                    ) {
                        // Active run reached terminal state
                        stopActivePolling();
                        stopLogPolling();
                        currentRunIdRef.current = null;
                        setCurrentRunId(null);
                        await pollLogs();
                        await loadCatalog();
                        checkDrift();

                        if (activeRun.status === 'completed') {
                            showToast(`Extraction Run #${activeRun.id} completed successfully`);
                        } else {
                            showToast(`Extraction Run #${activeRun.id} failed`, 'error');
                        }
                    }
                }
            } catch {
                /* polling error ignored */
            }
        }, 1000);
    }, [loadCatalog, pollLogs, checkDrift, showToast, stopActivePolling, stopLogPolling]);

    const startIdlePolling = useCallback(() => {
        if (idleRunPollRef.current) clearInterval(idleRunPollRef.current);

        idleRunPollRef.current = setInterval(async () => {
            if (currentRunIdRef.current != null) return;
            try {
                const data = await api.getRuns();
                const list = data.runs ?? [];
                setRuns(list);

                if (list.length > 0) {
                    const latest = list[0];
                    if (latest.status === 'running' || latest.status === 'pending') {
                        currentRunIdRef.current = latest.id;
                        setCurrentRunId(latest.id);
                        startLogPolling();
                        startActivePolling();
                        showToast(`Background Run #${latest.id} is active`);
                    }
                }
            } catch {
                /* idle poll error ignored */
            }
        }, 5000);
    }, [startActivePolling, startLogPolling, showToast]);

    // Synchronize ref and idle polling with currentRunId state
    useEffect(() => {
        currentRunIdRef.current = currentRunId;
        if (currentRunId === null) {
            startIdlePolling();
        } else {
            if (idleRunPollRef.current) {
                clearInterval(idleRunPollRef.current);
                idleRunPollRef.current = null;
            }
        }
    }, [currentRunId, startIdlePolling]);

    // ─── Extraction Handlers ─────────────────────────────────────
    const handleExtractAll = useCallback(async () => {
        if (!connected) {
            showToast('Please connect to a database first', 'error');
            return;
        }
        startLogPolling();
        try {
            const data = await api.startExtraction(null, cleanRunOptions(runOptions));
            if (data.success && data.run_id) {
                currentRunIdRef.current = data.run_id;
                setCurrentRunId(data.run_id);
                showToast(`Started full extraction (Run #${data.run_id})`);
                await loadRuns();
                startActivePolling();
            } else {
                stopLogPolling();
                showToast(data.message ?? 'Failed to start extraction', 'error');
            }
        } catch (err: unknown) {
            stopLogPolling();
            showToast(err instanceof Error ? err.message : 'Extraction failed', 'error');
        }
    }, [connected, runOptions, startLogPolling, stopLogPolling, showToast, loadRuns, startActivePolling]);

    const handleExtractTables = useCallback(
        async (tables: string[]) => {
            if (!connected) {
                showToast('Please connect to a database first', 'error');
                return;
            }
            if (tables.length === 0) return;
            startLogPolling();
            try {
                const data = await api.startExtraction(tables, cleanRunOptions(runOptions));
                if (data.success && data.run_id) {
                    currentRunIdRef.current = data.run_id;
                    setCurrentRunId(data.run_id);
                    showToast(
                        `Started extraction for ${tables.length} table(s) (Run #${data.run_id})`,
                    );
                    await loadRuns();
                    startActivePolling();
                } else {
                    stopLogPolling();
                    showToast(data.message ?? 'Failed to start extraction', 'error');
                }
            } catch (err: unknown) {
                stopLogPolling();
                showToast(err instanceof Error ? err.message : 'Extraction failed', 'error');
            }
        },
        [connected, runOptions, startLogPolling, stopLogPolling, showToast, loadRuns, startActivePolling],
    );

    const handleExtractSingleTable = useCallback(
        (schema: string, table: string) => {
            handleExtractTables([`${schema}.${table}`]);
        },
        [handleExtractTables],
    );

    // ─── Catalog Handlers ────────────────────────────────────────
    const handleRefreshCatalog = useCallback(async () => {
        if (!connected) {
            showToast('Please connect to a database first', 'error');
            return;
        }
        if (syncingMetadata) return;

        setSyncingMetadata(true);
        startLogPolling();
        try {
            const data = await api.refreshCatalog();
            stopLogPolling();
            await pollLogs();
            if (data.success) {
                showToast(`Refreshed ${data.entries_count ?? 0} catalog entries`);
                await loadCatalog();
                checkDrift();
            } else {
                showToast(data.message ?? 'Refresh failed', 'error');
            }
        } catch (err: unknown) {
            stopLogPolling();
            showToast(err instanceof Error ? err.message : 'Failed to refresh catalog', 'error');
        } finally {
            setSyncingMetadata(false);
        }
    }, [
        connected,
        syncingMetadata,
        startLogPolling,
        stopLogPolling,
        pollLogs,
        showToast,
        loadCatalog,
        checkDrift,
    ]);

    const handleUpdateEntry = useCallback(
        async (
            schema: string,
            table: string,
            updates: Partial<CatalogEntry> & { watermark_column?: string | null },
        ) => {
            try {
                await api.updateEntry(schema, table, updates);
                setEntries((prev) =>
                    prev.map((e) =>
                        e.schema === schema && e.table === table ? { ...e, ...updates } : e,
                    ),
                );
                showToast('Settings saved');
            } catch (err: unknown) {
                showToast(err instanceof Error ? err.message : 'Failed to save settings', 'error');
                await loadCatalog();
                throw err;
            }
        },
        [showToast, loadCatalog],
    );

    const handleToggleSchema = useCallback(
        async (schema: string, enabled: boolean) => {
            try {
                const data = await api.updateSchema(schema, { enabled });
                if (data.success) {
                    showToast(data.message || (enabled ? `Enabled ${schema}` : `Disabled ${schema}`));
                    await loadCatalog();
                } else {
                    showToast(data.message ?? 'Failed to update schema', 'error');
                }
            } catch (err: unknown) {
                showToast(err instanceof Error ? err.message : 'Failed to update schema', 'error');
            }
        },
        [showToast, loadCatalog],
    );

    const handleEnableSelected = useCallback(
        async (keys: string[]) => {
            if (keys.length === 0) return;
            try {
                for (const key of keys) {
                    const [schema, ...rest] = key.split('.');
                    const table = rest.join('.');
                    await api.updateEntry(schema, table, { enabled: true });
                }
                showToast(`Enabled ${keys.length} table(s)`);
                await loadCatalog();
            } catch (err: unknown) {
                showToast(err instanceof Error ? err.message : 'Failed to enable selected tables', 'error');
                await loadCatalog();
            }
        },
        [showToast, loadCatalog],
    );

    const handleDisableSelected = useCallback(
        async (keys: string[]) => {
            if (keys.length === 0) return;
            try {
                for (const key of keys) {
                    const [schema, ...rest] = key.split('.');
                    const table = rest.join('.');
                    await api.updateEntry(schema, table, { enabled: false });
                }
                showToast(`Disabled ${keys.length} table(s)`);
                await loadCatalog();
            } catch (err: unknown) {
                showToast(err instanceof Error ? err.message : 'Failed to disable selected tables', 'error');
                await loadCatalog();
            }
        },
        [showToast, loadCatalog],
    );

    // ─── Schedule Handlers ───────────────────────────────────────
    const handleCreateSchedule = useCallback(
        async (data: { name: string; cron_expression: string; tables: string[] }) => {
            try {
                await api.createSchedule(data);
                showToast(`Schedule '${data.name}' created`);
                await loadSchedules();
            } catch (err: unknown) {
                showToast(err instanceof Error ? err.message : 'Failed to create schedule', 'error');
                throw err;
            }
        },
        [showToast, loadSchedules],
    );

    const handleUpdateSchedule = useCallback(
        async (id: number, data: Partial<Schedule>) => {
            try {
                await api.updateSchedule(id, data);
                showToast('Schedule updated');
                await loadSchedules();
            } catch (err: unknown) {
                showToast(err instanceof Error ? err.message : 'Failed to update schedule', 'error');
                throw err;
            }
        },
        [showToast, loadSchedules],
    );

    const handleDeleteSchedule = useCallback(
        async (id: number) => {
            try {
                await api.deleteSchedule(id);
                showToast('Schedule deleted');
                await loadSchedules();
            } catch (err: unknown) {
                showToast(err instanceof Error ? err.message : 'Failed to delete schedule', 'error');
                throw err;
            }
        },
        [showToast, loadSchedules],
    );

    const handleToggleSchedule = useCallback(
        async (id: number, enabled: boolean) => {
            try {
                await api.updateSchedule(id, { enabled });
                showToast(enabled ? 'Schedule enabled' : 'Schedule disabled');
                await loadSchedules();
            } catch (err: unknown) {
                showToast(err instanceof Error ? err.message : 'Failed to toggle schedule', 'error');
                throw err;
            }
        },
        [showToast, loadSchedules],
    );

    const handleTriggerSchedule = useCallback(
        async (id: number) => {
            try {
                const data = await api.triggerSchedule(id);
                if (data.success) {
                    showToast(`Schedule triggered (Run #${data.run_id})`);
                    if (data.run_id) {
                        currentRunIdRef.current = data.run_id;
                        setCurrentRunId(data.run_id);
                        startLogPolling();
                        await loadRuns();
                        startActivePolling();
                    }
                } else {
                    showToast(data.message ?? 'Failed to trigger schedule', 'error');
                }
            } catch (err: unknown) {
                showToast(err instanceof Error ? err.message : 'Failed to trigger schedule', 'error');
                throw err;
            }
        },
        [showToast, startLogPolling, loadRuns, startActivePolling],
    );

    // ─── Topology Handlers ───────────────────────────────────────
    const handleConnect = useCallback(
        async (connStr: string) => {
            try {
                const data = await api.setConnection(connStr);
                if (data.success) {
                    showToast(`Connected to ${data.database ?? 'database'}`);
                    setConnected(true);
                    setDatabase(data.database ?? null);
                    await pollLogs();
                    await loadCatalog();
                    checkDrift();
                } else {
                    showToast(data.message ?? 'Connection failed', 'error');
                }
            } catch (err: unknown) {
                showToast(err instanceof Error ? err.message : 'Failed to connect', 'error');
            }
        },
        [showToast, pollLogs, loadCatalog, checkDrift],
    );

    const handleDisconnect = useCallback(async () => {
        try {
            await api.clearConnection();
            showToast('Disconnected from database');
            setConnected(false);
            setDatabase(null);
            setEntries([]);
            setSelectedKey(null);
            setDriftCount(null);
            await pollLogs();
        } catch {
            showToast('Failed to disconnect', 'error');
        }
    }, [showToast, pollLogs]);

    const handleResetCatalogState = useCallback(
        async (preserveConfig: boolean) => {
            try {
                const data = await api.resetCatalogState(preserveConfig);
                if (data.success) {
                    showToast(data.message);
                    await loadCatalog();
                    await pollLogs();
                } else {
                    showToast(data.message ?? 'Reset failed', 'error');
                }
            } catch (err: unknown) {
                showToast(err instanceof Error ? err.message : 'Failed to reset state', 'error');
            }
        },
        [showToast, loadCatalog, pollLogs],
    );

    // ─── App Initialization ──────────────────────────────────────
    useEffect(() => {
        (async () => {
            try {
                await Promise.all([
                    loadConnectionStatus(),
                    loadCatalog(),
                    loadLogs(),
                    loadSchedules(),
                    loadSettings(),
                ]);

                // Check for in-flight extraction to resume polling automatically
                const runList = await loadRuns();
                if (runList.length > 0) {
                    const latest = runList[0];
                    if (latest.status === 'running' || latest.status === 'pending') {
                        currentRunIdRef.current = latest.id;
                        setCurrentRunId(latest.id);
                        startLogPolling();
                        startActivePolling();
                    }
                }

                checkDrift();
            } finally {
                setLoading(false);
            }
        })();

        return () => {
            if (activeRunPollRef.current) clearInterval(activeRunPollRef.current);
            if (idleRunPollRef.current) clearInterval(idleRunPollRef.current);
            if (logPollRef.current) clearInterval(logPollRef.current);
        };
        // eslint-disable-next-line react-hooks/exhaustive-deps
    }, []);

    // ─── Derived Metrics & Stats ─────────────────────────────────
    const enabledTablesCount = useMemo(
        () => entries.filter((e) => e.enabled).length,
        [entries],
    );

    const strategyBreakdown = useMemo(() => {
        let cdc = 0;
        let ct = 0;
        let watermark = 0;
        let hash = 0;
        let full = 0;

        for (const e of entries) {
            const hasPK = (e.primary_key_columns?.length ?? 0) > 0;
            if (e.use_hashing && hasPK) {
                hash++;
            } else if (e.strategy && typeof e.strategy === 'object') {
                if ('Cdc' in e.strategy) cdc++;
                else if ('ChangeTracking' in e.strategy) ct++;
                else if ('Watermark' in e.strategy) watermark++;
                else full++;
            } else {
                full++;
            }
        }

        return { cdc, ct, watermark, hash, full };
    }, [entries]);

    const nextScheduleRunTime = useMemo(() => {
        const enabledWithNext = schedules
            .filter((s) => s.enabled && s.next_run_at)
            .map((s) => s.next_run_at!)
            .sort((a, b) => new Date(a).getTime() - new Date(b).getTime());
        return enabledWithNext.length > 0 ? enabledWithNext[0] : null;
    }, [schedules]);

    const activeSchedulesCount = useMemo(
        () => schedules.filter((s) => s.enabled).length,
        [schedules],
    );

    const currentRun = useMemo(() => {
        if (currentRunId == null) return null;
        return runs.find((r) => r.id === currentRunId) ?? null;
    }, [currentRunId, runs]);

    const lastRun = useMemo(() => (runs.length > 0 ? runs[0] : null), [runs]);

    // ─── Render ──────────────────────────────────────────────────
    if (loading) {
        return (
            <div className="loading-container">
                <div className="loading-spinner" />
                <div className="loading-text">Loading SQL Extractor Studio...</div>
            </div>
        );
    }

    return (
        <div className="app-shell">
            <TopHeader
                connected={connected}
                database={database}
                storagePath={storagePath}
                isOneLake={isOneLake}
                currentRun={currentRun}
                lastRun={lastRun}
                enabledTablesCount={enabledTablesCount}
                syncingMetadata={syncingMetadata}
                theme={theme}
                onToggleTheme={handleToggleTheme}
                onNavigate={handleNavigate}
                onSyncMetadata={handleRefreshCatalog}
                onExtractAll={handleExtractAll}
                runOptions={runOptions}
                onChangeRunOptions={setRunOptions}
            />

            <div className="studio-body">
                <LeftRail
                    activeView={activeView}
                    totalTablesCount={entries.length}
                    enabledTablesCount={enabledTablesCount}
                    activeRunId={currentRunId}
                    latestRunId={lastRun?.id ?? null}
                    driftCount={driftCount}
                    activeSchedulesCount={activeSchedulesCount}
                    connected={connected}
                    nextScheduleRunTime={nextScheduleRunTime}
                    strategyBreakdown={strategyBreakdown}
                    onNavigate={handleNavigate}
                />

                <main className="workspace-viewport">
                    {activeView === 'catalog' && (
                        <CatalogExplorer
                            entries={entries}
                            selectedKey={selectedKey}
                            catalogMode={catalogMode}
                            connected={connected}
                            onSelectKey={setSelectedKey}
                            onChangeCatalogMode={setCatalogMode}
                            onNavigateToTopology={() => handleNavigate('topology')}
                            onRefreshCatalog={handleRefreshCatalog}
                            onUpdateEntry={handleUpdateEntry}
                            onToggleSchema={handleToggleSchema}
                            onExtractSingleTable={handleExtractSingleTable}
                            onExtractSelectedTables={handleExtractTables}
                            onEnableSelectedTables={handleEnableSelected}
                            onDisableSelectedTables={handleDisableSelected}
                        />
                    )}

                    {activeView === 'runs' && (
                        <RunsView
                            runs={runs}
                            currentRunId={currentRunId}
                            onRefreshRuns={handleRefreshRuns}
                            onClearRuns={handleClearRuns}
                        />
                    )}

                    {activeView === 'validation' && (
                        <ValidationView
                            onExtractTables={handleExtractTables}
                            onSelectTable={(key) => {
                                setSelectedKey(key);
                                handleNavigate('catalog');
                            }}
                        />
                    )}

                    {activeView === 'schedules' && (
                        <SchedulesView
                            schedules={schedules}
                            catalogEntries={entries}
                            onRefreshSchedules={loadSchedules}
                            onCreateSchedule={handleCreateSchedule}
                            onUpdateSchedule={handleUpdateSchedule}
                            onDeleteSchedule={handleDeleteSchedule}
                            onToggleSchedule={handleToggleSchedule}
                            onTriggerSchedule={handleTriggerSchedule}
                        />
                    )}

                    {activeView === 'topology' && (
                        <TopologyView
                            connected={connected}
                            database={database}
                            onConnect={handleConnect}
                            onDisconnect={handleDisconnect}
                            onResetCatalogState={handleResetCatalogState}
                            showToast={showToast}
                        />
                    )}

                    <ActivityConsole logs={logs} onClearLogs={handleClearLogs} />
                </main>
            </div>

            <Toast toast={toast} />
        </div>
    );
}
