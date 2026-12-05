import type { ActiveView, ExtractionOptionsInput, ExtractionRun, ThemeMode } from '../../types';
import { formatDuration } from '../../utils/format';
import { RunOptionsPopover } from '../common/RunOptionsPopover';
import { ArrowRight, Layers, Moon, Play, RefreshCw, Sun, Zap } from 'lucide-react';

export interface TopHeaderProps {
    connected: boolean;
    database: string | null;
    storagePath: string | null;
    isOneLake: boolean;
    currentRun: ExtractionRun | null;
    lastRun: ExtractionRun | null;
    enabledTablesCount: number;
    syncingMetadata: boolean;
    theme: ThemeMode;
    onToggleTheme: () => void;
    onNavigate: (view: ActiveView) => void;
    onSyncMetadata: () => void;
    onExtractAll: () => void;
    runOptions: ExtractionOptionsInput;
    onChangeRunOptions: (next: ExtractionOptionsInput) => void;
}

export function TopHeader({
    connected,
    database,
    storagePath,
    isOneLake,
    currentRun,
    lastRun,
    enabledTablesCount,
    syncingMetadata,
    theme,
    onToggleTheme,
    onNavigate,
    onSyncMetadata,
    onExtractAll,
    runOptions,
    onChangeRunOptions,
}: TopHeaderProps) {
    const isRunActive = currentRun != null && (currentRun.status === 'running' || currentRun.status === 'pending');
    const targetLabel = isOneLake ? 'OneLake (Fabric)' : (storagePath || 'Local Storage');

    return (
        <header className="top-header">
            <div className="top-header-left">
                <div className="brand-badge">
                    <div className="brand-icon-box" title="SQL Extractor">
                        <Layers size={16} />
                    </div>
                    <span>SQL Extractor</span>
                </div>

                {/* Interactive Pipeline Topology Pill */}
                <div
                    className="topology-pill"
                    onClick={() => onNavigate('topology')}
                    role="button"
                    tabIndex={0}
                    onKeyDown={(e) => {
                        if (e.key === 'Enter' || e.key === ' ') {
                            e.preventDefault();
                            onNavigate('topology');
                        }
                    }}
                    title="Pipeline Topology — Click to configure source & storage"
                >
                    <span className="topology-pill-segment">
                        <span className={`connection-dot ${connected ? 'connected' : 'disconnected'}`} />
                        <span className="topology-pill-text">MSSQL: {database || 'Disconnected'}</span>
                    </span>

                    <ArrowRight size={12} style={{ opacity: 0.6, flexShrink: 0 }} />

                    <span className="topology-pill-segment">
                        <span
                            style={{
                                width: 8,
                                height: 8,
                                borderRadius: '50%',
                                background: isOneLake ? 'var(--status-purple)' : 'var(--accent-primary)',
                                flexShrink: 0,
                            }}
                        />
                        <span className="topology-pill-text">Target: {targetLabel}</span>
                    </span>
                </div>

                {/* Live Run Status Pill */}
                {isRunActive && currentRun ? (
                    <div
                        className="live-run-pill active"
                        onClick={() => onNavigate('runs')}
                        role="button"
                        tabIndex={0}
                        onKeyDown={(e) => {
                            if (e.key === 'Enter' || e.key === ' ') {
                                e.preventDefault();
                                onNavigate('runs');
                            }
                        }}
                        title="Active Extraction Run — Click to view telemetry"
                    >
                        <span
                            style={{
                                width: 8,
                                height: 8,
                                borderRadius: '50%',
                                background: 'var(--status-success)',
                                boxShadow: '0 0 6px var(--status-success)',
                                animation: 'pulse 1.2s ease-in-out infinite',
                                flexShrink: 0,
                            }}
                        />
                        <Zap size={13} style={{ color: 'var(--status-success)', flexShrink: 0 }} />
                        <span className="tabular-nums" style={{ fontWeight: 600 }}>
                            Run #{currentRun.id} · {currentRun.tables_completed}/{currentRun.tables_total} tables
                        </span>
                    </div>
                ) : lastRun ? (
                    <div
                        className="live-run-pill"
                        onClick={() => onNavigate('runs')}
                        role="button"
                        tabIndex={0}
                        onKeyDown={(e) => {
                            if (e.key === 'Enter' || e.key === ' ') {
                                e.preventDefault();
                                onNavigate('runs');
                            }
                        }}
                        title={`Last Run #${lastRun.id} (${lastRun.status}) — Click to view history`}
                    >
                        <span
                            style={{
                                width: 8,
                                height: 8,
                                borderRadius: '50%',
                                background:
                                    lastRun.status === 'completed'
                                        ? 'var(--status-success)'
                                        : lastRun.status === 'failed'
                                          ? 'var(--status-error)'
                                          : 'var(--text-muted)',
                                flexShrink: 0,
                            }}
                        />
                        <span className="tabular-nums">
                            Run #{lastRun.id} · {lastRun.status} ({formatDuration(lastRun.started_at, lastRun.completed_at)})
                        </span>
                    </div>
                ) : null}
            </div>

            <div className="header-actions">
                <button
                    className="btn btn-secondary"
                    onClick={onSyncMetadata}
                    disabled={syncingMetadata || !connected}
                    title={connected ? 'Sync schema metadata from database' : 'Connect to a database first'}
                >
                    <RefreshCw
                        size={14}
                        style={syncingMetadata ? { animation: 'spin 1s linear infinite' } : undefined}
                    />
                    <span>{syncingMetadata ? 'Syncing...' : 'Sync Metadata'}</span>
                </button>

                <RunOptionsPopover options={runOptions} onChange={onChangeRunOptions} />

                <button
                    className="btn btn-primary"
                    onClick={onExtractAll}
                    disabled={!connected || enabledTablesCount === 0 || isRunActive}
                    title={
                        !connected
                            ? 'Connect to a database first'
                            : enabledTablesCount === 0
                              ? 'No tables enabled for extraction'
                              : isRunActive
                                ? 'Extraction already in progress'
                                : `Extract all ${enabledTablesCount} enabled tables`
                    }
                >
                    <Play size={14} fill="currentColor" />
                    <span>Extract All Enabled ({enabledTablesCount})</span>
                </button>

                <button
                    className="btn btn-ghost btn-icon"
                    onClick={onToggleTheme}
                    title={theme === 'dark' ? 'Switch to light mode' : 'Switch to dark mode'}
                    aria-label="Toggle theme"
                >
                    {theme === 'dark' ? <Sun size={16} /> : <Moon size={16} />}
                </button>
            </div>
        </header>
    );
}
