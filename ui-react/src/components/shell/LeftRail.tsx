import type { ActiveView } from '../../types';
import { formatTimeOnly, formatTimestamp } from '../../utils/format';
import { CheckCircle2, Clock, Database, SlidersHorizontal, Zap } from 'lucide-react';

export interface LeftRailProps {
    activeView: ActiveView;
    totalTablesCount: number;
    enabledTablesCount: number;
    activeRunId: number | null;
    latestRunId: number | null;
    driftCount: number | null;
    activeSchedulesCount: number;
    connected: boolean;
    nextScheduleRunTime: string | null;
    strategyBreakdown: { cdc: number; ct: number; watermark: number; hash: number; full: number };
    onNavigate: (view: ActiveView) => void;
}

function formatScheduleTime(iso: string): string {
    const d = new Date(iso);
    const now = new Date();
    if (d.toDateString() === now.toDateString()) {
        return formatTimeOnly(iso);
    }
    return formatTimestamp(iso);
}

export function LeftRail({
    activeView,
    totalTablesCount,
    enabledTablesCount,
    activeRunId,
    latestRunId,
    driftCount,
    activeSchedulesCount,
    connected,
    nextScheduleRunTime,
    strategyBreakdown,
    onNavigate,
}: LeftRailProps) {
    const navItems: {
        view: ActiveView;
        label: string;
        icon: typeof Database;
        renderBadge: () => React.ReactNode;
    }[] = [
        {
            view: 'catalog',
            label: 'Catalog Explorer',
            icon: Database,
            renderBadge: () => (
                <span className="rail-badge tabular-nums">
                    {enabledTablesCount}/{totalTablesCount}
                </span>
            ),
        },
        {
            view: 'runs',
            label: 'Extraction Runs',
            icon: Zap,
            renderBadge: () => {
                if (activeRunId != null) {
                    return (
                        <span
                            className="rail-badge"
                            style={{
                                background: 'rgba(16, 185, 129, 0.15)',
                                color: 'var(--status-success)',
                                display: 'inline-flex',
                                alignItems: 'center',
                                gap: 4,
                            }}
                        >
                            <span
                                style={{
                                    width: 5,
                                    height: 5,
                                    borderRadius: '50%',
                                    background: 'currentColor',
                                    animation: 'pulse 1.2s ease-in-out infinite',
                                }}
                            />
                            #{activeRunId}
                        </span>
                    );
                }
                if (latestRunId != null) {
                    return <span className="rail-badge tabular-nums">#{latestRunId}</span>;
                }
                return null;
            },
        },
        {
            view: 'validation',
            label: 'Row Validation',
            icon: CheckCircle2,
            renderBadge: () => {
                if (driftCount != null && driftCount > 0) {
                    return <span className="rail-badge active-amber tabular-nums">{driftCount} drift</span>;
                }
                if (driftCount === 0) {
                    return (
                        <span className="rail-badge tabular-nums" style={{ color: 'var(--status-success)' }}>
                            0 drift
                        </span>
                    );
                }
                return null;
            },
        },
        {
            view: 'schedules',
            label: 'Cron Schedules',
            icon: Clock,
            renderBadge: () => (
                <span className="rail-badge tabular-nums">
                    {activeSchedulesCount}
                </span>
            ),
        },
        {
            view: 'topology',
            label: 'Source & Storage',
            icon: SlidersHorizontal,
            renderBadge: () => (
                <span className={`connection-dot ${connected ? 'connected' : 'disconnected'}`} />
            ),
        },
    ];

    return (
        <aside className="left-rail">
            <nav className="rail-nav">
                {navItems.map((item) => (
                    <button
                        key={item.view}
                        className={`rail-btn ${activeView === item.view ? 'active' : ''}`}
                        onClick={() => onNavigate(item.view)}
                        type="button"
                    >
                        <item.icon size={16} className="rail-icon" />
                        <span className="rail-label">{item.label}</span>
                        {item.renderBadge()}
                    </button>
                ))}
            </nav>

            <div className="pipeline-summary-card">
                <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center' }}>
                    <span
                        style={{
                            fontWeight: 600,
                            fontSize: 11,
                            textTransform: 'uppercase',
                            letterSpacing: '0.04em',
                            color: 'var(--text-muted)',
                        }}
                    >
                        Pipeline
                    </span>
                    <span
                        className="tabular-nums"
                        style={{ fontSize: 11, fontWeight: 600, color: 'var(--text-secondary)' }}
                    >
                        {enabledTablesCount} / {totalTablesCount} active
                    </span>
                </div>

                {/* Strategy breakdown badges */}
                <div style={{ display: 'flex', flexWrap: 'wrap', gap: 4, marginTop: 2 }}>
                    {strategyBreakdown.cdc > 0 && (
                        <span className="strategy-badge badge-cdc" title={`${strategyBreakdown.cdc} CDC tables`}>
                            {strategyBreakdown.cdc} CDC
                        </span>
                    )}
                    {strategyBreakdown.ct > 0 && (
                        <span
                            className="strategy-badge badge-ct"
                            title={`${strategyBreakdown.ct} Change Tracking tables`}
                        >
                            {strategyBreakdown.ct} CT
                        </span>
                    )}
                    {strategyBreakdown.watermark > 0 && (
                        <span
                            className="strategy-badge badge-wm"
                            title={`${strategyBreakdown.watermark} Watermark tables`}
                        >
                            {strategyBreakdown.watermark} WM
                        </span>
                    )}
                    {strategyBreakdown.hash > 0 && (
                        <span
                            className="strategy-badge badge-hash"
                            title={`${strategyBreakdown.hash} Hash Merge tables`}
                        >
                            {strategyBreakdown.hash} HASH
                        </span>
                    )}
                    {strategyBreakdown.full > 0 && (
                        <span
                            className="strategy-badge badge-full"
                            title={`${strategyBreakdown.full} Full Extract tables`}
                        >
                            {strategyBreakdown.full} FULL
                        </span>
                    )}
                    {totalTablesCount === 0 && (
                        <span style={{ fontSize: 11, color: 'var(--text-muted)', fontStyle: 'italic' }}>
                            No tables in catalog
                        </span>
                    )}
                </div>

                {/* Next scheduled cron */}
                <div
                    style={{
                        borderTop: '1px solid var(--border-subtle)',
                        paddingTop: 6,
                        marginTop: 2,
                        display: 'flex',
                        justifyContent: 'space-between',
                        alignItems: 'center',
                    }}
                >
                    <span style={{ color: 'var(--text-muted)', fontSize: 11 }}>Next Cron</span>
                    <span
                        className="tabular-nums"
                        style={{
                            fontSize: 11,
                            color: nextScheduleRunTime ? 'var(--text-primary)' : 'var(--text-muted)',
                            fontWeight: nextScheduleRunTime ? 500 : 400,
                        }}
                        title={nextScheduleRunTime ? `Next scheduled execution: ${nextScheduleRunTime}` : undefined}
                    >
                        {nextScheduleRunTime ? formatScheduleTime(nextScheduleRunTime) : 'None'}
                    </span>
                </div>
            </div>
        </aside>
    );
}
