import { useEffect, useRef, useState } from 'react';
import { AlertTriangle, RotateCcw, SlidersHorizontal } from 'lucide-react';
import type { ExtractionOptionsInput } from '../../types';

interface RunOptionsPopoverProps {
    options: ExtractionOptionsInput;
    onChange: (next: ExtractionOptionsInput) => void;
}

function hasCustomRunOptions(opts: ExtractionOptionsInput): boolean {
    return (
        opts.batch_size !== undefined ||
        opts.concurrency !== undefined ||
        Boolean(opts.force_full) ||
        Boolean(opts.track_deletes) ||
        Boolean(opts.auto_reseed_on_gap)
    );
}

export function RunOptionsPopover({ options, onChange }: RunOptionsPopoverProps) {
    const [open, setOpen] = useState(false);
    const rootRef = useRef<HTMLDivElement | null>(null);
    const active = hasCustomRunOptions(options);

    useEffect(() => {
        if (!open) return;
        const onKey = (e: KeyboardEvent) => {
            if (e.key === 'Escape') setOpen(false);
        };
        const onClickOutside = (e: MouseEvent) => {
            if (rootRef.current && !rootRef.current.contains(e.target as Node)) {
                setOpen(false);
            }
        };
        window.addEventListener('keydown', onKey);
        window.addEventListener('mousedown', onClickOutside);
        return () => {
            window.removeEventListener('keydown', onKey);
            window.removeEventListener('mousedown', onClickOutside);
        };
    }, [open]);

    return (
        <div ref={rootRef} style={{ position: 'relative', display: 'inline-block' }}>
            <button
                type="button"
                className="btn btn-secondary"
                onClick={() => setOpen((v) => !v)}
                aria-expanded={open}
                aria-haspopup="dialog"
                title="Extraction run options (batch size, concurrency, force full, etc.)"
                style={{ position: 'relative' }}
            >
                <SlidersHorizontal size={14} />
                <span>Run Options</span>
                {active && (
                    <span
                        aria-label="Custom options active"
                        style={{
                            width: 7,
                            height: 7,
                            borderRadius: '50%',
                            background: options.force_full ? 'var(--status-warning)' : 'var(--accent-primary)',
                            display: 'inline-block',
                        }}
                    />
                )}
            </button>

            {open && (
                <div
                    role="dialog"
                    aria-label="Extraction Run Options"
                    style={{
                        position: 'absolute',
                        top: 'calc(100% + 6px)',
                        right: 0,
                        width: 320,
                        padding: 16,
                        borderRadius: 8,
                        background: 'var(--bg-elevated, var(--bg-surface))',
                        border: '1px solid var(--border-default)',
                        boxShadow: '0 10px 28px rgba(0, 0, 0, 0.28)',
                        zIndex: 1000,
                        display: 'flex',
                        flexDirection: 'column',
                        gap: 12,
                    }}
                >
                    <div style={{ display: 'flex', alignItems: 'center', justifyContent: 'space-between' }}>
                        <span style={{ fontSize: 13, fontWeight: 600, color: 'var(--text-primary)' }}>
                            Extraction Run Options
                        </span>
                        {active && (
                            <button
                                type="button"
                                className="btn btn-ghost btn-sm"
                                onClick={() => onChange({})}
                                title="Reset to defaults"
                            >
                                <RotateCcw size={12} />
                                <span>Reset</span>
                            </button>
                        )}
                    </div>

                    <div>
                        <label className="form-label" htmlFor="run-opt-batch-size" style={{ fontSize: 12 }}>
                            Batch Size (rows per batch)
                        </label>
                        <input
                            id="run-opt-batch-size"
                            type="number"
                            min={1000}
                            max={1000000}
                            step={1000}
                            className="form-input font-mono"
                            placeholder="100000 (default)"
                            value={options.batch_size ?? ''}
                            onChange={(e) => {
                                const raw = e.target.value.trim();
                                const parsed = raw ? parseInt(raw, 10) : undefined;
                                onChange({
                                    ...options,
                                    batch_size: parsed !== undefined && !Number.isNaN(parsed) ? parsed : undefined,
                                });
                            }}
                        />
                    </div>

                    <div>
                        <label className="form-label" htmlFor="run-opt-concurrency" style={{ fontSize: 12 }}>
                            Concurrency (parallel tables, 1–16)
                        </label>
                        <input
                            id="run-opt-concurrency"
                            type="number"
                            min={1}
                            max={16}
                            className="form-input font-mono"
                            placeholder="4 (default)"
                            value={options.concurrency ?? ''}
                            onChange={(e) => {
                                const raw = e.target.value.trim();
                                const parsed = raw ? parseInt(raw, 10) : undefined;
                                onChange({
                                    ...options,
                                    concurrency: parsed !== undefined && !Number.isNaN(parsed) ? parsed : undefined,
                                });
                            }}
                        />
                    </div>

                    <label style={{ display: 'flex', alignItems: 'flex-start', gap: 8, cursor: 'pointer', fontSize: 12 }}>
                        <input
                            type="checkbox"
                            checked={Boolean(options.force_full)}
                            onChange={(e) => onChange({ ...options, force_full: e.target.checked || undefined })}
                            style={{ marginTop: 2 }}
                        />
                        <span>
                            <strong style={{ color: 'var(--text-primary)' }}>Force Full Extract</strong>
                            <div style={{ color: 'var(--text-secondary)', fontSize: 11 }}>
                                Ignores saved watermarks, LSNs, and CT versions.
                            </div>
                        </span>
                    </label>

                    {options.force_full && (
                        <div
                            style={{
                                display: 'flex',
                                alignItems: 'center',
                                gap: 6,
                                padding: '6px 8px',
                                borderRadius: 6,
                                background: 'rgba(245, 158, 11, 0.12)',
                                border: '1px solid rgba(245, 158, 11, 0.3)',
                                color: 'var(--status-warning)',
                                fontSize: 11,
                            }}
                        >
                            <AlertTriangle size={13} style={{ flexShrink: 0 }} />
                            <span>Ignores saved watermarks/LSNs and re-extracts full tables.</span>
                        </div>
                    )}

                    <label style={{ display: 'flex', alignItems: 'flex-start', gap: 8, cursor: 'pointer', fontSize: 12 }}>
                        <input
                            type="checkbox"
                            checked={Boolean(options.track_deletes)}
                            onChange={(e) => onChange({ ...options, track_deletes: e.target.checked || undefined })}
                            style={{ marginTop: 2 }}
                        />
                        <span>
                            <strong style={{ color: 'var(--text-primary)' }}>Track Deletes</strong>
                            <div style={{ color: 'var(--text-secondary)', fontSize: 11 }}>
                                Include delete operations for CDC / Change Tracking.
                            </div>
                        </span>
                    </label>

                    <label style={{ display: 'flex', alignItems: 'flex-start', gap: 8, cursor: 'pointer', fontSize: 12 }}>
                        <input
                            type="checkbox"
                            checked={Boolean(options.auto_reseed_on_gap)}
                            onChange={(e) => onChange({ ...options, auto_reseed_on_gap: e.target.checked || undefined })}
                            style={{ marginTop: 2 }}
                        />
                        <span>
                            <strong style={{ color: 'var(--text-primary)' }}>Auto-Reseed on Gap</strong>
                            <div style={{ color: 'var(--text-secondary)', fontSize: 11 }}>
                                Re-run full baseline automatically if CDC/CT retention expired.
                            </div>
                        </span>
                    </label>
                </div>
            )}
        </div>
    );
}

export default RunOptionsPopover;
