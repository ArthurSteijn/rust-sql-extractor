import type { Strategy } from '../types';

export function formatRowCount(count: number | null): string {
    if (count == null) return '—';
    if (count >= 1_000_000) return `${(count / 1_000_000).toFixed(2)}M`;
    if (count >= 1_000) return `${(count / 1_000).toFixed(1)}K`;
    return count.toLocaleString();
}

export function formatExactCount(count: number | null): string {
    if (count == null) return '—';
    return count.toLocaleString();
}

export function formatDuration(start: string, end: string | null): string {
    if (!end) return 'Running...';
    const seconds = Math.max(0, Math.floor((new Date(end).getTime() - new Date(start).getTime()) / 1000));
    if (seconds < 60) return `${seconds}s`;
    const mins = Math.floor(seconds / 60);
    const rem = seconds % 60;
    return `${mins}m ${rem}s`;
}

export function formatTableDuration(durationSeconds?: number | null): string {
    if (durationSeconds === undefined || durationSeconds === null) return '—';
    if (durationSeconds < 1) return `${Math.round(durationSeconds * 1000)}ms`;
    if (durationSeconds < 60) return `${durationSeconds.toFixed(1)}s`;
    const totalSec = Math.round(durationSeconds);
    const mins = Math.floor(totalSec / 60);
    const secs = totalSec % 60;
    return `${mins}m ${secs}s`;
}

export function formatTimestamp(isoStr: string | null): string {
    if (!isoStr) return 'Never';
    return new Date(isoStr).toLocaleString([], { dateStyle: 'short', timeStyle: 'short' });
}

export function formatTimeOnly(isoStr: string): string {
    return new Date(isoStr).toLocaleTimeString([], { hour12: false });
}

export interface StrategyBadgeProps {
    label: string;
    shortLabel: string;
    badgeClass: string;
}

export function getStrategyDetails(
    strategy: Strategy | null,
    use_hashing = false,
    hasPK = true,
): StrategyBadgeProps {
    if (use_hashing && hasPK) {
        return { label: 'Full · Hash Merge', shortLabel: 'HASH', badgeClass: 'badge-hash' };
    }
    if (!strategy) {
        return { label: 'Full Extract', shortLabel: 'FULL', badgeClass: 'badge-full' };
    }
    if (typeof strategy === 'string') {
        return strategy === 'FullExtract'
            ? { label: 'Full Extract', shortLabel: 'FULL', badgeClass: 'badge-full' }
            : { label: strategy, shortLabel: strategy, badgeClass: 'badge-full' };
    }
    if ('Cdc' in strategy) {
        return { label: 'CDC · Incremental', shortLabel: 'CDC', badgeClass: 'badge-cdc' };
    }
    if ('ChangeTracking' in strategy) {
        return { label: 'Change Tracking', shortLabel: 'CT', badgeClass: 'badge-ct' };
    }
    if ('Watermark' in strategy) {
        const col = strategy.Watermark.column?.trim();
        return {
            label: col ? `Watermark (${col})` : 'Watermark',
            shortLabel: col ? `WM (${col})` : 'WM',
            badgeClass: 'badge-wm',
        };
    }
    return { label: 'Full Extract', shortLabel: 'FULL', badgeClass: 'badge-full' };
}

export const getStrategyBadgeProps = getStrategyDetails;

export function cleanRunOptions(
    opts: import('../types').ExtractionOptionsInput,
): import('../types').ExtractionOptionsInput | undefined {
    const cleaned: import('../types').ExtractionOptionsInput = {};
    if (opts.batch_size !== undefined) cleaned.batch_size = opts.batch_size;
    if (opts.concurrency !== undefined) cleaned.concurrency = opts.concurrency;
    if (opts.force_full) cleaned.force_full = true;
    if (opts.track_deletes) cleaned.track_deletes = true;
    if (opts.auto_reseed_on_gap) cleaned.auto_reseed_on_gap = true;
    return Object.keys(cleaned).length > 0 ? cleaned : undefined;
}
