// ─── Catalog ──────────────────────────────────────────────────
export interface CatalogColumn {
    name: string;
    data_type: string;
    is_nullable: boolean;
    is_identity: boolean;
}

export interface CatalogEntry {
    schema: string;
    table: string;
    enabled: boolean;
    priority: number;
    strategy: Strategy | null;
    custom_filter: string | null;
    use_hashing: boolean;
    columns: CatalogColumn[] | null;
    primary_key_columns: string[] | null;
    row_count: number | null;
    recommendation_summary: string | null;
    last_refreshed: string | null;
    last_extracted: string | null;
    watermark_column?: string | null;
}

export type Strategy =
    | 'FullExtract'
    | { Cdc: Record<string, unknown> }
    | { ChangeTracking: Record<string, unknown> }
    | { Watermark: { column: string } };

// ─── Connection ────────────────────────────────────────────────
export interface ConnectionStatus {
    connected: boolean;
    database: string | null;
}

export interface ConnectionTestResult {
    success: boolean;
    message?: string;
    database?: string;
}

// ─── Logs ──────────────────────────────────────────────────────
export interface LogEntry {
    id: number;
    timestamp: string;
    level: 'info' | 'success' | 'warning' | 'error';
    action: string;
    message: string;
}

export interface LogsResponse {
    entries: LogEntry[];
    last_id: number;
}

// ─── Runs ──────────────────────────────────────────────────────
export interface TableResult {
    schema: string;
    table: string;
    strategy: string | null;
    status: 'pending' | 'running' | 'completed' | 'failed';
    rows_processed: number;
    total_rows: number | null;
    rows_extracted: number | null;
    duration_seconds: number | null;
    query: string | null;
    error?: string | null;
    started_at?: string | null;
    completed_at?: string | null;
}

export interface TableRunHistoryItem extends TableResult {
    run_id: number;
    run_started_at: string;
}

export type PreviewSide = 'source' | 'target';

export interface PreviewResponse {
    schema: string;
    table: string;
    columns: string[];
    rows: Record<string, unknown>[];
    total: number;
    side: PreviewSide;
    source_ref: string;
    query: string;
    limit: number;
}

export interface ExtractionOptionsInput {
    batch_size?: number;
    concurrency?: number;
    force_full?: boolean;
    track_deletes?: boolean;
    auto_reseed_on_gap?: boolean;
}

export interface ExtractionRun {
    id: number;
    status: 'pending' | 'running' | 'completed' | 'failed';
    started_at: string;
    completed_at: string | null;
    tables_total: number;
    tables_completed: number;
    tables_failed: number;
    rows_total: number;
    table_results: TableResult[];
    options?: ExtractionOptionsInput | null;
}

// ─── Schedules ─────────────────────────────────────────────────
export interface Schedule {
    id: number;
    name: string;
    cron_expression: string;
    enabled: boolean;
    tables: string[];
    last_run_at: string | null;
    next_run_at: string | null;
}

// ─── UI Navigation & View State ────────────────────────────────
export type ActiveView = 'catalog' | 'runs' | 'validation' | 'schedules' | 'topology';
export type CatalogMode = 'split' | 'grid';
export type InspectorTab = 'config' | 'columns' | 'preview' | 'validation' | 'history';
export type ThemeMode = 'dark' | 'light';
