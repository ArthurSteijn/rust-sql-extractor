import type {
    CatalogEntry,
    ConnectionStatus,
    ConnectionTestResult,
    LogsResponse,
    ExtractionRun,
    Schedule,
    PreviewSide,
    PreviewResponse,
    TableRunHistoryItem,
    ExtractionOptionsInput,
} from './types';

const BASE = '/api';

function getApiToken(): string | null {
    if (typeof document !== 'undefined') {
        const meta = document
            .querySelector('meta[name="sql-extractor-token"]')
            ?.getAttribute('content');
        if (meta) return meta;
    }
    const envToken = import.meta.env.VITE_API_TOKEN as string | undefined;
    return envToken && envToken.trim().length > 0 ? envToken.trim() : null;
}

async function request<T>(endpoint: string, options: RequestInit = {}): Promise<T> {
    const token = getApiToken();
    const headers: Record<string, string> = {
        'Content-Type': 'application/json',
        ...(token ? { 'X-Api-Token': token } : {}),
        ...(options.headers as Record<string, string> | undefined),
    };
    const res = await fetch(`${BASE}${endpoint}`, {
        ...options,
        headers,
    });
    if (!res.ok) {
        const err = await res.json().catch(() => ({}));
        throw new Error(err.error || err.message || `HTTP ${res.status}`);
    }
    return res.json();
}

// ─── Connection ────────────────────────────────────────────────
export const api = {
    // Connection
    getConnection: () => request<ConnectionStatus>('/connection'),

    setConnection: (connection_string: string) =>
        request<{ success: boolean; database?: string; message?: string }>('/connection', {
            method: 'POST',
            body: JSON.stringify({ connection_string }),
        }),

    testConnection: (connection_string: string) =>
        request<ConnectionTestResult>('/connection/test', {
            method: 'POST',
            body: JSON.stringify({ connection_string }),
        }),

    clearConnection: () =>
        request<{ success: boolean }>('/connection', { method: 'DELETE' }),

    // Catalog
    getCatalog: () =>
        request<{ entries: CatalogEntry[] }>('/catalog'),

    refreshCatalog: () =>
        request<{ success: boolean; entries_count?: number; message?: string }>('/catalog/refresh', { method: 'POST' }),

    resetCatalogState: (preserve_config: boolean) =>
        request<{ success: boolean; message: string }>('/catalog/reset-state', {
            method: 'POST',
            body: JSON.stringify({ preserve_config }),
        }),

    updateEntry: (schema: string, table: string, updates: Partial<CatalogEntry>) =>
        request<CatalogEntry>(`/catalog/${encodeURIComponent(schema)}/${encodeURIComponent(table)}`, {
            method: 'PATCH',
            body: JSON.stringify(updates),
        }),

    updateSchema: (schema: string, updates: { enabled: boolean }) =>
        request<{ success: boolean; message: string }>(`/catalog/schema/${encodeURIComponent(schema)}`, {
            method: 'PATCH',
            body: JSON.stringify(updates),
        }),

    previewTable: (
        schema: string,
        table: string,
        opts: { side?: PreviewSide; filter?: string; limit?: number } = {},
    ) => {
        const params = new URLSearchParams();
        if (opts.side) params.set('side', opts.side);
        if (opts.filter && opts.filter.trim()) params.set('filter', opts.filter.trim());
        if (opts.limit) params.set('limit', String(opts.limit));
        const qs = params.toString();
        return request<PreviewResponse>(
            `/catalog/${encodeURIComponent(schema)}/${encodeURIComponent(table)}/preview${qs ? `?${qs}` : ''}`,
        );
    },

    getTableRuns: (schema: string, table: string, limit = 50) =>
        request<{ runs: TableRunHistoryItem[]; total: number }>(
            `/catalog/${encodeURIComponent(schema)}/${encodeURIComponent(table)}/runs?limit=${limit}`,
        ),

    compareTable: (schema: string, table: string) =>
        request<{ schema: string; table: string; source_count: number | null; target_count: number | null; match_status: string }>(
            `/catalog/${encodeURIComponent(schema)}/${encodeURIComponent(table)}/compare`,
        ),

    compareAll: () =>
        request<{
            tables: { schema: string; table: string; source_count: number | null; target_count: number | null; match_status: string }[];
            summary: { total: number; matched: number; mismatched: number; partial: number; no_data: number };
        }>('/catalog/compare-all'),

    // Logs
    getLogs: () => request<LogsResponse>('/logs'),
    getLogsSince: (id: number) => request<LogsResponse>(`/logs/since/${id}`),
    clearLogs: () => request<void>('/logs', { method: 'DELETE' }),

    // Runs
    getRuns: () => request<{ runs: ExtractionRun[] }>('/runs'),
    getRun: (id: number) => request<ExtractionRun>(`/runs/${id}`),
    startExtraction: (tables: string[] | null, options?: ExtractionOptionsInput) =>
        request<{ success: boolean; run_id?: number; message?: string }>('/runs/start', {
            method: 'POST',
            body: JSON.stringify({ tables, ...(options ? { options } : {}) }),
        }),
    clearRuns: () => request<void>('/runs', { method: 'DELETE' }),

    // Schedules
    getSchedules: () => request<{ schedules: Schedule[] }>('/schedules'),
    createSchedule: (data: { name: string; cron_expression: string; tables: string[] }) =>
        request<Schedule>('/schedules', {
            method: 'POST',
            body: JSON.stringify(data),
        }),
    updateSchedule: (id: number, data: Partial<Schedule>) =>
        request<Schedule>(`/schedules/${id}`, {
            method: 'PATCH',
            body: JSON.stringify(data),
        }),
    deleteSchedule: (id: number) =>
        request<void>(`/schedules/${id}`, { method: 'DELETE' }),
    triggerSchedule: (id: number) =>
        request<{ success: boolean; run_id?: number; message?: string }>(`/schedules/${id}/trigger`, { method: 'POST' }),

    // Settings
    getSettings: () => request<{
        output_dir: string;
        has_bearer_token: boolean;
        has_service_principal: boolean;
        use_fabric_endpoint: boolean;
        connector_kind: 'auto' | 'tiberius' | 'postgres' | 'mysql' | 'sqlite' | 'oracle' | 'adbc';
        adbc_driver: string | null;
        adbc_available: boolean;
        postgres_available?: boolean;
        mysql_available?: boolean;
        sqlite_available?: boolean;
        oracle_available?: boolean;
        mssql_available?: boolean;
    }>('/settings'),

    setSettings: (
        output_dir: string,
        bearer_token: string | null,
        client_id: string | null,
        client_secret: string | null,
        tenant_id: string | null,
        use_fabric_endpoint: boolean,
        connector_kind?: 'auto' | 'tiberius' | 'postgres' | 'mysql' | 'sqlite' | 'oracle' | 'adbc',
        adbc_driver?: string | null
    ) =>
        request<{ success: boolean; message: string }>('/settings', {
            method: 'POST',
            body: JSON.stringify({
                output_dir,
                bearer_token,
                client_id,
                client_secret,
                tenant_id,
                use_fabric_endpoint,
                connector_kind,
                adbc_driver,
            }),
        }),

    setConnectorSettings: (
        output_dir: string,
        connector_kind: 'auto' | 'tiberius' | 'postgres' | 'mysql' | 'sqlite' | 'oracle' | 'adbc',
        adbc_driver: string
    ) =>
        request<{ success: boolean; message: string }>('/settings', {
            method: 'POST',
            body: JSON.stringify({
                output_dir,
                connector_kind,
                adbc_driver,
            }),
        }),

    refreshOneLakeToken: () =>
        request<{ success: boolean; message: string }>('/settings/onelake/refresh-token', {
            method: 'POST',
        }),
};
