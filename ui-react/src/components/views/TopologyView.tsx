import { useState, useEffect, useRef, useCallback } from 'react';
import { api } from '../../api';
import {
    Database,
    HardDrive,
    Key,
    Cloud,
    ShieldCheck,
    Check,
    X,
    RefreshCw,
    AlertTriangle,
    AlertCircle,
    Copy,
    Terminal,
    Zap,
    RotateCcw,
    Server,
    Info,
    FolderOpen,
} from 'lucide-react';

export interface TopologyViewProps {
    connected: boolean;
    database: string | null;
    onConnect: (connStr: string) => Promise<void>;
    onDisconnect: () => Promise<void>;
    onResetCatalogState: (preserveConfig: boolean) => Promise<void>;
    showToast: (msg: string, type?: 'success' | 'error') => void;
}

interface ConnectionTemplate {
    id: string;
    label: string;
    description: string;
    connectionString: string;
}

const CONNECTION_TEMPLATES: ConnectionTemplate[] = [
    {
        id: 'local',
        label: 'Local SQL Server',
        description: 'Localhost or Docker container with TrustServerCertificate enabled',
        connectionString: 'Server=localhost;Database=AdventureWorks;User Id=sa;Password=YourPassword;TrustServerCertificate=true',
    },
    {
        id: 'azure',
        label: 'Azure SQL Database',
        description: 'Azure SQL Database / Managed Instance with TLS encryption enabled',
        connectionString: 'Server=myserver.database.windows.net;Database=mydb;User Id=admin;Password=YourPassword;Encrypt=true',
    },
    {
        id: 'postgres',
        label: 'PostgreSQL',
        description: 'PostgreSQL connection URI (pure-Rust tokio-postgres driver)',
        connectionString: 'postgresql://postgres:YourPassword@localhost:5432/mydb?sslmode=prefer',
    },
    {
        id: 'mysql',
        label: 'MySQL / MariaDB',
        description: 'MySQL or MariaDB connection URI (pure-Rust mysql_async driver)',
        connectionString: 'mysql://root:YourPassword@localhost:3306/mydb?sslmode=disable',
    },
    {
        id: 'sqlite',
        label: 'SQLite',
        description: 'Local SQLite database file URI (bundled SQLite engine)',
        connectionString: 'sqlite://./local.db',
    },
    {
        id: 'oracle',
        label: 'Oracle Database',
        description: 'Oracle Database connection URI (pure-Rust oracledb Thin driver, no Instant Client)',
        connectionString: 'oracle://appuser:YourPassword@localhost:1521/FREEPDB1',
    },
];

const ONELAKE_EXAMPLE = 'https://onelake.dfs.fabric.microsoft.com/<workspace-id>/<item-id>/Files/';

export function TopologyView({
    connected,
    database,
    onConnect,
    onDisconnect,
    onResetCatalogState,
    showToast,
}: TopologyViewProps) {
    // ─── Source MSSQL State ──────────────────────────────────────────
    const [connStr, setConnStr] = useState('');
    const [connectorKind, setConnectorKind] = useState<'auto' | 'tiberius' | 'postgres' | 'mysql' | 'sqlite' | 'oracle' | 'adbc'>('auto');
    const [adbcDriver, setAdbcDriver] = useState('');
    const [adbcAvailable, setAdbcAvailable] = useState(true);
    const [postgresAvailable, setPostgresAvailable] = useState(true);
    const [mysqlAvailable, setMysqlAvailable] = useState(true);
    const [sqliteAvailable, setSqliteAvailable] = useState(true);
    const [oracleAvailable, setOracleAvailable] = useState(true);
    const [isTestingConn, setIsTestingConn] = useState(false);
    const [isConnecting, setIsConnecting] = useState(false);
    const [isDisconnecting, setIsDisconnecting] = useState(false);
    const [copiedTemplateId, setCopiedTemplateId] = useState<string | null>(null);
    const [testResult, setTestResult] = useState<{
        success: boolean;
        message: string;
        database?: string;
        latencyMs?: number;
    } | null>(null);

    // ─── Target Storage State ────────────────────────────────────────
    const [outputDir, setOutputDir] = useState('./output');
    const [authMethod, setAuthMethod] = useState<'service_principal' | 'bearer'>('service_principal');
    const [bearerToken, setBearerToken] = useState('');
    const [clientId, setClientId] = useState('');
    const [clientSecret, setClientSecret] = useState('');
    const [tenantId, setTenantId] = useState('');
    const [useFabricEndpoint, setUseFabricEndpoint] = useState(false);
    const [hasToken, setHasToken] = useState(false);
    const [hasSpn, setHasSpn] = useState(false);

    const [isLoadingSettings, setIsLoadingSettings] = useState(true);
    const [isSavingStorage, setIsSavingStorage] = useState(false);
    const [isRefreshingToken, setIsRefreshingToken] = useState(false);
    const [manualCloudAuthOpen, setManualCloudAuthOpen] = useState(false);

    // ─── Danger Zone: Reset State ────────────────────────────────────
    const [preserveConfig, setPreserveConfig] = useState(true);
    const [confirmResetStep, setConfirmResetStep] = useState<'idle' | 'confirming'>('idle');
    const [resetCountdown, setResetCountdown] = useState(5);
    const [isResettingState, setIsResettingState] = useState(false);
    const resetTimerRef = useRef<number | null>(null);

    // ─── Cloud Storage Detection ────────────────────────────────────
    const isOneLake = outputDir.includes('onelake.dfs.fabric.microsoft.com');
    const isCloudPath = isOneLake || outputDir.startsWith('https://') || outputDir.startsWith('abfss://');
    const showCloudAuthSection = isCloudPath || manualCloudAuthOpen;

    // ─── Load Settings on Mount ──────────────────────────────────────
    const loadSettings = useCallback(async () => {
        setIsLoadingSettings(true);
        try {
            const settings = await api.getSettings();
            setOutputDir(settings.output_dir || './output');
            setHasToken(settings.has_bearer_token ?? false);
            setHasSpn(settings.has_service_principal ?? false);
            setUseFabricEndpoint(settings.use_fabric_endpoint ?? false);
            setConnectorKind(settings.connector_kind ?? 'auto');
            setAdbcDriver(settings.adbc_driver ?? '');
            setAdbcAvailable(settings.adbc_available ?? true);
            setPostgresAvailable(settings.postgres_available ?? true);
            setMysqlAvailable(settings.mysql_available ?? true);
            setSqliteAvailable(settings.sqlite_available ?? true);
            setOracleAvailable(settings.oracle_available ?? true);

            if (settings.has_service_principal) {
                setAuthMethod('service_principal');
            } else if (settings.has_bearer_token) {
                setAuthMethod('bearer');
            }
        } catch (err) {
            showToast(err instanceof Error ? err.message : 'Failed to load storage settings', 'error');
        } finally {
            setIsLoadingSettings(false);
        }
    }, [showToast]);

    useEffect(() => {
        let cancelled = false;
        api.getSettings()
            .then((settings) => {
                if (cancelled) return;
                setOutputDir(settings.output_dir || './output');
                setHasToken(settings.has_bearer_token ?? false);
                setHasSpn(settings.has_service_principal ?? false);
                setUseFabricEndpoint(settings.use_fabric_endpoint ?? false);
                setConnectorKind(settings.connector_kind ?? 'auto');
                setAdbcDriver(settings.adbc_driver ?? '');
                setAdbcAvailable(settings.adbc_available ?? true);
                setPostgresAvailable(settings.postgres_available ?? true);
                setMysqlAvailable(settings.mysql_available ?? true);
                setSqliteAvailable(settings.sqlite_available ?? true);
                setOracleAvailable(settings.oracle_available ?? true);

                if (settings.has_service_principal) {
                    setAuthMethod('service_principal');
                } else if (settings.has_bearer_token) {
                    setAuthMethod('bearer');
                }
            })
            .catch((err) => {
                if (!cancelled) {
                    showToast(err instanceof Error ? err.message : 'Failed to load storage settings', 'error');
                }
            })
            .finally(() => {
                if (!cancelled) {
                    setIsLoadingSettings(false);
                }
            });
        return () => {
            cancelled = true;
        };
    }, [showToast]);

    // ─── Auto-Revert Timer for 2-Step Reset Confirmation ────────────
    useEffect(() => {
        if (confirmResetStep === 'confirming') {
            resetTimerRef.current = window.setInterval(() => {
                setResetCountdown((prev) => {
                    if (prev <= 1) {
                        if (resetTimerRef.current) clearInterval(resetTimerRef.current);
                        setConfirmResetStep('idle');
                        return 5;
                    }
                    return prev - 1;
                });
            }, 1000);
        } else {
            if (resetTimerRef.current) {
                clearInterval(resetTimerRef.current);
                resetTimerRef.current = null;
            }
        }

        return () => {
            if (resetTimerRef.current) {
                clearInterval(resetTimerRef.current);
                resetTimerRef.current = null;
            }
        };
    }, [confirmResetStep]);

    // ─── Source Action Handlers ──────────────────────────────────────
    const handleTestConnection = async () => {
        const trimmed = connStr.trim();
        if (!trimmed) {
            showToast('Please enter a connection string to test', 'error');
            return;
        }

        setIsTestingConn(true);
        setTestResult(null);
        const startTime = performance.now();

        try {
            await api.setConnectorSettings(outputDir.trim() || './output', connectorKind, adbcDriver.trim());
            const res = await api.testConnection(trimmed);
            const latencyMs = Math.round(performance.now() - startTime);

            if (res.success) {
                setTestResult({
                    success: true,
                    message: `Connection successful${res.database ? ` to database "${res.database}"` : ''}`,
                    database: res.database,
                    latencyMs,
                });
                showToast(`Connection test passed (${latencyMs}ms)`, 'success');
            } else {
                setTestResult({
                    success: false,
                    message: res.message || 'Connection test failed',
                    latencyMs,
                });
                showToast(res.message || 'Connection test failed', 'error');
            }
        } catch (err) {
            const latencyMs = Math.round(performance.now() - startTime);
            const msg = err instanceof Error ? err.message : 'Failed to test connection';
            setTestResult({
                success: false,
                message: msg,
                latencyMs,
            });
            showToast(msg, 'error');
        } finally {
            setIsTestingConn(false);
        }
    };

    const handleConnect = async () => {
        const trimmed = connStr.trim();
        if (!trimmed) {
            showToast('Please enter a connection string to connect', 'error');
            return;
        }

        setIsConnecting(true);
        try {
            await api.setConnectorSettings(outputDir.trim() || './output', connectorKind, adbcDriver.trim());
            await onConnect(trimmed);
            showToast(`Connected to database${database ? `: ${database}` : ''}`, 'success');
        } catch (err) {
            showToast(err instanceof Error ? err.message : 'Failed to connect to database', 'error');
        } finally {
            setIsConnecting(false);
        }
    };

    const handleDisconnect = async () => {
        setIsDisconnecting(true);
        try {
            await onDisconnect();
            showToast('Disconnected from SQL Server', 'success');
        } catch (err) {
            showToast(err instanceof Error ? err.message : 'Failed to disconnect', 'error');
        } finally {
            setIsDisconnecting(false);
        }
    };

    const handleApplyTemplate = (templateStr: string) => {
        setConnStr(templateStr);
        setTestResult(null);
    };

    const handleCopyTemplate = (id: string, templateStr: string) => {
        navigator.clipboard.writeText(templateStr);
        setCopiedTemplateId(id);
        showToast('Template copied to clipboard', 'success');
        setTimeout(() => {
            setCopiedTemplateId(null);
        }, 2000);
    };

    // ─── Target Action Handlers ──────────────────────────────────────
    const handleSaveStorage = async () => {
        const trimmedDir = outputDir.trim();
        if (!trimmedDir) {
            showToast('Output storage path cannot be empty', 'error');
            return;
        }

        setIsSavingStorage(true);
        try {
            const bToken = authMethod === 'bearer' ? (bearerToken.trim() || null) : null;
            const cId = authMethod === 'service_principal' ? (clientId.trim() || null) : null;
            const cSec = authMethod === 'service_principal' ? (clientSecret.trim() || null) : null;
            const tId = authMethod === 'service_principal' ? (tenantId.trim() || null) : null;
            const useFabric = isOneLake ? true : useFabricEndpoint;

            const res = await api.setSettings(
                trimmedDir,
                bToken,
                cId,
                cSec,
                tId,
                useFabric,
                connectorKind,
                adbcDriver.trim()
            );
            showToast(res.message || 'Target storage settings saved successfully', 'success');
            await loadSettings();
        } catch (err) {
            showToast(err instanceof Error ? err.message : 'Failed to save storage settings', 'error');
        } finally {
            setIsSavingStorage(false);
        }
    };

    const handleRefreshOneLakeToken = async () => {
        setIsRefreshingToken(true);
        try {
            const res = await api.refreshOneLakeToken();
            showToast(res.message || 'OneLake bearer token acquired from Azure CLI', 'success');
            await loadSettings();
        } catch (err) {
            showToast(err instanceof Error ? err.message : 'Failed to acquire Azure CLI token', 'error');
        } finally {
            setIsRefreshingToken(false);
        }
    };

    // ─── Danger Zone Reset Handlers ──────────────────────────────────
    const handleInitiateReset = () => {
        setConfirmResetStep('confirming');
        setResetCountdown(5);
    };

    const handleCancelReset = () => {
        if (resetTimerRef.current) {
            clearInterval(resetTimerRef.current);
            resetTimerRef.current = null;
        }
        setConfirmResetStep('idle');
    };

    const handleConfirmReset = async () => {
        if (resetTimerRef.current) {
            clearInterval(resetTimerRef.current);
            resetTimerRef.current = null;
        }

        setIsResettingState(true);
        try {
            await onResetCatalogState(preserveConfig);
            showToast(
                preserveConfig
                    ? 'Extraction state cleared (table configurations preserved). Next run will re-sync from source.'
                    : 'Full catalog extraction state and table configurations reset.',
                'success'
            );
            setConfirmResetStep('idle');
        } catch (err) {
            showToast(err instanceof Error ? err.message : 'Failed to reset extraction state', 'error');
        } finally {
            setIsResettingState(false);
        }
    };

    return (
        <div className="topology-view workspace-view">
            {/* View Header */}
            <div className="topology-view-header">
                <div className="topology-header-title-group">
                    <div className="topology-header-title">
                        <Database size={18} className="topology-title-icon" />
                        <span>Pipeline Topology: Source MSSQL & Target Storage</span>
                    </div>
                    <div className="topology-header-subtitle">
                        Unified infrastructure configuration replacing Connection, Storage, and Reset State dialogs.
                    </div>
                </div>

                <div className="topology-header-actions">
                    <div className="topology-header-summary-pill">
                        <span className="topology-summary-label">Source:</span>
                        <span className={`topology-status-badge ${connected ? 'connected' : 'disconnected'}`}>
                            {connected ? (
                                <>
                                    <ShieldCheck size={12} />
                                    <span>{database || 'Connected'}</span>
                                </>
                            ) : (
                                <>
                                    <AlertCircle size={12} />
                                    <span>Disconnected</span>
                                </>
                            )}
                        </span>

                        <span className="topology-summary-divider">→</span>

                        <span className="topology-summary-label">Target:</span>
                        <span className="topology-status-badge neutral">
                            {isOneLake ? (
                                <>
                                    <Cloud size={12} />
                                    <span>Fabric OneLake</span>
                                </>
                            ) : isCloudPath ? (
                                <>
                                    <Cloud size={12} />
                                    <span>Cloud ADLS</span>
                                </>
                            ) : (
                                <>
                                    <HardDrive size={12} />
                                    <span>Local Storage</span>
                                </>
                            )}
                        </span>
                    </div>

                    <button
                        type="button"
                        className="btn btn-secondary topology-refresh-btn"
                        onClick={loadSettings}
                        disabled={isLoadingSettings}
                        title="Reload storage settings from server"
                    >
                        <RefreshCw size={13} className={isLoadingSettings ? 'spinning' : ''} />
                        <span>Refresh</span>
                    </button>
                </div>
            </div>

            {/* Scrollable Body Content */}
            <div className="topology-content">
                {/* Two-Column Grid: Source & Target */}
                <div className="topology-grid">
                    {/* ─── Card 1: Source MSSQL Database ──────────────── */}
                    <div className="topology-card">
                        <div className="topology-card-header">
                            <div className="topology-card-title-group">
                                <div className="topology-card-icon-wrap">
                                    <Database size={18} />
                                </div>
                                <div className="topology-card-titles">
                                    <h3 className="topology-card-title">Source MSSQL Database</h3>
                                    <p className="topology-card-subtitle">
                                        SQL Server (on-premises / VM) or Azure SQL Database
                                    </p>
                                </div>
                            </div>

                            <div className={`topology-status-badge ${connected ? 'connected' : 'disconnected'}`}>
                                {connected ? (
                                    <>
                                        <ShieldCheck size={13} />
                                        <span>Connected to {database || 'SQL Server'}</span>
                                    </>
                                ) : (
                                    <>
                                        <AlertCircle size={13} />
                                        <span>Disconnected</span>
                                    </>
                                )}
                            </div>
                        </div>

                        <div className="topology-card-body">
                            {/* Connection String Input */}
                            <div className="form-group">
                                <div className="topology-input-label-row">
                                    <label htmlFor="conn-str-input" className="form-label">
                                        Connection String (ADO.NET / ODBC)
                                    </label>
                                    {connStr && (
                                        <button
                                            type="button"
                                            className="topology-text-btn"
                                            onClick={() => setConnStr('')}
                                        >
                                            Clear
                                        </button>
                                    )}
                                </div>
                                <input
                                    id="conn-str-input"
                                    type="text"
                                    className="form-input font-mono"
                                    placeholder="Server=localhost;Database=mydb;User Id=sa;Password=xxx;TrustServerCertificate=true"
                                    value={connStr}
                                    onChange={(e) => {
                                        setConnStr(e.target.value);
                                        setTestResult(null);
                                    }}
                                    spellCheck={false}
                                    autoComplete="off"
                                />
                                <p className="topology-field-hint">
                                    Supports standard SQL Server connection parameters: <code>Server</code>, <code>Database</code>, <code>User Id</code>, <code>Password</code>, <code>Encrypt</code>, <code>TrustServerCertificate</code>.
                                </p>
                            </div>

                            {/* Connector Backend Selector */}
                            <div className="form-group">
                                <label htmlFor="connector-kind-select" className="form-label">
                                    Connector Backend
                                </label>
                                <select
                                    id="connector-kind-select"
                                    className="form-input"
                                    value={connectorKind}
                                    onChange={(e) => setConnectorKind(e.target.value as 'auto' | 'tiberius' | 'postgres' | 'mysql' | 'sqlite' | 'oracle' | 'adbc')}
                                >
                                    <option value="auto">Auto (MSSQL, Postgres, MySQL, SQLite, Oracle, ADBC)</option>
                                    <option value="tiberius">Tiberius (Pure-Rust MSSQL TDS)</option>
                                    <option value="postgres" disabled={!postgresAvailable}>
                                        {postgresAvailable ? 'PostgreSQL (Pure-Rust tokio-postgres)' : 'PostgreSQL (Unavailable — built without postgres feature)'}
                                    </option>
                                    <option value="mysql" disabled={!mysqlAvailable}>
                                        {mysqlAvailable ? 'MySQL / MariaDB (Pure-Rust mysql_async)' : 'MySQL (Unavailable — built without mysql feature)'}
                                    </option>
                                    <option value="sqlite" disabled={!sqliteAvailable}>
                                        {sqliteAvailable ? 'SQLite (Bundled rusqlite)' : 'SQLite (Unavailable — built without sqlite feature)'}
                                    </option>
                                    <option value="oracle" disabled={!oracleAvailable}>
                                        {oracleAvailable ? 'Oracle Database (Pure-Rust oracledb Thin)' : 'Oracle Database (Unavailable — built without oracle feature)'}
                                    </option>
                                    <option value="adbc" disabled={!adbcAvailable}>
                                        {adbcAvailable ? 'ADBC (Apache Arrow Driver)' : 'ADBC (Unavailable — built without adbc feature)'}
                                    </option>
                                </select>
                                {!adbcAvailable && (
                                    <p className="topology-field-hint">
                                        This binary was compiled without the <code>adbc</code> feature. Rebuild with <code>--features mssql,delta,ui,adbc</code> to enable ADBC.
                                    </p>
                                )}
                            </div>

                            {(connectorKind === 'adbc' || (connectorKind === 'auto' && adbcAvailable)) && (
                                <div className="form-group">
                                    <label htmlFor="adbc-driver-input" className="form-label">
                                        ADBC Driver (optional)
                                    </label>
                                    <input
                                        id="adbc-driver-input"
                                        type="text"
                                        className="form-input font-mono"
                                        placeholder="mssql, postgresql, or /path/to/driver.so"
                                        value={adbcDriver}
                                        onChange={(e) => setAdbcDriver(e.target.value)}
                                        spellCheck={false}
                                        autoComplete="off"
                                    />
                                    <p className="topology-field-hint">
                                        Used when ADBC is active. Leave blank if specified inside an <code>adbc://</code> URI.
                                    </p>
                                </div>
                            )}

                            {/* Quick Connection Templates */}
                            <div className="topology-templates-section">
                                <div className="topology-templates-title">
                                    <Server size={12} />
                                    <span>Quick Connection Templates</span>
                                </div>
                                <div className="topology-templates-list">
                                    {CONNECTION_TEMPLATES.map((tpl) => (
                                        <div key={tpl.id} className="topology-template-item">
                                            <div className="topology-template-header">
                                                <div>
                                                    <span className="topology-template-name">{tpl.label}</span>
                                                    <span className="topology-template-desc"> — {tpl.description}</span>
                                                </div>
                                                <div className="topology-template-actions">
                                                    <button
                                                        type="button"
                                                        className="btn btn-secondary btn-sm topology-tpl-btn"
                                                        onClick={() => handleApplyTemplate(tpl.connectionString)}
                                                        title="Load this template into the connection string field"
                                                    >
                                                        Use Template
                                                    </button>
                                                    <button
                                                        type="button"
                                                        className="btn btn-ghost btn-sm topology-tpl-copy-btn"
                                                        onClick={() => handleCopyTemplate(tpl.id, tpl.connectionString)}
                                                        title="Copy connection string template to clipboard"
                                                    >
                                                        {copiedTemplateId === tpl.id ? (
                                                            <>
                                                                <Check size={12} className="text-success" />
                                                                <span className="text-success">Copied</span>
                                                            </>
                                                        ) : (
                                                            <>
                                                                <Copy size={12} />
                                                                <span>Copy</span>
                                                            </>
                                                        )}
                                                    </button>
                                                </div>
                                            </div>
                                            <div className="topology-template-code font-mono">
                                                {tpl.connectionString}
                                            </div>
                                        </div>
                                    ))}
                                </div>
                            </div>

                            {/* Inline Test Result Feedback Banner */}
                            {isTestingConn && (
                                <div className="topology-test-banner loading">
                                    <div className="topology-test-content">
                                        <RefreshCw size={14} className="spinning" />
                                        <span>Testing connection latency and database handshake...</span>
                                    </div>
                                </div>
                            )}

                            {testResult && !isTestingConn && (
                                <div className={`topology-test-banner ${testResult.success ? 'success' : 'error'}`}>
                                    <div className="topology-test-content">
                                        {testResult.success ? (
                                            <Check size={14} className="test-banner-icon success" />
                                        ) : (
                                            <X size={14} className="test-banner-icon error" />
                                        )}
                                        <span>{testResult.message}</span>
                                        {testResult.latencyMs != null && (
                                            <span className="topology-latency-badge font-mono">
                                                {testResult.latencyMs}ms
                                            </span>
                                        )}
                                    </div>
                                    <button
                                        type="button"
                                        className="topology-banner-close-btn"
                                        onClick={() => setTestResult(null)}
                                        title="Dismiss test result"
                                    >
                                        <X size={12} />
                                    </button>
                                </div>
                            )}
                        </div>

                        {/* Card Footer Actions */}
                        <div className="topology-card-footer">
                            <button
                                type="button"
                                className="btn btn-secondary"
                                onClick={handleTestConnection}
                                disabled={isTestingConn || !connStr.trim()}
                                title="Perform non-persisting connection handshake test"
                            >
                                <Zap size={14} />
                                <span>{isTestingConn ? 'Testing...' : 'Test Connection'}</span>
                            </button>

                            <div className="topology-card-footer-right">
                                {connected && (
                                    <button
                                        type="button"
                                        className="btn btn-danger-outline"
                                        onClick={handleDisconnect}
                                        disabled={isDisconnecting}
                                        title="Disconnect from the current database"
                                    >
                                        <X size={14} />
                                        <span>{isDisconnecting ? 'Disconnecting...' : 'Disconnect'}</span>
                                    </button>
                                )}

                                <button
                                    type="button"
                                    className="btn btn-primary"
                                    onClick={handleConnect}
                                    disabled={isConnecting || !connStr.trim()}
                                    title="Save connection configuration and connect"
                                >
                                    <Check size={14} />
                                    <span>
                                        {isConnecting
                                            ? 'Connecting...'
                                            : connected
                                            ? 'Save & Reconnect'
                                            : 'Save & Connect'}
                                    </span>
                                </button>
                            </div>
                        </div>
                    </div>

                    {/* ─── Card 2: Target Storage & Cloud Auth ────────── */}
                    <div className="topology-card">
                        <div className="topology-card-header">
                            <div className="topology-card-title-group">
                                <div className="topology-card-icon-wrap">
                                    <HardDrive size={18} />
                                </div>
                                <div className="topology-card-titles">
                                    <h3 className="topology-card-title">Target Destination & Storage</h3>
                                    <p className="topology-card-subtitle">
                                        Delta Lake storage directory, Microsoft Fabric OneLake, and cloud authentication
                                    </p>
                                </div>
                            </div>

                            <div className="topology-status-badge neutral">
                                {isOneLake ? (
                                    <>
                                        <Cloud size={13} className="text-azure" />
                                        <span>Fabric OneLake</span>
                                    </>
                                ) : isCloudPath ? (
                                    <>
                                        <Cloud size={13} />
                                        <span>Cloud ADLS Gen2</span>
                                    </>
                                ) : (
                                    <>
                                        <HardDrive size={13} />
                                        <span>Local File System</span>
                                    </>
                                )}
                            </div>
                        </div>

                        <div className="topology-card-body">
                            {/* Output Path Input */}
                            <div className="form-group">
                                <div className="topology-input-label-row">
                                    <label htmlFor="output-dir-input" className="form-label">
                                        Output Storage Path (Delta Lake / OneLake)
                                    </label>
                                    <div className="topology-path-quick-actions">
                                        <button
                                            type="button"
                                            className="topology-text-btn"
                                            onClick={() => setOutputDir('./output')}
                                        >
                                            Local: ./output
                                        </button>
                                        <span className="topology-text-btn-separator">|</span>
                                        <button
                                            type="button"
                                            className="topology-text-btn"
                                            onClick={() => setOutputDir(ONELAKE_EXAMPLE)}
                                        >
                                            OneLake DFS URL
                                        </button>
                                    </div>
                                </div>

                                <input
                                    id="output-dir-input"
                                    type="text"
                                    className="form-input font-mono"
                                    value={outputDir}
                                    onChange={(e) => setOutputDir(e.target.value)}
                                    placeholder="./output  or  https://onelake.dfs.fabric.microsoft.com/<workspace>/<item>/Files/"
                                    spellCheck={false}
                                />
                                <p className="topology-field-hint">
                                    Target destination for extracted Delta tables. Enter a local folder path or cloud DFS URL.
                                </p>
                            </div>

                            {/* Cloud Authentication Container (Auto-detected or toggleable) */}
                            <div className={`cloud-auth-box ${isCloudPath ? 'active-cloud' : ''}`}>
                                <div className="cloud-auth-header">
                                    <div className="cloud-auth-title-wrap">
                                        <Key size={15} className="cloud-auth-icon" />
                                        <span className="cloud-auth-title">Azure & OneLake Cloud Authentication</span>
                                        {isCloudPath && (
                                            <span className="topology-auto-badge">Auto-Detected</span>
                                        )}
                                    </div>

                                    <div className="cloud-auth-badges-wrap">
                                        {hasSpn && authMethod === 'service_principal' && (
                                            <span className="topology-active-flag-badge">
                                                <ShieldCheck size={11} />
                                                <span>SPN ACTIVE</span>
                                            </span>
                                        )}
                                        {hasToken && authMethod === 'bearer' && (
                                            <span className="topology-active-flag-badge">
                                                <ShieldCheck size={11} />
                                                <span>TOKEN ACTIVE</span>
                                            </span>
                                        )}

                                        {!isCloudPath && (
                                            <button
                                                type="button"
                                                className="btn btn-ghost btn-sm"
                                                onClick={() => setManualCloudAuthOpen((v) => !v)}
                                            >
                                                {showCloudAuthSection ? 'Hide Auth Settings' : 'Configure Cloud Auth'}
                                            </button>
                                        )}
                                    </div>
                                </div>

                                {showCloudAuthSection ? (
                                    <div className="cloud-auth-content">
                                        {/* Auth Method Radio Selector */}
                                        <div className="cloud-auth-tabs">
                                            <label className={`cloud-auth-radio-label ${authMethod === 'service_principal' ? 'selected' : ''}`}>
                                                <input
                                                    type="radio"
                                                    name="authMethod"
                                                    checked={authMethod === 'service_principal'}
                                                    onChange={() => setAuthMethod('service_principal')}
                                                />
                                                <span className="radio-text">
                                                    <strong>Service Principal (SPN)</strong> (Recommended for production)
                                                </span>
                                            </label>

                                            <label className={`cloud-auth-radio-label ${authMethod === 'bearer' ? 'selected' : ''}`}>
                                                <input
                                                    type="radio"
                                                    name="authMethod"
                                                    checked={authMethod === 'bearer'}
                                                    onChange={() => setAuthMethod('bearer')}
                                                />
                                                <span className="radio-text">
                                                    <strong>Bearer Token</strong> (Direct OAuth or Azure CLI)
                                                </span>
                                            </label>
                                        </div>

                                        {/* SPN Method Fields */}
                                        {authMethod === 'service_principal' ? (
                                            <div className="spn-form-grid">
                                                <div className="form-group">
                                                    <label htmlFor="tenant-id-input" className="form-label">
                                                        Tenant ID (Directory ID)
                                                    </label>
                                                    <input
                                                        id="tenant-id-input"
                                                        type="text"
                                                        className="form-input font-mono"
                                                        value={tenantId}
                                                        onChange={(e) => setTenantId(e.target.value)}
                                                        placeholder={hasSpn ? '(Configured on server — enter to replace)' : 'e.g. 00000000-0000-0000-0000-000000000000'}
                                                        spellCheck={false}
                                                    />
                                                </div>

                                                <div className="form-group">
                                                    <label htmlFor="client-id-input" className="form-label">
                                                        Client ID (Application ID)
                                                    </label>
                                                    <input
                                                        id="client-id-input"
                                                        type="text"
                                                        className="form-input font-mono"
                                                        value={clientId}
                                                        onChange={(e) => setClientId(e.target.value)}
                                                        placeholder={hasSpn ? '(Configured on server — enter to replace)' : 'e.g. 00000000-0000-0000-0000-000000000000'}
                                                        spellCheck={false}
                                                    />
                                                </div>

                                                <div className="form-group">
                                                    <label htmlFor="client-secret-input" className="form-label">
                                                        Client Secret Value
                                                    </label>
                                                    <input
                                                        id="client-secret-input"
                                                        type="password"
                                                        className="form-input font-mono"
                                                        value={clientSecret}
                                                        onChange={(e) => setClientSecret(e.target.value)}
                                                        placeholder={hasSpn ? '(Configured on server — enter to replace)' : 'Enter client secret key'}
                                                        spellCheck={false}
                                                    />
                                                </div>

                                                {hasSpn && (!clientId.trim() || !clientSecret.trim()) && (
                                                    <div className="topology-credential-warning">
                                                        <AlertTriangle size={14} className="warning-icon" />
                                                        <span>
                                                            Note: Saving storage settings without re-entering Client ID &amp; Secret will clear existing Azure credentials on the server.
                                                        </span>
                                                    </div>
                                                )}
                                            </div>
                                        ) : (
                                            /* Bearer Token Fields */
                                            <div className="bearer-form-container">
                                                <div className="form-group">
                                                    <div className="topology-input-label-row">
                                                        <label htmlFor="bearer-token-input" className="form-label">
                                                            Bearer Token (OAuth 2.0 / JWT)
                                                        </label>
                                                        {hasToken && (
                                                            <span className="topology-token-status font-mono">
                                                                Token loaded on server
                                                            </span>
                                                        )}
                                                    </div>
                                                    <textarea
                                                        id="bearer-token-input"
                                                        className="form-input font-mono bearer-textarea"
                                                        rows={3}
                                                        value={bearerToken}
                                                        onChange={(e) => setBearerToken(e.target.value)}
                                                        placeholder={hasToken ? '(Token active on server — paste here to replace with a new token)' : 'Paste access token from: az account get-access-token --resource https://storage.azure.com/'}
                                                        spellCheck={false}
                                                    />
                                                </div>

                                                {/* Azure CLI Helper Box */}
                                                <div className="azure-cli-helper-card">
                                                    <div className="azure-cli-helper-info">
                                                        <Terminal size={15} className="cli-icon" />
                                                        <div className="azure-cli-texts">
                                                            <div className="azure-cli-title">Azure CLI Auto-Acquisition</div>
                                                            <div className="azure-cli-sub">
                                                                Acquires a scoped token directly via <code>az account get-access-token --resource https://storage.azure.com/</code>.
                                                            </div>
                                                        </div>
                                                    </div>

                                                    <button
                                                        type="button"
                                                        className="btn btn-secondary cli-refresh-btn"
                                                        onClick={handleRefreshOneLakeToken}
                                                        disabled={isRefreshingToken}
                                                        title="Acquire access token via Azure CLI running on the backend"
                                                    >
                                                        <RefreshCw size={13} className={isRefreshingToken ? 'spinning' : ''} />
                                                        <span>{isRefreshingToken ? 'Refreshing CLI Token...' : 'Refresh via Azure CLI'}</span>
                                                    </button>
                                                </div>
                                            </div>
                                        )}

                                        {/* Fabric Endpoint Checkbox */}
                                        <div className="fabric-endpoint-toggle-row">
                                            <label className={`topology-checkbox-label ${isOneLake ? 'disabled-label' : ''}`}>
                                                <input
                                                    type="checkbox"
                                                    checked={isOneLake ? true : useFabricEndpoint}
                                                    onChange={(e) => setUseFabricEndpoint(e.target.checked)}
                                                    disabled={isOneLake}
                                                />
                                                <span>
                                                    Use Fabric endpoint (<code>use_fabric_endpoint=true</code>)
                                                </span>
                                            </label>
                                            {isOneLake && (
                                                <span className="topology-hint-tag">
                                                    (Locked to true for OneLake DFS URLs)
                                                </span>
                                            )}
                                        </div>
                                    </div>
                                ) : (
                                    <div className="cloud-auth-collapsed-hint">
                                        <Info size={13} />
                                        <span>Target path is local. Click "Configure Cloud Auth" above to provide Azure Service Principal credentials in advance.</span>
                                    </div>
                                )}
                            </div>
                        </div>

                        {/* Card Footer Actions */}
                        <div className="topology-card-footer">
                            <div className="topology-storage-hint">
                                <FolderOpen size={13} />
                                <span>Output destination: <code>{outputDir.trim() || './output'}</code></span>
                            </div>

                            <button
                                type="button"
                                className="btn btn-primary"
                                onClick={handleSaveStorage}
                                disabled={isSavingStorage || isLoadingSettings}
                                title="Persist target storage configuration and credentials"
                            >
                                <Check size={14} />
                                <span>{isSavingStorage ? 'Saving Storage...' : 'Save Target Storage'}</span>
                            </button>
                        </div>
                    </div>
                </div>

                {/* ─── Danger Zone: Reset Extraction State ────────────── */}
                <div className="topology-card danger-card">
                    <div className="topology-card-header danger-header">
                        <div className="topology-card-title-group">
                            <div className="topology-card-icon-wrap danger-icon-wrap">
                                <AlertTriangle size={18} />
                            </div>
                            <div className="topology-card-titles">
                                <h3 className="topology-card-title danger-title">Danger Zone: Reset Extraction State</h3>
                                <p className="topology-card-subtitle">
                                    Purge high-water mark timestamps and CDC Log Sequence Numbers (LSN)
                                </p>
                            </div>
                        </div>

                        <span className="danger-zone-pill">DESTRUCTIVE ACTION</span>
                    </div>

                    <div className="topology-card-body danger-body">
                        <div className="danger-description-text">
                            Resetting extraction state clears all recorded CDC transaction log sequence numbers (LSN), Change Tracking version tokens, and high-water mark timestamps for all tables. The subsequent pipeline execution will perform a full initial snapshot re-extract of all enabled tables from the source database.
                        </div>

                        {/* Configuration Preservation Toggle */}
                        <div className="danger-options-row">
                            <label className="topology-checkbox-label">
                                <input
                                    type="checkbox"
                                    checked={preserveConfig}
                                    onChange={(e) => setPreserveConfig(e.target.checked)}
                                    disabled={isResettingState || confirmResetStep === 'confirming'}
                                />
                                <span>
                                    <strong>Preserve table configurations</strong> (enabled flags, priorities, and custom filters)
                                </span>
                            </label>
                            <p className="danger-options-hint">
                                {preserveConfig
                                    ? 'Recommended: Only extraction bookmarks (LSN, timestamps) will be wiped; all table selections, priorities, and custom WHERE filters remain intact.'
                                    : 'Warning: Table configurations and filter clauses will also be purged back to system defaults.'}
                            </p>
                        </div>

                        {/* Inline Two-Step Confirmation Bar (Zero window.confirm, Zero Modal) */}
                        {confirmResetStep === 'confirming' ? (
                            <div className="danger-revert-bar">
                                <div className="danger-revert-message">
                                    <AlertTriangle size={16} className="text-error" />
                                    <div>
                                        <div className="danger-revert-title">Confirm State Reset</div>
                                        <div className="danger-revert-subtitle">
                                            This action cannot be undone. Auto-reverting back to safety in <strong>{resetCountdown}s</strong>.
                                        </div>
                                    </div>
                                </div>

                                <div className="danger-revert-actions">
                                    <button
                                        type="button"
                                        className="btn btn-secondary btn-sm"
                                        onClick={handleCancelReset}
                                        disabled={isResettingState}
                                    >
                                        <X size={13} />
                                        <span>Cancel</span>
                                    </button>

                                    <button
                                        type="button"
                                        className="btn btn-danger btn-sm"
                                        onClick={handleConfirmReset}
                                        disabled={isResettingState}
                                    >
                                        <RotateCcw size={13} className={isResettingState ? 'spinning' : ''} />
                                        <span>{isResettingState ? 'Resetting State...' : `Confirm Reset State (${resetCountdown}s)`}</span>
                                    </button>
                                </div>
                            </div>
                        ) : (
                            <div className="danger-trigger-row">
                                <button
                                    type="button"
                                    className="btn btn-danger-outline"
                                    onClick={handleInitiateReset}
                                    disabled={isResettingState}
                                    title="Initiate two-step extraction state reset"
                                >
                                    <RotateCcw size={14} />
                                    <span>Reset Extraction State...</span>
                                </button>
                                <span className="danger-trigger-hint">
                                    Requires a two-step confirmation with a 5-second auto-revert timer.
                                </span>
                            </div>
                        )}
                    </div>
                </div>
            </div>
        </div>
    );
}

export default TopologyView;
