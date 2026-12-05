<#
.SYNOPSIS
    Seeds ongoing small DML changes (INSERT, UPDATE, DELETE) into the demo SalesLT database.

.DESCRIPTION
    Reads MSSQL_CONN from .env (or -ConnectionString / $env:MSSQL_CONN) and executes
    scripts/seed-demo.sql on a configurable interval for a configurable duration
    (default: every 15 seconds for 30 minutes). Designed to generate realistic
    incremental Watermark and CDC traffic across:
      - SalesLT.Address (Watermark)
      - SalesLT.Customer (Watermark)
      - SalesLT.SalesOrderHeader (Watermark)
      - SalesLT.SalesOrderDetail (Watermark)
      - SalesLT.SalesOrderHeaderEnlarged (CDC)
      - SalesLT.SalesOrderDetailEnlarged (CDC)

    All seeded rows carry a [DEMO-SEED] / DEMO- marker so existing sample rows
    are never modified or removed.

.EXAMPLE
    .\scripts\seed-demo.ps1
    Runs small INSERT/UPDATE/DELETE batches every 15 seconds for 30 minutes.

.EXAMPLE
    .\scripts\seed-demo.ps1 -DurationMinutes 30 -IntervalSeconds 10 -InsertCount 5 -UpdateCount 3 -DeleteCount 1

.EXAMPLE
    .\scripts\seed-demo.ps1 -Once

.EXAMPLE
    .\scripts\seed-demo.ps1 -DryRun

.EXAMPLE
    .\scripts\seed-demo.ps1 -Cleanup
#>
[CmdletBinding()]
param(
    [ValidateRange(0, 1440)]
    [int]$DurationMinutes = 30,

    [ValidateRange(1, 3600)]
    [int]$IntervalSeconds = 15,

    [ValidateRange(0, 1000)]
    [int]$InsertCount = 3,

    [ValidateRange(0, 1000)]
    [int]$UpdateCount = 2,

    [ValidateRange(0, 1000)]
    [int]$DeleteCount = 1,

    [switch]$Once,
    [switch]$Cleanup,
    [switch]$DryRun,

    [string]$EnvFile = "",
    [string]$ConnectionString = "",

    [ValidateRange(5, 600)]
    [int]$CommandTimeoutSeconds = 60
)

Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'

$scriptDir = Split-Path -Parent $MyInvocation.MyCommand.Path
$repoRoot = Split-Path -Parent $scriptDir
if ([string]::IsNullOrWhiteSpace($EnvFile)) {
    $EnvFile = Join-Path $repoRoot '.env'
}

$seedSqlPath = Join-Path $scriptDir 'seed-demo.sql'
$cleanupSqlPath = Join-Path $scriptDir 'cleanup-demo.sql'

function Get-RawMssqlConnectionString {
    param(
        [string]$ExplicitConnectionString,
        [string]$EnvFilePath
    )

    if (-not [string]::IsNullOrWhiteSpace($ExplicitConnectionString)) {
        return $ExplicitConnectionString.Trim()
    }

    if (-not [string]::IsNullOrWhiteSpace($env:MSSQL_CONN)) {
        return $env:MSSQL_CONN.Trim()
    }

    if (-not (Test-Path -LiteralPath $EnvFilePath)) {
        throw "Could not find MSSQL_CONN in -ConnectionString, `$env:MSSQL_CONN, or env file '$EnvFilePath'."
    }

    $lines = Get-Content -LiteralPath $EnvFilePath -ErrorAction Stop
    foreach ($line in $lines) {
        if ($line -match '^\s*MSSQL_CONN\s*=\s*(.+)$') {
            $val = $Matches[1].Trim()
            if (($val.StartsWith('"') -and $val.EndsWith('"') -and $val.Length -ge 2) -or
                ($val.StartsWith("'") -and $val.EndsWith("'") -and $val.Length -ge 2)) {
                $val = $val.Substring(1, $val.Length - 2)
            }
            if (-not [string]::IsNullOrWhiteSpace($val)) {
                return $val
            }
        }
    }

    throw "MSSQL_CONN was not found or was empty in '$EnvFilePath'."
}

function ConvertTo-SqlClientConnectionInfo {
    param([string]$RawConnectionString)

    $parts = $RawConnectionString -split ';' | Where-Object { -not [string]::IsNullOrWhiteSpace($_) }
    $mapped = New-Object System.Collections.Generic.List[string]
    $serverDisplay = '<unknown>'
    $dbDisplay = '<unknown>'

    foreach ($part in $parts) {
        $eqIdx = $part.IndexOf('=')
        if ($eqIdx -lt 0) { continue }
        $key = $part.Substring(0, $eqIdx).Trim()
        $val = $part.Substring($eqIdx + 1).Trim()
        $normKey = $key.ToLowerInvariant().Replace('_', '').Replace(' ', '')

        switch ($normKey) {
            'driver' { continue }
            'server' {
                $serverDisplay = $val
                $mapped.Add("Server=$val")
            }
            'datasource' {
                $serverDisplay = $val
                $mapped.Add("Server=$val")
            }
            'database' {
                $dbDisplay = $val
                $mapped.Add("Database=$val")
            }
            'initialcatalog' {
                $dbDisplay = $val
                $mapped.Add("Database=$val")
            }
            'uid' { $mapped.Add("User ID=$val") }
            'user' { $mapped.Add("User ID=$val") }
            'userid' { $mapped.Add("User ID=$val") }
            'pwd' { $mapped.Add("Password=$val") }
            'password' { $mapped.Add("Password=$val") }
            'encrypt' {
                $boolStr = if ($val -match '^(yes|true|1|mandatory|strict)$') { 'True' } else { 'False' }
                $mapped.Add("Encrypt=$boolStr")
            }
            'trustservercertificate' {
                $boolStr = if ($val -match '^(yes|true|1)$') { 'True' } else { 'False' }
                $mapped.Add("TrustServerCertificate=$boolStr")
            }
            'connectiontimeout' { $mapped.Add("Connect Timeout=$val") }
            'connecttimeout' { $mapped.Add("Connect Timeout=$val") }
            'integratedsecurity' { $mapped.Add("Integrated Security=$val") }
            'trustedconnection' { $mapped.Add("Integrated Security=$val") }
            default { continue }
        }
    }

    return [PSCustomObject]@{
        SqlClientConnectionString = ($mapped -join ';')
        TargetLabel               = "$serverDisplay / $dbDisplay"
    }
}

function Open-SqlConnection {
    param([string]$SqlClientConnStr)

    $connection = New-Object System.Data.SqlClient.SqlConnection $SqlClientConnStr
    $connection.Open()
    return $connection
}

function Get-ParameterizedSeedSql {
    param([string]$Path)

    if (-not (Test-Path -LiteralPath $Path)) {
        throw "Seed SQL file not found at '$Path'."
    }
    $sql = Get-Content -LiteralPath $Path -Raw -ErrorAction Stop
    $pattern = '(?s)--\s*<STANDALONE_PARAMS_START>.*?--\s*<STANDALONE_PARAMS_END>\s*'
    $stripped = [System.Text.RegularExpressions.Regex]::Replace($sql, $pattern, '')
    if ($stripped -eq $sql) {
        throw "Expected standalone parameter block markers in '$Path'."
    }
    return $stripped
}

function Invoke-SqlTableQuery {
    param(
        [System.Data.SqlClient.SqlConnection]$Connection,
        [string]$SqlText,
        [int]$TimeoutSeconds,
        [hashtable]$Parameters = @{}
    )

    $cmd = $Connection.CreateCommand()
    $cmd.CommandText = $SqlText
    $cmd.CommandTimeout = $TimeoutSeconds

    foreach ($entry in $Parameters.GetEnumerator()) {
        $p = $cmd.Parameters.Add("@$($entry.Key)", [System.Data.SqlDbType]::NVarChar)
        if ($entry.Value -is [int]) {
            $p.SqlDbType = [System.Data.SqlDbType]::Int
        }
        $p.Value = $entry.Value
    }

    $adapter = New-Object System.Data.SqlClient.SqlDataAdapter $cmd
    $dt = New-Object System.Data.DataTable
    [void]$adapter.Fill($dt)
    return ,$dt
}

function Format-Duration {
    param([TimeSpan]$Span)
    return ('{0:D2}:{1:D2}:{2:D2}' -f [int]$Span.TotalHours, $Span.Minutes, $Span.Seconds)
}

function Wait-Interruptible {
    param(
        [int]$Seconds,
        [datetime]$Deadline
    )

    $remaining = $Seconds
    while ($remaining -gt 0 -and (Get-Date) -lt $Deadline) {
        Start-Sleep -Seconds 1
        $remaining--
    }
}

$rawConn = Get-RawMssqlConnectionString -ExplicitConnectionString $ConnectionString -EnvFilePath $EnvFile
$connInfo = ConvertTo-SqlClientConnectionInfo -RawConnectionString $rawConn
Write-Host ("[{0}] Target: {1}" -f (Get-Date -Format 'HH:mm:ss'), $connInfo.TargetLabel) -ForegroundColor Cyan

$conn = $null
$totals = @{}
$tableOrder = @(
    'SalesLT.Address',
    'SalesLT.Customer',
    'SalesLT.SalesOrderHeader',
    'SalesLT.SalesOrderDetail',
    'SalesLT.SalesOrderHeaderEnlarged',
    'SalesLT.SalesOrderDetailEnlarged'
)
foreach ($t in $tableOrder) {
    $totals[$t] = [PSCustomObject]@{
        TableName = $t
        Inserted  = 0
        Updated   = 0
        Deleted   = 0
    }
}

$ticksCompleted = 0
$ticksFailed = 0
$startedAt = Get-Date

try {
    $conn = Open-SqlConnection -SqlClientConnStr $connInfo.SqlClientConnectionString

    if ($DryRun) {
        $checkSql = @"
SELECT
    v.Seq,
    v.TableName,
    OBJECT_ID(v.TableName, 'U') AS ObjectId,
    CASE v.TableName
        WHEN 'SalesLT.Address'                  THEN (SELECT COUNT(*) FROM SalesLT.Address)
        WHEN 'SalesLT.Customer'                 THEN (SELECT COUNT(*) FROM SalesLT.Customer)
        WHEN 'SalesLT.SalesOrderHeader'         THEN (SELECT COUNT(*) FROM SalesLT.SalesOrderHeader)
        WHEN 'SalesLT.SalesOrderDetail'         THEN (SELECT COUNT(*) FROM SalesLT.SalesOrderDetail)
        WHEN 'SalesLT.SalesOrderHeaderEnlarged' THEN (SELECT COUNT(*) FROM SalesLT.SalesOrderHeaderEnlarged)
        WHEN 'SalesLT.SalesOrderDetailEnlarged' THEN (SELECT COUNT(*) FROM SalesLT.SalesOrderDetailEnlarged)
    END AS TotalRows,
    CASE v.TableName
        WHEN 'SalesLT.Address'                  THEN (SELECT COUNT(*) FROM SalesLT.Address WHERE AddressLine2 = N'[DEMO-SEED]')
        WHEN 'SalesLT.Customer'                 THEN (SELECT COUNT(*) FROM SalesLT.Customer WHERE CompanyName LIKE N'[[]DEMO-SEED]%')
        WHEN 'SalesLT.SalesOrderHeader'         THEN (SELECT COUNT(*) FROM SalesLT.SalesOrderHeader WHERE Comment LIKE N'[[]DEMO-SEED]%')
        WHEN 'SalesLT.SalesOrderDetail'         THEN (SELECT COUNT(*) FROM SalesLT.SalesOrderDetail d JOIN SalesLT.SalesOrderHeader h ON h.SalesOrderID = d.SalesOrderID WHERE h.Comment LIKE N'[[]DEMO-SEED]%')
        WHEN 'SalesLT.SalesOrderHeaderEnlarged' THEN (SELECT COUNT(*) FROM SalesLT.SalesOrderHeaderEnlarged WHERE Comment LIKE N'[[]DEMO-SEED]%')
        WHEN 'SalesLT.SalesOrderDetailEnlarged' THEN (SELECT COUNT(*) FROM SalesLT.SalesOrderDetailEnlarged WHERE CarrierTrackingNumber LIKE N'DEMO-%')
    END AS SeededRows
FROM (VALUES
    (1, N'SalesLT.Address'),
    (2, N'SalesLT.Customer'),
    (3, N'SalesLT.SalesOrderHeader'),
    (4, N'SalesLT.SalesOrderDetail'),
    (5, N'SalesLT.SalesOrderHeaderEnlarged'),
    (6, N'SalesLT.SalesOrderDetailEnlarged')
) AS v(Seq, TableName)
ORDER BY v.Seq;
"@
        $dt = Invoke-SqlTableQuery -Connection $conn -SqlText $checkSql -TimeoutSeconds $CommandTimeoutSeconds
        $missing = @($dt | Where-Object { $_['ObjectId'] -is [System.DBNull] } | ForEach-Object { $_['TableName'] })
        if ($missing.Count -gt 0) {
            throw "Missing expected target table(s): $($missing -join ', ')"
        }

        Write-Host "DRY RUN - No database writes will be executed." -ForegroundColor Yellow
        $modeDesc = if ($Once) { "single batch (-Once)" } else { "$DurationMinutes min duration, every $IntervalSeconds sec" }
        Write-Host ("Planned batch config: {0} | Insert={1}, Update={2}, Delete={3}" -f $modeDesc, $InsertCount, $UpdateCount, $DeleteCount)
        $dt | Select-Object TableName, TotalRows, SeededRows | Format-Table -AutoSize
        return
    }

    if ($Cleanup) {
        if (-not (Test-Path -LiteralPath $cleanupSqlPath)) {
            throw "Cleanup SQL file not found at '$cleanupSqlPath'."
        }
        $cleanupSql = Get-Content -LiteralPath $cleanupSqlPath -Raw -ErrorAction Stop
        Write-Host "Running demo seed cleanup..." -ForegroundColor Yellow
        $dt = Invoke-SqlTableQuery -Connection $conn -SqlText $cleanupSql -TimeoutSeconds $CommandTimeoutSeconds
        $dt | Select-Object TableName, Deleted | Format-Table -AutoSize
        return
    }

    $seedSql = Get-ParameterizedSeedSql -Path $seedSqlPath
    $deadline = if ($Once) { $startedAt } else { $startedAt.AddMinutes($DurationMinutes) }
    $modeLabel = if ($Once) { "single run" } else { "$DurationMinutes min @ ${IntervalSeconds}s interval (until $($deadline.ToString('HH:mm:ss')))" }
    Write-Host ("Starting demo DML seeder: {0} | per tick: +{1} ins / ~{2} upd / -{3} del (Press Ctrl+C to stop)" -f $modeLabel, $InsertCount, $UpdateCount, $DeleteCount) -ForegroundColor Green

    $tick = 0
    while ($true) {
        $tick++
        $tickStart = Get-Date
        $batchTag = "T$tick-$($tickStart.ToString('HHmmss'))"

        try {
            if ($null -eq $conn -or $conn.State -ne [System.Data.ConnectionState]::Open) {
                if ($null -ne $conn) { $conn.Dispose() }
                $conn = Open-SqlConnection -SqlClientConnStr $connInfo.SqlClientConnectionString
            }

            $dt = Invoke-SqlTableQuery -Connection $conn -SqlText $seedSql -TimeoutSeconds $CommandTimeoutSeconds -Parameters @{
                InsertCount = $InsertCount
                UpdateCount = $UpdateCount
                DeleteCount = $DeleteCount
                BatchTag    = $batchTag
            }

            $ticksCompleted++
            $tIns = 0; $tUpd = 0; $tDel = 0
            foreach ($row in $dt.Rows) {
                $tbl = [string]$row['TableName']
                $i = [int]$row['Inserted']
                $u = [int]$row['Updated']
                $d = [int]$row['Deleted']
                $tIns += $i; $tUpd += $u; $tDel += $d
                if ($totals.ContainsKey($tbl)) {
                    $totals[$tbl].Inserted += $i
                    $totals[$tbl].Updated += $u
                    $totals[$tbl].Deleted += $d
                }
            }

            $elapsed = Format-Duration ((Get-Date) - $startedAt)
            $tickMs = [int]((Get-Date) - $tickStart).TotalMilliseconds
            $remText = if ($Once) { 'once' } else {
                $rem = $deadline - (Get-Date)
                if ($rem.TotalSeconds -gt 0) { "remaining $(Format-Duration $rem)" } else { 'done' }
            }
            Write-Host ("[{0}] Tick #{1} ({2}, {3}ms) | total across 6 tables: +{4} ins / ~{5} upd / -{6} del | elapsed {7} ({8})" -f (Get-Date -Format 'HH:mm:ss'), $tick, $batchTag, $tickMs, $tIns, $tUpd, $tDel, $elapsed, $remText)
        }
        catch {
            $ticksFailed++
            Write-Warning ("[{0}] Tick #{1} failed: {2}" -f (Get-Date -Format 'HH:mm:ss'), $tick, $_.Exception.Message)
            if ($Once) {
                throw
            }
            if ($null -ne $conn) {
                try { $conn.Dispose() } catch {}
                $conn = $null
            }
        }

        if ($Once -or (Get-Date) -ge $deadline) {
            break
        }

        Wait-Interruptible -Seconds $IntervalSeconds -Deadline $deadline
        if ((Get-Date) -ge $deadline) {
            break
        }
    }
}
finally {
    if ($null -ne $conn) {
        try {
            if ($conn.State -ne [System.Data.ConnectionState]::Closed) {
                $conn.Close()
            }
            $conn.Dispose()
        } catch {}
    }

    if (-not $DryRun -and -not $Cleanup -and ($ticksCompleted -gt 0 -or $ticksFailed -gt 0)) {
        $totalElapsed = Format-Duration ((Get-Date) - $startedAt)
        Write-Host ""
        Write-Host ("=== Demo Seeder Summary (ticks ok: {0}, failed: {1}, elapsed: {2}) ===" -f $ticksCompleted, $ticksFailed, $totalElapsed) -ForegroundColor Cyan
        $tableOrder | ForEach-Object { $totals[$_] } | Format-Table -AutoSize
    }
}
