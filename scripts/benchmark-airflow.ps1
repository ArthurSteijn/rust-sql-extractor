<#
.SYNOPSIS
    Windows PowerShell wrapper for scripts/benchmark-airflow.sh (runs inside WSL Ubuntu-24.04).

.DESCRIPTION
    Forwards all arguments to ./scripts/benchmark-airflow.sh in WSL so Docker Engine and
    Docker Compose run natively under Linux while keeping invocation simple from PowerShell.

.EXAMPLE
    .\scripts\benchmark-airflow.ps1 --smoke-test --teardown

.EXAMPLE
    .\scripts\benchmark-airflow.ps1 --runs 3
#>
[CmdletBinding(PositionalBinding = $false)]
param(
    [string]$WslDistro = "Ubuntu-24.04",

    [Parameter(ValueFromRemainingArguments = $true)]
    [string[]]$BenchmarkArgs
)

Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'

$scriptDir = Split-Path -Parent $MyInvocation.MyCommand.Path
$repoRoot = Split-Path -Parent $scriptDir

# Convert C:\repos\rust-sql-extractor -> /mnt/c/repos/rust-sql-extractor
$wslRepoRoot = (& wsl -d $WslDistro -- wslpath -u ($repoRoot -replace '\\', '/')).Trim()
if ($LASTEXITCODE -ne 0 -or [string]::IsNullOrWhiteSpace($wslRepoRoot)) {
    throw "Failed to resolve WSL path for '$repoRoot' in distro '$WslDistro'."
}

function ConvertTo-BashSingleQuoted {
    param([string]$Value)
    return "'" + ($Value -replace "'", "'""'""'") + "'"
}

$quotedArgs = @()
if ($BenchmarkArgs) {
    foreach ($arg in $BenchmarkArgs) {
        $quotedArgs += (ConvertTo-BashSingleQuoted -Value $arg)
    }
}

$cmd = "cd $(ConvertTo-BashSingleQuoted -Value $wslRepoRoot) && chmod +x ./scripts/benchmark-airflow.sh && ./scripts/benchmark-airflow.sh $($quotedArgs -join ' ')"
& wsl -d $WslDistro -- bash -lc $cmd
exit $LASTEXITCODE
