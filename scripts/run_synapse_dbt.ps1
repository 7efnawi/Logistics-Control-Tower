<#
.SYNOPSIS
    Run dbt production build and docs generation against Azure Synapse (lct_dw).
.DESCRIPTION
    Pre-flight checks required SYNAPSE_* environment variables, ensures dbt/profiles.yml
    exists, runs dbt debug + dbt build (--exclude-resource-type unit_test) + dbt docs generate,
    and always reminds you to PAUSE lct_dw immediately afterward to prevent credit burn.
#>
[CmdletBinding()]
param(
    [switch]$SkipDocs
)

$ErrorActionPreference = "Stop"

$repoRoot = Split-Path -Parent $PSScriptRoot
$dbtExe = Join-Path $repoRoot ".venv\Scripts\dbt.exe"
if (-not (Test-Path $dbtExe)) {
    $dbtCmd = Get-Command dbt -ErrorAction SilentlyContinue
    if (-not $dbtCmd) {
        throw "dbt executable not found in .venv\Scripts\dbt.exe or PATH. Activate your Python 3.11.9 venv first."
    }
    $dbtExe = $dbtCmd.Source
}

$requiredVars = @("SYNAPSE_SERVER", "SYNAPSE_DB", "SYNAPSE_USER", "SYNAPSE_PASSWORD")
$missing = $requiredVars | Where-Object { [string]::IsNullOrWhiteSpace([Environment]::GetEnvironmentVariable($_)) }
if ($missing.Count -gt 0) {
    throw "Missing required environment variables: $($missing -join ', '). See docs/synapse_setup_checklist.md."
}

$profilesPath = Join-Path $repoRoot "dbt\profiles.yml"
$profilesExample = Join-Path $repoRoot "dbt\profiles.yml.example"
if (-not (Test-Path $profilesPath)) {
    Copy-Item $profilesExample $profilesPath
    Write-Host "Copied dbt/profiles.yml.example -> dbt/profiles.yml" -ForegroundColor Cyan
}

try {
    Write-Host "`n[1/3] Running dbt debug --target synapse..." -ForegroundColor Cyan
    & $dbtExe debug --project-dir (Join-Path $repoRoot "dbt") --profiles-dir (Join-Path $repoRoot "dbt") --target synapse
    if ($LASTEXITCODE -ne 0) { throw "dbt debug failed." }

    Write-Host "`n[2/3] Running dbt build --target synapse --exclude-resource-type unit_test..." -ForegroundColor Cyan
    & $dbtExe build --project-dir (Join-Path $repoRoot "dbt") --profiles-dir (Join-Path $repoRoot "dbt") --target synapse --exclude-resource-type unit_test
    if ($LASTEXITCODE -ne 0) { throw "dbt build failed." }

    if (-not $SkipDocs) {
        Write-Host "`n[3/3] Generating dbt docs..." -ForegroundColor Cyan
        & $dbtExe docs generate --project-dir (Join-Path $repoRoot "dbt") --profiles-dir (Join-Path $repoRoot "dbt") --target synapse
        if ($LASTEXITCODE -ne 0) { throw "dbt docs generate failed." }
    }

    Write-Host "`nSUCCESS: Synapse dbt build completed. Run sql/synapse/03_validate_marts.sql to verify." -ForegroundColor Green
}
finally {
    Write-Host "`n[COST REMINDER] PAUSE lct_dw immediately in Synapse Studio (Manage -> SQL pools)!" -ForegroundColor Yellow
}
