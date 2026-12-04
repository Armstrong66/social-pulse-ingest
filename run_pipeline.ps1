param(
    [int]$Limit = 25,
    [int]$Pages = 2,
    [string]$TimeWindow = "qdr:y"
)

$ErrorActionPreference = "Stop"
$ProjectDir = Split-Path -Parent $MyInvocation.MyCommand.Path
& (Join-Path $ProjectDir "setup.ps1")
if ($LASTEXITCODE -ne 0) {
    throw "Project environment setup failed."
}

$Python = Join-Path $ProjectDir ".venv\Scripts\python.exe"
& $Python (Join-Path $ProjectDir "stage1_discover.py") --pages $Pages --time-window $TimeWindow
if ($LASTEXITCODE -ne 0) {
    throw "Stage 1 discovery failed."
}

& $Python (Join-Path $ProjectDir "stage2_enrich_and_rank.py") --limit $Limit
if ($LASTEXITCODE -ne 0) {
    throw "Stage 2 enrichment failed."
}
