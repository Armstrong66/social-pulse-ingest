param(
    [int]$Limit = 25,
    [int]$Pages = 2,
    [string]$TimeWindow = "qdr:y",
    [int]$BatchSize = 1,
    [int]$MinChars = 60,
    [switch]$RefreshExisting,
    [switch]$Setup
)

$ErrorActionPreference = "Stop"
$ProjectDir = Split-Path -Parent $MyInvocation.MyCommand.Path
$Python = Join-Path $ProjectDir ".venv\Scripts\python.exe"

if ($Setup -or -not (Test-Path -LiteralPath $Python)) {
    & (Join-Path $ProjectDir "setup.ps1")
    if ($LASTEXITCODE -ne 0) {
        throw "Project environment setup failed."
    }
}
& $Python (Join-Path $ProjectDir "stage1_discover.py") --pages $Pages --time-window $TimeWindow
$Stage1ExitCode = $LASTEXITCODE
if ($Stage1ExitCode -ne 0) {
    throw "Stage 1 discovery failed."
}

$Stage2Args = @(
    (Join-Path $ProjectDir "stage2_enrich_and_rank.py"),
    "--limit", "$Limit",
    "--batch-size", "$BatchSize",
    "--min-chars", "$MinChars"
)
if ($RefreshExisting) {
    $Stage2Args += "--refresh-existing"
}

& $Python @Stage2Args
$Stage2ExitCode = $LASTEXITCODE
if ($Stage2ExitCode -ne 0) {
    throw "Stage 2 enrichment failed."
}
