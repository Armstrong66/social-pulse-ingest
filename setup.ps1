param(
    [string]$PythonExe = "",
    [switch]$Conda = $false,
    [string]$CondaEnvName = "pulse"
)

$ErrorActionPreference = "Stop"
$ProjectDir = Split-Path -Parent $MyInvocation.MyCommand.Path

function Ensure-EnvFile {
    $EnvFile = Join-Path $ProjectDir ".env"
    $ExampleEnvFile = Join-Path $ProjectDir ".env.example"
    if (-not (Test-Path -LiteralPath $EnvFile) -and (Test-Path -LiteralPath $ExampleEnvFile)) {
        Copy-Item -LiteralPath $ExampleEnvFile -Destination $EnvFile
        Write-Output "Created .env from the template; add your API credentials before running."
    }
}

if ($Conda) {
    $CondaCmd = $null
    if (Get-Command conda -ErrorAction SilentlyContinue) {
        $CondaCmd = "conda"
    }
    elseif ($env:CONDA_EXE -and (Test-Path -LiteralPath $env:CONDA_EXE)) {
        $CondaCmd = $env:CONDA_EXE
    }
    else {
        foreach ($Candidate in @(
            (Join-Path $env:USERPROFILE "miniconda3\condabin\conda.bat"),
            (Join-Path $env:USERPROFILE "anaconda3\condabin\conda.bat")
        )) {
            if (Test-Path -LiteralPath $Candidate) {
                $CondaCmd = $Candidate
                break
            }
        }
    }
    if (-not $CondaCmd) {
        throw "Conda executable not found on PATH or in ~/miniconda3 or ~/anaconda3."
    }

    $EnvYml = Join-Path $ProjectDir "environment.yml"
    $ExistingEnvs = & $CondaCmd env list | Out-String
    if ($ExistingEnvs -match "(?m)^\s*$([regex]::Escape($CondaEnvName))\s") {
        & $CondaCmd env update -n $CondaEnvName -f $EnvYml --prune
    }
    else {
        & $CondaCmd env create -n $CondaEnvName -f $EnvYml
    }
    if ($LASTEXITCODE -ne 0) {
        throw "Failed to create or update Conda environment '$CondaEnvName'."
    }
    Ensure-EnvFile
    Write-Output "Conda environment '$CondaEnvName' ready. Run: conda activate $CondaEnvName; pulse --help"
    exit 0
}

$VenvDir = Join-Path $ProjectDir ".venv"
$VenvPython = Join-Path $VenvDir "Scripts\python.exe"
$VenvConfig = Join-Path $VenvDir "pyvenv.cfg"

if (-not (Test-Path -LiteralPath $VenvPython)) {
    if ($PythonExe) {
        if (-not (Test-Path -LiteralPath $PythonExe)) {
            throw "Python executable not found: $PythonExe"
        }
        & $PythonExe -m venv --system-site-packages $VenvDir
    }
    elseif ($env:CONDA_PREFIX -and (Test-Path (Join-Path $env:CONDA_PREFIX "python.exe"))) {
        & (Join-Path $env:CONDA_PREFIX "python.exe") -m venv --system-site-packages $VenvDir
    }
    elseif (Get-Command py -ErrorAction SilentlyContinue) {
        & py -3 -m venv --system-site-packages $VenvDir
    }
    else {
        & python -m venv --system-site-packages $VenvDir
    }
    if ($LASTEXITCODE -ne 0) {
        throw "Failed to create the project virtual environment."
    }
}
elseif (Test-Path -LiteralPath $VenvConfig) {
    $Config = Get-Content -LiteralPath $VenvConfig
    $IncludesSystemPackages = $Config | Where-Object {
        $_ -match '^include-system-site-packages\s*=\s*true\s*$'
    }
    if (-not $IncludesSystemPackages) {
        $HomeLine = $Config | Where-Object { $_ -match '^home\s*=' } | Select-Object -First 1
        $BasePython = $null
        if ($HomeLine -match '^home\s*=\s*(.+)$') {
            $Candidate = Join-Path $Matches[1].Trim() "python.exe"
            if (Test-Path -LiteralPath $Candidate) {
                $BasePython = $Candidate
            }
        }
        if (-not $BasePython) {
            throw "Cannot find the base Python for the existing .venv."
        }

        & $BasePython -m venv --system-site-packages $VenvDir
        if ($LASTEXITCODE -ne 0) {
            throw "Failed to enable installed packages in the project virtual environment."
        }
    }
}

& $VenvPython -m pip install -r (Join-Path $ProjectDir "requirements.txt")
if ($LASTEXITCODE -ne 0) {
    throw "Failed to install project dependencies."
}
& $VenvPython -m pip install -e "$ProjectDir[dev]"
if ($LASTEXITCODE -ne 0) {
    throw "Failed to install social-pulse-ingest in editable mode."
}

Ensure-EnvFile

Write-Output "Project environment ready: $VenvPython"
