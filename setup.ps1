param(
    [string]$PythonExe = ""
)

$ErrorActionPreference = "Stop"
$ProjectDir = Split-Path -Parent $MyInvocation.MyCommand.Path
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

$EnvFile = Join-Path $ProjectDir ".env"
$ExampleEnvFile = Join-Path $ProjectDir ".env.example"
if (-not (Test-Path -LiteralPath $EnvFile)) {
    Copy-Item -LiteralPath $ExampleEnvFile -Destination $EnvFile
    Write-Output "Created .env from the template; add your API credentials before running."
}

Write-Output "Project environment ready: $VenvPython"
