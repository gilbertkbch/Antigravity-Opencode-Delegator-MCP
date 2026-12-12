# Windows launcher for scripts/uninstall.py.
$ErrorActionPreference = "Stop"
$RepoRoot = Split-Path -Parent $MyInvocation.MyCommand.Path
$PythonExe = $null
$PythonPrefix = @()

function Find-CompatiblePython {
    $candidates = @(
        @{ Command = "py"; Prefix = @("-3") },
        @{ Command = "python"; Prefix = @() },
        @{ Command = "python3"; Prefix = @() }
    )
    foreach ($candidate in $candidates) {
        $resolved = Get-Command $candidate.Command -ErrorAction SilentlyContinue
        if ($null -eq $resolved) {
            continue
        }
        $prefix = $candidate.Prefix
        & $resolved.Source @prefix -c "import sys; raise SystemExit(0 if sys.version_info >= (3, 11) else 1)" 2>$null
        if ($LASTEXITCODE -eq 0) {
            $script:PythonExe = $resolved.Source
            $script:PythonPrefix = $prefix
            return $true
        }
    }
    return $false
}

if (-not (Find-CompatiblePython)) {
    if ($args -contains "--install-prerequisites") {
        $winget = Get-Command winget -ErrorAction SilentlyContinue
        if ($null -eq $winget) {
            [Console]::Error.WriteLine("Python 3.11+ is missing and winget is unavailable. Install Python manually.")
            exit 1
        }
        & $winget.Source install --exact --id Python.Python.3.12 --silent --accept-package-agreements --accept-source-agreements
        if ($LASTEXITCODE -ne 0) {
            [Console]::Error.WriteLine("Python installation failed. Install Python 3.11+ manually and rerun uninstall.")
            exit $LASTEXITCODE
        }
        $machinePath = [Environment]::GetEnvironmentVariable("Path", "Machine")
        $userPath = [Environment]::GetEnvironmentVariable("Path", "User")
        $env:Path = "$machinePath;$userPath"
    }
    if (-not (Find-CompatiblePython)) {
        [Console]::Error.WriteLine("Python 3.11+ is required. Install it, restart the terminal, and rerun uninstall.")
        exit 1
    }
}

$UninstallScript = Join-Path $RepoRoot "scripts\uninstall.py"
$UninstallArgs = $args
& $PythonExe @PythonPrefix $UninstallScript @UninstallArgs
exit $LASTEXITCODE
