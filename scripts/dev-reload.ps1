param(
    [int]$IntervalMs = 1000
)

$ErrorActionPreference = "Stop"
$repo = [System.IO.Path]::GetFullPath((Join-Path $PSScriptRoot ".."))
$bin = Join-Path $repo "target\debug\tgdl-ui.exe"
$watchedExtensions = @(".rs", ".toml", ".lock", ".svg")
$state = @{}
$script:appProcess = $null

function Get-WatchedFiles {
    $paths = @(
        (Join-Path $repo "Cargo.toml"),
        (Join-Path $repo "Cargo.lock"),
        (Join-Path $repo "crates")
    )
    foreach ($path in $paths) {
        if (Test-Path -LiteralPath $path) {
            Get-ChildItem -LiteralPath $path -File -Recurse -ErrorAction SilentlyContinue |
                Where-Object { $watchedExtensions -contains $_.Extension } |
                Where-Object { $_.FullName -notmatch '\\target\\' }
        }
    }
}

function Stop-App {
    if ($script:appProcess -and -not $script:appProcess.HasExited) {
        Stop-Process -Id $script:appProcess.Id -Force -ErrorAction SilentlyContinue
    }
    Get-Process -Name "tgdl-ui" -ErrorAction SilentlyContinue | Stop-Process -Force -ErrorAction SilentlyContinue
    $script:appProcess = $null
}

function Start-App {
    if (-not (Test-Path -LiteralPath $bin)) {
        throw "binary not found: $bin"
    }
    $script:appProcess = Start-Process -FilePath $bin -WorkingDirectory $repo -PassThru
    Write-Host "started tgdl-ui pid $($script:appProcess.Id)"
}

function Build-App {
    Stop-App
    Write-Host "building tgdl-ui..."
    $previousPreference = $ErrorActionPreference
    $ErrorActionPreference = "Continue"
    & cargo build --manifest-path (Join-Path $repo "Cargo.toml") -p tgdl-ui 2>&1
    $buildExitCode = $LASTEXITCODE
    $ErrorActionPreference = $previousPreference
    if ($buildExitCode -ne 0) {
        throw "build failed"
    }
    Start-App
}

try {
    foreach ($file in Get-WatchedFiles) {
        $state[$file.FullName] = $file.LastWriteTimeUtc.Ticks
    }
    Build-App
    while ($true) {
        Start-Sleep -Milliseconds $IntervalMs
        $changed = $false
        $current = @{}
        foreach ($file in Get-WatchedFiles) {
            $current[$file.FullName] = $file.LastWriteTimeUtc.Ticks
            if (-not $state.ContainsKey($file.FullName) -or $state[$file.FullName] -ne $file.LastWriteTimeUtc.Ticks) {
                $changed = $true
            }
        }
        foreach ($key in $state.Keys) {
            if (-not $current.ContainsKey($key)) {
                $changed = $true
            }
        }
        $state = $current
        if ($changed) {
            Write-Host "change detected; rebuilding..."
            try {
                Build-App
            } catch {
                Write-Warning $_
            }
        }
    }
} finally {
    Stop-App
    Write-Host "stopped tgdl-ui"
}
