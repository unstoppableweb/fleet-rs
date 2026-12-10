# Build fleet on Windows: the daemon (fleetd.exe), the CLI (fleet.exe), and the
# desktop app (fleet-gui.exe). Installs them side by side into a per-user bin
# directory and optionally emits a portable .zip archive with SHA256SUMS.txt.
# Windows PowerShell counterpart to scripts/build.sh.
#
#   scripts/build-windows.ps1                            # release build + per-user install
#   scripts/build-windows.ps1 -Arch x64 -NoInstall       # build x64 without installing
#   scripts/build-windows.ps1 -Profile debug -NoGui      # debug build, CLI + daemon only
#   scripts/build-windows.ps1 -ZipOutDir .\dist          # build, install, and package .zip
#   scripts/build-windows.ps1 -DryRun                    # print planned actions only
#
# The binaries are kept side by side because `fleet.exe` and `fleet-gui.exe`
# launch `fleetd.exe` from their own directory when it is not already running.

[CmdletBinding()]
param(
    [ValidateSet('arm64', 'x64')]
    [string]$Arch,

    [ValidateSet('release', 'debug')]
    [string]$Profile = 'release',

    [string]$InstallDir,

    [switch]$NoGui,

    [switch]$NoInstall,

    [string]$ZipOutDir,

    [string]$FromTargetDir,

    [switch]$DryRun
)

Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'

function Resolve-HostArch {
    $detected = $null
    try {
        $detected = [System.Runtime.InteropServices.RuntimeInformation]::OSArchitecture.ToString().ToUpperInvariant()
    } catch {
        $detected = $null
    }
    if (-not $detected) {
        $detected = [Environment]::GetEnvironmentVariable('PROCESSOR_ARCHITEW6432')
        if (-not $detected) {
            $detected = [Environment]::GetEnvironmentVariable('PROCESSOR_ARCHITECTURE')
        }
        if ($detected) {
            $detected = $detected.ToUpperInvariant()
        }
    }
    switch ($detected) {
        'ARM64' { return 'arm64' }
        'X64'   { return 'x64' }
        'AMD64' { return 'x64' }
        default {
            throw "build-windows.ps1: unsupported host architecture '$detected'; pass -Arch arm64 or -Arch x64."
        }
    }
}

function Test-DirOnPath {
    param([Parameter(Mandatory)][string]$Dir)
    $pathEnv = [Environment]::GetEnvironmentVariable('PATH')
    if ([string]::IsNullOrWhiteSpace($pathEnv)) {
        return $false
    }
    $normalizedTarget = [System.IO.Path]::GetFullPath($Dir).TrimEnd('\', '/')
    foreach ($entry in ($pathEnv -split ';')) {
        if ([string]::IsNullOrWhiteSpace($entry)) {
            continue
        }
        try {
            $normalizedEntry = [System.IO.Path]::GetFullPath($entry.Trim('"')).TrimEnd('\', '/')
            if ($normalizedEntry.Equals($normalizedTarget, [System.StringComparison]::OrdinalIgnoreCase)) {
                return $true
            }
        } catch {
            continue
        }
    }
    return $false
}

function Format-PsCallPath {
    param([Parameter(Mandatory)][string]$Path)
    return "& '$($Path.Replace("'", "''"))'"
}

function Copy-BinaryAtomic {
    param(
        [Parameter(Mandatory)][string]$SourcePath,
        [Parameter(Mandatory)][string]$DestDir,
        [Parameter(Mandatory)][string]$BinaryName
    )
    $destPath = Join-Path $DestDir $BinaryName
    $tmpPath = Join-Path $DestDir (".$BinaryName.$([Guid]::NewGuid().ToString('N')).tmp")
    try {
        Copy-Item -LiteralPath $SourcePath -Destination $tmpPath -Force
        Move-Item -LiteralPath $tmpPath -Destination $destPath -Force
    } catch {
        if (Test-Path -LiteralPath $tmpPath) {
            Remove-Item -LiteralPath $tmpPath -Force -ErrorAction SilentlyContinue
        }
        $msg = $_.Exception.Message
        throw "build-windows.ps1: failed to replace '$destPath' ($msg). If $BinaryName is currently running, stop it (for example, run 'fleet daemon stop' or close fleet-gui) and re-run this script."
    }
}

function Write-PortableZip {
    param(
        [Parameter(Mandatory)][string]$SourceDir,
        [Parameter(Mandatory)][string[]]$Binaries,
        [Parameter(Mandatory)][string]$OutDir,
        [Parameter(Mandatory)][string]$TargetArch
    )
    Add-Type -AssemblyName System.IO.Compression.FileSystem
    New-Item -ItemType Directory -Path $OutDir -Force | Out-Null
    $resolvedOut = (Resolve-Path -LiteralPath $OutDir).Path
    $zipName = "fleet-windows-$TargetArch.zip"
    $zipPath = Join-Path $resolvedOut $zipName
    $token = [Guid]::NewGuid().ToString('N')
    $stageDir = Join-Path $resolvedOut ".fleet-stage-$token"
    $tmpZip = Join-Path $resolvedOut ".$zipName.$token.tmp"
    $utf8NoBom = New-Object System.Text.UTF8Encoding($false)

    try {
        New-Item -ItemType Directory -Path $stageDir -Force | Out-Null
        $sumLines = New-Object System.Collections.Generic.List[string]
        foreach ($bin in $Binaries) {
            $src = Join-Path $SourceDir $bin
            $staged = Join-Path $stageDir $bin
            Copy-Item -LiteralPath $src -Destination $staged -Force
            $hash = (Get-FileHash -LiteralPath $staged -Algorithm SHA256).Hash.ToLowerInvariant()
            $sumLines.Add("$hash  $bin")
        }
        $sumsPath = Join-Path $stageDir 'SHA256SUMS.txt'
        [System.IO.File]::WriteAllText($sumsPath, ($sumLines -join "`n") + "`n", $utf8NoBom)

        [System.IO.Compression.ZipFile]::CreateFromDirectory(
            $stageDir,
            $tmpZip,
            [System.IO.Compression.CompressionLevel]::Optimal,
            $false
        )
        Move-Item -LiteralPath $tmpZip -Destination $zipPath -Force
    } finally {
        if (Test-Path -LiteralPath $stageDir) {
            Remove-Item -LiteralPath $stageDir -Recurse -Force -ErrorAction SilentlyContinue
        }
        if (Test-Path -LiteralPath $tmpZip) {
            Remove-Item -LiteralPath $tmpZip -Force -ErrorAction SilentlyContinue
        }
    }
    return $zipPath
}

$repoRoot = (Resolve-Path -LiteralPath (Join-Path $PSScriptRoot '..')).Path
$resolvedArch = if ([string]::IsNullOrWhiteSpace($Arch)) { Resolve-HostArch } else { $Arch }
$targetTriple = switch ($resolvedArch) {
    'arm64' { 'aarch64-pc-windows-msvc' }
    'x64'   { 'x86_64-pc-windows-msvc' }
}

if (-not $NoInstall -and [string]::IsNullOrWhiteSpace($InstallDir)) {
    $localAppData = [Environment]::GetEnvironmentVariable('LOCALAPPDATA')
    if ([string]::IsNullOrWhiteSpace($localAppData)) {
        throw 'build-windows.ps1: LOCALAPPDATA is unset; pass -InstallDir or -NoInstall.'
    }
    $InstallDir = Join-Path $localAppData 'Programs\fleet'
}

$binaries = New-Object System.Collections.Generic.List[string]
$binaries.Add('fleetd.exe')
$binaries.Add('fleet.exe')
$packages = New-Object System.Collections.Generic.List[string]
$packages.Add('-p')
$packages.Add('fleetd')
$packages.Add('-p')
$packages.Add('fleet')
if (-not $NoGui) {
    $binaries.Add('fleet-gui.exe')
    $packages.Add('-p')
    $packages.Add('fleet-gui')
}
$binaryList = $binaries.ToArray()

$usePrebuilt = -not [string]::IsNullOrWhiteSpace($FromTargetDir)
if ($usePrebuilt) {
    $binSourceDir = $FromTargetDir
} else {
    $cargoTargetDir = [Environment]::GetEnvironmentVariable('CARGO_TARGET_DIR')
    $baseTarget = if ([string]::IsNullOrWhiteSpace($cargoTargetDir)) {
        Join-Path $repoRoot 'target'
    } elseif ([System.IO.Path]::IsPathRooted($cargoTargetDir)) {
        $cargoTargetDir
    } else {
        [System.IO.Path]::GetFullPath((Join-Path $repoRoot $cargoTargetDir))
    }
    $binSourceDir = Join-Path (Join-Path $baseTarget $targetTriple) $Profile
}

$cargoArgs = New-Object System.Collections.Generic.List[string]
$cargoArgs.Add('build')
$cargoArgs.Add('--locked')
$cargoArgs.Add('--target')
$cargoArgs.Add($targetTriple)
if ($Profile -eq 'release') {
    $cargoArgs.Add('--release')
}
foreach ($pkgArg in $packages) {
    $cargoArgs.Add($pkgArg)
}

if ($DryRun) {
    Write-Output "==> dry-run: arch=$resolvedArch target=$targetTriple profile=$Profile"
    Write-Output "    binaries: $($binaryList -join ', ')"
    if ($usePrebuilt) {
        Write-Output "    source:   $binSourceDir (prebuilt; skipping cargo build)"
    } else {
        Write-Output "    touch:    $(Join-Path $repoRoot 'scripts\build-id.rs')"
        Write-Output "    command:  cargo $($cargoArgs -join ' ')"
        Write-Output "    source:   $binSourceDir"
    }
    if (-not $NoInstall) {
        Write-Output "    install:  $InstallDir"
    }
    if (-not [string]::IsNullOrWhiteSpace($ZipOutDir)) {
        Write-Output "    zip:      $(Join-Path $ZipOutDir "fleet-windows-$resolvedArch.zip")"
    }
    exit 0
}

if (-not $usePrebuilt) {
    $cargoCmd = Get-Command 'cargo.exe' -ErrorAction SilentlyContinue
    if (-not $cargoCmd) {
        $cargoCmd = Get-Command 'cargo' -ErrorAction SilentlyContinue
    }
    if (-not $cargoCmd) {
        throw 'build-windows.ps1: cargo not found. Install Rust with rustup: https://rustup.rs'
    }

    Write-Output "==> building $($binaryList -join ' ') ($Profile, $targetTriple)"
    $buildIdPath = Join-Path $repoRoot 'scripts\build-id.rs'
    if (Test-Path -LiteralPath $buildIdPath) {
        (Get-Item -LiteralPath $buildIdPath).LastWriteTimeUtc = [DateTime]::UtcNow
    }

    Push-Location -LiteralPath $repoRoot
    try {
        & $cargoCmd.Source @($cargoArgs.ToArray())
        if ($LASTEXITCODE -ne 0) {
            throw "build-windows.ps1: cargo build failed with exit code $LASTEXITCODE"
        }
    } finally {
        Pop-Location
    }
}

if (-not (Test-Path -LiteralPath $binSourceDir -PathType Container)) {
    throw "build-windows.ps1: binary directory not found: $binSourceDir"
}
$binSourceDir = (Resolve-Path -LiteralPath $binSourceDir).Path
foreach ($bin in $binaryList) {
    $candidate = Join-Path $binSourceDir $bin
    if (-not (Test-Path -LiteralPath $candidate -PathType Leaf)) {
        throw "build-windows.ps1: expected binary was not produced: $candidate"
    }
}

$where = $binSourceDir
if (-not $NoInstall) {
    $runningDaemonCount = @(Get-Process -Name 'fleetd' -ErrorAction SilentlyContinue).Count
    New-Item -ItemType Directory -Path $InstallDir -Force | Out-Null
    $resolvedInstall = (Resolve-Path -LiteralPath $InstallDir).Path
    foreach ($bin in $binaryList) {
        Copy-BinaryAtomic -SourcePath (Join-Path $binSourceDir $bin) -DestDir $resolvedInstall -BinaryName $bin
    }
    Write-Output "==> installed $($binaryList -join ' ') into $resolvedInstall"
    if (-not (Test-DirOnPath -Dir $resolvedInstall)) {
        Write-Output "    note: $resolvedInstall is not on your PATH; add it to run 'fleet' from any shell."
    }
    if ($runningDaemonCount -gt 0) {
        Write-Output ''
        Write-Output "note: $runningDaemonCount fleetd process(es) are currently running."
        Write-Output "      Run $(Format-PsCallPath (Join-Path $resolvedInstall 'fleet.exe')) daemon restart when ready to switch to the new build."
    }
    $where = $resolvedInstall
} else {
    Write-Output "==> prepared $($binaryList -join ' ') in $binSourceDir"
}

if (-not [string]::IsNullOrWhiteSpace($ZipOutDir)) {
    $zipPath = Write-PortableZip -SourceDir $binSourceDir -Binaries $binaryList -OutDir $ZipOutDir -TargetArch $resolvedArch
    Write-Output "==> packaged $zipPath"
}

Write-Output ''
Write-Output 'Next:'
Write-Output "  $(Format-PsCallPath (Join-Path $where 'fleet.exe')) status"
if (-not $NoGui) {
    Write-Output "  $(Format-PsCallPath (Join-Path $where 'fleet-gui.exe'))"
}
Write-Output "  $(Format-PsCallPath (Join-Path $where 'fleet.exe')) --help"
