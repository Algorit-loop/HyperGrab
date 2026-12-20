# Dot-source this file (PowerShell):  . .\env.ps1
# Activates the project-local toolchain. Nothing is installed outside this folder.
$HG_ROOT = $PSScriptRoot
$env:RUSTUP_HOME = Join-Path $HG_ROOT ".toolchain\rustup"
$env:CARGO_HOME  = Join-Path $HG_ROOT ".toolchain\cargo"
$env:NPM_CONFIG_CACHE = Join-Path $HG_ROOT ".toolchain\npm-cache"
$nodeDir = Join-Path $HG_ROOT ".toolchain\node"
$aria2Dir = Join-Path $HG_ROOT ".toolchain\aria2"
$extraPath = @(Join-Path $env:CARGO_HOME "bin")
if (Test-Path $nodeDir)  { $extraPath = @($nodeDir) + $extraPath }
if (Test-Path $aria2Dir) { $extraPath = @($aria2Dir) + $extraPath }
$env:PATH = ($extraPath -join ";") + ";" + $env:PATH
# Keep temp files (test fixtures, tempdirs) inside the project as well.
$env:TMP  = Join-Path $HG_ROOT ".tmp"
$env:TEMP = $env:TMP
New-Item -ItemType Directory -Force $env:TMP | Out-Null
