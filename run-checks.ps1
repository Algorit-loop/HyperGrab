# HyperGrab — chạy toàn bộ kiểm tra một lần (build UI, build Rust, test, benchmark, build app).
# Cách chạy: bấm đúp run-checks.cmd (hoặc: powershell -ExecutionPolicy Bypass -File .\run-checks.ps1)
# Tùy chọn: -SkipBench (bỏ benchmark ~8-10 phút), -SkipDesktop (bỏ build app GUI).
# Kết quả: target\hg-logs\*.log và target\hg-logs\summary.txt; benchmark ghi đè docs\PHASE2_BENCHMARK.md.
# Không cài gì ra ngoài thư mục dự án (dùng toolchain trong .toolchain qua env.ps1).

param(
    [switch]$SkipBench,
    [switch]$SkipDesktop
)

$ErrorActionPreference = "Continue"
Set-Location $PSScriptRoot
. .\env.ps1

$logs = Join-Path $PSScriptRoot "target\hg-logs"
New-Item -ItemType Directory -Force $logs | Out-Null
$summary = Join-Path $logs "summary.txt"
"HyperGrab run-checks - $(Get-Date -Format 'yyyy-MM-dd HH:mm:ss')" | Out-File $summary -Encoding utf8
$results = @()

function Invoke-Step {
    param([string]$Name, [string]$Log, [string]$Command, [string]$WorkDir = $PSScriptRoot)
    $logPath = Join-Path $logs $Log
    Write-Host ""
    Write-Host "==> $Name" -ForegroundColor Cyan
    Write-Host "    log: target\hg-logs\$Log"
    $sw = [Diagnostics.Stopwatch]::StartNew()
    Push-Location $WorkDir
    cmd /c "$Command > `"$logPath`" 2>&1"
    $code = $LASTEXITCODE
    Pop-Location
    $sw.Stop()
    $secs = [math]::Round($sw.Elapsed.TotalSeconds)
    $status = if ($code -eq 0) { "OK" } else { "LOI (exit $code)" }
    $color = if ($code -eq 0) { "Green" } else { "Red" }
    Write-Host "    $status - $secs s" -ForegroundColor $color
    $line = "{0,-28} {1,-14} {2,6} s   {3}" -f $Name, $status, $secs, $Log
    $line | Out-File $summary -Append -Encoding utf8
    return ($code -eq 0)
}

$t0 = Get-Date

$ok = Invoke-Step "1. Build giao dien (UI)" "ui.log" "npm run build" (Join-Path $PSScriptRoot "app\ui")
$ok = (Invoke-Step "2. Build Rust" "build.log" "cargo build --workspace --all-targets") -and $ok

if (-not $ok) {
    Write-Host ""
    Write-Host "Build loi -> dung lai. Xem target\hg-logs\ui.log / build.log" -ForegroundColor Red
} else {
    $testOk = Invoke-Step "3. Test (cargo test)" "test.log" "cargo test --workspace"

    # Tong so test pass/fail/ignored.
    $p = 0; $f = 0; $i = 0
    Select-String -Path (Join-Path $logs "test.log") -Pattern "test result: \w+\. (\d+) passed; (\d+) failed; (\d+) ignored" |
        ForEach-Object { $p += [int]$_.Matches[0].Groups[1].Value; $f += [int]$_.Matches[0].Groups[2].Value; $i += [int]$_.Matches[0].Groups[3].Value }
    $totals = "    Tong: $p pass / $f fail / $i ignored"
    Write-Host $totals -ForegroundColor $(if ($f -eq 0 -and $testOk) { "Green" } else { "Red" })
    $totals | Out-File $summary -Append -Encoding utf8

    if (-not $SkipBench) {
        $benchOk = Invoke-Step "4. Benchmark (8-10 phut)" "bench.log" "cargo run -p hg-tests --release --bin hg-bench -- --runs 5 --slow-runs 2 --report docs\PHASE2_BENCHMARK.md"
        # Ket qua K1-K7 (PASS / CHUA DAT) dua vao summary.txt.
        $benchMd = Join-Path $PSScriptRoot "docs\PHASE2_BENCHMARK.md"
        if ($benchOk -and (Test-Path $benchMd)) {
            Select-String -Path $benchMd -Encoding UTF8 -Pattern '^\d+\. \*\*' | ForEach-Object {
                $l = "    " + ($_.Line -replace '\*\*', '' -replace '`', '')
                Write-Host $l -ForegroundColor $(if ($l -match 'PASS') { "Green" } else { "Red" })
                $l | Out-File $summary -Append -Encoding utf8
            }
        }
    }
    if (-not $SkipDesktop) {
        Invoke-Step "5. Build app GUI" "desktop.log" "cargo build -p hypergrab-desktop" | Out-Null
    }
}

$mins = [math]::Round(((Get-Date) - $t0).TotalMinutes, 1)
"Tong thoi gian: $mins phut" | Out-File $summary -Append -Encoding utf8
Write-Host ""
Write-Host "Xong sau $mins phut. Tom tat: target\hg-logs\summary.txt" -ForegroundColor Cyan
Write-Host "Goi AI doc target\hg-logs\*.log va docs\PHASE2_BENCHMARK.md de danh gia."
