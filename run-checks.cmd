@echo off
rem HyperGrab - bam dup de chay toan bo kiem tra (build, test, benchmark, build app).
rem Them tham so neu can: run-checks.cmd -SkipBench   hoac   run-checks.cmd -SkipDesktop
rem ExecutionPolicy Bypass chi ap dung cho lan chay nay, khong sua cau hinh Windows.
cd /d "%~dp0"
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0run-checks.ps1" %*
echo.
pause
