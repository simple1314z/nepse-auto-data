@echo off
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0scripts\sync_from_github.ps1"
echo.
pause
