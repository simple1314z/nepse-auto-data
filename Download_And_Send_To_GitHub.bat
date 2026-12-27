@echo off
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0scripts\download_and_send_to_github.ps1"
echo.
pause
