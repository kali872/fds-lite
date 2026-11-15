@echo off
setlocal
set "BASE_URL=http://localhost:18080"
if not "%~1"=="" set "BASE_URL=%~1"

powershell.exe -NoLogo -NoProfile -ExecutionPolicy Bypass -File "%~dp0dashboard-cli.ps1" -BaseUrl "%BASE_URL%"
exit /b %ERRORLEVEL%
