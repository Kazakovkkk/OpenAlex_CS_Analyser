@echo off
setlocal
set "OPENALEX_LAUNCH_ROOT=%~dp0."
powershell.exe -NoProfile -ExecutionPolicy Bypass -Command "& ([ScriptBlock]::Create([IO.File]::ReadAllText((Join-Path $env:OPENALEX_LAUNCH_ROOT 'launch.ps1'))))"
exit /b %errorlevel%
