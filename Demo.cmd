@echo off
setlocal
cd /d "%~dp0"
set "PYTHONUTF8=1"
set "PYTHONNOUSERSITE=1"
"%USERPROFILE%\anaconda3\envs\spark-big-data\python.exe" -u windows\run.py demo
if errorlevel 1 (
  echo Please check the logs in %LOCALAPPDATA%\QuakeSpark
  if not "%~1"=="--quiet" pause
  exit /b 1
)
if not "%~1"=="--quiet" pause
