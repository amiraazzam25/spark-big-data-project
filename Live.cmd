@echo off
setlocal
cd /d "%~dp0"
set "PYTHONUTF8=1"
set "PYTHONNOUSERSITE=1"
"%USERPROFILE%\anaconda3\envs\spark-big-data\python.exe" -u windows\run.py live
if errorlevel 1 (
  echo Please check the logs in %LOCALAPPDATA%\QuakeSpark
  if not "%~1"=="--quiet" pause
  exit /b 1
)
if not "%~1"=="--quiet" start "" http://127.0.0.1:8765/
if not "%~1"=="--quiet" pause
