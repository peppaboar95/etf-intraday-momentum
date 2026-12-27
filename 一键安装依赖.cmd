@echo off
chcp 936 >nul
setlocal
cd /d "%~dp0" || exit /b 1
set "PY=%IM_PYTHON%"
if exist ".venv\Scripts\python.exe" set "PY=%CD%\.venv\Scripts\python.exe"
if defined PY goto :install
where py.exe >nul 2>&1
if not errorlevel 1 (
    py -3.13 -I -B etf_mom\deploy.py install
    goto :finish
)
set "PY=python"
if exist "D:\anaconda3\python.exe" set "PY=D:\anaconda3\python.exe"

:install
"%PY%" -I -B etf_mom\deploy.py install
:finish
set "RC=%errorlevel%"
if not "%RC%"=="0" echo [错误] 安装失败，请检查 64 位 Python 3.13、网络及上方提示。
if /I not "%~1"=="--no-pause" pause
exit /b %RC%
