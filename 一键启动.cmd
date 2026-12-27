@echo off
chcp 936 >nul
setlocal
set "PYTHONDONTWRITEBYTECODE=1"
title QMT 量化桥接引擎
cd /d "%~dp0"

REM ============================================================
REM  QMT 量化桥接引擎 —— 一键启动脚本（交互菜单，回车确认）
REM
REM  双击进入主菜单；也可带参数快速直达：
REM    一键启动.cmd run    启动引擎
REM    一键启动.cmd test   运行回归测试
REM    一键启动.cmd gen    重新生成两个 QMT 适配器
REM    一键启动.cmd check  模块导入自检
REM    一键启动.cmd pack   生成分享部署包
REM ============================================================

REM ---- 定位 Python：优先 IM_PYTHON，其次项目 .venv、Anaconda，最后 PATH 上的 python ----
set "PY="
if defined IM_PYTHON set "PY=%IM_PYTHON%"
if not defined PY if exist ".venv\Scripts\python.exe" set "PY=%CD%\.venv\Scripts\python.exe"
if not defined PY if exist "D:/anaconda3/python.exe" set "PY=D:/anaconda3/python.exe"
if not defined PY set "PY=python"

REM ---- 策略、行情及账户配置统一填写在 config_local.py ----

REM ---- 命令行参数快速入口（双击无参则进菜单）----
if /I "%~1"=="run"   goto :run_engine
if /I "%~1"=="test"  goto :run_test
if /I "%~1"=="gen"   goto :run_gen
if /I "%~1"=="check" goto :run_check
if /I "%~1"=="pack"  goto :run_pack

:menu
cls
echo.
echo ============================================================
echo   QMT 量化桥接引擎 —— 主菜单
echo ============================================================
echo   工作目录 : %CD%
echo   Python   : %PY%
echo   配置文件 : config_local.py
echo ------------------------------------------------------------
echo   [1] 启动引擎
echo   [2] 运行回归测试
echo   [3] 重新生成 QMT 适配器
echo   [4] 模块导入自检
echo   [5] 生成分享部署包
echo   [0] 退出
echo ============================================================
set "SEL="
set /p "SEL=   请输入选项 [1-5, 0退出] 后回车: "
if "%SEL%"=="1" goto :run_engine
if "%SEL%"=="2" goto :run_test
if "%SEL%"=="3" goto :run_gen
if "%SEL%"=="4" goto :run_check
if "%SEL%"=="5" goto :run_pack
if "%SEL%"=="0" goto :exit
if not defined SEL goto :menu
echo.
echo   [提示] 输入无效，请重新选择。
pause
goto :menu

REM ============ 启动引擎 ============
:run_engine
if not exist "engine.py" (
    echo [错误] 当前目录未找到 engine.py，请在本项目根目录运行本脚本。
    pause
    goto :menu
)
"%PY%" --version >nul 2>nul
if errorlevel 1 (
    echo [错误] 无法调用 Python：%PY%
    echo        请安装 Python 或设置环境变量 IM_PYTHON 指向你的解释器。
    pause
    goto :menu
)
if not exist "state" mkdir "state"

echo.
echo ============================================================
echo   启动前请确认两台 QMT 终端已分别贴入并运行：
echo     ^> qmt_adapter_stk.py    （股票账户）
echo     ^> qmt_adapter_opt.py    （期权账户）
echo   引擎将等待适配器共享内存就绪（最长 60 秒）。
echo   QMT 通道连接后，引擎会自动后台启动天勤行情适配器。
echo   连接成功后可在本窗口看到 TqSdk 行情通道已就绪。
echo   退出请按 Ctrl+C（引擎会安全落盘当前持仓状态）。
echo ============================================================
echo.

"%PY%" engine.py
set "RC=%errorlevel%"
echo.
echo 引擎已退出（退出码 %RC%）。
pause
goto :menu

REM ============ 运行回归测试 ============
:run_test
echo.
echo 运行回归测试中...
"%PY%" -m unittest discover -v
echo.
pause
goto :menu

REM ============ 重新生成适配器 ============
:run_gen
echo.
echo 重新生成 QMT 适配器中...
"%PY%" generate_adapters.py
echo.
pause
goto :menu

REM ============ 模块导入自检 ============
:run_check
echo.
echo 模块导入自检中...
"%PY%" -c "import engine, qmt_adapter_opt, qmt_adapter_stk; from etf_mom import recovery, shm_protocol, alerts; print('模块导入自检通过：engine / recovery / shm_protocol / alerts / qmt_adapter_stk / qmt_adapter_opt')"
echo.
pause
goto :menu

REM ============ 生成分享部署包 ============
:run_pack
"%PY%" -I -B etf_mom\deploy.py pack
set "RC=%errorlevel%"
if /I "%~1"=="pack" exit /b %RC%
pause
goto :menu

REM ============ 退出 ============
:exit
endlocal
exit /b 0
