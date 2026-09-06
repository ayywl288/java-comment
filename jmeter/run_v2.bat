@echo off
rem Keep this file ASCII-only: cmd parses batch files with the ANSI codepage,
rem multibyte comments break parsing. chcp 65001 below makes python UTF-8 output render.
chcp 65001 >nul
setlocal enabledelayedexpansion

REM ============================================================
REM  HMDianPing Stress Test v2 orchestrator (docs/6.stress_test_plan_v2.md)
REM  Order: A shop-read -> C null-attack -> B2 volume -> B1 limited
REM  Prereq: middleware up / app started with stress JVM args /
REM          python jmeter/setup_tokens.py already executed
REM ============================================================

set JMETER_HOME=%~dp0..\..\..\..\..\apache-jmeter-5.6.3
if not exist "%JMETER_HOME%\bin\jmeter.bat" (
    echo [ERROR] JMeter not found: %JMETER_HOME% - fix the path in run_v2.bat
    exit /b 1
)
set JMETER_BIN=%JMETER_HOME%\bin
set CSV_DIR=%~dp0
set REPORT_DIR=%~dp0reports
set HEAP=-Xms512m -Xmx1g
if not exist "%REPORT_DIR%" mkdir "%REPORT_DIR%"

echo.
echo [Phase 0] Health check http://localhost:8083 ...
curl -s -o nul -w "HTTP %%{http_code}" http://localhost:8083/shop/1
echo.
curl -s -o nul -w "HTTP %%{http_code}" -X POST -H "authorization: jmeter-1" http://localhost:8083/voucher-order/seckill/999999
echo.
echo Both lines must show HTTP 200. Second is the seckill end-to-end probe:
echo POST + test token, voucher 999999 does not exist, so the Lua check errors
echo and the request returns success=true with a stub orderId (the half message
echo is safely rolled back by broker check). 200 here proves the full chain works.
echo 401 means tokens missing: python setup_tokens.py
pause

echo.
echo ############################################################
echo # Phase A: hot shop query - warmup + 3 tiers, 120s each
echo ############################################################
call :run hmdp_shop v2_A_warm_100 100 30 10
call :run hmdp_shop v2_A1_100 100 120 30
call :run hmdp_shop v2_A2_500 500 120 30
call :run hmdp_shop v2_A3_1000 1000 120 30
echo [cooldown 60s]
timeout /t 60 /nobreak >nul

echo.
echo ############################################################
echo # Phase C: null-value penetration - 200 threads 60s
echo ############################################################
call :run hmdp_null_attack v2_C_null_200 200 60 10
echo [cooldown 60s]
timeout /t 60 /nobreak >nul

echo.
echo ############################################################
echo # Phase B2: volume capacity - 10k users, fresh 2x10000 stock per tier
echo ############################################################
for %%T in (100 500 1000) do (
    echo [B2-%%T] creating fresh vouchers...
    python "%CSV_DIR%reset_seckill.py" --stock 10000 --count 2
    if errorlevel 1 goto :fail
    echo [B2-%%T] starting order-count sampler for 300s in background
    start "counter" /min python "%CSV_DIR%count_orders.py" --duration 300 --quiet --out "%REPORT_DIR%\v2_B2_%%T_counts.csv"
    call :run hmdp_seckill v2_B2_%%T %%T 120 30
    echo.
    echo [B2-%%T] load finished. Wait until the count sampler curve flattens
    echo and the reconciliation window has passed - voucher age at least 16 min.
    echo Then press any key to run reconciliation checks...
    pause >nul
    python "%CSV_DIR%check_seckill.py" --jtl "%REPORT_DIR%\v2_B2_%%T.jtl"
    if errorlevel 1 goto :fail
)

echo.
echo ############################################################
echo # Phase B1: limited stock - 3 rounds, fresh 2x150 stock, 1000 threads 60s
echo ############################################################
for %%R in (1 2 3) do (
    echo [B1 round %%R] creating fresh vouchers...
    python "%CSV_DIR%reset_seckill.py" --stock 150 --count 2
    if errorlevel 1 goto :fail
    call :run hmdp_seckill v2_B1_r%%R 1000 60 10
    echo [B1 round %%R] cooldown 60s then reconcile...
    timeout /t 60 /nobreak >nul
    python "%CSV_DIR%check_seckill.py" --jtl "%REPORT_DIR%\v2_B1_r%%R.jtl"
    if errorlevel 1 goto :fail
)

echo.
echo ============================================================
echo  Stress test v2 finished. Reports: %REPORT_DIR%
echo  Next: gc.log per-window stats, then write docs/7 report
echo ============================================================
pause
exit /b 0

:run
REM %1=jmx name  %2=report prefix  %3=threads  %4=duration  %5=rampup
set JMX=%CSV_DIR%%1.jmx
set JTL=%REPORT_DIR%\%2.jtl
set HTML_DIR=%REPORT_DIR%\%2_html
if exist "%HTML_DIR%" rmdir /s /q "%HTML_DIR%"
echo.
echo ---- %2: threads=%~3 duration=%~4s rampup=%~5s ----
set JVM_ARGS=%HEAP%
"%JMETER_BIN%\jmeter.bat" -n -t "%JMX%" -l "%JTL%" -e -o "%HTML_DIR%" ^
  -Jthreads=%~3 -Jduration=%~4 -Jrampup=%~5 ^
  -Jcsvdir="%CSV_DIR%" -Jserver=localhost -Jport=8083 -f
if %ERRORLEVEL% NEQ 0 (
    echo [WARN] jmeter exit code = %ERRORLEVEL%
)
exit /b 0

:fail
echo.
echo [ABORT] reconciliation check FAILED - do NOT use this round in the report!
pause
exit /b 1
