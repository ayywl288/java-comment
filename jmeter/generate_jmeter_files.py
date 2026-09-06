#!/usr/bin/env python3
"""生成黑马点评压测所需的全部 JMeter 文件（JMX + CSV + run_all.bat）"""
import os
import sys

# Windows GBK 终端兼容：强制 stdout 使用 UTF-8
if sys.platform == "win32":
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")

JMETER_DIR = os.path.dirname(os.path.abspath(__file__))

# ============================================================
# 1. 生成 CSV 数据文件
# ============================================================

# seckill_ids.csv — 秒杀优惠券 ID 列表
with open(os.path.join(JMETER_DIR, "seckill_ids.csv"), "w") as f:
    f.write("voucherId\n10\n11\n")
print("✓ seckill_ids.csv (2 行)")

# null_shop_ids.csv — 不存在的商铺 ID（测试缓存穿透防御）
with open(os.path.join(JMETER_DIR, "null_shop_ids.csv"), "w") as f:
    f.write("shopId\n")
    for sid in [-1, -2, -99, 0, 9999, 100000]:
        f.write(f"{sid}\n")
print("✓ null_shop_ids.csv (6 行)")

# ============================================================
# 2. JMX XML Builder — 模块化拼接
# ============================================================

def _escape_cb(s):
    """避免 Python format() 把 JMeter 的 ${} 变量和 JMX 的 {} 结构吃掉"""
    return s.replace("{", "{{").replace("}", "}}")

JMX_HEAD = """<?xml version="1.0" encoding="UTF-8"?>
<jmeterTestPlan version="1.2" properties="5.0" jmeter="5.6.3">
  <hashTree>
"""

TPLAN = """    <TestPlan guiclass="TestPlanGui" testclass="TestPlan" testname="{testname}" enabled="true">
      <stringProp name="TestPlan.comments">{comment}</stringProp>
      <boolProp name="TestPlan.functional_mode">false</boolProp>
      <boolProp name="TestPlan.tearDown_on_shutdown">true</boolProp>
      <boolProp name="TestPlan.serialize_threadgroups">false</boolProp>
      <elementProp name="TestPlan.user_defined_variables" elementType="Arguments"
        guiclass="ArgumentsPanel" testclass="Arguments" testname="User Defined Variables" enabled="true">
        <collectionProp name="Arguments.arguments">
          <elementProp name="threads" elementType="Argument">
            <stringProp name="Argument.name">threads</stringProp>
            <stringProp name="Argument.value">${{__P(threads,{default_threads})}}</stringProp>
            <stringProp name="Argument.metadata">=</stringProp>
          </elementProp>
          <elementProp name="duration" elementType="Argument">
            <stringProp name="Argument.name">duration</stringProp>
            <stringProp name="Argument.value">${{__P(duration,{default_duration})}}</stringProp>
            <stringProp name="Argument.metadata">=</stringProp>
          </elementProp>
          <elementProp name="rampup" elementType="Argument">
            <stringProp name="Argument.name">rampup</stringProp>
            <stringProp name="Argument.value">${{__P(rampup,{default_rampup})}}</stringProp>
            <stringProp name="Argument.metadata">=</stringProp>
          </elementProp>
          <elementProp name="server" elementType="Argument">
            <stringProp name="Argument.name">server</stringProp>
            <stringProp name="Argument.value">${{__P(server,localhost)}}</stringProp>
            <stringProp name="Argument.metadata">=</stringProp>
          </elementProp>
          <elementProp name="port" elementType="Argument">
            <stringProp name="Argument.name">port</stringProp>
            <stringProp name="Argument.value">${{__P(port,8083)}}</stringProp>
            <stringProp name="Argument.metadata">=</stringProp>
          </elementProp>
          <elementProp name="csvdir" elementType="Argument">
            <stringProp name="Argument.name">csvdir</stringProp>
            <stringProp name="Argument.value">${{__P(csvdir,.)}}</stringProp>
            <stringProp name="Argument.metadata">=</stringProp>
          </elementProp>
        </collectionProp>
      </elementProp>
    </TestPlan>
    <hashTree>
"""

THREAD_GROUP = """      <ThreadGroup guiclass="ThreadGroupGui" testclass="ThreadGroup" testname="Thread Group" enabled="true">
        <stringProp name="ThreadGroup.on_sample_error">continue</stringProp>
        <elementProp name="ThreadGroup.main_controller" elementType="LoopController"
          guiclass="LoopControlPanel" testclass="LoopController" testname="Loop Controller" enabled="true">
          <stringProp name="LoopController.loops">-1</stringProp>
          <boolProp name="LoopController.continue_forever">false</boolProp>
        </elementProp>
        <stringProp name="ThreadGroup.num_threads">${{threads}}</stringProp>
        <stringProp name="ThreadGroup.ramp_time">${{rampup}}</stringProp>
        <boolProp name="ThreadGroup.scheduler">true</boolProp>
        <stringProp name="ThreadGroup.duration">${{duration}}</stringProp>
        <stringProp name="ThreadGroup.delay">0</stringProp>
      </ThreadGroup>
      <hashTree>
"""

CSV_TOKEN = """        <!-- CSV Data Set: User Tokens -->
        <CSVDataSet guiclass="TestBeanGUI" testclass="CSVDataSet" testname="CSV Token Data" enabled="true">
          <stringProp name="filename">${{csvdir}}/jmeter_tokens.csv</stringProp>
          <stringProp name="fileEncoding">UTF-8</stringProp>
          <stringProp name="variableNames">token,userId</stringProp>
          <boolProp name="ignoreFirstLine">true</boolProp>
          <stringProp name="delimiter">,</stringProp>
          <boolProp name="quotedData">false</boolProp>
          <boolProp name="recycle">true</boolProp>
          <boolProp name="stopThread">false</boolProp>
          <stringProp name="shareMode">shareMode.all</stringProp>
        </CSVDataSet>
        <hashTree/>
"""

CSV_IDS_TPL = """        <!-- CSV Data Set: {csv_desc} -->
        <CSVDataSet guiclass="TestBeanGUI" testclass="CSVDataSet" testname="CSV {csv_desc} Data" enabled="true">
          <stringProp name="filename">${{csvdir}}/{csv_file}</stringProp>
          <stringProp name="fileEncoding">UTF-8</stringProp>
          <stringProp name="variableNames">{var_names}</stringProp>
          <boolProp name="ignoreFirstLine">true</boolProp>
          <stringProp name="delimiter">,</stringProp>
          <boolProp name="quotedData">false</boolProp>
          <boolProp name="recycle">true</boolProp>
          <boolProp name="stopThread">false</boolProp>
          <stringProp name="shareMode">shareMode.all</stringProp>
        </CSVDataSet>
        <hashTree/>
"""

HTTP_DEFAULTS = """        <!-- HTTP Request Defaults -->
        <ConfigTestElement guiclass="HttpDefaultsGui" testclass="ConfigTestElement" testname="HTTP Request Defaults" enabled="true">
          <elementProp name="HTTPsampler.Arguments" elementType="Arguments"
            guiclass="HTTPArgumentsPanel" testclass="Arguments" testname="User Defined Variables" enabled="true">
            <collectionProp name="Arguments.arguments"/>
          </elementProp>
          <stringProp name="HTTPSampler.domain">${{server}}</stringProp>
          <stringProp name="HTTPSampler.port">${{port}}</stringProp>
          <stringProp name="HTTPSampler.protocol">http</stringProp>
          <stringProp name="HTTPSampler.implementation">HttpClient4</stringProp>
          <stringProp name="HTTPSampler.connect_timeout">3000</stringProp>
          <stringProp name="HTTPSampler.response_timeout">30000</stringProp>
        </ConfigTestElement>
        <hashTree/>
        <!-- HTTP Header Manager -->
        <HeaderManager guiclass="HeaderPanel" testclass="HeaderManager" testname="HTTP Header Manager" enabled="true">
          <collectionProp name="HeaderManager.headers">
            <elementProp name="" elementType="Header">
              <stringProp name="Header.name">authorization</stringProp>
              <stringProp name="Header.value">${{token}}</stringProp>
            </elementProp>
            <elementProp name="" elementType="Header">
              <stringProp name="Header.name">Content-Type</stringProp>
              <stringProp name="Header.value">application/json</stringProp>
            </elementProp>
          </collectionProp>
        </HeaderManager>
        <hashTree/>
"""

HTTP_REQ_HEAD = """        <!-- {req_desc} -->
        <HTTPSamplerProxy guiclass="HttpTestSampleGui" testclass="HTTPSamplerProxy" testname="{req_name}" enabled="true">
          <elementProp name="HTTPsampler.Arguments" elementType="Arguments"
            guiclass="HTTPArgumentsPanel" testclass="Arguments" testname="User Defined Variables" enabled="true">
            <collectionProp name="Arguments.arguments"/>
          </elementProp>
          <stringProp name="HTTPSampler.domain"></stringProp>
          <stringProp name="HTTPSampler.port"></stringProp>
          <stringProp name="HTTPSampler.protocol"></stringProp>
          <stringProp name="HTTPSampler.method">{method}</stringProp>
          <stringProp name="HTTPSampler.path">{path}</stringProp>
          <boolProp name="HTTPSampler.follow_redirects">true</boolProp>
          <boolProp name="HTTPSampler.auto_redirects">false</boolProp>
          <boolProp name="HTTPSampler.use_keepalive">true</boolProp>
        </HTTPSamplerProxy>
        <hashTree>
"""

HTTP_REQ_TAIL = """        </hashTree>
"""

LISTENER = """        <!-- Summary Report Listener -->
        <ResultCollector guiclass="SummaryReport" testclass="ResultCollector" testname="Summary Report" enabled="true">
          <boolProp name="ResultCollector.error_logging">false</boolProp>
          <objProp>
            <name>saveConfig</name>
            <value class="SampleSaveConfiguration">
              <time>true</time>
              <latency>true</latency>
              <timestamp>true</timestamp>
              <success>true</success>
              <label>true</label>
              <code>true</code>
              <message>true</message>
              <threadName>true</threadName>
              <dataType>true</dataType>
              <encoding>false</encoding>
              <assertions>true</assertions>
              <subresults>true</subresults>
              <responseData>false</responseData>
              <samplerData>false</samplerData>
              <xml>false</xml>
              <fieldNames>true</fieldNames>
              <responseHeaders>false</responseHeaders>
              <requestHeaders>false</requestHeaders>
              <responseDataOnError>false</responseDataOnError>
              <saveAssertionResultsFailureMessage>true</saveAssertionResultsFailureMessage>
              <assertionsResultsToSave>0</assertionsResultsToSave>
              <bytes>true</bytes>
            </value>
          </objProp>
          <stringProp name="filename"></stringProp>
        </ResultCollector>
        <hashTree/>
"""

JMX_TAIL = """      </hashTree>
    </hashTree>
  </hashTree>
</jmeterTestPlan>"""


def json_assert(name, json_path, expected, expect_null, invert):
    return """          <JSONPathAssertion guiclass="JSONPathAssertionGui" testclass="JSONPathAssertion" testname="{name}" enabled="true">
            <stringProp name="JSON_PATH">{json_path}</stringProp>
            <stringProp name="EXPECTED_VALUE">{expected}</stringProp>
            <boolProp name="JSONVALIDATION">true</boolProp>
            <boolProp name="EXPECT_NULL">{expect_null}</boolProp>
            <boolProp name="INVERT">{invert}</boolProp>
            <boolProp name="ISREGEX">false</boolProp>
          </JSONPathAssertion>
          <hashTree/>
""".format(name=name, json_path=json_path, expected=expected, expect_null=str(expect_null).lower(), invert=str(invert).lower())


# HTTP 200 断言（秒杀 v2：success=false 是合法业务拒绝，不能算 JMeter 错误）
RESPONSE_ASSERT_200 = """          <ResponseAssertion guiclass="AssertionGui" testclass="ResponseAssertion" testname="RA:HTTP-200" enabled="true">
            <collectionProp name="Assertion.test_strings">
              <stringProp name="0">200</stringProp>
            </collectionProp>
            <stringProp name="Assertion.custom_message"></stringProp>
            <stringProp name="Assertion.test_field">assertion_response_code</stringProp>
            <boolProp name="Assertion.assume_success">false</boolProp>
            <intProp name="Assertion.test_type">8</intProp>
          </ResponseAssertion>
          <hashTree/>
"""

# 按业务结果改写样本标签：HTML 报告自动分组 Seckill-OK（真单）/ Seckill-Reject（合法拒绝）
JSR223_LABEL_BY_SUCCESS = """          <JSR223PostProcessor guiclass="TestBeanGUI" testclass="JSR223PostProcessor" testname="Label by business success" enabled="true">
            <stringProp name="scriptLanguage">groovy</stringProp>
            <stringProp name="scriptFile"></stringProp>
            <stringProp name="script">
import groovy.json.JsonSlurper
try {{
    def json = new JsonSlurper().parse(prev.getResponseData())
    prev.setSampleLabel(json.success ? "Seckill-OK" : "Seckill-Reject")
}} catch (Exception e) {{
    prev.setSampleLabel("Seckill-Error")
}}
</stringProp>
            <stringProp name="cacheKey"></stringProp>
          </JSR223PostProcessor>
          <hashTree/>
"""


def build_jmx(testname, comment, default_threads, default_duration, default_rampup,
              csv_desc, csv_file, var_names, req_desc, req_name, method, path, assertions):
    """组装完整的 JMX 文件"""
    tplan = TPLAN.format(
        testname=testname, comment=comment,
        default_threads=default_threads, default_duration=default_duration, default_rampup=default_rampup
    )
    csv_ids = CSV_IDS_TPL.format(csv_desc=csv_desc, csv_file=csv_file, var_names=var_names)
    http_req = HTTP_REQ_HEAD.format(req_desc=req_desc, req_name=req_name, method=method, path=path)

    jmx = (JMX_HEAD + tplan + THREAD_GROUP + CSV_TOKEN + csv_ids +
           HTTP_DEFAULTS + http_req + assertions + HTTP_REQ_TAIL + LISTENER + JMX_TAIL)
    return jmx


# ============================================================
# 3. 场景 A: 秒杀下单
# ============================================================
def build_seckill():
    # 压测 v2：仅校验 HTTP 200 + 按业务结果分组样本（旧版 success=true 断言会把拒绝路径算错）
    assertions = RESPONSE_ASSERT_200 + JSR223_LABEL_BY_SUCCESS
    jmx = build_jmx(
        testname="HMDianPing - Seckill Order",
        comment="秒杀下单链路压测: RocketMQ事务消息削峰 + Redisson锁 + 三层幂等屏障",
        default_threads="100", default_duration="60", default_rampup="10",
        csv_desc="Voucher IDs", csv_file="seckill_ids.csv", var_names="voucherId",
        req_desc="秒杀下单 POST /voucher-order/seckill/{voucherId}",
        req_name="Seckill Order",
        method="POST",
        path="/voucher-order/seckill/${voucherId}",
        assertions=assertions
    )
    with open(os.path.join(JMETER_DIR, "hmdp_seckill.jmx"), "w", encoding="utf-8") as f:
        f.write(jmx)
    print("✓ hmdp_seckill.jmx")


# ============================================================
# 4. 场景 B: 热点商铺查询
# ============================================================
def build_shop():
    assertions = (
        json_assert("JP:success=true", "$.success", "true", False, False) +
        json_assert("JP:data-not-null", "$.data", "", False, False)
    )
    jmx = build_jmx(
        testname="HMDianPing - Hot Shop Query",
        comment="热点商铺查询链路压测: Caffeine(L1)+Redis(L2)+MySQL(L3) 多级缓存命中率",
        default_threads="100", default_duration="60", default_rampup="10",
        csv_desc="Shop IDs", csv_file="shop_ids.csv", var_names="shopId",
        req_desc="热点商铺查询 GET /shop/{shopId}",
        req_name="Hot Shop Query",
        method="GET",
        path="/shop/${shopId}",
        assertions=assertions
    )
    with open(os.path.join(JMETER_DIR, "hmdp_shop.jmx"), "w", encoding="utf-8") as f:
        f.write(jmx)
    print("✓ hmdp_shop.jmx")


# ============================================================
# 5. 场景 C: 空值穿透攻击
# ============================================================
def build_null_attack():
    assertions = (
        json_assert("JP:success=true", "$.success", "true", False, False) +
        json_assert("JP:data-is-null", "$.data", "", True, False)
    )
    jmx = build_jmx(
        testname="HMDianPing - Null Value Attack",
        comment="缓存穿透攻击压测: 验证空值缓存哨兵防穿透效果",
        default_threads="100", default_duration="30", default_rampup="5",
        csv_desc="Null Shop IDs", csv_file="null_shop_ids.csv", var_names="shopId",
        req_desc="空值穿透攻击 GET /shop/{shopId}",
        req_name="Null Value Attack",
        method="GET",
        path="/shop/${shopId}",
        assertions=assertions
    )
    with open(os.path.join(JMETER_DIR, "hmdp_null_attack.jmx"), "w", encoding="utf-8") as f:
        f.write(jmx)
    print("✓ hmdp_null_attack.jmx")


# ============================================================
# 6. run_all.bat — Windows 批处理，CLI 无头压测
# ============================================================
RUN_BAT = r"""@echo off
chcp 65001 >nul
setlocal enabledelayedexpansion

REM ============================================================
REM  黑马点评 三段式阶梯压测 (JMeter CLI 无头模式)
REM  目标: localhost:8083
REM  报告: %~dp0reports\
REM ============================================================

REM ---- 修改为你的 JMeter 安装路径 ----
set JMETER_HOME=%~dp0..\..\..\..\..\apache-jmeter-5.6.3
if not exist "%JMETER_HOME%\bin\jmeter.bat" (
    echo [WARN] 默认 JMeter 路径不存在，尝试自动查找...
    for /f "delims=" %%i in ('where jmeter 2^>nul') do set "JMETER_BIN=%%~dpi"
    if defined JMETER_BIN (
        set "JMETER_HOME=!JMETER_BIN!.."
        echo 自动定位: !JMETER_HOME!
    )
)
if not exist "%JMETER_HOME%\bin\jmeter.bat" (
    echo [ERROR] 找不到 JMeter！请修改脚本中的 JMETER_HOME 变量
    echo         当前值: %JMETER_HOME%
    exit /b 1
)

set JMETER_BIN=%JMETER_HOME%\bin
set CSV_DIR=%~dp0
set REPORT_DIR=%~dp0reports

if not exist "%REPORT_DIR%" mkdir "%REPORT_DIR%"

REM JMeter 自身 JVM 堆设置（1000 并发默认堆必 OOM）
set HEAP=-Xms512m -Xmx1g

echo.
echo ============================================================
echo  黑马点评 科学压测
echo  JMeter: %JMETER_HOME%
echo  HEAP:   %HEAP%
echo  Target: localhost:8083
echo ============================================================

REM ============================================================
REM 场景A: 秒杀下单 (100 -> 500 -> 1000)
REM ============================================================
echo.
echo ############################################################
echo # 场景A: 秒杀下单链路
echo ############################################################
echo [A1/3] 基准验证: 100 threads / 60s / ramp-up 10s
call :run hmdp_seckill seckill_100 100 60 10
echo [A2/3] 中高并发: 500 threads / 120s / ramp-up 30s
call :run hmdp_seckill seckill_500 500 120 30
echo [A3/3] 极限碰撞: 1000 threads / 180s / ramp-up 60s
call :run hmdp_seckill seckill_1000 1000 180 60

REM ============================================================
REM 场景B: 热点商铺查询 (100 -> 500 -> 1000)
REM ============================================================
echo.
echo ############################################################
echo # 场景B: 热点商铺查询链路
echo ############################################################
echo [B1/3] 基准验证: 100 threads / 60s / ramp-up 10s
call :run hmdp_shop shop_100 100 60 10
echo [B2/3] 中高并发: 500 threads / 120s / ramp-up 30s
call :run hmdp_shop shop_500 500 120 30
echo [B3/3] 极限碰撞: 1000 threads / 180s / ramp-up 60s
call :run hmdp_shop shop_1000 1000 180 60

REM ============================================================
REM 场景C: 空值穿透攻击
REM ============================================================
echo.
echo ############################################################
echo # 场景C: 缓存穿透攻击
echo ############################################################
echo [C1/1] 空值攻击: 200 threads / 60s / ramp-up 10s
call :run hmdp_null_attack null_attack 200 60 10

echo.
echo ============================================================
echo  压测全部完成!
echo  报告目录: %REPORT_DIR%
echo ============================================================
echo.
echo  HTML 报告:
dir /b /ad "%REPORT_DIR%\*_html" 2>nul
echo.
echo  JTL 原始数据:
dir /b "%REPORT_DIR%\*.jtl" 2>nul
echo.
echo  用以下命令查看 HTML 报告:
echo    explorer %REPORT_DIR%\seckill_100_html\index.html
echo ============================================================
pause
exit /b 0

:run
REM %1=jmx名(无.jmx后缀)  %2=报告前缀  %3=threads  %4=duration(秒)  %5=rampup(秒)
set JMX=%CSV_DIR%\%1.jmx
set JTL=%REPORT_DIR%\%2.jtl
set HTML_DIR=%REPORT_DIR%\%2_html

echo.
echo ----------------------------------------
echo  场景: %2  threads=%~3  duration=%~4s  rampup=%~5s
echo ----------------------------------------

REM 删旧 HTML 目录（JMeter 要求输出目录不存在或为空）
if exist "%HTML_DIR%" rmdir /s /q "%HTML_DIR%"

REM ===== JMeter CLI 核心命令 =====
set JVM_ARGS=%HEAP%
"%JMETER_BIN%\jmeter.bat" -n ^
  -t "%JMX%" ^
  -l "%JTL%" ^
  -e ^
  -o "%HTML_DIR%" ^
  -Jthreads=%~3 ^
  -Jduration=%~4 ^
  -Jrampup=%~5 ^
  -Jcsvdir="%CSV_DIR%" ^
  -Jserver=localhost ^
  -Jport=8083 ^
  -f

if %ERRORLEVEL% NEQ 0 (
    echo [WARN] jmeter exit code = %ERRORLEVEL%
) else (
    echo [OK] JTL -> %JTL%
    echo [OK] HTML -> %HTML_DIR%\index.html
)
exit /b 0
"""


def build_run_bat():
    with open(os.path.join(JMETER_DIR, "run_all.bat"), "w", encoding="utf-8") as f:
        f.write(RUN_BAT)
    print("✓ run_all.bat")


# ============================================================
# Main
# ============================================================
if __name__ == "__main__":
    build_seckill()
    build_shop()
    build_null_attack()
    build_run_bat()

    print("\n===== 生成完毕 =====")
    print("必需文件清单:")
    print("  CSV: jmeter_tokens.csv  (setup_tokens.py 生成)")
    print("  CSV: shop_ids.csv        (generate_jmeter_files.py 生成)")
    print("  CSV: seckill_ids.csv     (generate_jmeter_files.py 生成)")
    print("  CSV: null_shop_ids.csv   (generate_jmeter_files.py 生成)")
    print("  JMX: hmdp_seckill.jmx")
    print("  JMX: hmdp_shop.jmx")
    print("  JMX: hmdp_null_attack.jmx")
    print("  BAT: run_all.bat")
    print("\n用法:")
    print("  1. 修改 run_all.bat 中的 JMETER_HOME 为你的 JMeter 实际安装路径")
    print("  2. 启动 Spring Boot 应用 (port 8083)")
    print("  3. 双击 run_all.bat 或在终端执行")
    print("  4. 压测完成后查看 reports/ 目录下的 HTML 报告")
