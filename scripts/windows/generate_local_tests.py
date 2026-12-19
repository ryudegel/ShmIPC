"""Generate cmd launchers from the common CI test plans, without running tests."""
import argparse
import os
from pathlib import Path
import re
import subprocess

ROOT = Path(__file__).resolve().parents[2]
DEFAULTS = dict(COAL_US="1000", SOFT_BP="35", PACE_Q="200", REP_SUBS="20",
                STAGE_SEC="5", ROUNDS="2", CYCLES="5", REST_MS="1000",
                RATES_13="100,1000,3000,5000,7000,10000,15000,20000,25000,30000,40000,50000,60000")


def read_plans(bash):
    # Only extract the run_case declarations/loops between the wrapper and
    # JSONL extraction. Replace run_case with an argument recorder.
    workflow = (ROOT / ".github/workflows/shmipc-ci.yml").read_text(encoding="utf-8")
    plans = {}
    for job, name in (("build-and-gate", "quick"), ("scale-and-coalesce", "scale"),
                      ("repeated-13stage", "regression"), ("full-matrix", "full_matrix")):
        block = workflow.split(f"\n  {job}:\n", 1)[1]
        block = re.split(r"\n  [a-z][a-z0-9-]*:\n", block, maxsplit=1)[0]
        start = block.index("          run_case() {")
        start = block.index("\n          }\n", start) + len("\n          }\n")
        end = block.index("          grep '^PERF_JSON '", start)
        body = "\n".join(line[10:] for line in block[start:end].splitlines())
        stub = "set -eu\nrun_case() { printf '%s\\0' \"$@\" __END_CASE__; }\n"
        result = subprocess.run([bash, "-c", stub + body], check=True, capture_output=True,
                                env=dict(os.environ, **DEFAULTS, BIN="shm_ring_test.exe"))
        cases = []
        for case in result.stdout.decode("utf-8").split("__END_CASE__\0"):
            args = case.strip("\0").split("\0")
            if args == [""]:
                continue
            if len(args) < 4 or args[1] != "shm_ring_test.exe" or args[2] != "--role":
                raise ValueError(f"Unexpected test command: {args}")
            if any(not re.fullmatch(r"[A-Za-z0-9_,.-]+", arg) for arg in args[2:]):
                raise ValueError(f"Unsupported cmd argument: {args[2:]}")
            cases.append(args[2:])
        if not cases:
            raise ValueError(f"Empty CI test plan: {job}")
        plans[name] = cases
    return plans


def write_cmd(path, content):
    # ASCII and CRLF are compatible with cmd.exe on non-English Windows.
    path.write_bytes(content.replace("\r\n", "\n").replace("\n", "\r\n").encode("ascii"))


RUNNER = r"""@echo off
setlocal EnableExtensions DisableDelayedExpansion
pushd "%~dp0" || exit /b 1
if not exist "shm_ring_test.exe" (
  echo ERROR: shm_ring_test.exe must be in the same folder.
  popd
  exit /b 1
)
set "MODE=%~1"
if defined MODE goto validate
echo ShmIPC local IPC benchmark
echo Q. Quick gates
echo S. Sustained full 13-stage matrix
echo B. Burst full 13-stage matrix
echo D. Duplex independent publisher tests
echo M. Mixed SHM/UDP tests
echo F. Full CI and full matrix (long)
choice /C QSBDMF /N /M "Choose a test: "
if errorlevel 6 set "MODE=full"
if errorlevel 5 if not defined MODE set "MODE=mixed"
if errorlevel 4 if not defined MODE set "MODE=duplex"
if errorlevel 3 if not defined MODE set "MODE=burst"
if errorlevel 2 if not defined MODE set "MODE=sustained"
if errorlevel 1 if not defined MODE set "MODE=quick"
:validate
for %%M in (quick sustained burst duplex mixed full smoke) do if /i "%MODE%"=="%%M" goto setup
echo Invalid mode. Use quick, sustained, burst, duplex, mixed, or full.
popd
exit /b 2
:setup
rem One suite at a time: concurrent tests would share IPC domains.
set "STAMP="
for /f "delims=" %%T in ('powershell -NoProfile -Command "Get-Date -Format yyyyMMdd_HHmmss_fff"') do set "STAMP=%%T"
if not defined STAMP set "STAMP=%RANDOM%_%RANDOM%"
set "SHMIPC_RESULT=%CD%\results\%STAMP%_%MODE%_%RANDOM%"
mkdir "%SHMIPC_RESULT%" || (popd & exit /b 1)
set "SHMIPC_LOG=%SHMIPC_RESULT%\perf.log"
set "SHMIPC_JSONL=%SHMIPC_RESULT%\perf.jsonl"
set /a FAILURES=0
set /a CASES=0
> "%SHMIPC_LOG%" echo ShmIPC local run: %MODE%
if exist "BUILD_INFO.txt" copy /y "BUILD_INFO.txt" "%SHMIPC_RESULT%\BUILD_INFO.txt" >nul
powershell -NoProfile -Command "$cpu=Get-CimInstance Win32_Processor; $os=Get-CimInstance Win32_OperatingSystem; $cs=Get-CimInstance Win32_ComputerSystem; [pscustomobject]@{CPU=($cpu.Name -join '; '); PhysicalCores=($cpu.NumberOfCores | Measure-Object -Sum).Sum; LogicalCores=($cpu.NumberOfLogicalProcessors | Measure-Object -Sum).Sum; RAMBytes=$cs.TotalPhysicalMemory; OS=$os.Caption; OSVersion=$os.Version; Architecture=$os.OSArchitecture} | ConvertTo-Json | Set-Content -LiteralPath (Join-Path $env:SHMIPC_RESULT 'system.json') -Encoding UTF8"
echo Results: "%SHMIPC_RESULT%"
echo Progress is displayed per case. Detailed output is written to perf.log.
call :suite_%MODE%
powershell -NoProfile -Command "$lines=@(Get-Content -LiteralPath $env:SHMIPC_LOG | Where-Object { $_.StartsWith('PERF_JSON ') } | ForEach-Object { $_.Substring(10) }); [IO.File]::WriteAllLines($env:SHMIPC_JSONL,[string[]]$lines,(New-Object Text.UTF8Encoding($false))); if ($lines.Count -eq 0) { exit 1 }"
if errorlevel 1 set /a FAILURES+=1
> "%SHMIPC_RESULT%\summary.txt" echo Cases: %CASES%  Failures: %FAILURES%
type "%SHMIPC_RESULT%\summary.txt"
echo Results: "%SHMIPC_RESULT%"
set "RC=0"
if not "%FAILURES%"=="0" set "RC=1"
if /i not "%~2"=="--no-pause" pause
popd
exit /b %RC%

:case
set /a CASES+=1
echo [%CASES%] %*
>> "%SHMIPC_LOG%" echo === %* ===
"shm_ring_test.exe" %* >> "%SHMIPC_LOG%" 2>&1
set "CASE_RC=%ERRORLEVEL%"
if not "%CASE_RC%"=="0" (
  set /a FAILURES+=1
  echo [FAIL] Exit code %CASE_RC%
  >> "%SHMIPC_LOG%" echo [CASE_FAILED] Exit code %CASE_RC% : %*
) else (
  echo [PASS]
)
exit /b 0

:suite_smoke
call :case --role bench --domain 11 --subs 2 --sizes 1400 --counts 1000 --rate 2000
exit /b 0
:suite_full
call :suite_quick
call :suite_scale
call :suite_regression
call :suite_full_matrix
exit /b 0
"""


def make_package(out, bash):
    plans = read_plans(bash)
    combined = plans["quick"] + plans["scale"] + plans["regression"] + plans["full_matrix"]
    plans["sustained"] = [args for args in plans["full_matrix"] if args[1] == "sustained"]
    plans["burst"] = [args for args in plans["full_matrix"] if args[1] == "burst-cycle"]
    plans["duplex"] = [args for args in combined if args[1] == "topology"]
    plans["mixed"] = [args for args in combined if args[1] == "mixed"]
    assert len(plans["sustained"]) == len(plans["burst"]) == 5
    out.mkdir(parents=True, exist_ok=True)
    runner = RUNNER + "\n"
    for mode, cases in plans.items():
        runner += f"\n:suite_{mode}\n"
        for args in cases:
            runner += "call :case " + " ".join(args) + "\n"
        runner += "exit /b 0\n"
        print(f"{mode}: {len(cases)} case commands")
    write_cmd(out / "run_test.txt", runner)
    for mode in ("quick", "sustained", "burst", "duplex", "mixed", "full"):
        write_cmd(out / f"run_{mode}_test.txt", f"""@echo off
if not exist "%~dp0run_test.bat" (
  echo Rename run_test.txt to run_test.bat first.
  pause
  exit /b 1
)
call "%~dp0run_test.bat" {mode}
exit /b %ERRORLEVEL%
""")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--output", type=Path, required=True)
    ap.add_argument("--bash", default="bash")
    opt = ap.parse_args()
    make_package(opt.output, opt.bash)
