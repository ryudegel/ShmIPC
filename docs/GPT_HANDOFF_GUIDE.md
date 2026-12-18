# GPT 실행 인계 가이드 (ShmIPC v3.2 Actions 수행 및 결과 정리)

모든 소스 코드·헤더·13단계 반복 시험·Windows 다중 구독자 Job·교차 스윕 CI 워크플로우(`.github/workflows/shmipc-ci.yml`)·자동 집계 스크립트(`scripts/summarize_perf.py`)가 준비되어 있습니다.
GPT는 **① 파일 반영 & 커밋/푸시**, **② GitHub Actions 실행/모니터링**, **③ `PERF_JSON` 기반 전후(v3.1 vs v3.2) 비교 보고서 작성**만 수행하면 됩니다.

---

## 1. GPT 프롬프트 ① — v3.2 패치 반영, 커밋/푸시 및 GitHub Actions 실행

```text
[작업 요청: ShmIPC v3.2 패치 반영, 커밋/푸시 및 GitHub Actions 실행]

대상 저장소: https://github.com/ryudegel/ShmIPC (브랜치: main, 기존 커밋 이력 유지, 강제 푸시 금지)
적용 패키지: ShmIPC_v3_2_github_ready.zip (압축 해제된 ShmIPC/ 폴더 전체를 저장소 루트에 그대로 반영)

수행 절차:
1. 반영 후 git status / git diff --stat을 확인하고, 퍼블릭 저장소에 내부 프로젝트 약어나 민감 용어가 0건인지 전수 검색해줘.
2. 아래 커밋 메시지로 커밋하고 origin/main에 일반 push(강제 푸시 금지)해줘:

perf: v3.2 zero-spin pacing, atomic Soft/Hard BP 35%, 1ms coalesce & Windows 20-sub CI

- Replace Linux yield-spin pacing above 7k msg/s with clock_nanosleep(TIMER_ABSTIME) + --pace-quantum-us 200
- Finish sustained stages on exact target_count instead of 10.000s wall-clock cutoff and emit pub_cpu_pct/sub_cpu_pct/all_sub_ms/rate_met/bins
- Make IpcRingBridge last_bp_topic_/last_bp_safe_head_ atomic with min(soft,hard) clamping; tune defaults to coalesce=1000us, soft_bp=35%
- Add optional --bp-soft-grace-ms, --warmup-cycles, and per-cycle burst_run PERF_JSON records (gap_ms, pub/sub CPU%)
- Add Windows MSVC 20-sub scale job (scale-windows-msvc), cross-scale coalescing sweep, slow-sub A/B, and 60s same-process soak in CI
- Update scripts/summarize_perf.py for v3.2 CPU split, RateMet, C1(ms), and soft_grace_ms fields

3. push로 시작된 GitHub Actions("ShmIPC Build, Mixed & 13-Stage Perf CI")의 Run URL, Run ID, 전체 Job(build-and-gate 4개 환경, scale-windows-msvc, scale-and-coalesce-linux, repeated-13stage-linux) 완료 여부를 확인해줘.
```

---

## 2. GPT 프롬프트 ② — GitHub Actions 결과 수집 및 v3.1 vs v3.2 비교 보고서 작성

```text
[작업 요청: ShmIPC v3.2 GitHub Actions 시험 결과 분석 및 v3.1(Run 50229705310) 비교 리포트]

입력: GitHub Actions Run URL 또는 다운로드한 아티팩트(gate-logs-*, shmipc-scale-windows-logs, shmipc-scale-coalesce-logs, shmipc-13stage-repeated-logs)
규칙:
- 모든 수치는 로그의 `PERF_JSON` 실측값만 근거로 작성하고, 확인된 사실과 추정 원인을 구분할 것.
- 프로젝트 명칭은 "ShmIPC"만 사용할 것.
- `python3 scripts/summarize_perf.py <jsonl 파일들>` 결과를 기본 표로 활용하고, `burst_run`과 `burst_cycle`은 이중 합산하지 말 것.

다음 목차로 최종 보고서를 작성해줘:
1. 실행 개요 (커밋 SHA, Run URL, 7개 Job PASS/FAIL 현황, 총 검증 건수)
2. 4개 빌드 환경 Gate 비교 (Windows MSVC `/EHsc /W4 /WX` 통과 및 Direct/Async/Mixed/Chaos/Idle 수치)
3. [신규] Windows MSVC 20-Sub Scale & Mixed 결과 (5k/10k Direct vs Async/25k/Burst 25k/Mixed 10+4+4)
4. Linux 페이서 스핀 제거 효과 (v3.1 Run 50229705310 대비 7k~60k/s CPU% 하락폭 및 Pub/Sub CPU 분리)
5. 교차 Coalescing 스윕(20/40/80/100 Subs × 500/1000/2000us) 및 최적 기본값 판정
6. Burst Soft BP A/B(0/25/35%) 및 Slow Consumer Isolation A/B(25%/35%/35%+150ms) 비교
7. 13단계 sustained(`rate_met` 100% 달성 여부, 1s P99 변동) 및 13단계 burst-cycle(`--warmup-cycles 1` 이후 Cycle 1 편향 완화 여부, 휴지 CPU%)
8. 동일 프로세스 60s Soak 결과(PSS 드리프트, 누적 지연) 및 종합 권고사항
```
