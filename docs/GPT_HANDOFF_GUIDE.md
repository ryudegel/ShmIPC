# GPT 실행 인계 가이드 (Actions 원클릭 수행 및 자동 결과 정리)

코드·CMake·13단계 반복 시험·GitHub Actions 워크플로우(`.github/workflows/shmipc-ci.yml`)·자동 집계 스크립트(`scripts/summarize_perf.py`)가 모두 준비되어 있습니다.
GPT는 별도 코드 재작성 없이 **① 파일 덮어쓰기 & 커밋/푸시**, **② GitHub Actions 실행/모니터링**, **③ 결과 아티팩트 기반 보고서 정리**만 수행하면 됩니다.

---

## 1. GPT 프롬프트 ① — 패치 적용, 커밋/푸시 및 GitHub Actions 실행

```text
[작업 요청: ShmIPC v3.1 패치 반영, 커밋/푸시 및 GitHub Actions 실행]

대상 저장소: https://github.com/ryudegel/ShmIPC (브랜치: main, 기존 커밋 이력 유지, 강제 푸시 금지)
적용할 패키지: ShmIPC_v3_1_github_ready.zip (압축 해제된 ShmIPC/ 파일들을 저장소 루트에 그대로 반영)

수행 절차:
1. 압축 해제된 ShmIPC/ 파일들을 저장소에 반영하고 git status / git diff --stat을 확인해줘.
2. 퍼블릭 저장소 보안 확인: 내부 프로젝트 약어나 민감 용어가 0건인지 전수 검색해 확인해줘.
3. 아래 커밋 메시지로 커밋하고 origin/main에 일반 push(강제 푸시 금지)해줘:

feat: v3.1 MSVC /EHsc fix, 2-tier Soft/Hard BP, 13-stage sustained/burst-cycle & CI matrix

- Fix Windows MSVC C4530/C2220 by adding target-scoped /EHsc and strict warning options in CMakeLists.txt
- Add MSVC C4324 pragma guards for alignas(64) SHM/queue structures without changing 34.6MB SHM layout
- Add 2-tier Soft(25%)/Hard(80%) topic-scoped bounded backpressure to reduce Burst tail latency while preserving 0% loss
- Add --role sustained (13-stage 100..60000 msg/s continuous test with 1s P99 drift & PSS tracking)
- Add --role burst-cycle (13-stage 100..60000 periodic burst + 1s rest test with cold-wake P99 & rest CPU% tracking)
- Add multi-publisher (--pubs) and slow-consumer isolation (--slow-subs/--stall-ms) support plus bp_waits in PERF_JSON
- Add fail-safe GitHub Actions workflow (.github/workflows/shmipc-ci.yml) and scripts/summarize_perf.py

4. push로 자동 시작된 GitHub Actions 워크플로우("ShmIPC Build, Mixed & 13-Stage Perf CI")의 Run URL과 Run ID를 확인해줘.
   (필요 시 workflow_dispatch로 repeated_subs=all 또는 1/20/40/80/100, sustained_stage_sec=10, burst_cycles=10 등 장시간 반복 실행도 트리거 가능)
5. 모든 Job(build-and-gate 4개 환경, scale-and-coalesce-linux, repeated-13stage-linux)이 완료될 때까지 상태를 확인하고 알려줘.
```

---

## 2. GPT 프롬프트 ② — GitHub Actions 결과 수집 및 최종 시험 보고서 정리

GitHub Actions 완료 후, Actions Run URL 또는 다운로드한 아티팩트(`gate-logs-*`, `shmipc-scale-coalesce-logs`, `extended-sustained-*-logs, extended-burst-*-logs`)와 함께 아래 프롬프트를 GPT에 전달하세요.

```text
[작업 요청: ShmIPC v3.1 GitHub Actions 시험 결과 분석 및 리포트 작성]

입력: GitHub Actions Run URL 또는 첨부된 perf_logs/*.jsonl / *.log 아티팩트
필수 규칙:
- 모든 수치는 로그의 `PERF_JSON` 실측값만 근거로 작성하고, 확인된 사실과 추정 원인을 명확히 구분할 것.
- 프로젝트 명칭은 "ShmIPC"만 사용할 것.
- `python3 scripts/summarize_perf.py <jsonl 파일들>` 실행 결과를 기본 표로 활용해도 좋음.

다음 목차로 최종 보고서를 정리해줘:

1. 실행 개요 (커밋 SHA, Actions Run URL, 15개 Job PASS/FAIL 현황)
2. 4개 빌드 환경 Gate 비교표 (Linux GCC Native/Boost, Linux Clang Native, Windows MSVC Native)
   - Windows MSVC `/EHsc /W4 /WX` 빌드 통과 확인
   - Direct vs Async Avg/P99 비교 (특히 Windows Async가 이전 426.8us / P99 992.3us 대비 얼마나 개선되었는지 명시)
   - Mixed / Chaos / Idle Gate 결과
3. Doorbell Coalescing 6단계 비교표 (`0 / 100 / 250 / 500 / 1000 / 2000 us`, 25k/s × 80 Subs)
   - CPU%, Doorbell%, Avg, P99, P99.9 트레이드오프 분석 및 최적 기본값 추천
4. Burst Tail Latency A/B 비교 및 P2 안정성 시험 결과
   - 80 Sub Burst: Hard 80% Only (`soft_bp=0`) vs Soft 25% + Hard 80% (`soft_bp=25`), `bp_waits`, `MaxOcc%`, `AllSub(ms)`, `P99/P99.9` 비교
   - 100 Sub Burst, Multi-Pub (`4 Pubs -> 40 Subs`), Slow Consumer Isolation (`19 Healthy + 1 Stalled 600ms`), 30초 Mixed Soak, Idle 40 Subs 결과
5. [시험 1] 13단계 초당 평균 정속 지속 반복 시험 (`sustained`, `100..60,000 msg/s`)
   - 운영 구간(`100..25,000 msg/s`) vs 과부하 구간(`30,000..60,000 msg/s`) (기본 CI는 전 구간 Hard 0-Loss Gate; 별도 rate_met 확인) 구분 정리
   - 1초 창 P99 드리프트 및 시작→종료 PSS 메모리 변화 확인
6. [시험 2] 13단계 일괄 버스트 + 1초 휴지 반복 시험 (`burst-cycle`, `100..60,000건`)
   - 사이클 평균/P95 완료시간, Cold Wake-up P99, 1초 휴지 중 프로세스당 CPU%, `bp_waits`, `MaxOcc%`, 유실/오버런, PSS 변화 정리
7. 종합 판정 및 후속 개선 제안 (실패 항목 또는 추가 튜닝 포인트)
```
