# ShmIPC v3.1 설계 개선 및 13단계 지속·반복 시험 명세

## 1. v3 → v3.1 핵심 수정 내역

| 우선순위 | 대상 파일 | 수정 내용 | 제약 조건 유지 여부 |
|---|---|---|---|
| **P0** | `CMakeLists.txt`, 헤더 3종 | • `shm_ipc` INTERFACE 타겟에 MSVC `/EHsc` 추가 (`C4530`/`C2220` 해소)<br>• 타겟별 엄격 경고(`/W4 /WX`, `-Wall -Wextra -Werror`) 및 `SHM_IPC_DISABLE_BOOST` 옵션화<br>• `alignas(64)` 구조체에 MSVC `C4324` 프래그마 가드 적용 | Linux 빌드 영향 0%, 엄격 경고 정책 100% 유지 |
| **P1** | `ShmMpmcRing.hpp`, `IpcRingBridge.hpp` | • `BackpressureConfig`에 **2단계 Soft/Hard Bounded Backpressure**(`soft_watermark_pct=25`, `soft_backoff_us=50`) 추가<br>• 25k/s 정속 구간(점유율 < 1%) 영향 0%, 무제한 Burst 구간에서 80% 적체 전 사전 양보로 Tail Latency 완화 | 고정 SHM **34.6 MB (`SHM3`) 0바이트 변경**, 80% Hard HWM & 300ms Stale 격리 유지 |
| **P1** | `test/shm_ring_test.cpp`, `shmipc-ci.yml` | • `PERF_JSON`에 `bp_waits`, `soft_bp_pct` 추가<br>• Doorbell Coalescing 6단계 비교(`0 / 100 / 250 / 500 / 1,000 / 2,000 µs`) 자동화<br>• Burst A/B(`--bp-soft-pct 0` vs `25`) 및 100 Sub Burst 자동화 | 기존 `PERF_JSON` 키 100% 하위 호환 |
| **P1/P2** | `test/shm_ring_test.cpp`, `shmipc-ci.yml`, `scripts/summarize_perf.py` | • **시험 1 (`--role sustained`):** 13단계(`100..60,000 msg/s`) 초당 평균 정속 지속 반복 시험 + 1초 창 P99 드리프트·PSS 변화 추적<br>• **시험 2 (`--role burst-cycle`):** 13단계(`100..60,000건`) 일괄 버스트 + 1초 휴지 반복 시험 + Cold Wake-up P99·휴지 CPU% 추적<br>• **P2 안정성:** 다중 Pub(`--pubs 4`), 느린 Consumer 격리(`--slow-subs 1 --stall-ms 600`), 30초 Mixed Soak<br>• CI 실패 안전(fail-safe) 실행 래퍼 + `$GITHUB_STEP_SUMMARY` 자동 표 생성 | 기존 `bench`/`mixed`/`chaos`/`idle` 및 Hang Fix 로직 100% 유지 |

---

## 2. 13단계 지속·반복 시험 방법

### 공통 13단계 부하 단계
- **운영 목표 구간 (Hard 0-Loss Gate, 9단계):** `100, 1000, 3000, 5000, 7000, 10000, 15000, 20000, 25000`
- **한계 탐색 / 과부하 구간 (Stress Envelope, 4단계):** `30000, 40000, 50000, 60000` (데이터 손상 0건 필수, 실제 포화 처리량·BP 동작 관측)

### 시험 1: 초당 평균 정속 지속 전송 시험 (`--role sustained`)
1. `1 Host + N Subs` 기동 및 Attach Barrier 완료 후, 측정 제외 워밍업(`--warmup-sec 1`)을 수행합니다.
2. 각 단계 목표 전송률로 `--stage-sec` 동안 누적 목표 시각 기반 정밀 페이싱 발행하고, `run_done_count` Barrier로 전 구독자 완료를 동기화합니다.
3. 이를 `--rounds`회 연속 반복하며 1초 창 P99 Min/Max 드리프트, `achieved_rate`, `bp_waits`, `Avg/P99/P99.9`, `Doorbell%`, `MaxOcc%`, `TotalCPU%`, 시작→종료 `PSS` 변화를 `PERF_JSON`으로 기록합니다.

### 시험 2: 일괄 버스트 + 1초 휴지 반복 시험 (`--role burst-cycle`)
1. 각 단계 $K$건(`100..60,000`)을 속도 제한 없이(`--rate 0`) 일괄 발행한 뒤 인밴드 `RUN_END` + `run_done_count` Barrier로 전 구독자 수신 완료를 확인합니다.
2. 정확히 `--rest-ms 1000`(1초) 동안 무발행 완전 휴지를 수행하며, 다음 사이클 시작 시 1초 휴지 중 소비된 프로세스당 평균 CPU(`rest_idle_cpu_per_proc_pct`)와 1번 메시지 기상 지연(`cold_wake_p99_us`)을 계측합니다.
3. 각 단계를 `--cycles`회 반복하며 사이클별 완료시간(`cycle_pub_ms_avg`, `cycle_all_sub_ms_avg`, `cycle_all_sub_ms_p95`, `cycle_all_sub_ms_max`), `bp_waits`, `MaxOcc%`, `PSS` 변화를 `PERF_JSON`으로 기록합니다.

### CI 기본 확장 매트릭스

구독자 1/20/40/80/100, 13개 목표 부하마다 지속 10초 및 Burst 10회(수신 barrier 후 1초 휴지)를 각각 시험합니다. 총 130조건이며 2ms coalescing 기준입니다. 위 운영/과부하 구분은 튜닝 분석용이며 기본 CI에서는 모든 부하의 데이터 무결성을 엄격하게 판정합니다. 처리율 목표 달성 여부는 별도의 `rate_met`으로 기록합니다. 매 부하를 독립 실행하므로 CI의 PSS 비교는 해당 조건 내에서만 해석해야 합니다.
