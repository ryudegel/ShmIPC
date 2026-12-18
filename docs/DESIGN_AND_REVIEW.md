# ShmIPC v3 아키텍처 설계, 개선 내역 및 검증 결과

## 1. 개선 목표 및 제약 조건

| 항목 | 목표 기준 | v3 설계 반영 |
|---|---|---|
| **메시지 크기** | 2 KB 미만 가변 (주 시험 1,400 B) | 2,048 B 인라인 슬롯, 64B~1900B 혼합 검증(`--role mixed`) |
| **처리량 / 처리 시간** | 25,000 msg/s 지속 · 만 건당 ≤ 100 ms | 100 Sub 기준 25,000건 최대 버스트 0% 유실 달성 |
| **메모리 사용량** | 저메모리 (시스템 전체 1회 매핑) | SHM 16,384슬롯 **34.6 MB 고정**, `AsyncDispatchQueue` 기본 4,096슬롯(**9.2 MB**) |
| **유휴 CPU** | 무부하 시 CPU 0% (상시 스핀 금지) | 구독자 스핀 `0 µs`, 유휴 `pollUdp(500ms)`, `AsyncDispatchQueue`·Coalesce 워커 `cv_.wait()` 무한 수면 |
| **운용 중 CPU** | 5,000 msg/s 균등 유입 시에도 저CPU | `sleeping_mask[2]` O(1) 스킵 + Doorbell Coalescing(2 ms, 피어 ≥ 16) + `cached_head_` + `trylock` |
| **유휴 앱 공존** | 초당 0건 수신 앱 혼재 시 무영향 | 2채널 분리(고빈도 SHM / 저빈도·유휴 UDP) + 토픽 한정 Bounded Backpressure |
| **무결성 / 복원력** | 유실 0%, 손상 0건, 강제종료 자동 복구 | OS Robust Mutex + 300 ms Stale-Consumer 격리 + `overrun_skipped` 정확 집계 |

---

## 2. v2 → v3 핵심 수정 내역

### 2.1. `include/ShmMpmcRing.hpp` (v3, `RING_MAGIC = "SHM3"`)
1. **`sleeping_mask[2]` 128비트 원자적 수면 비트맵:** `SubscriberSlot` 128개 캐시라인을 매 발행마다 순회하지 않고, `(m0 | m1) == 0` 1회 검사로 전원 기상 시 루프를 O(1) 스킵합니다. 단일 비트맵이 Dekker 핸드셰이크의 권위 플래그 역할을 겸해 Lost Wakeup과 이중 플래그 레이스를 원천 차단합니다.
2. **Linux `pthread_mutex_trylock()` 패스트패스:** 무경합 시 `clock_gettime()` 시스템 콜을 건너뛰고 즉시 락을 획득합니다.
3. **`SubscriberSlot` 64B 유지 + `read_seq` / `last_progress_ns` 추가:** 기존 44B 패딩 내부에 배치해 구조체 크기 증가 0B로 토픽 한정 Backpressure와 링 점유율 관측을 지원합니다.
4. **리더 `cached_head_` + 무분기 64-bit 벌크 복사 + `overrun_skipped` 정확 집계:** 매 팝 `write_seq` 접근을 제거하고, 오버런 시 실제 스킵된 메시지 수를 정확히 기록합니다.
5. **`publish_batch()` API 추가:** 다수 메시지를 1회 Mutex · 1회 `write_seq` 커밋으로 기록해 Windows `CreateMutexA` 오버헤드를 분할 상환할 수 있습니다.

### 2.2. `include/IpcRingBridge.hpp`
1. **Doorbell Coalescing (2 ms 기본, `minPeers >= 16`):** 소수 피어에서는 즉시 깨우기(저지연)를 유지하고, 16개 이상 다수 구독 환경의 균등 유입(5,000 msg/s)에서는 경량 Flush 워커가 2 ms 단위로 잠든 피어를 묶어 깨웁니다. 유휴 시 `cv_.wait()` 무한 수면으로 CPU 0%를 유지합니다.
2. **토픽 한정 Bounded Backpressure (`high_watermark_pct = 80%`):** 현재 토픽의 `peers` 중 비수면 활성 피어만 검사합니다. 수면 중이거나 `300 ms` 이상 무응답/사망한 앱은 자동 제외하고, HWM 도달 시 `sleep_for(500µs)`로 CPU를 양보합니다.
3. **256건 배치 드레인 + 2 ms 주기 `pollUdp(0)` + 500 ms 유휴 수면:** 연속 소비 중 불필요한 `poll()` 시스템 콜을 제거하고, 유휴 시 500 ms 커널 수면으로 전환합니다.

### 2.3. `include/AsyncDispatchQueue.hpp`
1. **기본 슬롯 풀 축소 (`16,384` → `4,096`, ~9.2 MB)** 및 **`alignas(64)` False Sharing 제거**.
2. **`cv_.wait()` 무한 수면 + 락 컨보이 없는 통지:** 5 ms 주기 타이머 기상을 제거해 유휴 CPU 0%를 달성하고, 깨어난 즉시 `while (ready_.pop(i))`로 적체 항목을 연속 소비합니다.

### 2.4. `test/shm_ring_test.cpp` (프리징/행 3대 버그 수정 + 혼재/유휴 시험 추가)
1. **프리징 버그 3건 해결:**
   - `PeerRegistryShm::ready_sub_count` Attach Barrier 도입(고정 300 ms 대기 제거).
   - `PeerRegistryShm::stop_all_flag` + `STOP_NODE` UDP 브로드캐스트 + 병렬 `wait_children_parallel()` 도입(Windows/Linux 직렬 대기 프리징 완전 제거).
   - `--via-async-queue` 완료 대기를 `AsyncDispatchQueue::GetCompletedCount()` 기준으로 수정.
   - `RUN_END` UDP 백업이 잔여 링 소비 중인 구독자를 조기 종료하지 않도록 보강.
2. **측정 정확도 개선:** `fast64` 64-bit 워드 체크섬 기본 적용, 수신 스레드 무락 집계, 통합 로그-선형 히스토그램(진정한 통합 P50/P95/P99/P99.9/Max), 엄격한 `[PASS]` 조건(`loss==0 && corrupt==0 && self_echo==0 && ov==0`), `PERF_JSON` 자동 출력.
3. **신규 시험 모드 추가:** `--role mixed`(고빈도 가변크기 SHM + 저빈도 UDP + 초당 0건 유휴 앱 혼재), `--role idle`(무부하 유휴 CPU 검증).

---

## 3. Linux GCC 12.2 로컬 실측 검증 결과 (`-O3 -std=c++17 -Wall -Wextra -Werror`)

| 시험 케이스 | 구독자 | 발행 조건 | 수신 / 기대 | 유실 | 오버런 | Doorbell% | 최대점유% | TotalCPU% | 판정 |
|---|---:|---|---:|---:|---:|---:|---:|---:|---|
| **Direct Gate** | 2 | 1,400B · 2,000/s · 1k | 2,000 / 2,000 | 0 | 0 | 59.2% | 0.0% | 24.5% | **PASS** |
| **Async Gate** | 2 | 1,400B · 2,000/s · 1k | 2,000 / 2,000 | 0 | 0 | 61.0% | 0.0% | 23.3% | **PASS** |
| **Uniform 5k Low-CPU** | 20 | 1,400B · 5,000/s · 5k (2ms Coal.) | 100,000 / 100,000 | 0 | 0 | **11.8%** | 0.1% | 127.2% | **PASS** |
| **Sustained 80 Sub** | 80 | 1,400B · 25,000/s · 10k | 800,000 / 800,000 | 0 | 0 | **1.11%** | 24.5% | 146.0% | **PASS** |
| **Sustained 100 Sub** | 100 | 1,400B · 25,000/s · 10k | 1,000,000 / 1,000,000 | 0 | 0 | **0.97%** | 25.9% | **118.1%** | **PASS** |
| **Max Burst 20 Sub** | 20 | 1,400B · `--rate 0` · 25k | 500,000 / 500,000 | **0** | 0 | 0.03% | 44.5% | 111.7% | **PASS** |
| **Max Burst 80 Sub** | 80 | 1,400B · `--rate 0` · 25k (BP=11) | 2,000,000 / 2,000,000 | **0** | 0 | 0.04% | 80.0% | 116.3% | **PASS** |
| **Max Burst 100 Sub** | 100 | 1,400B · `--rate 0` · 25k | 2,500,000 / 2,500,000 | **0** | 0 | 0.12% | 47.9% | **90.2%** | **PASS** |
| **Mixed Workload** | 16 HF + 4 LF + 4 Idle | 64~1900B 가변 + UDP + 0/s 유휴 | HF 639,984 / LF 80 / Idle 4 | **0** | **0** | 11.9% | - | Idle **0.19%** | **PASS** |
| **Chaos Test** | 4 Pub + 12 Sub | 랜덤 `+4/+4`, `-1/-2`, `!KILL 4/4` | 생존 10/10 · 동적 3/3 | - | - | - | - | - | **PASS** |
| **Idle CPU Check** | 20 (+1 Host) | 0 msg/s · 3초 | - | - | - | 0% | 0% | **0.16%/proc** | **PASS** |
