# ShmIPC

C++17 기반 **크로스플랫폼(Windows / Linux) 공유 메모리 MPMC 링버퍼 + Coalesced UDP Doorbell** 로컬 IPC 가속 라이브러리 및 멀티프로세스 검증 스위트입니다.

다수의 로컬 프로세스(80~100개)가 동일 토픽 데이터를 수신해야 하는 환경에서 기존 루프백 UDP $O(N)$ 팬아웃의 병목을 $O(1)$ 공유 메모리 단일 기록으로 대체하며, **저메모리(SHM 34.6 MB 고정) · 유휴 CPU 0% · 운용 중 저CPU · 유실 0% · 만 건당 100 ms 이하**를 목표로 설계되었습니다.

---

## 핵심 아키텍처 및 v3 개선 내역

- **O(1) MPMC 공유 메모리 링버퍼 (`include/ShmMpmcRing.hpp`):**
  - 64B 캐시라인 정렬 · 2,048B 인라인 슬롯(`16,384`슬롯 ≈ **34.6 MB 고정**, 시스템 전체 1회 매핑).
  - 128비트 `sleeping_mask[2]` 비트맵으로 전원 기상 시 발행자 100피어 루프 **O(1) 스킵**.
  - C++17 `std::atomic<uint64_t>` 무분기 64-bit 벌크 Seqlock + 리더 `cached_head_` (MESI 캐시라인 경합 최소화).
  - OS 네이티브 Robust Mutex (Linux `pthread_mutex_trylock` 패스트패스 + `CLOCK_MONOTONIC`, Windows `CreateMutexA`)로 강제 종료 시 데드락 없이 자동 복구.
  - `SubscriberSlot`(64B 유지) 내 `read_seq` · `last_progress_ns` 커서로 점유율 관측 및 장애 격리.
- **2채널 하이브리드 브리지 (`include/IpcRingBridge.hpp`):**
  - **고빈도 토픽(< 2 KB):** SHM 링 + **Doorbell Coalescing(기본 2 ms, 피어 ≥ 16 시 자동 활성화)**으로 5,000 msg/s 균등 유입 시 깨우기 88~96% 절감.
  - **저빈도 · 유휴(0 msg/s) · 제어 토픽:** 기존 UDP 경로 유지로 거짓 오버런·거짓 Backpressure 원천 차단 및 유휴 CPU 0.0% 보장.
  - **토픽 한정 Bounded Backpressure(80% HWM):** 수면 중이거나 300 ms 이상 무응답/사망한 앱은 자동 제외하고, 버스트 시 `sleep_for(500µs)` 양보로 CPU 스파이크 없이 0% 유실 유지.
  - **구독자 스핀 0 µs + 유휴 `pollUdp(500ms)` + Coalesce 워커 `cv_.wait()` 무한 수면**으로 무부하 시 유휴 CPU 0% 달성.
- **비동기 디스패치 큐 (`include/AsyncDispatchQueue.hpp`):**
  - 기본 4,096슬롯(~9.2 MB)으로 메모리 절감, `alignas(64)` False Sharing 제거, `cv_.wait()` 무한 수면(유휴 CPU 0%), 락 컨보이 없는 Lost-Wakeup 방지 통지.
- **단일 형상 멀티프로세스 검증 스위트 (`test/shm_ring_test.cpp`):**
  - 하나의 실행 파일로 `host` / `pub` / `sub`(`sup`) / `pubsub` / `bench` / `mixed` / `chaos` / `idle` 전 시험 수행.
  - Attach 완료 Barrier, SHM `stop_all_flag` + 병렬 종료 대기(Windows/Linux 프리징 해소), 통합 히스토그램(P50/P95/P99/P99.9/Max), `PERF_JSON` 자동 출력.

---

## 빌드 방법

### Linux (GCC / Clang)
```bash
cmake -B build -DCMAKE_BUILD_TYPE=Release -DCMAKE_CXX_FLAGS="-Wall -Wextra -Werror"
cmake --build build -j
```

### Windows (MSVC)
```powershell
cmake -B build -A x64 -DCMAKE_CXX_FLAGS="/W4 /WX /wd4324"
cmake --build build --config Release
```

---

## 시험 실행 예시

```bash
# 1) Direct vs Async 레이턴시 게이트 (1400B, 2000 msg/s, 2 Subs)
./build/shm_ring_test --role bench --subs 2 --sizes 1400 --counts 1000 --rate 2000
./build/shm_ring_test --role bench --subs 2 --sizes 1400 --counts 1000 --rate 2000 --via-async-queue

# 2) 5,000 msg/s 균등 유입 저CPU 시험 (20 Subs, Doorbell Coalescing 2ms)
./build/shm_ring_test --role bench --subs 20 --sizes 1400 --counts 5000 --rate 5000 --coalesce-us 2000

# 3) 80~100 Subs 고부하 지속 발행 시험 (25,000 msg/s, 1400B)
./build/shm_ring_test --role bench --subs 80  --sizes 1400 --counts 25000 --rate 25000 --coalesce-us 2000
./build/shm_ring_test --role bench --subs 100 --sizes 1400 --counts 25000 --rate 25000 --coalesce-us 2000

# 4) 혼재 통합 시험: 고빈도 가변크기(64..1900B) SHM + 저빈도 UDP + 초당 0건 유휴 앱
./build/shm_ring_test --role mixed --hf-pubs 2 --hf-subs 16 --lf-subs 4 --idle-subs 4 \
  --rate 10000 --duration 5 --coalesce-us 2000

# 5) 다중 Pub/Sub 랜덤 추가/정상종료/강제종료 카오스 시험
./build/shm_ring_test --role chaos --pubs 4 --subs 12 --size 1400 --rate 2000 --duration 6 --interval-ms 250

# 6) 무부하(0 msg/s) 유휴 CPU 0% 검증 시험
./build/shm_ring_test --role idle --subs 20 --duration 3
```

---

## 검증 범위 및 제약 사항

- 무손실, 유휴 CPU 0%, 처리량 수치는 설계 목표이며 모든 OS 및 부하에서의 보장이 아닙니다. 첨부 문서의 기존 로컬 실측과 신규 GitHub Actions 결과를 구분합니다.
- 4코어 상당 공유 실행 환경의 결과는 전용 하드웨어의 성능 한계로 해석하지 않습니다. 발행 완료(Pub)와 전체 수신 완료(AllSub)를 별도로 평가합니다.
- Windows MSVC의 의도된 캐시라인 정렬 패딩 경고(C4324)만 제외하고 /WX를 유지합니다.
- CI는 시험 실패 시에도 남은 케이스를 실행하고 로그를 보관하며, 하나라도 실패하면 해당 Job은 실패로 판정합니다.
- [ShmIPC Build, Mixed & Perf CI](https://github.com/ryudegel/ShmIPC/actions/workflows/shmipc-ci.yml)에서 실행 결과를 확인합니다.

## 문서 안내

- [`docs/DESIGN_AND_REVIEW.md`](docs/DESIGN_AND_REVIEW.md): 병목 분석, v3 아키텍처 설계, 15개 항목 코드 리뷰 반영 내역 및 로컬 검증 결과
- [`docs/GPT_HANDOFF_GUIDE.md`](docs/GPT_HANDOFF_GUIDE.md): GPT를 이용한 GitHub 커밋, GitHub Actions 실행 및 `PERF_JSON` 기반 자동 시험 결과 정리 가이드

### Extended sustained and repeated burst benchmarks

The Linux CI extended matrix uses 1400-byte SHM messages with the existing
backpressure and doorbell defaults. Each of 1, 20, 40, 80 and 100 subscribers is
tested at 100, 1000, 3000, 5000, 7000, 10000, 15000, 20000, 25000, 30000,
40000, 50000 and 60000 messages (per second or per burst).

```sh
./build/shm_ring_test --role bench --subs 20 --size 1400 --rate 25000 --sustained-seconds 10
./build/shm_ring_test --role bench --subs 20 --size 1400 --rate 0 --count 25000 --burst-repeats 10
```

Sustained mode schedules exactly rate × seconds data messages over the target
window; late publishes are still attempted so integrity and capacity can be
reported separately. `publish_completed_per_second` contains one bin per
target second and a final bin for completions after the window.
`rate_met` means all target messages completed within that window, not that
every individual bin exactly matched the rate. A false value indicates a
capacity miss, separate from the zero-loss integrity verdict.

Burst mode keeps the same host, publisher and subscriber processes for all
repetitions. The next payload starts at least one second after the previous
payload completes; RUN_END / RUN_START control traffic can occur in that gap.
Each repetition has a `bench_run` PERF_JSON record, including actual gap,
publish and all-subscriber completion time, pooled latency and integrity.
The final `bench` record aggregates counts and pooled latency; its
`pub_ms` is the sum of active publish times, `all_sub_ms` the longest
individual run completion time, and CPU/PSS are case-wide.
Ring occupancy in a per-run record is the cumulative maximum to that point.
CI retains a separate log and JSONL artifact for every condition, continues
after failures and marks the job failed on any integrity or missing-record failure.
