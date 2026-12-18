# ShmIPC

C++17 기반 **크로스플랫폼(Windows / Linux) 공유 메모리 MPMC 링버퍼 + Coalesced UDP Doorbell** 로컬 IPC 가속 라이브러리 및 멀티프로세스 검증 스위트입니다.

다수의 로컬 프로세스(80~100개)가 동일 토픽 데이터를 수신해야 하는 환경에서 기존 루프백 UDP $O(N)$ 팬아웃의 병목을 $O(1)$ 공유 메모리 단일 기록으로 대체하며, **저메모리(SHM 34.6 MB 고정) · 유휴 CPU 0% · 운용 중 저CPU · 유실 0% · 만 건당 100 ms 이하**를 목표로 설계되었습니다.

---

## 주요 변경 및 기능 (v3.1)

- **Windows MSVC `/EHsc` + 엄격 경고 타겟화 (`CMakeLists.txt`):**
  - `shm_ipc` INTERFACE 타겟에 MSVC 전용 `/EHsc` 부여 및 타겟 단위 `/W4 /WX`(MSVC) · `-Wall -Wextra -Werror`(GCC/Clang) 적용.
  - `SHM_IPC_DISABLE_BOOST`, `SHM_IPC_STRICT_WARNINGS` CMake 옵션 제공.
- **O(1) MPMC 공유 메모리 링버퍼 (`include/ShmMpmcRing.hpp`):**
  - 64B 캐시라인 정렬 · 2,048B 인라인 슬롯(`16,384`슬롯 ≈ **34.6 MB 고정**, 시스템 전체 1회 매핑).
  - 128비트 `sleeping_mask[2]` 비트맵 O(1) 깨우기 스킵, Linux `pthread_mutex_trylock` 패스트패스, 리더 `cached_head_`, 무분기 64-bit 벌크 Seqlock.
  - **2단계 Soft/Hard Bounded Backpressure:** 80% Hard HWM 무손실 안전망과 300ms Stale Consumer 격리를 유지하면서, 25% Soft Pacing(`soft_watermark_pct`)으로 무제한 Burst 구간의 깊은 링 적체와 Tail Latency(P99/P99.9)를 사전 완화.
- **2채널 하이브리드 브리지 (`include/IpcRingBridge.hpp`):**
  - 고빈도 토픽(< 2 KB)은 SHM 링 + Doorbell Coalescing, 저빈도·유휴(0 msg/s)·제어 토픽은 기존 UDP 경로 유지.
  - 구독자 스핀 `0 µs`, 유휴 `pollUdp(500ms)`, Coalesce 워커 `cv_.wait()` 무한 수면으로 유휴 CPU 0% 유지.
- **비동기 디스패치 큐 (`include/AsyncDispatchQueue.hpp`):**
  - 기본 4,096슬롯(~9.2 MB), `alignas(64)` False Sharing 제거, `cv_.wait()` 무한 수면.
- **단일 형상 멀티프로세스 검증 스위트 (`test/shm_ring_test.cpp`):**
  - `bench` (다중 Pub, 느린 Consumer 격리, Coalescing/Burst A/B 포함), `mixed`, `chaos`, `idle`
  - **`sustained`**: 13단계(`100..60,000 msg/s`) 초당 평균 정속 지속 반복 시험 (1초 창 P99 드리프트 · PSS 변화 추적)
  - **`burst-cycle`**: 13단계(`100..60,000건`) 일괄 버스트 + 1초 휴지 반복 시험 (사이클 완료시간 · Cold Wake-up P99 · 휴지 CPU% 추적)
- **GitHub Actions CI & 자동 리포트 (`.github/workflows/shmipc-ci.yml`, `scripts/summarize_perf.py`):**
  - 4개 빌드 게이트(Linux GCC Native/Boost, Linux Clang Native, Windows MSVC Native) + Scale/Coalescing/Burst A/B/P2 + 13단계 반복 스위트를 실패 안전(fail-safe) 방식으로 끝까지 실행하고 `PERF_JSON` 및 Markdown 요약 표를 자동 생성.

---

## 빌드 방법

### Linux (GCC / Clang)
```bash
cmake -B build -DCMAKE_BUILD_TYPE=Release -DSHM_IPC_STRICT_WARNINGS=ON
cmake --build build -j
```

### Windows (MSVC)
```powershell
cmake -B build -A x64 -DSHM_IPC_STRICT_WARNINGS=ON -DSHM_IPC_DISABLE_BOOST=ON
cmake --build build --config Release
```

---

## 주요 시험 실행 예시

```bash
# 1) 13단계 초당 평균 정속 지속 시험 (100..60,000 msg/s, 단계당 10초 x 1라운드)
./build/shm_ring_test --role sustained --subs 20 --size 1400 --coalesce-us 2000 \
  --rates 100,1000,3000,5000,7000,10000,15000,20000,25000,30000,40000,50000,60000 \
  --stage-sec 10 --warmup-sec 1 --rounds 1

# 2) 13단계 일괄 버스트 + 1초 휴지 반복 시험 (100..60,000건, 단계당 10사이클)
./build/shm_ring_test --role burst-cycle --subs 20 --size 1400 --coalesce-us 2000 \
  --counts 100,1000,3000,5000,7000,10000,15000,20000,25000,30000,40000,50000,60000 \
  --cycles 10 --rest-ms 1000

# 3) Doorbell Coalescing 비교 및 Burst Tail A/B 비교
./build/shm_ring_test --role bench --subs 80 --sizes 1400 --counts 25000 --rate 25000 --coalesce-us 500
./build/shm_ring_test --role bench --subs 80 --sizes 1400 --counts 25000 --rate 0 --coalesce-us 500 --bp-soft-pct 25

# 4) 다중 Pub 고부하 및 느린 Consumer 격리 시험
./build/shm_ring_test --role bench --pubs 4 --subs 40 --sizes 1400 --counts 6250 --rate 6250 --coalesce-us 500
./build/shm_ring_test --role bench --subs 20 --slow-subs 1 --stall-ms 600 --stall-after 500 --sizes 1400 --counts 10000 --rate 25000

# 5) 결과 로그 자동 표 변환
python3 scripts/summarize_perf.py perf_logs/*.jsonl
```

---

## 문서 안내

- [`docs/DESIGN_AND_REVIEW.md`](docs/DESIGN_AND_REVIEW.md): 아키텍처, v3.1 개선 사항, 13단계 지속·반복 시험 방법 및 검증 결과
- [`docs/GPT_HANDOFF_GUIDE.md`](docs/GPT_HANDOFF_GUIDE.md): GPT 원클릭 커밋 · GitHub Actions 실행 · 시험 결과 리포트 정리 가이드

## 확장 CI 시험 기준

- 발행 조건: 100, 1000, 3000, 5000, 7000, 10000, 15000, 20000, 25000, 30000, 40000, 50000, 60000.
- 구독자: 1, 20, 40, 80, 100. 지속 10초 1라운드 및 Burst 10사이클, 1초 휴지. 총 130조건.
- 각 조건은 독립적으로 실행하며 Burst 사이클 내에서는 동일 프로세스를 유지합니다.
- v3.1의 수신 완료 barrier 후 1초 휴지를 유지하므로 실제 payload 간격은 1초 이상입니다. `burst_run` 레코드의 `gap_ms`로 확인합니다.
- 지속 시험은 목표 10초 창에서 실제 발행량을 측정합니다. `target_count`, `published`, `publish_completed_per_second` (마지막 원소는 창 이후 완료), `rate_met`을 출력합니다. 비동기 모드의 bin은 enqueue 완료 기준이며 `rate_met`은 null입니다. 목표 처리량 미달은 실제 발행 데이터의 무결성 PASS와 별개입니다.
- 전 구간 무손실 기준(`--strict-max-rate 0`, `--strict-max-burst 0`) 적용. 기존 선택적 포화점 탐색 옵션은 수동 시험에 유지합니다.
- 각 Burst 사이클의 `burst_run` 및 단계 요약 `burst_cycle`, 각 지속 단계의 `sustained` PERF_JSON을 저장합니다. 누락/중복/유실/오버런과 시험 실패를 기록하며 다른 조건 및 Job은 계속 실행합니다.
- 기존 `--role bench --rate N --sustained-seconds 10`, `--role bench --count N --burst-repeats 10` 옵션은 신규 역할의 별칭입니다(기본 2ms coalescing, v3.1 Soft BP 25%).
