# ShmIPC

C++17 기반 **크로스플랫폼(Windows / Linux) 공유 메모리 MPMC 링버퍼 + Coalesced UDP Doorbell** 로컬 IPC 가속 라이브러리 및 멀티프로세스 검증 스위트입니다.

다수의 로컬 프로세스(80~100개)가 동일 토픽 데이터를 수신하는 환경에서 루프백 UDP $O(N)$ 팬아웃의 병목을 $O(1)$ 공유 메모리 단일 기록으로 대체하며, **저메모리(SHM 34.6 MB 고정) · 유휴 CPU 0% 수준 · 운용 중 저CPU · 유실 0% · 만 건당 100 ms 이하**를 목표로 설계되었습니다.

---

## 주요 변경 내역 (v3.2 — Run 50229705310 실측 분석 반영)

- **테스트 페이서 스핀 왜곡 제거 (`test/shm_ring_test.cpp`):**
  - 기존 Linux `pace_until_ns()`의 `rem <= 150µs → yield()` 분기가 `7,000+ msg/s`에서 1코어를 통째로 소모하던 문제를 `clock_nanosleep(CLOCK_MONOTONIC, TIMER_ABSTIME, ...)` + `--pace-quantum-us 200`으로 교체.
- **`sustained` 말미 절삭 방지 및 지표 분리 (`test/shm_ring_test.cpp`):**
  - 벽시계 컷오프(`now >= t_end`) 대신 정확한 `target_count = target_rate × stage_sec` 발행 완료 후 종료하도록 수정.
  - `PERF_JSON`에 `target_count`, `published`, `pub_ms`, `all_sub_ms`, `rate_met`, `publish_completed_per_second`, `duplicates`, `pace_quantum_us`, `pub_cpu_pct`, `sub_cpu_pct` 추가.
- **`burst-cycle` 재현성·진단 강화 (`test/shm_ring_test.cpp`):**
  - 통계에서 제외되는 `--warmup-cycles <n>` 옵션 추가(Cycle 1 페이지 폴트 편향 분리 검증용).
  - 회차별 `burst_run` 레코드(`gap_ms`, `pub_cpu_pct`, `sub_cpu_pct` 포함) 및 요약 `cycle_1_all_sub_ms` 출력.
- **Soft/Hard Backpressure 동시성 강화 & 기본값 튜닝 (`include/ShmMpmcRing.hpp`, `include/IpcRingBridge.hpp`):**
  - `last_bp_topic_` / `last_bp_safe_head_`를 `std::atomic<uint64_t>`로 변경하고 `min(soft_limit, hard_limit)` 클램핑 적용(외부 락 없는 호출에서도 데이터 레이스 방지).
  - Run `50229705310` 실측 기반 기본값 조정: `coalesce_us` **`2000 → 1000 µs`**, `soft_watermark_pct` **`25% → 35%`**.
  - Soft 구간 전용 격리 유예 `soft_stale_grace_ms` (`--bp-soft-grace-ms`, 기본 `0` = 기존 `300 ms` 동일) 옵션 추가. Hard `80%` HWM 및 `300 ms` Stale 격리 정책은 그대로 유지.
- **CI 매트릭스 확장 (`.github/workflows/shmipc-ci.yml`, `scripts/summarize_perf.py`):**
  - 신규 `scale-windows-msvc` Job (Windows `20 Subs` Direct/Async/Burst + Mixed).
  - Linux `20/40/80/100 Subs × 500/1000/2000 µs` 교차 Coalescing 스윕, Burst Soft BP A/B(`0/25/35%`), Slow Consumer Isolation A/B(`25%/35%/35%+150ms`), 동일 프로세스 `60초` 연속 Soak 추가.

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
# 1) 13단계 정속 지속 시험 (스핀 없는 quantum sleep 페이싱, 기본 coal=1000us, soft=35%)
./build/shm_ring_test --role sustained --subs 80 --size 1400 --coalesce-us 1000 \
  --bp-soft-pct 35 --pace-quantum-us 200 \
  --rates 100,1000,3000,5000,7000,10000,15000,20000,25000,30000,40000,50000,60000 \
  --stage-sec 5 --warmup-sec 1 --rounds 2

# 2) 13단계 일괄 버스트 + 1초 휴지 반복 시험 (워밍업 1사이클 분리)
./build/shm_ring_test --role burst-cycle --subs 80 --size 1400 --coalesce-us 1000 \
  --bp-soft-pct 35 --warmup-cycles 1 \
  --counts 100,1000,3000,5000,7000,10000,15000,20000,25000,30000,40000,50000,60000 \
  --cycles 5 --rest-ms 1000

# 3) 느린 Consumer 격리 A/B (Soft 35% + Soft Grace 150ms)
./build/shm_ring_test --role bench --subs 20 --slow-subs 1 --stall-ms 600 --stall-after 500 \
  --sizes 1400 --counts 10000 --rate 25000 --coalesce-us 1000 \
  --bp-soft-pct 35 --bp-soft-grace-ms 150 --pace-quantum-us 200

# 4) 동일 프로세스 60초 연속 Soak (PSS 드리프트 검증)
./build/shm_ring_test --role sustained --subs 40 --size 1400 --rates 25000 --stage-sec 60 --warmup-sec 1

# 5) PERF_JSON 요약 표 생성
python3 scripts/summarize_perf.py perf_logs/*.jsonl
```

---

## 실제 송수신 혼재 IPC 시험

`--role topology --duplex`는 모든 응용 프로세스가 UDP 저빈도 토픽을 발행하고 다른 응용의 토픽을 구독하는 동시에 일부 또는 전체 응용이 SHM 고빈도 토픽을 송수신하는 시험이다. 응용 수에는 발행자와 구독자가 중복 포함되며 관리 프로세스는 제외된다.

```bash
./build/shm_ring_test --role topology --duplex --apps 100 --pubs 5 \
  --hf-topics 20 --topo-hf-receivers 100 --overlap 3 --lf-topics 20 \
  --lf-rate 20 --topology-layout hotspot --rate 25000 --duration 5
```

- `--pubs`: HF 발행 응용 수 (0~apps). `--rate`: HF 전체 합산 발행률.
- `--topo-hf-receivers`: HF 구독 응용 수. `--overlap`: HF 구독 응용당 HF 토픽 수.
- `--lf-rate`: 응용별 LF 발행률의 상한. balanced는 균일, hotspot은 토픽·발행자별 편중 및 LF 발행률 차이를 적용한다.
- 순수 UDP 조건은 `--pubs 0 --rate 0 --topo-hf-receivers 0`으로 실행한다 (HF 토픽은 미사용).
- 토픽별 기대 수신량에서 자기 송신을 제외하고, 모든 응용의 실제 송수신 여부 및 정확한 발행·수신 건수를 검증한다. 송신 거부와 각 채널의 수신 P99를 분리 기록한다.
- 등록 완료 후 정속 운용 시험이며, 실제 토픽 분포와 발생 시점은 결정론적으로 재현한다. 동적 등록 및 기존 burst-cycle 시험은 별도 조건이다.
- 이전 단방향 위주 topology 시험은 `--duplex` 없이 실행할 수 있다.

---

## 문서 안내

- [`docs/DESIGN_AND_REVIEW.md`](docs/DESIGN_AND_REVIEW.md): v3.1(Run `50229705310`) 기준선 및 v3.2 개선 설계·검증 결과
- [`docs/GPT_HANDOFF_GUIDE.md`](docs/GPT_HANDOFF_GUIDE.md): GPT 커밋 · GitHub Actions 실행 · 결과 보고서 작성 가이드
