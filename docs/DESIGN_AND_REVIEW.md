# ShmIPC v3.2 설계 개선 내역 (Run 50229705310 실측 분석 기반)

## 1. 유지 제약 사항

- 프로젝트 명칭 `ShmIPC` 유지
- 고정 SHM 메모리 **34.6 MB (`RING_MAGIC = "SHM3"`)** 레이아웃 0바이트 변경
- `AsyncDispatchQueue` 기본 Pool **4,096 슬롯 (~9.2 MB)** 유지
- **80% Hard HWM** 기반 Bounded Backpressure 및 **300 ms Stale Consumer** 격리 유지
- 128-bit `sleeping_mask[2]` 최적화, 유휴 CPU 최소화 정책, SHM/UDP 2채널 Hybrid 구조 유지
- 기존 Hang Fix / 종료 동기화 로직, `PERF_JSON` 하위 호환, 엄격 경고 정책(`/EHsc /W4 /WX`, `-Wall -Wextra -Werror`) 유지

---

## 2. v3.1 → v3.2 변경 요약

| 우선순위 | 대상 파일 | 변경 내용 | 근거 (Run 50229705310) |
|---|---|---|---|
| **P0 (계측 정확도)** | `test/shm_ring_test.cpp` | • Linux `pace_until_ns()`를 `clock_gettime(CLOCK_MONOTONIC)` + `clock_nanosleep(TIMER_ABSTIME)` + `--pace-quantum-us 200`으로 교체 | `5k → 7k msg/s` 경계에서 구독자 수와 무관하게 `TotalCPU`가 `+80~88%p` 점프(`1 sub`: `23.4% → 103.8%`) |
| **P1 (종료 정밀도)** | `test/shm_ring_test.cpp` | • `sustained`에서 벽시계 중단(`now >= t_end`) 대신 정확한 `target_count` 발행 후 종료<br>• `PERF_JSON`에 `pub_cpu_pct`, `sub_cpu_pct`, `all_sub_ms`, `rate_met`, `publish_completed_per_second`, `duplicates` 추가 | `80/100 subs` 고부하 5건이 `10,000.2~10,001.2 ms` 벽시계 경계에서 `1~27건` 조기 절삭됨(`loss=0`, `BP=0`) |
| **P1 (동시성·BP)** | `ShmMpmcRing.hpp`, `IpcRingBridge.hpp` | • `last_bp_topic_` / `last_bp_safe_head_` `std::atomic<uint64_t>` 전환 + `min(soft_limit, hard_limit)` 클램핑<br>• 기본 `soft_watermark_pct` **`25% → 35%`**, 선택 옵션 `soft_stale_grace_ms` (`--bp-soft-grace-ms`) 추가 | `Soft 25%`가 Burst `P99.9`를 `-49.6%` 줄였으나 느린 앱(600ms 정지) 시 `164ms`부터 조기 발동(`BP=1,083`, 정상 `P99 4.89ms`) |
| **P1 (Coalescing)** | `test/shm_ring_test.cpp`, `shmipc-ci.yml` | • CLI/CI 기본 `coalesce_us` **`2000 → 1000 µs`**<br>• Linux `20/40/80/100 Subs × 500/1000/2000 µs` 교차 스윕 추가 | `80 Subs 25k/s`에서 `0/100µs`는 동기 `sendto()` 포화, `1,000µs`가 `Avg 422µs · P99.9 1,440µs · CPU 183.5%` 최적 균형 |
| **P2 (검증 확대)** | `.github/workflows/shmipc-ci.yml`, `scripts/summarize_perf.py` | • `scale-windows-msvc` Job 추가 (`20 Subs` Direct/Async/Burst + Mixed)<br>• `burst-cycle`에 `--warmup-cycles` 및 `burst_run` 레코드(`pub_cpu_pct`, `sub_cpu_pct`, `gap_ms`) 추가<br>• 동일 프로세스 `60초` 연속 Soak 추가 | Windows 다중 구독자, Cycle 1 콜드 스타트 편향, 동일 프로세스 장시간 PSS 드리프트 미검증 해소 |
