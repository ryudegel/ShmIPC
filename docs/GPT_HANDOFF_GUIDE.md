# GPT 실행 인계 가이드 (ShmIPC v3.4 커밋 · GitHub Actions 검증)

모든 소스 코드·헤더·통합 테스트·2단 CI 워크플로우(`.github/workflows/shmipc-ci.yml`)·자동 집계 스크립트(`scripts/summarize_perf.py`)가 준비되어 있습니다.
GPT는 **① 패치 반영 & 커밋/푸시**, **② GitHub Actions 실행/모니터링**, **③ `PERF_JSON` 기반 Run #8(`bd35b26`) 대비 비교 보고서 작성**을 수행합니다.

---

## 1. 핵심 변경 내역 (vs `bd35b26`)

### 라이브러리 (`include/`)
- **`include/ShmMpmcRing.hpp`** (`SHM3` 34.6 MB 레이아웃 0B 변경):
  - `ShmRobustMutex::lock_us()` (Linux 16회 마이크로 스핀 + `pthread_mutex_clocklock`, Windows `WaitForSingleObject`) 및 `ShmMpmcRingBus::publish_us()` 추가.
  - `publish()` / `publish_us()`에 `max_write_seq` 기반 **Writer 락 내부 Backpressure HWM 재검증** 추가.
  - `sub.is_sleeping` 구독자 단독 소유화 + `ring_doorbell_if_sleeping()` 송신 실패 시 동일 세대 `sleeping_mask` 비트 안전 복원.
  - `load_sleeping_mask()`, `validate_sub_slot()`, `count_other_active_subscribers()` 추가.
- **`include/IpcRingBridge.hpp`**:
  - 동기 경로 기본 Writer 락 대기 상한을 **`250us`**(`kDefaultSyncWriterWaitUs`)로 축소하고 설정/오버라이드 가능하게 구성.
  - **64슬롯 토픽별 등록 버전 BP 캐시(`BpCacheEntry`)**: `(topic, peer_count, reg_version, hard_head)` 검증 + 락 내부 HWM 초과 시 캐시 무효화 후 1회 실시간 재스캔·재검증.
  - **Lock-Free Doorbell Coalescing**: `deferred_meta_` **세대 단조 증가 CAS(`updateDeferredMeta`)**로 슬롯 재사용 메타 덮어쓰기 차단, 송신 실패 시 최대 8회 자동 재시도 복구(`recoveredNotifications`), Lock-Free 256버킷 **Doorbell 지연 계측(`doorbellDelayAvgUs / P99Us / MaxUs`)**, 도메인 활성 구독자 수 기반 `minPeers` 판정.
- **`include/SyncTopicRoute.hpp`**:
  - `SyncSendPolicy{writer_lock_wait_us = 250u}` 및 `setWriterLockWaitUs()` / 호출별 오버라이드 추가.
  - 모든 `registerPeer()` / `unregisterPeer()`(1-인자·2-인자)에서 `reg_version_` 단조 증가 및 BP 캐시 무효화 연계.

### 시험 · 계측 · CI (`test/`, `scripts/`, `.github/`)
- **`test/shm_ring_test.cpp`**:
  - `SparseHistogram` 도입으로 `finalized_summaries_` 런당 메모리 95%+ 절감(61.6 KB → ~1~3 KB).
  - 완료된 Run 이후 도착한 패킷을 `late_after_finalize` / `late_duplicates`로 별도 집계하고 PASS 조건에 포함.
  - `sustained` strict 게이트(`<= 25k/s`)에 `rate_met` 포함, Windows `pace_until_ns()` 1.5ms 양자화 `::Sleep()` 적용.
  - `route-check` 4종 계약 검증 확장: 기본 2채널 · 동적 1-인자 해제/재기동/슬롯 재사용 · **Doorbell 3회 실패 주입 자동 복구** · **Coalescing 활성 4-스레드 다중 발행 + Backpressure 포화 락 내부 차단**.
  - `--writer-lock-wait-us`, `--send-retry-limit`(기본 `0`, A/B 지원), `--topo-burst-cycles` 추가.
- **`test/topology_suite.inc`**:
  - 양방향 다중 토픽 반복 Burst(`--topo-burst-cycles N --rest-ms 1000`) 추가 — **HF 휴지 중 LF UDP 지속 전송(`lf_during_hf_rest`) 검증**.
  - `same` / `disjoint` / `balanced` / `hotspot` 레이아웃 지원 및 `PERF_JSON` 확장(`writer_lock_wait_us`, `retry_limit`, `retry_success`, `retry_fail`, `hf_p999_us`, `lf_p999_us`, `doorbell_delay_avg_us/p99_us/max_us`, `recovered_notifications`).
- **`.github/workflows/shmipc-ci.yml` & `scripts/summarize_perf.py`**:
  - 4개 Gate + Linux/Windows 각각 2개 기본 성능 Job(총 8개) 및 모든 기존 회귀 시험의 합집합 유지 + 기본 CI에 Writer 대기/재시도 정책 A/B, `same`/`disjoint`, 양방향 25k Burst x3 + 1s Rest 추가.
  - `workflow_dispatch`의 `run_full_matrix: true` 선택 실행 시 **13단계 × 1/20/40/80/100 전체 매트릭스(지속 10초, Burst 10회 + 1초 휴지)** 및 양쪽 OS에서 동일한 6개 양방향 25k x10 반복 Burst 조건 실행.
  - `summarize_perf.py`에 `route_check` 4계약 표, Duplex `WLock/RetLim`, `HF/LF P99/99.9`, `DBDel Avg/P99`, `TxFail (W/BP/RetOk/RetFl)`, 구버전 `rate_met` 누락 시 `N/A` 반영.

- **플랫폼 시험 일치 보강**: `scale-and-coalesce`, `repeated-13stage`, `full-matrix`는 각각 Linux/Windows OS matrix를 사용하여 동일한 명령 목록·입력·PASS 기준으로 실행한다. 기존 Windows 단독 시험과 Linux 단독 시험을 합쳐 적용하고 중복 조건은 제거했다. `run_scale_and_coalesce`, `run_13stage_repeated`는 양쪽 OS에 공통 적용되며 기존 Windows 전용 실행 옵션은 제거했다. 전체 시험은 `run_full_matrix=true`일 때 양쪽에서만 추가 실행된다. 성능 로그와 아티팩트는 OS별로 구분한다. 기존 25k 초과 측정 전용 판정 정책은 변경하지 않았다. Windows의 memory `pss_kb`는 PrivateUsage, Linux는 PSS이며 직접 동등 비교할 수 없다. 발행자별 독립 Burst 방식과 IPC 소스는 변경하지 않았다.

---

## 2. GPT 프롬프트 ① — 패치 반영, 커밋/푸시 및 GitHub Actions 실행

```text
[작업 요청: ShmIPC v3.4 패치 반영, 커밋/푸시 및 GitHub Actions 실행]

대상 저장소: https://github.com/ryudegel/ShmIPC (브랜치: main, 기준 커밋: bd35b26, 강제 푸시 금지)
적용 파일: shmipc_v34_optimized.patch (또는 ShmIPC_v34_github_ready.zip)

수행 절차:
1. 저장소 루트(main, bd35b26)에서 패치를 적용해줘:
   - 패치 사용 시: git apply --check shmipc_v34_optimized.patch && git apply shmipc_v34_optimized.patch
   - ZIP 사용 시: ShmIPC_v34_github_ready.zip 압축 해제 후 ShmIPC-main/ 내부 변경 파일 반영
   (주의: .patch / .zip 파일 자체는 저장소에 커밋하지 말 것)

2. git status / git diff --stat 으로 아래 8개 파일만 변경되었는지 확인하고 민감 용어 0건을 검증해줘:
   - include/ShmMpmcRing.hpp
   - include/IpcRingBridge.hpp
   - include/SyncTopicRoute.hpp
   - test/shm_ring_test.cpp
   - test/topology_suite.inc
   - scripts/summarize_perf.py
   - .github/workflows/shmipc-ci.yml
   - docs/GPT_HANDOFF_GUIDE.md

3. 로컬 Release(-Wall -Wextra -Werror) 빌드 후 아래 3개 스모크를 확인해줘:
   - ./build/shm_ring_test --role route-check --domain 17
   - ./build/shm_ring_test --role topology --duplex --domain 87 --apps 20 --pubs 2 --hf-topics 5 --topo-hf-receivers 20 --overlap 2 --lf-topics 4 --lf-rate 5 --topology-layout balanced --rate 25000 --duration 3 --coalesce-min-peers 16 --writer-lock-wait-us 250 --send-retry-limit 0
   - ./build/shm_ring_test --role topology --duplex --domain 88 --apps 20 --pubs 2 --hf-topics 5 --topo-hf-receivers 20 --overlap 2 --lf-topics 4 --lf-rate 10 --topology-layout balanced --count 25000 --topo-burst-cycles 2 --rest-ms 1000 --coalesce-min-peers 16 --writer-lock-wait-us 2000 --send-retry-limit 10

4. 아래 커밋 메시지로 커밋하고 origin/main에 일반 push(강제 푸시 금지)해줘:

perf: harden SyncTopicRoute concurrency, post-lock BP, doorbell recovery, and symmetric cross-platform 2-tier CI matrix

- Add configurable SyncSendPolicy (default writer_lock_wait_us=250us, 0=trylock), ShmRobustMutex::lock_us(), and post-lock Backpressure HWM re-check in ShmMpmcRingBus::publish()/publish_us()
- Upgrade IpcRingBridge BP cache to 64-slot per-topic BpCacheEntry with registration version & peer_count validation plus invalidateBpCache() on register/unregister/reprobe
- Harden Lock-Free Doorbell Coalescing with monotonic-generation CAS metadata, subscriber-owned is_sleeping, sleeping_mask restoration & automatic retry recovery on doorbell send failure, and lock-free doorbell delay histogram metrics
- Add SparseHistogram for finalized_summaries_ memory reduction, separate late/late-duplicate post-finalize tracking, strict rate_met gating in sustained tests, Windows quantized Sleep pacing, and 4-contract route-check (dual route, dynamic restart, doorbell failure injection, coalescing+BP saturation)
- Add duplex multi-topic repeated burst+rest mode (verifying LF UDP activity during HF rest), same/disjoint layouts, writer-wait/retry A/B policy flags, extended PERF_JSON metrics, summarize_perf.py updates, and shared Linux/Windows regression and optional full 13-stage x 1/20/40/80/100 workflow_dispatch CI matrices

5. push로 실행된 GitHub Actions("ShmIPC Build, Mixed & 13-Stage Perf CI") 완료 후 Run URL과 8개 기본 Job PASS/FAIL 현황을 보고해줘.
   (전체 13단계 x 1/20/40/80/100 풀 매트릭스는 필요 시 workflow_dispatch에서 run_full_matrix=true로 별도 트리거)
```
