# ShmIPC Phase 1b 리뷰 수정(P0-1~P0-3, P1-1) 및 시험 결과 보고서

- **작성일:** 2026-12-19
- **기준 리뷰:** `ShmIPC_Phase1b_Review_and_Fix_Plan.md`
- **Phase 1a 무결성(0바이트 변경 검증):**
  - `include/ShmRingV4.hpp`: `a895761f1bdbcee2a91c56c75315c3a90aaadfa3` (일치)
  - `include/PeerRegistryV4.hpp`: `f4bb711745a50f16102f7b760dd2877d6f67a4bf` (일치)
  - `test/shm4_phase1a_test.cpp`: `0381b8003ed53ee4e3e2ad6114a853cb66de3b26` (일치)

---

## 1. 리뷰 지적 항목별 수정 내역 (P0-1 ~ P0-3, P1-1)

| 항목 | 수정 파일 | 수정 내용 |
| --- | --- | --- |
| **P0-1**<br>SHM 라우팅과 로컬 매핑 분리 | `include/MultiRingManagerV4.hpp` | • `resolve_route()`가 `rings_` 존재 여부가 아니라 **XML 채널 정의(`xml_channels_by_port_`)의 `transport` 속성만 단일 기준**으로 SHM/UDP를 결정하도록 수정.<br>• `init_as_peer()`에 선택 인자 `publish_only_ports = {}` 추가: 발행 전용 링은 `register_subscriber = false`로 매핑해 불필요한 Subscriber Slot 점유 및 RingWide BP 영향을 제거.<br>• `publish_topic()`에서 XML상 SHM 토픽인데 로컬에 미매핑된 경우 암묵적 UDP fallback 없이 즉시 `PublishResultV4::NOT_ATTACHED` 반환. |
| **P0-2**<br>Doorbell 통계 Data Race 제거 | `include/DoorbellV4.hpp` | • `LoopbackDoorbellSocketV4` 내부 통계 카운터(`sent_ok_`, `send_failed_`, `recv_ok_`, `recv_malformed_`, `recv_errors_`)와 `local_port_`/`connreset_disabled_`를 `std::atomic`으로 전환.<br>• `stats()` 반환형을 내부 참조에서 **값 복사 스냅샷(`DoorbellSocketStatsV4`)**으로 변경. |
| **P0-3**<br>Manager 종료와 Waiter 수명 보장 | `include/MultiRingManagerV4.hpp`<br>`include/DoorbellV4.hpp` | • `request_stop()`(신규 진입 차단 → Doorbell 수신 스레드 종료 → 모든 `RingWakeWaiterV4` 깨우기)과 `shutdown()`(종료 정리)을 분리하고 호출자 종료 계약(`request_stop → 외부 스레드 join → shutdown`)을 명시.<br>• `RingWakeWaiterV4`에 `active_waiters_` 및 `wait_until_idle()`을 추가해 `shutdown()`이 `waiters_.clear()` 및 링 retire 전에 진행 중인 `wait_for_data()`를 안전하게 드레인. |
| **P1-1**<br>Doorbell `sleep_ticket` 정확 일치 검증 | `include/DoorbellV4.hpp`<br>`include/MultiRingManagerV4.hpp` | • Phase 1a 코드 변경 없이 `RingWakeWaiterV4::wait_for_data()`가 `mtx_` 보유 하에 `try_enter_sleep()` 직후 `in_sleep_ = true`, `current_sleep_ticket_ = ring.my_sleep_ticket()`을 기록하고, `notify_wake_if_ticket_matches(ticket)`가 현재 수면 사이클과 정확히 일치하는 ticket만 기상시키도록 구현(이전 사이클 지연 Doorbell에 의한 불필요한 wake 0건).<br>• `poll_and_dispatch_doorbell()`에서 `my_instance_id_ == 0` 또는 `my_slot_gen() == 0`(발행 전용/미등록 슬롯)일 때 검사를 건너뛰지 않고 무조건 거부하도록 강화. |

---

## 2. 로컬 빌드 및 시험 결과

* **컴파일 환경:** `g++ 12.2.0 -std=c++17 -O2 -D_FORTIFY_SOURCE=2 -Wall -Wextra -Werror`
* **원격 CI 4종(Linux GCC Boost/Native, Clang Native, Windows MSVC Native):** `safety-fix` 푸시 후 Actions 실행으로 최종 확인 예정.

| 바이너리 | 테스트 그룹 | 검증 내용 | 로컬 Linux |
| --- | --- | --- | :---: |
| `shm4_phase1a_test` | 기존 8개 그룹 전체 | Phase 1a `v2.6-lite` 회귀 (0B 변경) | **8/8 PASS** |
| `shm4_phase1b_test` | 기존 6개 그룹 (`#1~#6`) | XML 20링, 40B Wire, 유실/중복/41B, 20링 동시 격리, UDP 공존, 실제 자식 3-링 Cleanup | **6/6 PASS** |
| `shm4_phase1b_test` | `SHM4_P1b_P01_RouteSeparation_And_PublishOnly` | X 구독 / Y 발행 전용(슬롯 0·BP 영향 0) / Z 미매핑(`NOT_ATTACHED`, UDP 콜백 0회) / 기존 UDP 정상 | **PASS** |
| `shm4_phase1b_test` | `SHM4_P1b_P02_ConcurrentDoorbellStats_NoRace` | 4-스레드 동시 `send_wake()` + 동시 `stats()` 스냅샷 조회, 성공/실패 합계 정확 일치 | **PASS** |
| `shm4_phase1b_test` | `SHM4_P1b_P03_WaiterShutdown_And_RepeatedInit` | 2000ms 대기 중인 소비자 `request_stop()` 즉시 기상·종료 + 3회 반복 기동/종료 | **PASS** |
| `shm4_phase1b_test` | `SHM4_P1b_P11_SleepTicket_ExactCycleValidation` | 이전 사이클 지연 `sleep_ticket` 거부, 발행 전용 링 거부, 정확 일치 `ticket` 정상 기상 | **PASS** |

* **합계:** Phase 1a **8/8 PASS** + Phase 1b **10/10 PASS** (총 **18/18 PASS**, 실패 0건).
* **Phase 2 / Gate 0b 이월 유지:** 공용 `DoorbellDispatcher`, `sleeping_mask` Hint 최적화, `ch0` 공용 링, 대규모 성능시험 및 실제 Agent/UDP 통합은 계획대로 후속 단계 유지.
