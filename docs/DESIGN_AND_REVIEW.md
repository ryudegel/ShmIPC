# Shared-Memory MPMC Ring Buffer + Coalesced Doorbell 설계 및 검증 문서

## 1. 문제 배경 및 병목 분석

로컬 노드 내에서 동일 토픽 데이터를 수신해야 하는 프로세스(구독자) 수가 증가할 때, 기존 **루프백 UDP 유니캐스트 $O(N)$ 팬아웃 구조**에서는 다음 두 가지 병목이 동시에 발생합니다.

| 조건 (1.4 KB 페이로드 기준) | 초당 처리량 | 건당 소요 시간 | 초당 `sendto()` | 루프백 복사량 | 비고 |
|---|---:|---:|---:|---:|---|
| **구독자 1개 (실측)** | 25,000건/초 | 40 µs | 25,000회 | 35 MB/s | 정상 동작 |
| **구독자 20개 (실측)** | 3,000건/초 | 333 µs | 60,000회 | 84 MB/s | 단일 소켓 루프 포화 |
| **구독자 20개 (목표 환산)** | 25,000건/초 | 40 µs 이내 | 500,000회 | 700 MB/s | 시스템 콜 한계 초과 |
| **구독자 80개 (확장 목표)** | 25,000건/초 | 40 µs 이내 | **2,000,000회** | **2.8 GB/s** | 기존 방식 시 ~800건/초 추락 |

### 핵심 원인
1. **외부 수신 콜백 블로킹:** 네트워크/DDS 수신 콜백 스레드가 공유 메모리 저장과 $O(N)$ 로컬 IPC 팬아웃을 동기 처리하면, 구독자 수에 비례해 콜백 반환이 지연되며 수신 큐 오버플로(`SAMPLE_LOST` 등)가 발생합니다.
2. **$O(N)$ 소켓 시스템 콜 및 커널 복사 한계:** 구독자 19개 증가 시 건당 +293 µs(구독자당 +15.4 µs)가 선형 누적됩니다. 다중 소켓이나 배치 전송을 적용해도 구독자 80개 기준 **2.8 GB/s 루프백 복사량**을 피할 수 없습니다.

### 아키텍처 대안 비교 (구독자 80개 · 1.4 KB · 25,000건/초)

| 검토 방안 | 초당 `sendto()` | 커널 복사량 | 기존 라이브러리 수정 | 80개 확장성 | 판정 |
|---|---:|---:|---|---|---|
| 다중 소켓 병렬 팬아웃 | 2,000,000회 | 2.8 GB/s | 없음 | 불가 | 임시 완화 |
| 16~32건 배치(Batch) 전송 | 62,500회 | 2.8 GB/s | 극소 | 불가 (2.8 GB/s 포화) | 20개 한계 |
| UDS / Named Pipe / 로컬 멀티캐스트 | 2,000,000회 | 2.8 GB/s | 중간~큼 | 불가 ($O(N)$ 한계) | 기각 |
| **SHM 2 KB MPMC 링버퍼 + 1B Doorbell** | **고부하 시 0회** | **0 MB/s** (SHM 35 MB/s 1회) | **최소** (내부 IPC 교체) | **가능 (N=100+)** | **최종 채택** |

---

## 2. 목표 아키텍처

### 설계 원칙
- **응용 SW 수정 및 재컴파일 최소화 (ABI 보호):** `IpcRingBridge`와 `AsyncDispatchQueue`를 상속이 아닌 컴포지션(PIMPL 내부 컨텍스트) 구조로 분리해 기존 공개 헤더 레이아웃을 유지합니다.
- **MPMC 단일 링버스 + 기존 UDP 제어 패킷 공존:** Host(브로커)와 모든 응용 프로세스가 동일한 `ShmMpmcRingBus`로 발행·수신합니다. 1바이트 Doorbell(`0xDB`) 외의 일반 UDP 제어 패킷(토픽 생성 알림, 저빈도 중요 제어 토픽 등)은 기존 UDP 경로와 100% 공존합니다.
- **2 KB 인라인 / 2 KB 초과 PK 조회 규칙 정합:** 기존 2 KB 미만 인라인 패킷은 링 슬롯(2,048B)에 $O(1)$ 1회 기록하고, 2 KB 초과 대용량 데이터는 기존 공유 메모리 저장 후 생성된 경량 키(PK) 패킷을 동일 링으로 전달합니다.
- **수신 콜백 격리 (`AsyncDispatchQueue`):** 외부 수신 콜백과 로컬 IPC 발행 사이에 Lock-Free 큐 + 사전 할당 슬롯 풀을 두어 수신 스레드 블로킹과 힙 할당(2 KB 미만 & 토픽명 <128B 기준 0회)을 차단합니다.

### 데이터 흐름 시퀀스

```text
[1] 기동 및 최초 토픽 생성 (기존 제어 흐름 유지)
Host (최우선 기동)                        신규 피어 프로세스                 기존 피어 프로세스
  |-- SHM MPMC 링 생성 + Robust Mutex 초기화
  |-- SHM 토픽 피어 테이블 등록
  |                                       |-- SHM MPMC 링 Attach (슬롯 등록)
  |                                       |-- SHM 토픽 피어 테이블 갱신 (죽은 PID 삭제)
  |                                       |-- 로컬 map(토픽, 피어포트) 로드
  |  <======== 기존 UDP 제어 패킷: "토픽 생성 알림(토픽명, 내 포트)" ========|========>
  |-- 로컬 map에 신규 포트 추가                                             |-- 로컬 map에 신규 포트 추가

[2] 데이터 발행 및 소비 (Host와 모든 응용 프로세스 동일)
[외부 수신 콜백] --(AsyncDispatchQueue, 0 alloc)--> [Dispatch 워커] --+
                                                                      |-> IpcRingBridge::trySendStoredPacket()
[응용 SW 직접 발행] --------------------------------------------------+
   1) ShmRobustMutex 획득 -> SHM 링에 O(1) 1회 Atomic 기록 -> write_seq(seq_cst) 커밋 -> Mutex 해제
   2) 해당 토픽 피어 목록 순회 -> is_sleeping == 1 인 구독자에게만 1B UDP Doorbell(0xDB) 전송

[수신 루프 (IpcRingBridge::receiveOnce)]
   1) Lock-Free Seqlock으로 링 소비 (자기 에코 및 미구독 토픽은 8B 헤더 비교로 memcpy 없이 스킵)
   2) 링이 실제로 EMPTY일 때만 Dekker(seq_cst) 핸드셰이크 후 UDP recvfrom(50ms 타임아웃) 수면 진입
   3) 1B(0xDB)는 Doorbell로 폐기, 일반 UDP 제어 패킷은 기존 핸들러로 전달
```

### 공유 메모리 레이아웃 및 메모리 영향도
- **세그먼트 크기 (`shm_mpmc_v2_ring_d<domain_id>`):** 헤더(64B) + POSIX Mutex(64B) + `write_seq`(64B) + 구독자 슬롯 `128 × 64B`(8 KB) + 링 슬롯 `16,384 × 2,112B`(34.6 MB) = **총 약 34.6 MB** (25,000건/초 기준 0.65초 버퍼).
- **물리 RAM 증가량:** 시스템 전체에서 **SHM 34.6 MB 1회만 점유**하며 구독자 80개 실행 시에도 80배가 되지 않습니다.
  - Linux 검증 지표: `top`의 `RES`(중복 합산 착시)가 아닌 `smem` / `/proc/<pid>/smaps_rollup`의 `PSS` 및 `RssAnon`.
  - Windows 검증 지표: 작업 관리자의 `전용 작업 집합(Private Working Set)`.

### Windows / Linux 구현 기준

| 구성 요소 | Windows | Linux | 비고 |
|---|---|---|---|
| **SHM 매핑** | `bip::windows_shared_memory` (또는 `CreateFileMappingA`) | `bip::shared_memory_object` (또는 `shm_open`) | Windows 디스크 파일 백킹 I/O 지터 방지를 위해 RAM 페이지파일 백킹 사용 |
| **Writer 락** | Win32 `CreateMutexA` (`WAIT_ABANDONED`) | `PTHREAD_MUTEX_ROBUST` (`EOWNERDEAD`) + `CLOCK_MONOTONIC` | 프로세스 강제 종료 시 커널 자동 락 회수, 미커밋 슬롯 자동 덮어쓰기 |
| **Reader 동기화** | C++17 `std::atomic<uint64_t>` 워드 Seqlock + `seq_cst` Dekker | 동일 | 100% Lock-Free, C++17 표준 Data Race(UB) 제거 |
| **UDP 예외 방어** | `WSAIoctl(SIO_UDP_CONNRESET, FALSE)` | 불필요 | 종료된 포트 송신 후 `WSAECONNRESET(10054)` 차단 |

---

## 3. 코드 리뷰 및 핵심 보완 사항

1. **C++17 Atomic Seqlock 적용 (`ShmMpmcRing.hpp`):** 원시 `memcpy` 대신 64비트 `std::atomic<uint64_t>` 워드 단위 `relaxed` 로드/스토어와 `acquire`/`release` 펜스를 조합해 표준 Data Race(UB)를 제거했습니다.
2. **Writer 크래시 경계 차단 (`ShmMpmcRing.hpp`):** `try_pop_filtered()` 최상단에서 전역 `write_seq`를 선검사하여 `write_seq` 커밋 직전 사망한 Writer의 미커밋 슬롯을 Reader가 먼저 읽는 문제를 원천 차단했습니다.
3. **토픽 타겟팅 Doorbell 및 죽은 피어 스로틀링 (`ShmMpmcRing.hpp`, `IpcRingBridge.hpp`):**
   - 128슬롯 전체 깨우기(Thundering Herd) 대신 해당 토픽 구독자 목록의 `SubSlotRef(idx, generation)`만 타겟팅해 잠든 구독자만 깨웁니다.
   - 앱 1개 종료 시 전체 피어가 UDP 루프로 추락하던 일괄 폴백을 제거하고, 슬롯 미스 피어는 500ms 주기로만 재탐색하도록 스로틀링했습니다.
4. **가짜 Doorbell 차단 (`IpcRingBridge.hpp`):** `receiveOnce()`에서 `OK`(64건)와 `SKIPPED`(512건) 예산을 분리하고, 링이 실제로 `PopStatus::EMPTY`에 도달했을 때만 `try_enter_sleep()`을 호출합니다.
5. **Condition Variable Lost Wakeup 및 용량 상한 방어 (`AsyncDispatchQueue.hpp`):** `seq_cst` 펜스 후 `waiting_`이 `true`일 때만 `waitMutex_`를 획득해 `notify_one()`을 호출하여 고부하 시 뮤텍스 0회 · 유휴 시 1ms 헛잠 0%를 동시에 달성했습니다. 또한 `boost::lockfree` 16비트 인덱스 상한(`1..65534`)과 대용량 페이로드 총량 상한(`maxExtraBytes`)을 검증합니다.

---

## 4. 시험 검증 기준 및 체크리스트

| 시험 구분 | 검증 시나리오 | 합격 기준 |
|---|---|---|
| **성능 (1:N 매트릭스)** | `1 Host + 1 Pub + 20~80 Sub`, 크기 128B~1900B × 개수 스윕 | 유실 0건, 체크섬 손상 0건, 자기 에코 0건, 80개 고부하 시 Doorbell UDP < 1% |
| **비동기 큐 연동** | `AsyncDispatchQueue` 경유 1.4 KB × 80 Sub 연속 발행 | 큐 드롭 0건, 수신 콜백 블로킹 없음 |
| **동적 카오스 (MPMC)** | 복수 Pub + 복수 Sub 동작 중 랜덤 추가 / 정상 종료 / 강제 종료(`SIGKILL`/`TerminateProcess`) | Robust Mutex 자동 복구(행 0건), 좀비 슬롯 회수, 동적 합류 Sub 실시간 수신 100%, 손상 0건 |
| **컴파일 품질** | GCC/Clang/MSVC C++17 `-Wall -Wextra -Werror` (Boost 유/무 모두) | 경고 0건, 에러 0건 |
