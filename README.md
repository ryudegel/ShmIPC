# ShmIPC (shm-mpmc-ring)

C++17 기반 **크로스플랫폼(Windows / Linux) 공유 메모리 MPMC 링버퍼 + 1바이트 Coalesced UDP Doorbell** 로컬 IPC 가속 라이브러리 및 통합 검증 스위트입니다.

다수의 로컬 프로세스(최대 80~100개)가 동일 토픽 데이터를 수신해야 하는 환경에서 기존 루프백 UDP $O(N)$ 팬아웃의 시스템 콜·커널 복사 병목을 $O(1)$ 공유 메모리 단일 기록으로 대체하고, 기존 공개 헤더(ABI)와 제어 UDP 프로토콜을 유지한 채 내부 전송 계층만 교체할 수 있도록 설계되었습니다.

---

## 주요 특징

- **O(1) MPMC 공유 메모리 링버퍼 (`include/ShmMpmcRing.hpp`):**
  - 64B 캐시라인 정렬 · 2,048B 인라인 슬롯(`16,384` 슬롯 ≈ 34.6 MB, 시스템 전체 1회 매핑).
  - C++17 `std::atomic<uint64_t>` 워드 기반 Lock-Free Seqlock 소비 (Data Race / UB 제거).
  - OS 네이티브 Robust Mutex (Linux `PTHREAD_MUTEX_ROBUST` + `CLOCK_MONOTONIC`, Windows `CreateMutexA`)로 발행 프로세스 강제 종료 시 데드락 없이 자동 복구.
  - Windows `windows_shared_memory`(순수 RAM 페이지파일 백킹) 및 `SIO_UDP_CONNRESET(10054)` 예외 방어 내장.
  - Boost(`Boost.Interprocess`, `Boost.Lockfree`)가 설치된 환경에서는 자동 사용하고, 없는 환경에서는 OS 네이티브 SHM 및 C++17 Bounded MPMC Lock-Free Queue로 자동 폴백.
- **ABI 무파괴 브리지 (`include/IpcRingBridge.hpp`):**
  - 기존 IPC 라이브러리의 공개 헤더를 변경하지 않고 `.cpp` 내부 컨텍스트(PIMPL)에 컴포지션으로 통합.
  - 토픽 구독자 대상 타겟팅 Doorbell (`SubSlotRef` 세대 검증) 및 죽은 포트 500ms 재탐색 스로틀링.
  - 링이 실제로 `EMPTY`일 때만 수면 진입(`try_enter_sleep`)해 고부하 구간 가짜 Doorbell 차단.
- **비동기 디스패치 큐 (`include/AsyncDispatchQueue.hpp`):**
  - 외부 수신 콜백(네트워크/DDS 등)과 로컬 SHM 저장·IPC 팬아웃을 Lock-Free 큐 + 사전 할당 슬롯 풀로 분리.
  - 2 KB 미만 페이로드 & 128B 미만 토픽명 기준 힙 할당 0회, `maxExtraBytes` 대용량 OOM 방어, `condition_variable` Lost Wakeup 차단.
- **단일 형상 멀티프로세스 시험 스위트 (`test/shm_ring_test.cpp`):**
  - 하나의 실행 파일로 `host` / `pub` / `sub`(`sup`) / `pubsub` / `bench` / `chaos` 전 역할 수행.

---

## 저장소 구조

```text
shm-mpmc-ring/
├── CMakeLists.txt
├── README.md
├── .gitignore
├── .gitattributes
├── docs/
│   └── DESIGN_AND_REVIEW.md      # 병목 분석, 아키텍처 설계, 코드 리뷰 보완 내역
├── include/
│   ├── ShmMpmcRing.hpp           # MPMC 2KB SHM 링버퍼 + Robust Mutex + Atomic Seqlock
│   ├── IpcRingBridge.hpp         # ABI 무파괴 송수신 브리지 + 타겟 Doorbell + 죽은 피어 스로틀링
│   └── AsyncDispatchQueue.hpp    # 수신 콜백 격리용 Lock-Free Zero-Allocation 디스패치 큐
└── test/
    └── shm_ring_test.cpp         # 단일 형상 통합 시험 프로그램 (레이턴시 스윕 & 동적 카오스)
```

---

## 빌드 방법

### Linux (GCC / Clang)
```bash
# CMake 빌드
cmake -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j

# 또는 단일 명령 직접 빌드
g++ -O3 -std=c++17 -Wall -Wextra -Iinclude test/shm_ring_test.cpp -pthread -lrt -o shm_ring_test
```

### Windows (CMake + MSVC)
```powershell
# CMake 빌드 (Boost 사용 시 -DBOOST_ROOT 지정, 미지정 시 OS 네이티브 자동 폴백)
cmake -B build -A x64 -DBOOST_ROOT=C:/local/boost_1_84_0
cmake --build build --config Release

# 또는 Developer Command Prompt 단일 명령 빌드
cl /O2 /EHsc /std:c++17 /Iinclude test\shm_ring_test.cpp ws2_32.lib /Fe:shm_ring_test.exe
```

---

## GitHub Actions 자동 검증

[Actions 실행 결과](https://github.com/ryudegel/ShmIPC/actions/workflows/ci.yml)에서 Linux GCC(네이티브/Boost), Linux Clang(네이티브), Windows MSVC(네이티브) 빌드 및 테스트 결과를 확인할 수 있습니다. 커밋(push), Pull Request 또는 Actions의 Run workflow 메뉴로 실행됩니다.

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release -DSHM_IPC_NO_BOOST=ON
cmake --build build --config Release --parallel
ctest --test-dir build -C Release --output-on-failure --verbose
```

CTest는 직접 발행, 비동기 큐 경유 발행, 복수 Pub/Sub 카오스의 3개 소규모 정확성 시험을 수행합니다. 벤치마크는 전체 구독자·run 통계, 메시지 개수, 유실·중복·오버런·손상·자기 에코 및 자식 프로세스 종료 상태를 검사하며, 불합격 시 0이 아닌 종료 코드를 반환합니다. 카오스 시험은 생존 및 정상 종료 프로세스의 통계와 동적 합류 구독을 확인합니다. 랜덤 강제 종료는 락 보유 중 사망을 반드시 재현하는 시험은 아닙니다.

`-DSHM_IPC_NO_BOOST=ON`으로 네이티브 경로를 강제하거나, Boost 헤더 설치 후 `-DSHM_IPC_REQUIRE_BOOST=ON`으로 Boost 두 경로를 강제 검증할 수 있습니다. Windows에서는 CMake 명령에 `-A x64`를 사용합니다. CI는 공유 러너의 성능 편차를 고려해 레이턴시나 Doorbell 비율을 합격 기준으로 사용하지 않습니다.

---

## 시험 실행 방법

### 1) 수동 실행 (동일 바이너리로 역할만 지정)
```bash
# 터미널 1: Host 최우선 실행 (SHM 링 및 피어 레지스트리 생성)
./shm_ring_test --role host --domain 77 --topic SensorPoseTopic --duration 60

# 터미널 2~N: 구독자 프로세스 실행 (sub 또는 sup 모두 지원)
./shm_ring_test --role sup --domain 77 --topic SensorPoseTopic --duration 60

# 터미널 N+1: 발행자 프로세스 실행 (메시지 크기별 x 개수별 레이턴시 스윕)
./shm_ring_test --role pub --domain 77 --topic SensorPoseTopic \
  --sizes 128,512,1024,1400,1900 --counts 1000,5000,25000 --rate 25000
```

### 2) 자동 시험 1 — 1 Pub + N Sub 크기·개수별 레이턴시 매트릭스 (`--role bench`)
```bash
# 20개 Sub, 크기 5종 x 개수 2종 스윕 (25,000 msg/s)
./shm_ring_test --role bench --subs 20 --sizes 128,512,1024,1400,1900 --counts 1000,5000 --rate 25000

# 80개 Sub + AsyncDispatchQueue 경유 시험 (1.4 KB, 10,000건, 25,000 msg/s)
./shm_ring_test --role bench --subs 80 --sizes 1400 --counts 10000 --rate 25000 --via-async-queue
```

### 3) 자동 시험 2 — 복수 Pub + 복수 Sub 동적 랜덤 추가/삭제/강제종료 (`--role chaos`)
```bash
./shm_ring_test --role chaos --pubs 4 --subs 12 --size 1400 --rate 2000 --duration 12 --interval-ms 250
```

---

## 첨부 소스에 기록된 기존 검증 결과 (Linux GCC 12.2, `-O3 -std=c++17 -Wall -Wextra -Werror`)

- **컴파일 검증:** 네이티브 폴백 경로 및 Boost(`Interprocess`/`Lockfree`) 경로 모두 경고 0건 통과.
- **1 Pub → 20 Sub 크기·개수별 스윕 (`128B~1900B × 1,000 / 5,000건`, `25,000 msg/s`):**
  - 전체 `600,000 / 600,000`건 수신 완료 (유실 0건, Overrun 0건, 체크섬 손상 0건, 자기 에코 0건, Min 레이턴시 `0.7~4.7 µs`).
- **1 Pub → 80 Sub (`1400B × 10,000건`, `--via-async-queue`, `25,000 msg/s`):**
  - 전체 `800,000 / 800,000`건 수신 완료 (유실 0건, Overrun 0건, 손상 0건).
  - Doorbell UDP 호출 `8,358회` / 기존 UDP `800,080회` (**1.045%**, 소켓 송신 약 **99% 절감**).
- **복수 Pub + 복수 Sub 카오스 시험 (`4 Pub + 12 Sub`, 6초간 250ms 주기 랜덤 이벤트):**
  - 이벤트: `+PUB=4`, `+SUB=5`, `-PUB(정상)=2`, `!KILL_PUB(SIGKILL)=4`, `-SUB(정상)=3`, `!KILL_SUB(SIGKILL)=4`.
  - 생존 Sub `10/10` 정상(`413,758건`), 동적 합류 Sub `4/4` 실시간 수신, Host `44,662건` 수신(8개 고유 Pub), `corrupt=0`, `self_echo=0`, 락 펜딩 0건 (`[PASS]`).

상세 설계 배경, 아키텍처 다이어그램, 코드 리뷰 보완 내역은 [`docs/DESIGN_AND_REVIEW.md`](docs/DESIGN_AND_REVIEW.md)를 참고하세요.
