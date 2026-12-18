#pragma once

#ifdef _WIN32
  #ifndef WIN32_LEAN_AND_MEAN
    #define WIN32_LEAN_AND_MEAN
  #endif
  #ifndef NOMINMAX
    #define NOMINMAX
  #endif
  #include <winsock2.h>
  #include <ws2tcpip.h>
  #include <mswsock.h>
  #include <windows.h>
  #include <intrin.h>
  #ifndef SIO_UDP_CONNRESET
    #define SIO_UDP_CONNRESET _WSAIOW(IOC_VENDOR, 12)
  #endif
  using ShmNativeSocket = SOCKET;
  constexpr ShmNativeSocket SHM_INVALID_NATIVE_SOCKET = INVALID_SOCKET;
#else
  #include <arpa/inet.h>
  #include <cerrno>
  #include <fcntl.h>
  #include <netinet/in.h>
  #include <pthread.h>
  #include <signal.h>
  #include <sys/mman.h>
  #include <sys/socket.h>
  #include <sys/stat.h>
  #include <sys/time.h>
  #include <time.h>
  #include <unistd.h>
  using ShmNativeSocket = int;
  constexpr ShmNativeSocket SHM_INVALID_NATIVE_SOCKET = -1;
#endif

// Boost.Interprocess 자동 감지 (강제 비활성화 시 -DSHM_IPC_NO_BOOST)
#if !defined(SHM_IPC_NO_BOOST) && defined(__has_include)
  #if __has_include(<boost/interprocess/mapped_region.hpp>)
    #define SHM_IPC_HAS_BOOST_INTERPROCESS 1
  #endif
#endif

#if defined(SHM_IPC_HAS_BOOST_INTERPROCESS)
  #include <boost/interprocess/mapped_region.hpp>
  #ifdef _WIN32
    #include <boost/interprocess/windows_shared_memory.hpp>
  #else
    #include <boost/interprocess/shared_memory_object.hpp>
  #endif
#endif

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <memory>
#include <new>
#include <string>
#include <string_view>
#include <thread>
#include <type_traits>
#include <utility>

namespace shm_ipc {

#if defined(SHM_IPC_HAS_BOOST_INTERPROCESS)
namespace bip = boost::interprocess;
#endif

// ============================================================================
// 설정 상수 (80~100개 앱 + Host · 2KB 미만 가변/고빈도 · 저메모리 34.6 MB 고정)
// 16,384슬롯 * 2,112B ≈ 34.6 MB (25,000건/초 기준 약 0.65초 버퍼)
// ============================================================================
constexpr uint32_t RING_SLOT_COUNT    = 16384; // 반드시 2의 거듭제곱
constexpr uint32_t RING_SLOT_MASK     = RING_SLOT_COUNT - 1;
constexpr uint32_t MAX_INLINE_PAYLOAD = 2048;  // 인라인 IPC 패킷의 링 수용 한도 (8의 배수)
constexpr uint32_t MAX_SUBSCRIBERS    = 128;   // Host + 최대 100개 앱 + 여유 슬롯 (<= 128)
constexpr uint32_t RING_MAGIC         = 0x53484D33u; // "SHM3" (v3 레이아웃 버전 격리)
constexpr uint32_t RING_VERSION       = 3u;
constexpr uint8_t  DOORBELL_BYTE      = 0xDBu;

static_assert((RING_SLOT_COUNT & (RING_SLOT_COUNT - 1)) == 0, "RING_SLOT_COUNT must be power of 2");
static_assert((MAX_INLINE_PAYLOAD % 8) == 0, "MAX_INLINE_PAYLOAD must be multiple of 8");
static_assert(MAX_SUBSCRIBERS <= 128, "sleeping_mask[2] supports up to 128 subscribers");
static_assert(std::atomic<uint64_t>::is_always_lock_free, "64-bit atomic must be lock-free");
static_assert(std::atomic<uint32_t>::is_always_lock_free, "32-bit atomic must be lock-free");

inline void cpu_relax() noexcept {
#if defined(_MSC_VER) && (defined(_M_IX86) || defined(_M_X64))
    _mm_pause();
#elif defined(__i386__) || defined(__x86_64__)
    __builtin_ia32_pause();
#elif defined(__aarch64__)
    asm volatile("yield" ::: "memory");
#else
    std::this_thread::yield();
#endif
}

inline uint64_t hash_topic(std::string_view name) noexcept {
    uint64_t h = 14695981039346656037ULL;
    for (unsigned char c : name) {
        h ^= c;
        h *= 1099511628211ULL;
    }
    return h;
}

inline uint32_t current_pid() noexcept {
#ifdef _WIN32
    return static_cast<uint32_t>(::GetCurrentProcessId());
#else
    return static_cast<uint32_t>(::getpid());
#endif
}

inline uint64_t steady_now_ns() noexcept {
    return static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(
            std::chrono::steady_clock::now().time_since_epoch()).count());
}

inline bool is_pid_alive(uint32_t pid) noexcept {
    if (pid == 0) return false;
#ifdef _WIN32
    HANDLE h = ::OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, FALSE, pid);
    if (!h) return (::GetLastError() == ERROR_ACCESS_DENIED);
    DWORD code = 0;
    const bool alive = (::GetExitCodeProcess(h, &code) != 0) && (code == STILL_ACTIVE);
    ::CloseHandle(h);
    return alive;
#else
    if (::kill(static_cast<pid_t>(pid), 0) == 0) return true;
    return (errno == EPERM);
#endif
}

// Windows 좀비 포트 송신 후 발생하는 WSAECONNRESET(10054) 차단 및 수신 타임아웃 설정
inline void configure_udp_socket_for_doorbell(ShmNativeSocket sock,
                                              uint32_t recv_timeout_ms = 500) noexcept {
    if (sock == SHM_INVALID_NATIVE_SOCKET) return;
#ifdef _WIN32
    BOOL new_behavior = FALSE;
    DWORD bytes_returned = 0;
    ::WSAIoctl(sock, SIO_UDP_CONNRESET,
               &new_behavior, sizeof(new_behavior),
               nullptr, 0, &bytes_returned, nullptr, nullptr);
    DWORD tv = static_cast<DWORD>(recv_timeout_ms);
    ::setsockopt(sock, SOL_SOCKET, SO_RCVTIMEO,
                 reinterpret_cast<const char*>(&tv), sizeof(tv));
#else
    struct timeval tv{};
    tv.tv_sec  = static_cast<time_t>(recv_timeout_ms / 1000);
    tv.tv_usec = static_cast<suseconds_t>((recv_timeout_ms % 1000) * 1000);
    ::setsockopt(sock, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
#endif
}

inline bool send_udp_loopback_raw(ShmNativeSocket sock,
                                  uint16_t target_port,
                                  const void* data,
                                  size_t len) noexcept {
    if (sock == SHM_INVALID_NATIVE_SOCKET || target_port == 0 || !data || len == 0) return false;
    sockaddr_in dst{};
    dst.sin_family      = AF_INET;
    dst.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    dst.sin_port        = htons(target_port);
    const auto sent = ::sendto(sock,
                               reinterpret_cast<const char*>(data),
                               static_cast<int>(len),
                               0,
                               reinterpret_cast<const sockaddr*>(&dst),
                               sizeof(dst));
    return sent > 0 && static_cast<size_t>(sent) == len;
}

// ============================================================================
// OS 네이티브 Robust Mutex (프로세스 사망 시 EOWNERDEAD / WAIT_ABANDONED 자동 복구)
// ============================================================================
enum class RobustLockResult { ACQUIRED, RECOVERED, TIMEOUT, FAILED };

class ShmRobustMutex {
public:
    ShmRobustMutex() = default;
    ~ShmRobustMutex() { close(); }
    ShmRobustMutex(const ShmRobustMutex&) = delete;
    ShmRobustMutex& operator=(const ShmRobustMutex&) = delete;

#ifdef _WIN32
    bool init_named(const std::string& unique_name) {
        close();
        const std::string mtx_name = "Local\\" + unique_name;
        hmutex_ = ::CreateMutexA(nullptr, FALSE, mtx_name.c_str());
        return (hmutex_ != nullptr);
    }

    bool init(int domain_id, bool /*is_owner*/) {
        return init_named("shm_mpmc_v3_ring_mtx_d" + std::to_string(domain_id));
    }

    void close() noexcept {
        if (hmutex_) { ::CloseHandle(hmutex_); hmutex_ = nullptr; }
    }

    RobustLockResult lock(uint32_t timeout_ms = 2000) noexcept {
        if (!hmutex_) return RobustLockResult::FAILED;
        const DWORD rc = ::WaitForSingleObject(hmutex_, timeout_ms);
        if (rc == WAIT_OBJECT_0)  return RobustLockResult::ACQUIRED;
        if (rc == WAIT_ABANDONED) return RobustLockResult::RECOVERED;
        if (rc == WAIT_TIMEOUT)   return RobustLockResult::TIMEOUT;
        return RobustLockResult::FAILED;
    }

    RobustLockResult lock_us(uint32_t timeout_us) noexcept {
        if (!hmutex_) return RobustLockResult::FAILED;
        const DWORD ms = (timeout_us == 0)
            ? 0u
            : static_cast<DWORD>((static_cast<uint64_t>(timeout_us) + 999ULL) / 1000ULL);
        const DWORD rc = ::WaitForSingleObject(hmutex_, ms);
        if (rc == WAIT_OBJECT_0)  return RobustLockResult::ACQUIRED;
        if (rc == WAIT_ABANDONED) return RobustLockResult::RECOVERED;
        if (rc == WAIT_TIMEOUT)   return RobustLockResult::TIMEOUT;
        return RobustLockResult::FAILED;
    }

    void unlock() noexcept {
        if (hmutex_) ::ReleaseMutex(hmutex_);
    }
#else
    bool init_posix(pthread_mutex_t* shm_mtx, bool initialize_new) noexcept {
        close();
        if (!shm_mtx) return false;
        if (initialize_new) {
            pthread_mutexattr_t attr;
            if (::pthread_mutexattr_init(&attr) != 0) return false;
            if (::pthread_mutexattr_setpshared(&attr, PTHREAD_PROCESS_SHARED) != 0 ||
                ::pthread_mutexattr_setrobust(&attr, PTHREAD_MUTEX_ROBUST) != 0) {
                ::pthread_mutexattr_destroy(&attr);
                return false;
            }
            const int rc = ::pthread_mutex_init(shm_mtx, &attr);
            ::pthread_mutexattr_destroy(&attr);
            if (rc != 0) return false;
        }
        mtx_ = shm_mtx;
        return true;
    }

    void close() noexcept { mtx_ = nullptr; }

    RobustLockResult lock(uint32_t timeout_ms = 2000) noexcept {
        if (!mtx_) return RobustLockResult::FAILED;

        // Fast-path: 무경합 시 clock_gettime() 및 timedlock 오버헤드 완전 제거
        int rc = ::pthread_mutex_trylock(mtx_);
        if (rc == 0) return RobustLockResult::ACQUIRED;
        if (rc == EOWNERDEAD) {
            if (::pthread_mutex_consistent(mtx_) == 0) return RobustLockResult::RECOVERED;
            ::pthread_mutex_unlock(mtx_);
            return RobustLockResult::FAILED;
        }
        if (rc != EBUSY) return RobustLockResult::FAILED;
        if (timeout_ms == 0) return RobustLockResult::TIMEOUT;

        struct timespec ts{};
#if defined(__GLIBC__) && (__GLIBC__ > 2 || (__GLIBC__ == 2 && __GLIBC_MINOR__ >= 30))
        ::clock_gettime(CLOCK_MONOTONIC, &ts);
        ts.tv_sec  += static_cast<time_t>(timeout_ms / 1000);
        ts.tv_nsec += static_cast<long>((timeout_ms % 1000) * 1000000L);
        if (ts.tv_nsec >= 1000000000L) { ts.tv_sec += 1; ts.tv_nsec -= 1000000000L; }
        rc = ::pthread_mutex_clocklock(mtx_, CLOCK_MONOTONIC, &ts);
#else
        ::clock_gettime(CLOCK_REALTIME, &ts);
        ts.tv_sec  += static_cast<time_t>(timeout_ms / 1000);
        ts.tv_nsec += static_cast<long>((timeout_ms % 1000) * 1000000L);
        if (ts.tv_nsec >= 1000000000L) { ts.tv_sec += 1; ts.tv_nsec -= 1000000000L; }
        rc = ::pthread_mutex_timedlock(mtx_, &ts);
#endif
        if (rc == 0) return RobustLockResult::ACQUIRED;
        if (rc == EOWNERDEAD) {
            if (::pthread_mutex_consistent(mtx_) == 0) return RobustLockResult::RECOVERED;
            ::pthread_mutex_unlock(mtx_);
            return RobustLockResult::FAILED;
        }
        if (rc == ETIMEDOUT) return RobustLockResult::TIMEOUT;
        return RobustLockResult::FAILED;
    }

    RobustLockResult lock_us(uint32_t timeout_us) noexcept {
        if (!mtx_) return RobustLockResult::FAILED;

        // Fast-path: 무경합 시 clock_gettime / futex 0회
        int rc = ::pthread_mutex_trylock(mtx_);
        if (rc == 0) return RobustLockResult::ACQUIRED;
        if (rc == EOWNERDEAD) {
            if (::pthread_mutex_consistent(mtx_) == 0) return RobustLockResult::RECOVERED;
            ::pthread_mutex_unlock(mtx_);
            return RobustLockResult::FAILED;
        }
        if (rc != EBUSY) return RobustLockResult::FAILED;
        if (timeout_us == 0) return RobustLockResult::TIMEOUT;

        // 타 코어 ~0.5us 임계 구역 중첩은 커널 진입 없이 짧은 마이크로 재시도로 해소
        for (int spin = 0; spin < 16; ++spin) {
            cpu_relax();
            rc = ::pthread_mutex_trylock(mtx_);
            if (rc == 0) return RobustLockResult::ACQUIRED;
            if (rc == EOWNERDEAD) {
                if (::pthread_mutex_consistent(mtx_) == 0) return RobustLockResult::RECOVERED;
                ::pthread_mutex_unlock(mtx_);
                return RobustLockResult::FAILED;
            }
            if (rc != EBUSY) return RobustLockResult::FAILED;
        }

        // 락 보유자가 OS 선점된 경우 커널 futex로 CPU를 즉시 양보 (최대 timeout_us 상한)
        struct timespec ts{};
        const uint64_t add_ns = static_cast<uint64_t>(timeout_us) * 1000ULL;
#if defined(__GLIBC__) && (__GLIBC__ > 2 || (__GLIBC__ == 2 && __GLIBC_MINOR__ >= 30))
        ::clock_gettime(CLOCK_MONOTONIC, &ts);
        const uint64_t total_ns = static_cast<uint64_t>(ts.tv_nsec) + add_ns;
        ts.tv_sec  += static_cast<time_t>(total_ns / 1000000000ULL);
        ts.tv_nsec  = static_cast<long>(total_ns % 1000000000ULL);
        rc = ::pthread_mutex_clocklock(mtx_, CLOCK_MONOTONIC, &ts);
#else
        ::clock_gettime(CLOCK_REALTIME, &ts);
        const uint64_t total_ns = static_cast<uint64_t>(ts.tv_nsec) + add_ns;
        ts.tv_sec  += static_cast<time_t>(total_ns / 1000000000ULL);
        ts.tv_nsec  = static_cast<long>(total_ns % 1000000000ULL);
        rc = ::pthread_mutex_timedlock(mtx_, &ts);
#endif
        if (rc == 0) return RobustLockResult::ACQUIRED;
        if (rc == EOWNERDEAD) {
            if (::pthread_mutex_consistent(mtx_) == 0) return RobustLockResult::RECOVERED;
            ::pthread_mutex_unlock(mtx_);
            return RobustLockResult::FAILED;
        }
        if (rc == ETIMEDOUT) return RobustLockResult::TIMEOUT;
        return RobustLockResult::FAILED;
    }

    void unlock() noexcept {
        if (mtx_) ::pthread_mutex_unlock(mtx_);
    }
#endif

private:
#ifdef _WIN32
    HANDLE hmutex_ = nullptr;
#else
    pthread_mutex_t* mtx_ = nullptr;
#endif
};

// ============================================================================
// 공유 메모리 레이아웃 (포인터리스 · 64B 캐시라인 정렬 · C++17 Atomic Seqlock)
// ============================================================================
#ifdef _MSC_VER
#pragma warning(push)
#pragma warning(disable: 4324)
#endif
struct alignas(64) SubscriberSlot {
    std::atomic<uint32_t> active;           // 0: 빈 슬롯, 1: 활성
    std::atomic<uint32_t> pid;              // 좀비 회수용 OS PID
    std::atomic<uint32_t> udp_port;         // 로컬 노드 UDP 포트
    std::atomic<uint32_t> is_sleeping;      // 진단 미러 (권위 플래그는 sleeping_mask)
    std::atomic<uint32_t> generation;       // 슬롯 재사용(ABA) 방어 카운터
    uint32_t              reserved0;
    std::atomic<uint64_t> read_seq;         // 토픽 한정 Backpressure 및 점유율 관측 커서
    std::atomic<uint64_t> last_progress_ns; // 행(Hang) 앱 격리용 최근 진행 시각
    uint8_t               pad[24];
};
static_assert(sizeof(SubscriberSlot) == 64, "SubscriberSlot must remain 64B");

struct alignas(64) RingSlot {
    std::atomic<uint64_t> seq_tag;     // Seqlock: 쓰기 중(2*seq-1), 커밋 완료(2*seq)
    std::atomic<uint64_t> topic_hash;
    std::atomic<uint32_t> sender_pid;
    std::atomic<uint32_t> sender_port;
    std::atomic<uint32_t> payload_len;
    std::atomic<uint32_t> flags;
    alignas(64) std::atomic<uint64_t> words[MAX_INLINE_PAYLOAD / 8];
};
static_assert(sizeof(RingSlot) == 64 + MAX_INLINE_PAYLOAD, "RingSlot layout check");

struct MpmcRingRegion {
    std::atomic<uint32_t> magic;
    uint32_t              version;
    uint32_t              slot_count;
    uint32_t              slot_mask;
    std::atomic<uint64_t> host_epoch; // Host 재기동 감지용 세대 값
    uint8_t               pad_hdr[40];

    alignas(64)
#ifndef _WIN32
    pthread_mutex_t writer_mtx;
    uint8_t pad_mtx[64];
#else
    uint8_t pad_mtx[64];
#endif

    alignas(64) std::atomic<uint64_t> write_seq;
    uint8_t pad_seq[56];

    // 128개 구독자 수면 상태 요약 비트맵 (단일 캐시라인 -> 전원 기상 시 O(1) 스킵)
    alignas(64) std::atomic<uint64_t> sleeping_mask[2];
    uint8_t pad_mask[48];

    alignas(64) SubscriberSlot subs[MAX_SUBSCRIBERS];
    alignas(64) RingSlot       slots[RING_SLOT_COUNT];
};
#ifdef _MSC_VER
#pragma warning(pop)
#endif

// ============================================================================
// 크로스플랫폼 순수 RAM 공유 메모리 래퍼 (Boost.Interprocess 우선, 미설치 시 OS 네이티브)
// ============================================================================
class ShmMapping {
public:
    ~ShmMapping() { close(); }

    bool map(int domain_id, bool create_mode) {
        close();
        const size_t total_size = sizeof(MpmcRingRegion);
        const std::string shm_name = "shm_mpmc_v3_ring_d" + std::to_string(domain_id);

#if defined(SHM_IPC_HAS_BOOST_INTERPROCESS)
        try {
  #ifdef _WIN32
            if (create_mode) {
                win_shm_ = std::make_unique<bip::windows_shared_memory>(
                    bip::open_or_create, shm_name.c_str(), bip::read_write, total_size);
            } else {
                win_shm_ = std::make_unique<bip::windows_shared_memory>(
                    bip::open_only, shm_name.c_str(), bip::read_write);
            }
            region_ = std::make_unique<bip::mapped_region>(*win_shm_, bip::read_write);
  #else
            if (create_mode) {
                posix_shm_ = std::make_unique<bip::shared_memory_object>(
                    bip::open_or_create, shm_name.c_str(), bip::read_write);
                bip::offset_t sz = 0;
                if (!posix_shm_->get_size(sz)) { close(); return false; }
                if (sz == 0) {
                    posix_shm_->truncate(static_cast<bip::offset_t>(total_size));
                } else if (sz != static_cast<bip::offset_t>(total_size)) {
                    close();
                    return false;
                }
            } else {
                posix_shm_ = std::make_unique<bip::shared_memory_object>(
                    bip::open_only, shm_name.c_str(), bip::read_write);
            }
            region_ = std::make_unique<bip::mapped_region>(*posix_shm_, bip::read_write);
  #endif
            return region_ && region_->get_address() != nullptr && region_->get_size() >= total_size;
        } catch (const bip::interprocess_exception&) {
            close();
            return false;
        }
#else
  #ifdef _WIN32
        const std::string win_name = "Local\\" + shm_name;
        if (create_mode) {
            const DWORD hi = static_cast<DWORD>((static_cast<uint64_t>(total_size) >> 32) & 0xFFFFFFFFu);
            const DWORD lo = static_cast<DWORD>(total_size & 0xFFFFFFFFu);
            hmap_ = ::CreateFileMappingA(INVALID_HANDLE_VALUE, nullptr, PAGE_READWRITE,
                                         hi, lo, win_name.c_str());
        } else {
            hmap_ = ::OpenFileMappingA(FILE_MAP_ALL_ACCESS, FALSE, win_name.c_str());
        }
        if (!hmap_) return false;
        ptr_ = ::MapViewOfFile(hmap_, FILE_MAP_ALL_ACCESS, 0, 0, total_size);
        if (!ptr_) { close(); return false; }
        size_ = total_size;
        return true;
  #else
        const std::string posix_name = "/" + shm_name;
        if (create_mode) {
            fd_ = ::shm_open(posix_name.c_str(), O_CREAT | O_RDWR, 0666);
            if (fd_ < 0) return false;
            struct stat st{};
            if (::fstat(fd_, &st) != 0) { close(); return false; }
            if (st.st_size == 0) {
                if (::ftruncate(fd_, static_cast<off_t>(total_size)) != 0) { close(); return false; }
            } else if (static_cast<size_t>(st.st_size) != total_size) {
                close();
                return false;
            }
        } else {
            fd_ = ::shm_open(posix_name.c_str(), O_RDWR, 0666);
            if (fd_ < 0) return false;
            struct stat st{};
            if (::fstat(fd_, &st) != 0 || static_cast<size_t>(st.st_size) < total_size) {
                close();
                return false;
            }
        }
        void* p = ::mmap(nullptr, total_size, PROT_READ | PROT_WRITE, MAP_SHARED, fd_, 0);
        if (p == MAP_FAILED) { close(); return false; }
        ptr_  = p;
        size_ = total_size;
        return true;
  #endif
#endif
    }

    static void unlink_posix_if_needed(int domain_id) noexcept {
#ifndef _WIN32
        const std::string shm_name = "shm_mpmc_v3_ring_d" + std::to_string(domain_id);
  #if defined(SHM_IPC_HAS_BOOST_INTERPROCESS)
        bip::shared_memory_object::remove(shm_name.c_str());
  #else
        ::shm_unlink(("/" + shm_name).c_str());
  #endif
#else
        (void)domain_id;
#endif
    }

    void close() noexcept {
#if defined(SHM_IPC_HAS_BOOST_INTERPROCESS)
        region_.reset();
  #ifdef _WIN32
        win_shm_.reset();
  #else
        posix_shm_.reset();
  #endif
#else
  #ifdef _WIN32
        if (ptr_)  { ::UnmapViewOfFile(ptr_); ptr_  = nullptr; }
        if (hmap_) { ::CloseHandle(hmap_);    hmap_ = nullptr; }
  #else
        if (ptr_)    { ::munmap(ptr_, size_); ptr_ = nullptr; }
        if (fd_ >= 0){ ::close(fd_);          fd_  = -1; }
  #endif
        size_ = 0;
#endif
    }

    MpmcRingRegion* region() const noexcept {
#if defined(SHM_IPC_HAS_BOOST_INTERPROCESS)
        return region_ ? static_cast<MpmcRingRegion*>(region_->get_address()) : nullptr;
#else
        return static_cast<MpmcRingRegion*>(ptr_);
#endif
    }

private:
#if defined(SHM_IPC_HAS_BOOST_INTERPROCESS)
  #ifdef _WIN32
    std::unique_ptr<bip::windows_shared_memory> win_shm_;
  #else
    std::unique_ptr<bip::shared_memory_object>  posix_shm_;
  #endif
    std::unique_ptr<bip::mapped_region> region_;
#else
    void*  ptr_  = nullptr;
    size_t size_ = 0;
  #ifdef _WIN32
    HANDLE hmap_ = nullptr;
  #else
    int fd_ = -1;
  #endif
#endif
};

// ============================================================================
// 통합 MPMC Bus (Host와 응용 SW가 모두 발행 + 수신)
// ============================================================================
enum class PopStatus { OK, EMPTY, SKIPPED_FILTERED, OVERRUN_LAPPED };

struct SubSlotRef {
    int32_t  idx = -1;
    uint32_t gen = 0;
};

struct BackpressureConfig {
    bool     enabled            = true;
    uint32_t soft_watermark_pct = 35;   // Burst Tail 완화용 1차 소프트 페이싱 (0=비활성, Run 50229705310 기반 25->35% 조정)
    uint32_t high_watermark_pct = 80;   // 링 80% Hard HWM (무손실 안전망 유지)
    uint32_t max_wait_us        = 5000; // 발행자 최대 대기 상한 (5ms)
    uint32_t stale_grace_ms     = 300;  // Hard 80% 기준 300ms 이상 무응답/사망 앱 자동 격리 (불변)
    uint32_t soft_stale_grace_ms = 0;   // Soft 구간 전용 격리 유예(ms, 0=stale_grace_ms 동일 사용)
    uint32_t soft_backoff_us    = 50;   // Soft 구간 경량 양보 (OS 스케줄러 양보)
    uint32_t backoff_sleep_us   = 500;  // Hard(80%) 구간 OS 수면 양보로 저CPU 유지
};

class ShmMpmcRingBus {
public:
    ~ShmMpmcRingBus() { detach(); }

    // 도메인당 Host 최우선 기동. 활성 매핑을 덮어쓰지 않고 재시작 시 동일 링에 재합류.
    bool create_as_host(int domain_id, uint16_t my_udp_port) {
        detach();
        if (!my_udp_port || !shm_.map(domain_id, /*create_mode=*/true)) return false;

        auto* r = shm_.region();
        uint32_t marker = 0;
        std::memcpy(&marker, static_cast<const void*>(r), sizeof(marker));
        const bool fresh = (marker == 0);

        if (fresh) {
            std::memset(static_cast<void*>(r), 0, sizeof(MpmcRingRegion));
            ::new (static_cast<void*>(r)) MpmcRingRegion;
            r->magic.store(0, std::memory_order_relaxed);
            r->version    = RING_VERSION;
            r->slot_count = RING_SLOT_COUNT;
            r->slot_mask  = RING_SLOT_MASK;
            r->write_seq.store(0, std::memory_order_relaxed);
            r->host_epoch.store(0, std::memory_order_relaxed);
            r->sleeping_mask[0].store(0, std::memory_order_relaxed);
            r->sleeping_mask[1].store(0, std::memory_order_relaxed);
            for (auto& sub : r->subs) {
                sub.active.store(0, std::memory_order_relaxed);
                sub.pid.store(0, std::memory_order_relaxed);
                sub.udp_port.store(0, std::memory_order_relaxed);
                sub.is_sleeping.store(0, std::memory_order_relaxed);
                sub.generation.store(0, std::memory_order_relaxed);
                sub.read_seq.store(0, std::memory_order_relaxed);
                sub.last_progress_ns.store(0, std::memory_order_relaxed);
            }
            for (auto& slot : r->slots) {
                slot.seq_tag.store(0, std::memory_order_relaxed);
            }
        } else if (!valid(r)) {
            detach();
            return false;
        }

#ifdef _WIN32
        if (!writer_mtx_.init(domain_id, fresh)) { detach(); return false; }
#else
        if (!writer_mtx_.init_posix(&r->writer_mtx, fresh)) { detach(); return false; }
#endif
        if (!register_slot(my_udp_port)) { detach(); return false; }

        attached_epoch_ = r->host_epoch.fetch_add(1, std::memory_order_acq_rel) + 1;
        if (fresh) {
            r->magic.store(RING_MAGIC, std::memory_order_release);
        }
        return true;
    }

    bool attach_as_peer(int domain_id, uint16_t my_udp_port, uint32_t wait_ms = 2000) {
        detach();
        if (!my_udp_port) return false;
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(wait_ms);
        while (true) {
            if (shm_.map(domain_id, /*create_mode=*/false)) {
                auto* r = shm_.region();
                if (valid(r)) {
#ifdef _WIN32
                    const bool mtx_ok = writer_mtx_.init(domain_id, false);
#else
                    const bool mtx_ok = writer_mtx_.init_posix(&r->writer_mtx, false);
#endif
                    if (mtx_ok && register_slot(my_udp_port)) {
                        attached_epoch_ = r->host_epoch.load(std::memory_order_acquire);
                        return true;
                    }
                    writer_mtx_.close();
                }
                shm_.close();
            }
            if (std::chrono::steady_clock::now() >= deadline) return false;
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
    }

    void detach() noexcept {
        auto* r = shm_.region();
        if (r && my_slot_idx_ >= 0) {
            const uint32_t w = static_cast<uint32_t>(my_slot_idx_) >> 6;
            const uint64_t b = 1ULL << (static_cast<uint32_t>(my_slot_idx_) & 63u);
            r->sleeping_mask[w].fetch_and(~b, std::memory_order_release);

            SubscriberSlot& s = r->subs[my_slot_idx_];
            s.generation.fetch_add(1, std::memory_order_relaxed);
            s.is_sleeping.store(0, std::memory_order_relaxed);
            s.udp_port.store(0, std::memory_order_relaxed);
            s.pid.store(0, std::memory_order_relaxed);
            s.active.store(0, std::memory_order_release);
            my_slot_idx_ = -1;
        }
        writer_mtx_.close();
        shm_.close();
    }

    bool is_attached() const noexcept { return shm_.region() != nullptr && my_slot_idx_ >= 0; }
    int32_t my_slot_index() const noexcept { return my_slot_idx_; }

    uint64_t current_write_seq() const noexcept {
        auto* r = shm_.region();
        return r ? r->write_seq.load(std::memory_order_acquire) : 0;
    }

    uint64_t last_overrun_skipped() const noexcept { return last_overrun_skipped_; }

    bool consume_epoch_change() noexcept {
        if (!is_attached()) return false;
        const auto epoch = shm_.region()->host_epoch.load(std::memory_order_acquire);
        if (epoch == attached_epoch_) return false;
        attached_epoch_ = epoch;
        return true;
    }

    // 128비트 수면 요약 비트맵 O(1) 조회 (전원 깨어있으면 100피어 루프 통째로 생략)
    bool has_any_sleeper() const noexcept {
        uint64_t mask[2] = {0, 0};
        return load_sleeping_mask(mask);
    }

    // 수면 요약 비트맵 1회 seq_cst 스냅샷 (피어 루프 내 중복 seq_cst 로드 제거)
    bool load_sleeping_mask(uint64_t out_mask[2]) const noexcept {
        auto* r = shm_.region();
        if (!r) {
            out_mask[0] = 0;
            out_mask[1] = 0;
            return false;
        }
        out_mask[0] = r->sleeping_mask[0].load(std::memory_order_seq_cst);
        out_mask[1] = r->sleeping_mask[1].load(std::memory_order_seq_cst);
        return (out_mask[0] | out_mask[1]) != 0;
    }

    // 슬롯 메타데이터 유효성만 확인 (seq_cst 없음)
    bool validate_sub_slot(const SubSlotRef& ref, uint16_t expected_port) const noexcept {
        auto* r = shm_.region();
        if (!r || ref.idx < 0 || ref.idx >= static_cast<int32_t>(MAX_SUBSCRIBERS)) return false;
        const SubscriberSlot& sub = r->subs[ref.idx];
        return sub.active.load(std::memory_order_acquire) == 1 &&
               sub.generation.load(std::memory_order_relaxed) == ref.gen &&
               sub.udp_port.load(std::memory_order_relaxed) == expected_port;
    }

    // 도메인 내 타 활성 링 구독자 수 조회 (다중 토픽 Coalescing 판단용, 호출 측에서 주기 캐시)
    uint32_t count_other_active_subscribers() const noexcept {
        auto* r = shm_.region();
        if (!r) return 0;
        uint32_t cnt = 0;
        for (uint32_t i = 0; i < MAX_SUBSCRIBERS; ++i) {
            if (static_cast<int32_t>(i) == my_slot_idx_) continue;
            if (r->subs[i].active.load(std::memory_order_relaxed) == 1) ++cnt;
        }
        return cnt;
    }

    // 특정 구독자 슬롯의 수면 여부만 비파괴 조회 (Coalescing 지연 등록용)
    bool is_slot_sleeping(const SubSlotRef& ref, uint16_t expected_port, bool& out_valid) const noexcept {
        out_valid = false;
        auto* r = shm_.region();
        if (!r || ref.idx < 0 || ref.idx >= static_cast<int32_t>(MAX_SUBSCRIBERS)) return false;
        const SubscriberSlot& sub = r->subs[ref.idx];
        if (sub.active.load(std::memory_order_acquire) != 1 ||
            sub.generation.load(std::memory_order_relaxed) != ref.gen ||
            sub.udp_port.load(std::memory_order_relaxed) != expected_port) {
            return false;
        }
        out_valid = true;
        const uint32_t w = static_cast<uint32_t>(ref.idx) >> 6;
        const uint64_t b = 1ULL << (static_cast<uint32_t>(ref.idx) & 63u);
        return (r->sleeping_mask[w].load(std::memory_order_seq_cst) & b) != 0;
    }

    // 특정 슬롯의 읽기 커서 조회 (토픽 한정 Backpressure 및 점유율 측정용)
    // 반환값: true = 정상 활성 비수면 구독자로 Backpressure 대상, false = 수면/죽음/행 앱(제외)
    bool get_active_awake_read_seq(const SubSlotRef& ref,
                                   uint16_t expected_port,
                                   uint64_t head,
                                   uint64_t now_ns,
                                   uint64_t stale_grace_ns,
                                   uint64_t& out_read_seq) const noexcept {
        auto* r = shm_.region();
        if (!r || ref.idx < 0 || ref.idx >= static_cast<int32_t>(MAX_SUBSCRIBERS)) return false;
        if (ref.idx == my_slot_idx_) return false;

        const SubscriberSlot& sub = r->subs[ref.idx];
        if (sub.active.load(std::memory_order_acquire) != 1 ||
            sub.generation.load(std::memory_order_relaxed) != ref.gen ||
            sub.udp_port.load(std::memory_order_relaxed) != expected_port) {
            return false;
        }

        // 정상 수면(EMPTY) 중인 구독자는 밀린 데이터가 없으므로 Backpressure 제외
        const uint32_t w = static_cast<uint32_t>(ref.idx) >> 6;
        const uint64_t b = 1ULL << (static_cast<uint32_t>(ref.idx) & 63u);
        if ((r->sleeping_mask[w].load(std::memory_order_acquire) & b) != 0) {
            return false;
        }

        const uint64_t rseq = sub.read_seq.load(std::memory_order_acquire);
        if (rseq >= head) {
            out_read_seq = head;
            return true;
        }

        // Stale-Consumer Grace: 300ms 이상 진행이 없거나 PID가 사망한 앱은 격리
        const uint64_t last = sub.last_progress_ns.load(std::memory_order_relaxed);
        if (last > 0 && now_ns > last && (now_ns - last) > stale_grace_ns) {
            return false;
        }
        out_read_seq = rseq;
        return true;
    }

    // Multi-Producer O(1) 단일 기록 (무분기 64-bit 벌크 복사 + Robust Mutex + 락 내부 BP 상한 재검증)
    bool publish(uint64_t topic_hash,
                 uint32_t sender_pid,
                 uint32_t sender_port,
                 const void* data,
                 size_t len,
                 uint32_t flags = 0,
                 uint32_t lock_timeout_ms = 2000,
                 RobustLockResult* lock_result = nullptr,
                 uint64_t max_write_seq = 0,
                 bool* out_bp_rejected = nullptr) noexcept {
        auto* r = shm_.region();
        if (lock_result) *lock_result = RobustLockResult::FAILED;
        if (out_bp_rejected) *out_bp_rejected = false;
        if (!is_attached() || !data || len == 0 || len > MAX_INLINE_PAYLOAD) return false;

        const auto lr = writer_mtx_.lock(lock_timeout_ms);
        if (lock_result) *lock_result = lr;
        if (lr != RobustLockResult::ACQUIRED && lr != RobustLockResult::RECOVERED) return false;

        const uint64_t next_seq = r->write_seq.load(std::memory_order_relaxed) + 1;
        if (max_write_seq != 0 && next_seq > max_write_seq) {
            writer_mtx_.unlock();
            if (out_bp_rejected) *out_bp_rejected = true;
            return false;
        }
        write_slot_unlocked(r, next_seq, topic_hash, sender_pid, sender_port, data, len, flags);

        // Dekker 핸드셰이크용 전역 write_seq 최종 커밋
        r->write_seq.store(next_seq, std::memory_order_seq_cst);
        writer_mtx_.unlock();
        return true;
    }

    // 마이크로초 상한 Writer 락 기반 발행 (SyncTopicRoute / 다중 발행자 경합 해소 + 락 내부 BP 상한 재검증)
    bool publish_us(uint64_t topic_hash,
                    uint32_t sender_pid,
                    uint32_t sender_port,
                    const void* data,
                    size_t len,
                    uint32_t flags = 0,
                    uint32_t lock_timeout_us = 250,
                    RobustLockResult* lock_result = nullptr,
                    uint64_t max_write_seq = 0,
                    bool* out_bp_rejected = nullptr) noexcept {
        auto* r = shm_.region();
        if (lock_result) *lock_result = RobustLockResult::FAILED;
        if (out_bp_rejected) *out_bp_rejected = false;
        if (!is_attached() || !data || len == 0 || len > MAX_INLINE_PAYLOAD) return false;

        const auto lr = writer_mtx_.lock_us(lock_timeout_us);
        if (lock_result) *lock_result = lr;
        if (lr != RobustLockResult::ACQUIRED && lr != RobustLockResult::RECOVERED) return false;

        const uint64_t next_seq = r->write_seq.load(std::memory_order_relaxed) + 1;
        if (max_write_seq != 0 && next_seq > max_write_seq) {
            writer_mtx_.unlock();
            if (out_bp_rejected) *out_bp_rejected = true;
            return false;
        }
        write_slot_unlocked(r, next_seq, topic_hash, sender_pid, sender_port, data, len, flags);

        r->write_seq.store(next_seq, std::memory_order_seq_cst);
        writer_mtx_.unlock();
        return true;
    }

    // 배치 발행 API (1회 Mutex + 1회 write_seq 커밋 -> Windows CreateMutexA 비용 분할 상환)
    struct BatchItem {
        uint64_t    topic_hash;
        const void* data;
        size_t      len;
        uint32_t    flags;
    };

    size_t publish_batch(uint32_t sender_pid,
                         uint32_t sender_port,
                         const BatchItem* items,
                         size_t count,
                         uint32_t lock_timeout_ms = 2000) noexcept {
        auto* r = shm_.region();
        if (!is_attached() || !items || count == 0) return 0;

        const auto lr = writer_mtx_.lock(lock_timeout_ms);
        if (lr != RobustLockResult::ACQUIRED && lr != RobustLockResult::RECOVERED) return 0;

        uint64_t seq = r->write_seq.load(std::memory_order_relaxed);
        size_t written = 0;
        for (size_t k = 0; k < count; ++k) {
            const auto& it = items[k];
            if (!it.data || it.len == 0 || it.len > MAX_INLINE_PAYLOAD) continue;
            ++seq;
            write_slot_unlocked(r, seq, it.topic_hash, sender_pid, sender_port,
                                it.data, it.len, it.flags);
            ++written;
        }
        if (written > 0) {
            r->write_seq.store(seq, std::memory_order_seq_cst);
        }
        writer_mtx_.unlock();
        return written;
    }

    SubSlotRef find_sub_by_port(uint16_t udp_port) const noexcept {
        SubSlotRef ref{};
        auto* r = shm_.region();
        if (!r || udp_port == 0) return ref;
        for (uint32_t i = 0; i < MAX_SUBSCRIBERS; ++i) {
            if (r->subs[i].active.load(std::memory_order_acquire) == 1 &&
                r->subs[i].udp_port.load(std::memory_order_relaxed) == udp_port) {
                ref.idx = static_cast<int32_t>(i);
                ref.gen = r->subs[i].generation.load(std::memory_order_relaxed);
                return ref;
            }
        }
        return ref;
    }

    // 토픽 구독자 목록의 특정 피어만 타겟팅하여 sleeping_mask 비트 원자 회수 후 1B Doorbell 발송
    // - notify가 bool을 반환하고 false(송신 실패)인 경우, 구독자가 여전히 동일 세대로 수면 중이면
    //   sleeping_mask 비트를 안전하게 복원하여 다음 발행 또는 Coalescing 워커가 즉시 복구할 수 있게 함
    template <class Notify>
    bool ring_doorbell_if_sleeping(const SubSlotRef& ref,
                                   uint16_t expected_port,
                                   Notify&& notify,
                                   bool* out_sent = nullptr,
                                   bool* out_notify_failed = nullptr) noexcept {
        if (out_sent) *out_sent = false;
        if (out_notify_failed) *out_notify_failed = false;
        auto* r = shm_.region();
        if (!r || ref.idx < 0 || ref.idx >= static_cast<int32_t>(MAX_SUBSCRIBERS)) return false;

        SubscriberSlot& sub = r->subs[ref.idx];
        if (sub.active.load(std::memory_order_acquire) != 1 ||
            sub.generation.load(std::memory_order_relaxed) != ref.gen ||
            sub.udp_port.load(std::memory_order_relaxed) != expected_port) {
            return false;
        }

        const uint32_t w = static_cast<uint32_t>(ref.idx) >> 6;
        const uint64_t b = 1ULL << (static_cast<uint32_t>(ref.idx) & 63u);
        if ((r->sleeping_mask[w].load(std::memory_order_seq_cst) & b) != 0) {
            const uint64_t prev = r->sleeping_mask[w].fetch_and(~b, std::memory_order_acq_rel);
            if ((prev & b) != 0) {
                bool ok = true;
                if constexpr (std::is_convertible_v<decltype(notify(expected_port)), bool>) {
                    ok = static_cast<bool>(notify(expected_port));
                } else {
                    notify(expected_port);
                }
                if (ok) {
                    if (out_sent) *out_sent = true;
                } else {
                    if (out_notify_failed) *out_notify_failed = true;
                    // 송신 실패 복구: 구독자가 여전히 동일 세대로 수면 중이면 sleeping_mask 비트 복원
                    if (sub.active.load(std::memory_order_acquire) == 1 &&
                        sub.generation.load(std::memory_order_relaxed) == ref.gen &&
                        sub.udp_port.load(std::memory_order_relaxed) == expected_port &&
                        sub.is_sleeping.load(std::memory_order_acquire) == 1) {
                        r->sleeping_mask[w].fetch_or(b, std::memory_order_seq_cst);
                        // 복원 직후 동시 기상/이탈이 겹쳤다면 유령 수면 비트를 다시 정리
                        if (sub.is_sleeping.load(std::memory_order_seq_cst) == 0 ||
                            sub.active.load(std::memory_order_acquire) != 1 ||
                            sub.generation.load(std::memory_order_relaxed) != ref.gen) {
                            r->sleeping_mask[w].fetch_and(~b, std::memory_order_release);
                        }
                    }
                }
            }
        }
        return true;
    }

    // 배치 소비 말미 1회만 공유 메모리 읽기 커서 갱신 (캐시라인 경합 최소화)
    void publish_read_cursor() noexcept {
        auto* r = shm_.region();
        if (!r || my_slot_idx_ < 0) return;
        SubscriberSlot& me = r->subs[my_slot_idx_];
        me.read_seq.store((local_next_seq_ > 0) ? (local_next_seq_ - 1) : 0, std::memory_order_release);
        me.last_progress_ns.store(steady_now_ns(), std::memory_order_relaxed);
    }

    // Lock-Free Seqlock 소비 (cached_head_ + 무분기 64-bit 벌크 복사 + 정확한 스킵 건수 기록)
    template <typename TopicFilterFn>
    PopStatus try_pop_filtered(TopicFilterFn&& topic_filter,
                               uint32_t my_pid,
                               uint32_t my_port,
                               uint8_t* out_buf,
                               size_t out_cap,
                               size_t& out_len, uint64_t* out_topic = nullptr) noexcept {
        auto* r = shm_.region();
        if (!r || !out_buf) return PopStatus::EMPTY;

        // cached_head_로 매 팝마다 전역 write_seq 캐시라인 접근 제거
        if (local_next_seq_ > cached_head_) {
            cached_head_ = r->write_seq.load(std::memory_order_acquire);
            if (local_next_seq_ > cached_head_) return PopStatus::EMPTY;
        }
        if (cached_head_ - local_next_seq_ >= RING_SLOT_COUNT) {
            const uint64_t new_seq = cached_head_ + 1;
            last_overrun_skipped_  = new_seq - local_next_seq_;
            local_next_seq_        = new_seq;
            publish_read_cursor();
            return PopStatus::OVERRUN_LAPPED;
        }

        const uint64_t expected_even = (local_next_seq_ << 1);
        const uint64_t expected_odd  = expected_even - 1;
        const RingSlot& slot = r->slots[local_next_seq_ & RING_SLOT_MASK];

        for (int spin = 0; spin < 64; ++spin) {
            const uint64_t s1 = slot.seq_tag.load(std::memory_order_acquire);
            if (s1 < expected_odd) return PopStatus::EMPTY;
            if (s1 == expected_odd) { cpu_relax(); continue; }
            if (s1 > expected_even) {
                cached_head_           = r->write_seq.load(std::memory_order_acquire);
                const uint64_t new_seq = cached_head_ + 1;
                last_overrun_skipped_  = (new_seq > local_next_seq_) ? (new_seq - local_next_seq_) : 1;
                local_next_seq_        = new_seq;
                publish_read_cursor();
                return PopStatus::OVERRUN_LAPPED;
            }

            const uint64_t thash = slot.topic_hash.load(std::memory_order_relaxed);
            const uint32_t spid  = slot.sender_pid.load(std::memory_order_relaxed);
            const uint32_t sport = slot.sender_port.load(std::memory_order_relaxed);
            const uint32_t plen  = slot.payload_len.load(std::memory_order_relaxed);

            const bool is_self_echo = (spid == my_pid && sport == my_port);
            if (is_self_echo || !topic_filter(thash)) {
                std::atomic_thread_fence(std::memory_order_acquire);
                if (slot.seq_tag.load(std::memory_order_relaxed) != s1) {
                    cached_head_           = r->write_seq.load(std::memory_order_acquire);
                    const uint64_t new_seq = cached_head_ + 1;
                    last_overrun_skipped_  = (new_seq > local_next_seq_) ? (new_seq - local_next_seq_) : 1;
                    local_next_seq_        = new_seq;
                    publish_read_cursor();
                    return PopStatus::OVERRUN_LAPPED;
                }
                ++local_next_seq_;
                return PopStatus::SKIPPED_FILTERED;
            }

            const size_t safe_len = (plen <= MAX_INLINE_PAYLOAD && plen <= out_cap) ? plen : 0;
            const size_t full_words = safe_len >> 3;
            for (size_t w = 0; w < full_words; ++w) {
                const uint64_t word = slot.words[w].load(std::memory_order_relaxed);
                std::memcpy(out_buf + (w << 3), &word, 8);
            }
            const size_t tail = safe_len & 7u;
            if (tail > 0) {
                const uint64_t word = slot.words[full_words].load(std::memory_order_relaxed);
                std::memcpy(out_buf + (full_words << 3), &word, tail);
            }

            std::atomic_thread_fence(std::memory_order_acquire);
            if (slot.seq_tag.load(std::memory_order_relaxed) != s1) {
                cached_head_           = r->write_seq.load(std::memory_order_acquire);
                const uint64_t new_seq = cached_head_ + 1;
                last_overrun_skipped_  = (new_seq > local_next_seq_) ? (new_seq - local_next_seq_) : 1;
                local_next_seq_        = new_seq;
                publish_read_cursor();
                return PopStatus::OVERRUN_LAPPED;
            }

            if (out_topic) *out_topic = thash;
            out_len = safe_len;
            ++local_next_seq_;
            return (safe_len > 0) ? PopStatus::OK : PopStatus::SKIPPED_FILTERED;
        }
        return PopStatus::EMPTY;
    }

    // Dekker seq_cst 핸드셰이크 (sleeping_mask 비트가 단일 권위 플래그 -> Lost Wakeup 0%)
    bool try_enter_sleep() noexcept {
        auto* r = shm_.region();
        if (!r || my_slot_idx_ < 0) return true;

        publish_read_cursor();

        const uint32_t w = static_cast<uint32_t>(my_slot_idx_) >> 6;
        const uint64_t b = 1ULL << (static_cast<uint32_t>(my_slot_idx_) & 63u);

        // 구독자가 단독 소유하는 is_sleeping을 먼저 세운 뒤 sleeping_mask를 seq_cst로 공개
        r->subs[my_slot_idx_].is_sleeping.store(1, std::memory_order_release);
        r->sleeping_mask[w].fetch_or(b, std::memory_order_seq_cst);

        cached_head_ = r->write_seq.load(std::memory_order_seq_cst);
        if (cached_head_ >= local_next_seq_) {
            leave_sleep();
            return false;
        }
        return true;
    }

    void leave_sleep() noexcept {
        auto* r = shm_.region();
        if (!r || my_slot_idx_ < 0) return;
        const uint32_t w = static_cast<uint32_t>(my_slot_idx_) >> 6;
        const uint64_t b = 1ULL << (static_cast<uint32_t>(my_slot_idx_) & 63u);
        r->subs[my_slot_idx_].is_sleeping.store(0, std::memory_order_seq_cst);
        r->sleeping_mask[w].fetch_and(~b, std::memory_order_seq_cst);
        r->subs[my_slot_idx_].last_progress_ns.store(steady_now_ns(), std::memory_order_relaxed);
    }

private:
    static void write_slot_unlocked(MpmcRingRegion* r,
                                    uint64_t next_seq,
                                    uint64_t topic_hash,
                                    uint32_t sender_pid,
                                    uint32_t sender_port,
                                    const void* data,
                                    size_t len,
                                    uint32_t flags) noexcept {
        const uint64_t odd_tag  = (next_seq << 1) - 1;
        const uint64_t even_tag = (next_seq << 1);

        RingSlot& slot = r->slots[next_seq & RING_SLOT_MASK];
        slot.seq_tag.store(odd_tag, std::memory_order_relaxed);
        std::atomic_thread_fence(std::memory_order_release);

        slot.topic_hash.store(topic_hash, std::memory_order_relaxed);
        slot.sender_pid.store(sender_pid, std::memory_order_relaxed);
        slot.sender_port.store(sender_port, std::memory_order_relaxed);
        slot.payload_len.store(static_cast<uint32_t>(len), std::memory_order_relaxed);
        slot.flags.store(flags, std::memory_order_relaxed);

        const auto* src = static_cast<const uint8_t*>(data);
        const size_t full_words = len >> 3;
        for (size_t w = 0; w < full_words; ++w) {
            uint64_t word = 0;
            std::memcpy(&word, src + (w << 3), 8);
            slot.words[w].store(word, std::memory_order_relaxed);
        }
        const size_t tail = len & 7u;
        if (tail > 0) {
            uint64_t word = 0;
            std::memcpy(&word, src + (full_words << 3), tail);
            slot.words[full_words].store(word, std::memory_order_relaxed);
        }

        slot.seq_tag.store(even_tag, std::memory_order_release);
    }

    static bool valid(const MpmcRingRegion* r) noexcept {
        return r &&
               r->magic.load(std::memory_order_acquire) == RING_MAGIC &&
               r->version == RING_VERSION &&
               r->slot_count == RING_SLOT_COUNT &&
               r->slot_mask == RING_SLOT_MASK;
    }

    bool register_slot(uint16_t port) noexcept {
        const auto result = writer_mtx_.lock();
        if (result != RobustLockResult::ACQUIRED && result != RobustLockResult::RECOVERED)
            return false;

        auto* r = shm_.region();
        int32_t candidate = -1;
        for (uint32_t i = 0; i < MAX_SUBSCRIBERS; ++i) {
            auto& sub = r->subs[i];
            const auto state = sub.active.load(std::memory_order_acquire);
            if (state == 1 && is_pid_alive(sub.pid.load(std::memory_order_relaxed))) {
                if (sub.udp_port.load(std::memory_order_relaxed) == port) {
                    writer_mtx_.unlock();
                    return false;
                }
                continue;
            }
            if (state != 0) {
                const uint32_t w = i >> 6;
                const uint64_t b = 1ULL << (i & 63u);
                r->sleeping_mask[w].fetch_and(~b, std::memory_order_release);
                sub.generation.fetch_add(1, std::memory_order_relaxed);
                sub.is_sleeping.store(0, std::memory_order_relaxed);
                sub.udp_port.store(0, std::memory_order_relaxed);
                sub.pid.store(0, std::memory_order_relaxed);
                sub.active.store(0, std::memory_order_release);
            }
            if (candidate < 0) candidate = static_cast<int32_t>(i);
        }
        if (candidate >= 0) {
            const uint32_t w = static_cast<uint32_t>(candidate) >> 6;
            const uint64_t b = 1ULL << (static_cast<uint32_t>(candidate) & 63u);
            r->sleeping_mask[w].fetch_and(~b, std::memory_order_release);

            auto& sub = r->subs[candidate];
            const uint64_t cur_head = r->write_seq.load(std::memory_order_acquire);
            sub.generation.fetch_add(1, std::memory_order_relaxed);
            sub.pid.store(current_pid(), std::memory_order_relaxed);
            sub.udp_port.store(port, std::memory_order_relaxed);
            sub.is_sleeping.store(0, std::memory_order_relaxed);
            sub.read_seq.store(cur_head, std::memory_order_relaxed);
            sub.last_progress_ns.store(steady_now_ns(), std::memory_order_relaxed);
            my_slot_idx_    = candidate;
            cached_head_    = cur_head;
            local_next_seq_ = cur_head + 1;
            sub.active.store(1, std::memory_order_release);
        }
        writer_mtx_.unlock();
        return candidate >= 0;
    }

    ShmMapping     shm_;
    ShmRobustMutex writer_mtx_;
    int32_t        my_slot_idx_          = -1;
    uint64_t       attached_epoch_       = 0;
    uint64_t       cached_head_          = 0;
    uint64_t       local_next_seq_       = 1;
    uint64_t       last_overrun_skipped_ = 0;
};

} // namespace shm_ipc
