#pragma once

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <mutex>
#include <condition_variable>
#include <string>
#include <thread>
#include <type_traits>

#ifdef _WIN32
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <windows.h>
#else
#include <cerrno>
#include <ctime>
#include <fcntl.h>
#include <pthread.h>
#include <signal.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>
#endif

namespace shm_ipc_v4 {

constexpr uint32_t RING_V4_MAGIC           = 0x53484D34u; // "SHM4"
constexpr uint32_t RING_V4_VERSION         = 4u;
constexpr uint32_t MAX_INLINE_PAYLOAD_V4   = 2048u;
constexpr uint32_t MAX_SUBSCRIBERS_V4      = 128u;
constexpr uint32_t MIN_RING_SLOTS_V4       = 64u;
constexpr uint32_t MAX_RING_SLOTS_V4       = 131072u; // 128K slots upper bound
constexpr uint32_t CURSOR_FLUSH_INTERVAL   = 64u;     // H3: flush cursor every K=64 msgs

static_assert((MAX_INLINE_PAYLOAD_V4 % 8u) == 0u, "MAX_INLINE_PAYLOAD_V4 must be multiple of 8");
static_assert(MAX_SUBSCRIBERS_V4 == 128u, "MAX_SUBSCRIBERS_V4 must be 128");

// ============================================================================
// Enums & Config
// ============================================================================

enum class InitStateV4 : uint32_t {
    EMPTY        = 0u,
    INITIALIZING = 1u,
    READY        = 2u,
    FAILED       = 3u,
    POISONED     = 4u
};

enum class RingStateV4 : uint32_t {
    RING_UNINIT   = 0u,
    RING_READY    = 1u,
    RING_POISONED = 2u
};

enum class BpScopeV4 : uint32_t {
    RING_WIDE    = 0u, // Default in SHM4 (H3)
    TOPIC_SCOPED = 1u
};

// 3-bit SlotState packed into sleep_word [2:0]
enum class SlotStateV4 : uint64_t {
    FREE            = 0ULL,
    REGISTERING     = 1ULL,
    ACTIVE_AWAKE    = 2ULL,
    ACTIVE_SLEEPING = 3ULL,
    WAKING          = 4ULL,
    REVOKING        = 5ULL
};

constexpr uint32_t PEER_FLAG_STALE_BP_ISOLATED = 1u << 0;

// Writer / Registry crash journal states (H2)
enum class TxStateV4 : uint64_t {
    TX_IDLE        = 0ULL,
    TX_IN_PROGRESS = 1ULL
};

enum class RegistryTxOpV4 : uint32_t {
    NONE     = 0u,
    REGISTER = 1u,
    REAP     = 2u,
    DETACH   = 3u
};

// Slot flags for event type & origin (P0-01 / P0-10)
constexpr uint32_t SLOT_FLAG_DATA           = 1u << 0;
constexpr uint32_t SLOT_FLAG_DELETE         = 1u << 1;
constexpr uint32_t SLOT_FLAG_PK_REF         = 1u << 2;
constexpr uint32_t SLOT_FLAG_FROM_AGENT_DDS = 1u << 8;
constexpr uint32_t SLOT_FLAG_FROM_APP       = 1u << 9;

enum class RobustLockResultV4 : uint32_t {
    ACQUIRED        = 0u,
    RECOVERED_DIRTY = 1u, // Owner died; caller MUST repair before mark_consistent()
    TIMEOUT         = 2u,
    POISONED        = 3u, // ENOTRECOVERABLE or RING_POISONED
    FAILED          = 4u
};

enum class PublishResultV4 : uint32_t {
    COMPLETE              = 0u,
    INVALID_ARGUMENT      = 1u,
    NOT_ATTACHED          = 2u,
    RETIRING              = 3u,
    REJECTED_BUSY         = 4u,
    REJECTED_BACKPRESSURE = 5u,
    RING_POISONED         = 6u,
    FAILED_OTHER          = 7u
};

enum class PopStatusV4 : uint32_t {
    OK               = 0u,
    EMPTY            = 1u,
    SKIPPED_FILTERED = 2u,
    OVERRUN_LAPPED   = 3u,
    RING_POISONED    = 4u
};

struct RingConfigV4 {
    int       domain_id              = 0;
    uint32_t  ring_id                = 25511u; // XML channel port
    uint32_t  slot_count             = 4096u;  // Power of 2
    uint32_t  hard_watermark_pct     = 80u;
    uint32_t  stale_grace_ms         = 300u;
    uint32_t  stale_backlog_min      = 64u;
    uint32_t  coalesce_us            = 500u;
    uint32_t  idle_timeout_ms        = 100u;
    BpScopeV4 bp_scope               = BpScopeV4::RING_WIDE;
    uint64_t  xml_config_fingerprint = 0ULL;
    bool      use_global_namespace   = false; // Windows Session 0 Global\\ option
};

struct SubSlotRefV4 {
    int32_t  idx         = -1;
    uint32_t slot_gen    = 0u;
    uint64_t instance_id = 0ULL;
};

struct WakeClaimV4 {
    bool     claimed      = false;
    int32_t  slot_idx     = -1;
    uint32_t slot_gen     = 0u;
    uint64_t instance_id  = 0ULL;
    uint64_t sleep_ticket = 0ULL;
    uint16_t doorbell_port = 0u;
};

struct OverrunInfoV4 {
    uint64_t gap_first_seq = 0ULL;
    uint64_t gap_last_seq  = 0ULL;
    uint64_t skipped_count = 0ULL;
};

struct PopMetaV4 {
    uint64_t seq                = 0ULL;
    uint64_t topic_hash         = 0ULL;
    uint64_t sender_instance_id = 0ULL;
    uint64_t source_event_seq   = 0ULL;
    uint64_t data_version       = 0ULL;
    uint64_t pk_generation      = 0ULL;
    uint32_t flags              = 0u;
    uint32_t sender_pid         = 0u;
};

// ============================================================================
// Helpers: Clock, PID, FNV-1a Fingerprint, ABI Flags, SleepWord Packing
// ============================================================================

inline uint64_t steady_now_ns_v4() noexcept {
    return static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(
            std::chrono::steady_clock::now().time_since_epoch()).count());
}

inline uint32_t current_pid_v4() noexcept {
#ifdef _WIN32
    return static_cast<uint32_t>(::GetCurrentProcessId());
#else
    return static_cast<uint32_t>(::getpid());
#endif
}

inline void cpu_relax_v4() noexcept {
#if defined(_MSC_VER) && (defined(_M_IX86) || defined(_M_X64))
    _mm_pause();
#elif defined(__x86_64__) || defined(__i386__)
    __builtin_ia32_pause();
#elif defined(__aarch64__) || defined(__arm__)
    __asm__ __volatile__("yield" ::: "memory");
#else
    std::this_thread::yield();
#endif
}

inline uint64_t fnv1a_64_v4(const std::string& s) noexcept {
    uint64_t h = 14695981039346656037ULL;
    for (unsigned char c : s) {
        h ^= static_cast<uint64_t>(c);
        h *= 1099511628211ULL;
    }
    return h;
}

inline uint32_t compute_abi_flags_v4() noexcept {
    uint32_t flags = 0u;
    if (sizeof(void*) == 8u) flags |= (1u << 0); // 64-bit
#ifdef _WIN32
    flags |= (1u << 1); // Windows CreateMutexA (kernel handle)
#else
    flags |= (1u << 2); // POSIX pthread_mutex_t in SHM
    flags |= (static_cast<uint32_t>(sizeof(pthread_mutex_t)) & 0xFFu) << 8;
#endif
    return flags;
}

inline constexpr uint64_t pack_sleep_word(uint64_t ticket, SlotStateV4 state) noexcept {
    return (ticket << 3) | (static_cast<uint64_t>(state) & 0x7ULL);
}

inline constexpr uint64_t sleep_word_ticket(uint64_t w) noexcept {
    return w >> 3;
}

inline constexpr SlotStateV4 sleep_word_state(uint64_t w) noexcept {
    return static_cast<SlotStateV4>(w & 0x7ULL);
}

inline bool is_power_of_two_v4(uint32_t v) noexcept {
    return v >= MIN_RING_SLOTS_V4 && v <= MAX_RING_SLOTS_V4 && ((v & (v - 1u)) == 0u);
}

// ============================================================================
// SHM4 Exact Cache-Line Aligned Layout (H7-2)
// ============================================================================

struct alignas(64) WriterJournalV4 {
    std::atomic<uint64_t> tx_state;         // TxStateV4
    std::atomic<uint64_t> tx_seq;           // Sequence being written
    std::atomic<uint64_t> tx_prev_slot_seq; // Previous slot seq before overwrite
    std::atomic<uint32_t> tx_writer_pid;
    uint32_t              reserved;
    uint8_t               pad[32];
};
static_assert(sizeof(WriterJournalV4) == 64u, "WriterJournalV4 must be 64B");

struct alignas(64) RegistryJournalV4 {
    std::atomic<uint64_t> tx_state;     // TxStateV4
    std::atomic<int32_t>  tx_slot_idx;
    std::atomic<uint32_t> tx_op;        // RegistryTxOpV4
    std::atomic<uint32_t> tx_pid;
    uint32_t              reserved;
    uint8_t               pad[40];
};
static_assert(sizeof(RegistryJournalV4) == 64u, "RegistryJournalV4 must be 64B");

struct alignas(64) PaddedMutexSlotV4 {
    uint8_t raw[64];
};
static_assert(sizeof(PaddedMutexSlotV4) == 64u, "PaddedMutexSlotV4 must be 64B");
#ifndef _WIN32
static_assert(sizeof(pthread_mutex_t) <= 64u, "pthread_mutex_t must fit in 64B");
#endif

struct alignas(64) MpmcRingHeaderV4 {
    // CL0 (64B): Metadata, offsets, ABI
    std::atomic<uint32_t> magic;
    uint32_t              version;
    std::atomic<uint32_t> init_state;       // InitStateV4
    std::atomic<uint32_t> ring_state;       // RingStateV4
    uint32_t              header_size;      // 512
    uint32_t              subs_offset;      // 512
    uint32_t              slots_offset;     // 16896
    uint32_t              slot_stride;      // 2112
    uint32_t              slot_count;
    uint32_t              slot_mask;
    uint32_t              ring_id;
    uint32_t              max_subscribers;  // 128
    uint32_t              abi_flags;
    uint32_t              bp_scope;         // BpScopeV4
    uint64_t              reserved0;

    // CL1 (64B): Epoch, fingerprint, membership linearization
    std::atomic<uint64_t> host_epoch;
    uint64_t              xml_config_fingerprint;
    uint64_t              creator_start_ns;
    uint32_t              creator_pid;
    uint32_t              reserved1;
    std::atomic<uint64_t> membership_epoch;
    std::atomic<uint64_t> recovery_uncommitted_aborts;
    uint64_t              reserved2[2];

    // CL2 (64B): Isolated authoritative write_seq commit point
    alignas(64) std::atomic<uint64_t> write_seq;
    uint8_t               pad_cl2[56];

    // CL3 (64B): Isolated hint bitmap (Phase 2; unused in Phase 1a direct scan)
    alignas(64) std::atomic<uint64_t> sleeping_mask[2];
    uint8_t               pad_cl3[48];

    // CL4 (64B): Independent Writer crash journal
    WriterJournalV4       writer_journal;

    // CL5 (64B): Independent Registry crash journal
    RegistryJournalV4     registry_journal;

    // CL6 (64B): POSIX writer mutex storage (unused on Windows)
    PaddedMutexSlotV4     posix_writer_mtx;

    // CL7 (64B): POSIX registry mutex storage (unused on Windows)
    PaddedMutexSlotV4     posix_registry_mtx;
};

static_assert(sizeof(MpmcRingHeaderV4) == 512u, "MpmcRingHeaderV4 must be exactly 512B");
static_assert(offsetof(MpmcRingHeaderV4, write_seq) == 128u, "write_seq must be at CL2 (128)");
static_assert(offsetof(MpmcRingHeaderV4, sleeping_mask) == 192u, "sleeping_mask must be at CL3 (192)");
static_assert(offsetof(MpmcRingHeaderV4, writer_journal) == 256u, "writer_journal must be at CL4 (256)");
static_assert(offsetof(MpmcRingHeaderV4, registry_journal) == 320u, "registry_journal must be at CL5 (320)");

// SubscriberSlotV4: 128B (2 cache lines to separate publisher/reaper read from consumer cursor write)
struct alignas(64) SubscriberSlotV4 {
    // CL0 (64B): Authoritative sleep_word + identity
    std::atomic<uint64_t> sleep_word;        // [63:3] sleep_ticket | [2:0] SlotStateV4
    std::atomic<uint64_t> instance_id;       // Unique per-process execution ID
    std::atomic<uint32_t> pid;
    std::atomic<uint32_t> slot_gen;          // 32-bit generation (matches 40B Doorbell wire)
    std::atomic<uint32_t> data_udp_port;
    std::atomic<uint32_t> doorbell_udp_port;
    std::atomic<uint32_t> peer_flags;        // PEER_FLAG_STALE_BP_ISOLATED, etc.
    uint32_t              reserved0[7];

    // CL1 (64B): Single-consumer exclusive write cache line
    alignas(64) std::atomic<uint64_t> read_seq;
    std::atomic<uint64_t>             last_progress_ns;
    uint8_t                           pad_cl1[48];
};

static_assert(sizeof(SubscriberSlotV4) == 128u, "SubscriberSlotV4 must be exactly 128B");
static_assert(offsetof(SubscriberSlotV4, read_seq) == 64u, "read_seq must be isolated on CL1");
static_assert(std::atomic<uint64_t>::is_always_lock_free, "atomic<uint64_t> must be lock-free");
static_assert(std::atomic<uint32_t>::is_always_lock_free, "atomic<uint32_t> must be lock-free");

// RingSlotV4: 64B header + 2048B inline payload = 2112B (33 cache lines)
struct alignas(64) RingSlotV4 {
    std::atomic<uint64_t> seq_tag;            // odd = writing, even = committed
    std::atomic<uint64_t> topic_hash;
    std::atomic<uint64_t> sender_instance_id;
    std::atomic<uint64_t> source_event_seq;
    std::atomic<uint64_t> data_version;
    std::atomic<uint64_t> pk_generation;
    std::atomic<uint32_t> payload_len;
    std::atomic<uint32_t> flags;
    std::atomic<uint32_t> sender_pid;
    uint32_t              reserved;

    alignas(64) std::atomic<uint64_t> words[MAX_INLINE_PAYLOAD_V4 / 8u];
};

static_assert(sizeof(RingSlotV4) == 64u + MAX_INLINE_PAYLOAD_V4, "RingSlotV4 must be 2112B");
static_assert((sizeof(RingSlotV4) % 64u) == 0u, "RingSlotV4 must be 64B aligned");

constexpr uint32_t RING_V4_SUBS_OFFSET  = static_cast<uint32_t>(sizeof(MpmcRingHeaderV4)); // 512
constexpr uint32_t RING_V4_SLOTS_OFFSET = RING_V4_SUBS_OFFSET + MAX_SUBSCRIBERS_V4 * static_cast<uint32_t>(sizeof(SubscriberSlotV4)); // 16896

static_assert(RING_V4_SLOTS_OFFSET == 16896u, "slots_offset must be 16896B");
static_assert((RING_V4_SLOTS_OFFSET % 64u) == 0u, "slots_offset must be 64B aligned");

inline bool compute_ring_total_bytes_v4(uint32_t slot_count, size_t& out_bytes) noexcept {
    if (!is_power_of_two_v4(slot_count)) return false;
    const uint64_t slots_bytes = static_cast<uint64_t>(slot_count) * static_cast<uint64_t>(sizeof(RingSlotV4));
    const uint64_t total = static_cast<uint64_t>(RING_V4_SLOTS_OFFSET) + slots_bytes;
    if (total > static_cast<uint64_t>(std::numeric_limits<size_t>::max())) return false;
    out_bytes = static_cast<size_t>(total);
    return true;
}

// ============================================================================
// ShmRobustMutexV4: Deferred mark_consistent() + Explicit Poison Unlock (H2-3)
// ============================================================================

class ShmRobustMutexV4 final {
public:
    ShmRobustMutexV4() noexcept = default;
    ~ShmRobustMutexV4() { close(); }

    ShmRobustMutexV4(const ShmRobustMutexV4&) = delete;
    ShmRobustMutexV4& operator=(const ShmRobustMutexV4&) = delete;

#ifdef _WIN32
    bool init_named(const std::string& unique_name, bool use_global) noexcept {
        close();
        const std::string prefix = use_global ? "Global\\" : "Local\\";
        const std::string mtx_name = prefix + unique_name;
        hmutex_ = ::CreateMutexA(nullptr, FALSE, mtx_name.c_str());
        return hmutex_ != nullptr;
    }

    RobustLockResultV4 lock_ms(uint32_t timeout_ms = 2000u) noexcept {
        if (!hmutex_) return RobustLockResultV4::FAILED;
        const DWORD rc = ::WaitForSingleObject(hmutex_, timeout_ms);
        if (rc == WAIT_OBJECT_0) return RobustLockResultV4::ACQUIRED;
        if (rc == WAIT_ABANDONED) return RobustLockResultV4::RECOVERED_DIRTY;
        if (rc == WAIT_TIMEOUT) return RobustLockResultV4::TIMEOUT;
        return RobustLockResultV4::FAILED;
    }

    RobustLockResultV4 lock_us(uint32_t timeout_us) noexcept {
        if (!hmutex_) return RobustLockResultV4::FAILED;
        const DWORD ms = (timeout_us == 0u) ? 0u : static_cast<DWORD>((timeout_us + 999u) / 1000u);
        const DWORD rc = ::WaitForSingleObject(hmutex_, ms);
        if (rc == WAIT_OBJECT_0) return RobustLockResultV4::ACQUIRED;
        if (rc == WAIT_ABANDONED) return RobustLockResultV4::RECOVERED_DIRTY;
        if (rc == WAIT_TIMEOUT) return RobustLockResultV4::TIMEOUT;
        return RobustLockResultV4::FAILED;
    }

    bool mark_consistent() noexcept { return hmutex_ != nullptr; }

    void unlock() noexcept {
        if (hmutex_) ::ReleaseMutex(hmutex_);
    }

    void unlock_poisoned() noexcept {
        // Windows persistent poison is enforced via header->ring_state == RING_POISONED
        if (hmutex_) ::ReleaseMutex(hmutex_);
    }

    void close() noexcept {
        if (hmutex_) {
            ::CloseHandle(hmutex_);
            hmutex_ = nullptr;
        }
    }

private:
    HANDLE hmutex_ = nullptr;
#else
    bool init_posix(PaddedMutexSlotV4* slot, bool initialize_new) noexcept {
        mtx_ = reinterpret_cast<pthread_mutex_t*>(slot->raw);
        if (!initialize_new) return true;
        pthread_mutexattr_t attr;
        if (::pthread_mutexattr_init(&attr) != 0) return false;
        ::pthread_mutexattr_setpshared(&attr, PTHREAD_PROCESS_SHARED);
        ::pthread_mutexattr_setrobust(&attr, PTHREAD_MUTEX_ROBUST);
        const int rc = ::pthread_mutex_init(mtx_, &attr);
        ::pthread_mutexattr_destroy(&attr);
        return rc == 0;
    }

    RobustLockResultV4 lock_ms(uint32_t timeout_ms = 2000u) noexcept {
        if (!mtx_) return RobustLockResultV4::FAILED;
        if (timeout_ms == 0u) {
            const int rc = ::pthread_mutex_trylock(mtx_);
            return map_rc(rc);
        }
        struct timespec ts {};
        ::clock_gettime(CLOCK_REALTIME, &ts);
        ts.tv_sec  += static_cast<time_t>(timeout_ms / 1000u);
        ts.tv_nsec += static_cast<long>((timeout_ms % 1000u) * 1000000L);
        if (ts.tv_nsec >= 1000000000L) {
            ts.tv_sec += 1;
            ts.tv_nsec -= 1000000000L;
        }
        const int rc = ::pthread_mutex_timedlock(mtx_, &ts);
        return map_rc(rc);
    }

    RobustLockResultV4 lock_us(uint32_t timeout_us) noexcept {
        if (!mtx_) return RobustLockResultV4::FAILED;
        for (int spin = 0; spin < 16; ++spin) {
            const int rc = ::pthread_mutex_trylock(mtx_);
            if (rc != EBUSY) return map_rc(rc);
            if (timeout_us == 0u) return RobustLockResultV4::TIMEOUT;
            cpu_relax_v4();
        }
        struct timespec ts {};
#if defined(__linux__) && defined(__GLIBC__) && ((__GLIBC__ > 2) || (__GLIBC__ == 2 && __GLIBC_MINOR__ >= 30))
        ::clock_gettime(CLOCK_MONOTONIC, &ts);
        ts.tv_sec  += static_cast<time_t>(timeout_us / 1000000u);
        ts.tv_nsec += static_cast<long>((timeout_us % 1000000u) * 1000L);
        if (ts.tv_nsec >= 1000000000L) {
            ts.tv_sec += 1;
            ts.tv_nsec -= 1000000000L;
        }
        const int rc = ::pthread_mutex_clocklock(mtx_, CLOCK_MONOTONIC, &ts);
#else
        ::clock_gettime(CLOCK_REALTIME, &ts);
        ts.tv_sec  += static_cast<time_t>(timeout_us / 1000000u);
        ts.tv_nsec += static_cast<long>((timeout_us % 1000000u) * 1000L);
        if (ts.tv_nsec >= 1000000000L) {
            ts.tv_sec += 1;
            ts.tv_nsec -= 1000000000L;
        }
        const int rc = ::pthread_mutex_timedlock(mtx_, &ts);
#endif
        return map_rc(rc);
    }

    bool mark_consistent() noexcept {
        if (!mtx_) return false;
        return ::pthread_mutex_consistent(mtx_) == 0;
    }

    void unlock() noexcept {
        if (mtx_) ::pthread_mutex_unlock(mtx_);
    }

    void unlock_poisoned() noexcept {
        // Unlock WITHOUT calling pthread_mutex_consistent -> OS enforces ENOTRECOVERABLE
        if (mtx_) ::pthread_mutex_unlock(mtx_);
    }

    void close() noexcept { mtx_ = nullptr; }

private:
    static RobustLockResultV4 map_rc(int rc) noexcept {
        if (rc == 0) return RobustLockResultV4::ACQUIRED;
        if (rc == EOWNERDEAD) return RobustLockResultV4::RECOVERED_DIRTY;
        if (rc == ETIMEDOUT || rc == EBUSY) return RobustLockResultV4::TIMEOUT;
        if (rc == ENOTRECOVERABLE) return RobustLockResultV4::POISONED;
        return RobustLockResultV4::FAILED;
    }

    pthread_mutex_t* mtx_ = nullptr;
#endif
};

// ============================================================================
// ShmMappingV4: Exclusive Host Creation & Validated Peer Attach (H7-1)
// ============================================================================

class ShmMappingV4 final {
public:
    ShmMappingV4() noexcept = default;
    ~ShmMappingV4() { close(); }

    ShmMappingV4(const ShmMappingV4&) = delete;
    ShmMappingV4& operator=(const ShmMappingV4&) = delete;

    static std::string make_shm_name(int domain_id, uint32_t ring_id) {
        return "shm_mpmc_v4_d" + std::to_string(domain_id) + "_p" + std::to_string(ring_id);
    }

    static void unlink_if_needed(int domain_id, uint32_t ring_id) noexcept {
#ifndef _WIN32
        const std::string posix_name = "/" + make_shm_name(domain_id, ring_id);
        ::shm_unlink(posix_name.c_str());
#else
        (void)domain_id;
        (void)ring_id;
#endif
    }

    // Exclusive create (fails if object already exists - prevents corrupting live peer)
    bool create_exclusive(int domain_id, uint32_t ring_id, size_t total_bytes, bool use_global) noexcept {
        close();
        const std::string base = make_shm_name(domain_id, ring_id);
#ifdef _WIN32
        const std::string win_name = std::string(use_global ? "Global\\" : "Local\\") + base;
        const DWORD hi = static_cast<DWORD>((static_cast<uint64_t>(total_bytes) >> 32) & 0xFFFFFFFFULL);
        const DWORD lo = static_cast<DWORD>(static_cast<uint64_t>(total_bytes) & 0xFFFFFFFFULL);
        hmap_ = ::CreateFileMappingA(INVALID_HANDLE_VALUE, nullptr, PAGE_READWRITE, hi, lo, win_name.c_str());
        if (!hmap_) return false;
        if (::GetLastError() == ERROR_ALREADY_EXISTS) {
            ::CloseHandle(hmap_);
            hmap_ = nullptr;
            return false;
        }
        base_ = ::MapViewOfFile(hmap_, FILE_MAP_ALL_ACCESS, 0, 0, total_bytes);
        if (!base_) {
            close();
            return false;
        }
        mapped_bytes_ = total_bytes;
        return true;
#else
        (void)use_global;
        const std::string posix_name = "/" + base;
        fd_ = ::shm_open(posix_name.c_str(), O_CREAT | O_EXCL | O_RDWR, 0666);
        if (fd_ < 0) return false;
        if (::ftruncate(fd_, static_cast<off_t>(total_bytes)) != 0) {
            close();
            ::shm_unlink(posix_name.c_str());
            return false;
        }
        void* p = ::mmap(nullptr, total_bytes, PROT_READ | PROT_WRITE, MAP_SHARED, fd_, 0);
        if (p == MAP_FAILED) {
            close();
            ::shm_unlink(posix_name.c_str());
            return false;
        }
        base_ = p;
        mapped_bytes_ = total_bytes;
        return true;
#endif
    }

    // Open existing SHM and verify actual mapped size >= expected_bytes
    bool open_existing(int domain_id, uint32_t ring_id, size_t expected_bytes, bool use_global) noexcept {
        close();
        const std::string base = make_shm_name(domain_id, ring_id);
#ifdef _WIN32
        const std::string win_name = std::string(use_global ? "Global\\" : "Local\\") + base;
        hmap_ = ::OpenFileMappingA(FILE_MAP_ALL_ACCESS, FALSE, win_name.c_str());
        if (!hmap_) return false;
        base_ = ::MapViewOfFile(hmap_, FILE_MAP_ALL_ACCESS, 0, 0, 0);
        if (!base_) {
            close();
            return false;
        }
        MEMORY_BASIC_INFORMATION mbi {};
        if (::VirtualQuery(base_, &mbi, sizeof(mbi)) == 0 || mbi.RegionSize < expected_bytes) {
            close();
            return false;
        }
        mapped_bytes_ = mbi.RegionSize;
        return true;
#else
        (void)use_global;
        const std::string posix_name = "/" + base;
        fd_ = ::shm_open(posix_name.c_str(), O_RDWR, 0666);
        if (fd_ < 0) return false;
        struct stat st {};
        if (::fstat(fd_, &st) != 0 || st.st_size < 0 || static_cast<size_t>(st.st_size) != expected_bytes) {
            close();
            return false;
        }
        void* p = ::mmap(nullptr, expected_bytes, PROT_READ | PROT_WRITE, MAP_SHARED, fd_, 0);
        if (p == MAP_FAILED) {
            close();
            return false;
        }
        base_ = p;
        mapped_bytes_ = expected_bytes;
        return true;
#endif
    }

    void close() noexcept {
#ifdef _WIN32
        if (base_) { ::UnmapViewOfFile(base_); base_ = nullptr; }
        if (hmap_) { ::CloseHandle(hmap_); hmap_ = nullptr; }
#else
        if (base_) { ::munmap(base_, mapped_bytes_); base_ = nullptr; }
        if (fd_ >= 0) { ::close(fd_); fd_ = -1; }
#endif
        mapped_bytes_ = 0u;
    }

    uint8_t* raw() const noexcept { return static_cast<uint8_t*>(base_); }
    size_t   mapped_bytes() const noexcept { return mapped_bytes_; }

private:
#ifdef _WIN32
    HANDLE hmap_ = nullptr;
#else
    int    fd_   = -1;
#endif
    void*  base_         = nullptr;
    size_t mapped_bytes_ = 0u;
};

// ============================================================================
// ShmRingV4Bus: Phase 1a Core Engine (H1, H2, H3, H5, H7)
// ============================================================================

class ShmRingV4Bus final {
public:
    // Fault-injection hooks for deterministic testing (R21/R22/R27)
    enum class FaultPoint : uint32_t {
        NONE                      = 0u,
        AFTER_TX_OPEN             = 1u,
        AFTER_ODD_TAG             = 2u,
        MID_PAYLOAD               = 3u,
        AFTER_EVEN_TAG            = 4u,
        AFTER_WRITE_SEQ_COMMIT    = 5u,
        CORRUPT_HEADER_ON_REPAIR  = 6u
    };

    ShmRingV4Bus() noexcept = default;
    ~ShmRingV4Bus() { retire_and_detach(); }

    ShmRingV4Bus(const ShmRingV4Bus&) = delete;
    ShmRingV4Bus& operator=(const ShmRingV4Bus&) = delete;

    // Host exclusive creation (EMPTY -> INITIALIZING -> READY)
    bool create_as_host(const RingConfigV4& cfg,
                        uint64_t host_epoch,
                        uint64_t my_instance_id,
                        uint16_t my_data_port,
                        uint16_t my_doorbell_port,
                        bool unlink_stale_first = false) noexcept {
        retire_and_detach();
        size_t total_bytes = 0u;
        if (!compute_ring_total_bytes_v4(cfg.slot_count, total_bytes)) return false;

        if (unlink_stale_first) {
            ShmMappingV4::unlink_if_needed(cfg.domain_id, cfg.ring_id);
        }
        if (!shm_.create_exclusive(cfg.domain_id, cfg.ring_id, total_bytes, cfg.use_global_namespace)) {
            return false;
        }

        std::memset(shm_.raw(), 0, total_bytes);
        auto* h = header();
        h->init_state.store(static_cast<uint32_t>(InitStateV4::INITIALIZING), std::memory_order_release);
        h->ring_state.store(static_cast<uint32_t>(RingStateV4::RING_UNINIT), std::memory_order_relaxed);
        h->version                = RING_V4_VERSION;
        h->header_size            = static_cast<uint32_t>(sizeof(MpmcRingHeaderV4));
        h->subs_offset            = RING_V4_SUBS_OFFSET;
        h->slots_offset           = RING_V4_SLOTS_OFFSET;
        h->slot_stride            = static_cast<uint32_t>(sizeof(RingSlotV4));
        h->slot_count             = cfg.slot_count;
        h->slot_mask              = cfg.slot_count - 1u;
        h->ring_id                = cfg.ring_id;
        h->max_subscribers        = MAX_SUBSCRIBERS_V4;
        h->abi_flags              = compute_abi_flags_v4();
        h->bp_scope               = static_cast<uint32_t>(cfg.bp_scope);
        h->host_epoch.store(host_epoch, std::memory_order_relaxed);
        h->xml_config_fingerprint = cfg.xml_config_fingerprint;
        h->creator_start_ns       = steady_now_ns_v4();
        h->creator_pid            = current_pid_v4();
        h->membership_epoch.store(1ULL, std::memory_order_relaxed);
        h->recovery_uncommitted_aborts.store(0ULL, std::memory_order_relaxed);
        h->write_seq.store(0ULL, std::memory_order_relaxed);
        h->sleeping_mask[0].store(0ULL, std::memory_order_relaxed);
        h->sleeping_mask[1].store(0ULL, std::memory_order_relaxed);
        h->writer_journal.tx_state.store(static_cast<uint64_t>(TxStateV4::TX_IDLE), std::memory_order_relaxed);
        h->registry_journal.tx_state.store(static_cast<uint64_t>(TxStateV4::TX_IDLE), std::memory_order_relaxed);

        // Initialize slots and subscriber slots
        for (uint32_t i = 0u; i < MAX_SUBSCRIBERS_V4; ++i) {
            auto& s = subs()[i];
            s.sleep_word.store(pack_sleep_word(1ULL, SlotStateV4::FREE), std::memory_order_relaxed);
            s.instance_id.store(0ULL, std::memory_order_relaxed);
            s.pid.store(0u, std::memory_order_relaxed);
            s.slot_gen.store(0u, std::memory_order_relaxed);
            s.data_udp_port.store(0u, std::memory_order_relaxed);
            s.doorbell_udp_port.store(0u, std::memory_order_relaxed);
            s.peer_flags.store(0u, std::memory_order_relaxed);
            s.read_seq.store(0ULL, std::memory_order_relaxed);
            s.last_progress_ns.store(0ULL, std::memory_order_relaxed);
        }

        if (!init_mutexes(cfg, /*initialize_new=*/true)) {
            h->init_state.store(static_cast<uint32_t>(InitStateV4::FAILED), std::memory_order_release);
            shm_.close();
            return false;
        }

        // Publish magic & READY state
        h->magic.store(RING_V4_MAGIC, std::memory_order_release);
        h->ring_state.store(static_cast<uint32_t>(RingStateV4::RING_READY), std::memory_order_release);
        h->init_state.store(static_cast<uint32_t>(InitStateV4::READY), std::memory_order_release);

        cfg_ = cfg;
        gate_state_.store(0ULL, std::memory_order_release);

        if (my_instance_id != 0ULL) {
            if (!register_slot(my_instance_id, my_data_port, my_doorbell_port)) {
                retire_and_detach();
                return false;
            }
        }
        return true;
    }

    // Peer attach with strict header, ABI, fingerprint, and bounds validation (H7-1)
    bool attach_as_peer(const RingConfigV4& cfg,
                        uint64_t my_instance_id,
                        uint16_t my_data_port,
                        uint16_t my_doorbell_port,
                        bool register_subscriber = true) noexcept {
        retire_and_detach();
        size_t expected_bytes = 0u;
        if (!compute_ring_total_bytes_v4(cfg.slot_count, expected_bytes)) return false;

        if (!shm_.open_existing(cfg.domain_id, cfg.ring_id, expected_bytes, cfg.use_global_namespace)) {
            return false;
        }
        if (!validate_header(cfg, shm_.mapped_bytes())) {
            shm_.close();
            return false;
        }
        if (!init_mutexes(cfg, /*initialize_new=*/false)) {
            shm_.close();
            return false;
        }

        cfg_ = cfg;
        gate_state_.store(0ULL, std::memory_order_release);

        if (register_subscriber && my_instance_id != 0ULL) {
            if (!register_slot(my_instance_id, my_data_port, my_doorbell_port)) {
                retire_and_detach();
                return false;
            }
        }
        return true;
    }

    // H5: in_flight_gate retirement -> quiescence -> registry_mtx detach -> unmap
    void retire_and_detach() noexcept {
        if (!shm_.raw()) return;

        // 1) Block new external entries atomically
        gate_state_.fetch_or(kRetiringBit, std::memory_order_seq_cst);

        // 2) Wait until all in-flight operations leave
        {
            std::unique_lock<std::mutex> lk(quiesce_mtx_);
            quiesce_cv_.wait(lk, [this]() {
                return (gate_state_.load(std::memory_order_acquire) & ~kRetiringBit) == 0ULL;
            });
        }

        // 3) Detach subscriber slot under registry_mtx (never nested with writer_mtx)
        if (my_slot_idx_ >= 0) {
            detach_slot_serialized();
        }

        writer_mtx_.close();
        registry_mtx_.close();
        shm_.close();
    }

    // ========================================================================
    // H1: Slot Registration, Reclamation & Sleep-Word CAS
    // ========================================================================

    bool register_slot(uint64_t instance_id, uint16_t data_port, uint16_t doorbell_port) noexcept {
        auto* h = header();
        if (!h || instance_id == 0ULL) return false;
        if (is_poisoned()) return false;

        const auto lr = acquire_registry_lock(2000u);
        if (lr != RobustLockResultV4::ACQUIRED) return false;

        if (is_poisoned()) {
            registry_mtx_.unlock();
            return false;
        }

        int32_t candidate = -1;
        for (uint32_t i = 0u; i < MAX_SUBSCRIBERS_V4; ++i) {
            const uint64_t sw = subs()[i].sleep_word.load(std::memory_order_acquire);
            const SlotStateV4 st = sleep_word_state(sw);
            if (st == SlotStateV4::FREE) {
                if (candidate < 0) candidate = static_cast<int32_t>(i);
            } else if (subs()[i].instance_id.load(std::memory_order_relaxed) == instance_id) {
                // Duplicate registration for same live instance_id rejected
                registry_mtx_.unlock();
                return false;
            }
        }

        if (candidate < 0) {
            registry_mtx_.unlock();
            return false;
        }

        auto& s = subs()[candidate];
        // Open registry crash journal
        h->registry_journal.tx_slot_idx.store(candidate, std::memory_order_relaxed);
        h->registry_journal.tx_op.store(static_cast<uint32_t>(RegistryTxOpV4::REGISTER), std::memory_order_relaxed);
        h->registry_journal.tx_pid.store(current_pid_v4(), std::memory_order_relaxed);
        h->registry_journal.tx_state.store(static_cast<uint64_t>(TxStateV4::TX_IN_PROGRESS), std::memory_order_release);

        const uint64_t old_sw = s.sleep_word.load(std::memory_order_relaxed);
        const uint64_t t1 = sleep_word_ticket(old_sw) + 1ULL;
        s.sleep_word.store(pack_sleep_word(t1, SlotStateV4::REGISTERING), std::memory_order_release);

        const uint32_t new_gen = s.slot_gen.load(std::memory_order_relaxed) + 1u;
        const uint64_t cur_head = h->write_seq.load(std::memory_order_acquire);

        s.slot_gen.store(new_gen, std::memory_order_relaxed);
        s.instance_id.store(instance_id, std::memory_order_relaxed);
        s.pid.store(current_pid_v4(), std::memory_order_relaxed);
        s.data_udp_port.store(data_port, std::memory_order_relaxed);
        s.doorbell_udp_port.store(doorbell_port, std::memory_order_relaxed);
        s.peer_flags.store(0u, std::memory_order_relaxed);
        s.read_seq.store(cur_head, std::memory_order_relaxed);
        s.last_progress_ns.store(steady_now_ns_v4(), std::memory_order_relaxed);

        // Clear any stale hint bit
        const uint32_t word_idx = static_cast<uint32_t>(candidate) >> 6;
        const uint64_t bit_mask = 1ULL << (static_cast<uint32_t>(candidate) & 63u);
        h->sleeping_mask[word_idx].fetch_and(~bit_mask, std::memory_order_release);

        const uint64_t t2 = t1 + 1ULL;
        s.sleep_word.store(pack_sleep_word(t2, SlotStateV4::ACTIVE_AWAKE), std::memory_order_release);

        // Linearize membership epoch (H3)
        h->membership_epoch.fetch_add(1ULL, std::memory_order_seq_cst);
        h->registry_journal.tx_state.store(static_cast<uint64_t>(TxStateV4::TX_IDLE), std::memory_order_release);

        my_slot_idx_     = candidate;
        my_slot_gen_     = new_gen;
        my_instance_id_  = instance_id;
        my_sleep_ticket_ = t2;
        cached_head_     = cur_head;
        local_next_seq_  = cur_head + 1ULL;
        pops_since_flush_ = 0u;

        registry_mtx_.unlock();
        return true;
    }

    // Host central reclamation for kernel-confirmed DEAD instance_id (H1-3)
    bool reap_dead_instance(uint64_t dead_instance_id) noexcept {
        auto* h = header();
        if (!h || dead_instance_id == 0ULL || is_poisoned()) return false;

        const auto lr = acquire_registry_lock(2000u);
        if (lr != RobustLockResultV4::ACQUIRED) return false;
        if (is_poisoned()) {
            registry_mtx_.unlock();
            return false;
        }

        bool reaped = false;
        for (uint32_t i = 0u; i < MAX_SUBSCRIBERS_V4; ++i) {
            auto& s = subs()[i];
            const uint64_t sw = s.sleep_word.load(std::memory_order_acquire);
            const SlotStateV4 st = sleep_word_state(sw);
            if (st == SlotStateV4::FREE) continue;
            if (s.instance_id.load(std::memory_order_relaxed) != dead_instance_id) continue;

            h->registry_journal.tx_slot_idx.store(static_cast<int32_t>(i), std::memory_order_relaxed);
            h->registry_journal.tx_op.store(static_cast<uint32_t>(RegistryTxOpV4::REAP), std::memory_order_relaxed);
            h->registry_journal.tx_pid.store(current_pid_v4(), std::memory_order_relaxed);
            h->registry_journal.tx_state.store(static_cast<uint64_t>(TxStateV4::TX_IN_PROGRESS), std::memory_order_release);

            const uint64_t t1 = sleep_word_ticket(sw) + 1ULL;
            s.sleep_word.store(pack_sleep_word(t1, SlotStateV4::REVOKING), std::memory_order_seq_cst);

            const uint32_t word_idx = i >> 6;
            const uint64_t bit_mask = 1ULL << (i & 63u);
            h->sleeping_mask[word_idx].fetch_and(~bit_mask, std::memory_order_release);

            s.slot_gen.fetch_add(1u, std::memory_order_relaxed);
            s.instance_id.store(0ULL, std::memory_order_relaxed);
            s.pid.store(0u, std::memory_order_relaxed);
            s.data_udp_port.store(0u, std::memory_order_relaxed);
            s.doorbell_udp_port.store(0u, std::memory_order_relaxed);
            s.peer_flags.store(0u, std::memory_order_relaxed);

            const uint64_t t2 = t1 + 1ULL;
            s.sleep_word.store(pack_sleep_word(t2, SlotStateV4::FREE), std::memory_order_release);

            h->membership_epoch.fetch_add(1ULL, std::memory_order_seq_cst);
            h->registry_journal.tx_state.store(static_cast<uint64_t>(TxStateV4::TX_IDLE), std::memory_order_release);
            reaped = true;
            break;
        }

        registry_mtx_.unlock();
        return reaped;
    }

    // Consumer sleep entry: single atomic CAS + seq_cst write_seq recheck (H1-1)
    bool try_enter_sleep() noexcept {
        auto* h = header();
        if (!h || my_slot_idx_ < 0 || is_poisoned()) return false;

        publish_read_cursor();
        auto& me = subs()[my_slot_idx_];

        uint64_t expected = pack_sleep_word(my_sleep_ticket_, SlotStateV4::ACTIVE_AWAKE);
        const uint64_t desired = pack_sleep_word(my_sleep_ticket_ + 1ULL, SlotStateV4::ACTIVE_SLEEPING);
        if (!me.sleep_word.compare_exchange_strong(expected, desired,
                                                   std::memory_order_seq_cst,
                                                   std::memory_order_acquire)) {
            return false;
        }
        my_sleep_ticket_ += 1ULL;

        cached_head_ = h->write_seq.load(std::memory_order_seq_cst);
        if (cached_head_ >= local_next_seq_) {
            leave_sleep();
            return false;
        }
        return true;
    }

    // Consumer wake completion: CAS loop reading current w, increments sleep_ticket (H1-1)
    void leave_sleep() noexcept {
        auto* h = header();
        if (!h || my_slot_idx_ < 0) return;

        auto& me = subs()[my_slot_idx_];
        uint64_t w = me.sleep_word.load(std::memory_order_acquire);
        while (true) {
            const SlotStateV4 st = sleep_word_state(w);
            if (st != SlotStateV4::ACTIVE_SLEEPING && st != SlotStateV4::WAKING) {
                break;
            }
            const uint64_t next_t = sleep_word_ticket(w) + 1ULL;
            const uint64_t desired = pack_sleep_word(next_t, SlotStateV4::ACTIVE_AWAKE);
            if (me.sleep_word.compare_exchange_weak(w, desired,
                                                    std::memory_order_seq_cst,
                                                    std::memory_order_acquire)) {
                my_sleep_ticket_ = next_t;
                break;
            }
        }
        me.last_progress_ns.store(steady_now_ns_v4(), std::memory_order_relaxed);
    }

    // Publisher wake claim: single atomic CAS (ACTIVE_SLEEPING -> WAKING) (H1-1)
    WakeClaimV4 try_claim_wake(const SubSlotRefV4& ref) noexcept {
        WakeClaimV4 out {};
        auto* h = header();
        if (!h || ref.idx < 0 || ref.idx >= static_cast<int32_t>(MAX_SUBSCRIBERS_V4)) return out;

        auto& s = subs()[ref.idx];
        const uint64_t w = s.sleep_word.load(std::memory_order_acquire);
        if (sleep_word_state(w) != SlotStateV4::ACTIVE_SLEEPING) return out;

        // Verify identity AFTER acquire load
        if (s.instance_id.load(std::memory_order_relaxed) != ref.instance_id ||
            s.slot_gen.load(std::memory_order_relaxed) != ref.slot_gen) {
            return out;
        }
        const uint16_t dport = static_cast<uint16_t>(s.doorbell_udp_port.load(std::memory_order_relaxed));
        const uint64_t ticket = sleep_word_ticket(w);

        uint64_t expected = pack_sleep_word(ticket, SlotStateV4::ACTIVE_SLEEPING);
        const uint64_t desired = pack_sleep_word(ticket, SlotStateV4::WAKING);
        if (s.sleep_word.compare_exchange_strong(expected, desired,
                                                 std::memory_order_acq_rel,
                                                 std::memory_order_relaxed)) {
            out.claimed       = true;
            out.slot_idx      = ref.idx;
            out.slot_gen      = ref.slot_gen;
            out.instance_id   = ref.instance_id;
            out.sleep_ticket  = ticket;
            out.doorbell_port = dport;
        }
        return out;
    }

    // Doorbell retry exhaustion recovery: only restores exact sleep_ticket t1, incrementing ticket (H1-1)
    bool restore_sleep_on_retry_exhausted(int32_t slot_idx, uint64_t sleep_ticket) noexcept {
        auto* h = header();
        if (!h || slot_idx < 0 || slot_idx >= static_cast<int32_t>(MAX_SUBSCRIBERS_V4)) return false;
        auto& s = subs()[slot_idx];
        uint64_t expected = pack_sleep_word(sleep_ticket, SlotStateV4::WAKING);
        const uint64_t desired = pack_sleep_word(sleep_ticket + 1ULL, SlotStateV4::ACTIVE_SLEEPING);
        return s.sleep_word.compare_exchange_strong(expected, desired,
                                                    std::memory_order_acq_rel,
                                                    std::memory_order_relaxed);
    }

    SubSlotRefV4 find_sub_by_instance(uint64_t instance_id) const noexcept {
        SubSlotRefV4 ref {};
        auto* h = header();
        if (!h || instance_id == 0ULL) return ref;
        for (uint32_t i = 0u; i < MAX_SUBSCRIBERS_V4; ++i) {
            const auto& s = subs()[i];
            const uint64_t sw = s.sleep_word.load(std::memory_order_acquire);
            const SlotStateV4 st = sleep_word_state(sw);
            if (st == SlotStateV4::ACTIVE_AWAKE ||
                st == SlotStateV4::ACTIVE_SLEEPING ||
                st == SlotStateV4::WAKING) {
                if (s.instance_id.load(std::memory_order_relaxed) == instance_id) {
                    ref.idx         = static_cast<int32_t>(i);
                    ref.slot_gen    = s.slot_gen.load(std::memory_order_relaxed);
                    ref.instance_id = instance_id;
                    return ref;
                }
            }
        }
        return ref;
    }

    // ========================================================================
    // H3: Conservative RingWide Backpressure (All Active Non-Stale Peers)
    // ========================================================================

    struct BpSnapshotV4 {
        uint64_t membership_epoch = 0ULL;
        uint64_t hard_limit       = 0ULL;
        uint64_t cur_head         = 0ULL;
        uint32_t stale_isolated   = 0u;
        uint32_t active_protected = 0u;
    };

    BpSnapshotV4 compute_ring_wide_bp() noexcept {
        BpSnapshotV4 snap {};
        auto* h = header();
        if (!h) return snap;

        snap.membership_epoch = h->membership_epoch.load(std::memory_order_acquire);
        snap.cur_head         = h->write_seq.load(std::memory_order_acquire);

        const uint64_t high_wm = (static_cast<uint64_t>(h->slot_count) * cfg_.hard_watermark_pct) / 100ULL;
        const uint64_t stale_grace_ns = static_cast<uint64_t>(cfg_.stale_grace_ms) * 1000000ULL;
        const uint64_t now_ns = steady_now_ns_v4();

        uint64_t min_read_seq = snap.cur_head;
        for (uint32_t i = 0u; i < MAX_SUBSCRIBERS_V4; ++i) {
            if (static_cast<int32_t>(i) == my_slot_idx_) continue;
            auto& s = subs()[i];
            const uint64_t sw = s.sleep_word.load(std::memory_order_acquire);
            const SlotStateV4 st = sleep_word_state(sw);
            if (st != SlotStateV4::ACTIVE_AWAKE &&
                st != SlotStateV4::ACTIVE_SLEEPING &&
                st != SlotStateV4::WAKING) {
                continue;
            }

            // H3: Include ALL active peers (including SLEEPING & WAKING)
            const uint64_t rseq = s.read_seq.load(std::memory_order_acquire);
            const uint64_t backlog = (snap.cur_head > rseq) ? (snap.cur_head - rseq) : 0ULL;
            const uint64_t last_ns = s.last_progress_ns.load(std::memory_order_relaxed);

            // H3: STALE requires BOTH backlog >= stale_backlog_min AND age > stale_grace_ns
            if (backlog >= cfg_.stale_backlog_min &&
                last_ns > 0ULL && now_ns > last_ns &&
                (now_ns - last_ns) > stale_grace_ns) {
                s.peer_flags.fetch_or(PEER_FLAG_STALE_BP_ISOLATED, std::memory_order_relaxed);
                snap.stale_isolated += 1u;
                continue;
            }

            snap.active_protected += 1u;
            if (rseq < min_read_seq) min_read_seq = rseq;
        }

        snap.hard_limit = min_read_seq + high_wm;
        return snap;
    }

    // ========================================================================
    // H2 + H3 + H5: Journaled Single-Record Publish with In-Lock Revalidation
    // ========================================================================

    PublishResultV4 publish_sync(uint64_t topic_hash,
                                 uint64_t sender_instance_id,
                                 uint64_t source_event_seq,
                                 const void* data,
                                 size_t len,
                                 uint32_t flags = SLOT_FLAG_DATA,
                                 uint64_t data_version = 0ULL,
                                 uint64_t pk_generation = 0ULL,
                                 uint32_t lock_timeout_us = 250u,
                                 uint64_t* out_committed_seq = nullptr,
                                 FaultPoint inject_fault = FaultPoint::NONE) noexcept {
        if (!data || len == 0u || len > MAX_INLINE_PAYLOAD_V4) return PublishResultV4::INVALID_ARGUMENT;
        if (!shm_.raw()) return PublishResultV4::NOT_ATTACHED;

        // H5: Acquire in_flight_gate pin atomically
        if (!try_enter_gate()) return PublishResultV4::RETIRING;

        struct GateGuard {
            ShmRingV4Bus* self;
            ~GateGuard() { self->leave_gate(); }
        } guard {this};

        auto* h = header();
        if (is_poisoned()) return PublishResultV4::RING_POISONED;

        // Compute RingWide BP snapshot outside writer_mtx (retry once on membership_epoch change)
        for (int attempt = 0; attempt < 2; ++attempt) {
            const BpSnapshotV4 bp = compute_ring_wide_bp();
            if (bp.cur_head + 1ULL > bp.hard_limit) {
                return PublishResultV4::REJECTED_BACKPRESSURE;
            }

            const auto lr = acquire_writer_lock_us(lock_timeout_us);
            if (lr == RobustLockResultV4::TIMEOUT) return PublishResultV4::REJECTED_BUSY;
            if (lr == RobustLockResultV4::POISONED) return PublishResultV4::RING_POISONED;
            if (lr != RobustLockResultV4::ACQUIRED) return PublishResultV4::FAILED_OTHER;

            if (is_poisoned()) {
                writer_mtx_.unlock();
                return PublishResultV4::RING_POISONED;
            }

            // H3: Revalidate membership_epoch & hard_limit inside writer_mtx
            const uint64_t cur_epoch = h->membership_epoch.load(std::memory_order_acquire);
            const uint64_t cur_head  = h->write_seq.load(std::memory_order_relaxed);
            const uint64_t next_seq  = cur_head + 1ULL;

            if (cur_epoch != bp.membership_epoch) {
                writer_mtx_.unlock();
                continue; // Recompute BP snapshot with new membership
            }
            if (next_seq > bp.hard_limit) {
                writer_mtx_.unlock();
                return PublishResultV4::REJECTED_BACKPRESSURE;
            }

            // Step 4: Open Writer Crash Journal (H2-2)
            RingSlotV4& slot = slots()[next_seq & h->slot_mask];
            const uint64_t prev_slot_seq = slot.seq_tag.load(std::memory_order_relaxed) >> 1;
            h->writer_journal.tx_seq.store(next_seq, std::memory_order_relaxed);
            h->writer_journal.tx_prev_slot_seq.store(prev_slot_seq, std::memory_order_relaxed);
            h->writer_journal.tx_writer_pid.store(current_pid_v4(), std::memory_order_relaxed);
            h->writer_journal.tx_state.store(static_cast<uint64_t>(TxStateV4::TX_IN_PROGRESS),
                                             std::memory_order_release);

            if (inject_fault == FaultPoint::AFTER_TX_OPEN) {
                // Simulate crash: leave lock held or return without clearing journal (test harness)
                writer_mtx_.unlock();
                return PublishResultV4::FAILED_OTHER;
            }

            // Step 5: Write slot with odd/even seqlock tag
            const uint64_t odd_tag  = (next_seq << 1) - 1ULL;
            const uint64_t even_tag = (next_seq << 1);
            slot.seq_tag.store(odd_tag, std::memory_order_relaxed);
            std::atomic_thread_fence(std::memory_order_release);

            if (inject_fault == FaultPoint::AFTER_ODD_TAG) {
                writer_mtx_.unlock();
                return PublishResultV4::FAILED_OTHER;
            }

            slot.topic_hash.store(topic_hash, std::memory_order_relaxed);
            slot.sender_instance_id.store(sender_instance_id, std::memory_order_relaxed);
            slot.source_event_seq.store(source_event_seq, std::memory_order_relaxed);
            slot.data_version.store(data_version, std::memory_order_relaxed);
            slot.pk_generation.store(pk_generation, std::memory_order_relaxed);
            slot.payload_len.store(static_cast<uint32_t>(len), std::memory_order_relaxed);
            slot.flags.store(flags, std::memory_order_relaxed);
            slot.sender_pid.store(current_pid_v4(), std::memory_order_relaxed);

            const auto* src = static_cast<const uint8_t*>(data);
            const size_t full_words = len >> 3;
            for (size_t w = 0u; w < full_words; ++w) {
                uint64_t word = 0ULL;
                std::memcpy(&word, src + (w << 3), 8u);
                slot.words[w].store(word, std::memory_order_relaxed);
                if (inject_fault == FaultPoint::MID_PAYLOAD && w == (full_words / 2u)) {
                    writer_mtx_.unlock();
                    return PublishResultV4::FAILED_OTHER;
                }
            }
            const size_t tail = len & 7u;
            if (tail > 0u) {
                uint64_t word = 0ULL;
                std::memcpy(&word, src + (full_words << 3), tail);
                slot.words[full_words].store(word, std::memory_order_relaxed);
            }

            slot.seq_tag.store(even_tag, std::memory_order_release);
            if (inject_fault == FaultPoint::AFTER_EVEN_TAG) {
                writer_mtx_.unlock();
                return PublishResultV4::FAILED_OTHER;
            }

            // Step 6: Single Authoritative Commit Point
            h->write_seq.store(next_seq, std::memory_order_seq_cst);
            if (out_committed_seq) *out_committed_seq = next_seq;

            if (inject_fault == FaultPoint::AFTER_WRITE_SEQ_COMMIT) {
                writer_mtx_.unlock();
                return PublishResultV4::FAILED_OTHER;
            }

            // Step 7: Clear Writer Crash Journal
            h->writer_journal.tx_state.store(static_cast<uint64_t>(TxStateV4::TX_IDLE),
                                             std::memory_order_release);
            writer_mtx_.unlock();
            return PublishResultV4::COMPLETE;
        }

        return PublishResultV4::REJECTED_BUSY;
    }

    // ========================================================================
    // Lock-Free Seqlock Consumer with K=64 Cursor Flush & Overrun Gap Reporting
    // ========================================================================

    template <typename TopicFilterFn>
    PopStatusV4 try_pop_filtered(TopicFilterFn&& topic_filter,
                                 uint8_t* out_buf,
                                 size_t out_cap,
                                 size_t& out_len,
                                 PopMetaV4* out_meta = nullptr,
                                 OverrunInfoV4* out_overrun = nullptr) noexcept {
        auto* h = header();
        if (!h || !out_buf) return PopStatusV4::EMPTY;
        if (is_poisoned()) return PopStatusV4::RING_POISONED;

        if (local_next_seq_ > cached_head_) {
            cached_head_ = h->write_seq.load(std::memory_order_acquire);
            if (local_next_seq_ > cached_head_) return PopStatusV4::EMPTY;
        }
        if (cached_head_ - local_next_seq_ >= h->slot_count) {
            return handle_overrun(h, out_overrun);
        }

        const uint64_t expected_even = (local_next_seq_ << 1);
        const uint64_t expected_odd  = expected_even - 1ULL;
        const RingSlotV4& slot = slots()[local_next_seq_ & h->slot_mask];

        for (int spin = 0; spin < 64; ++spin) {
            const uint64_t s1 = slot.seq_tag.load(std::memory_order_acquire);
            if (s1 < expected_odd) return PopStatusV4::EMPTY;
            if (s1 == expected_odd) { cpu_relax_v4(); continue; }
            if (s1 > expected_even) {
                cached_head_ = h->write_seq.load(std::memory_order_acquire);
                return handle_overrun(h, out_overrun);
            }

            const uint64_t thash = slot.topic_hash.load(std::memory_order_relaxed);
            const uint64_t sinst = slot.sender_instance_id.load(std::memory_order_relaxed);
            const uint64_t seseq = slot.source_event_seq.load(std::memory_order_relaxed);
            const uint64_t dver  = slot.data_version.load(std::memory_order_relaxed);
            const uint64_t pkgen = slot.pk_generation.load(std::memory_order_relaxed);
            const uint32_t plen  = slot.payload_len.load(std::memory_order_relaxed);
            const uint32_t flgs  = slot.flags.load(std::memory_order_relaxed);
            const uint32_t spid  = slot.sender_pid.load(std::memory_order_relaxed);

            const bool is_self_echo = (my_instance_id_ != 0ULL && sinst == my_instance_id_);
            if (is_self_echo || !topic_filter(thash)) {
                std::atomic_thread_fence(std::memory_order_acquire);
                if (slot.seq_tag.load(std::memory_order_relaxed) != s1) {
                    cached_head_ = h->write_seq.load(std::memory_order_acquire);
                    return handle_overrun(h, out_overrun);
                }
                advance_consumer_seq();
                return PopStatusV4::SKIPPED_FILTERED;
            }

            const size_t safe_len = (plen <= MAX_INLINE_PAYLOAD_V4 && plen <= out_cap) ? plen : 0u;
            const size_t full_words = safe_len >> 3;
            for (size_t w = 0u; w < full_words; ++w) {
                const uint64_t word = slot.words[w].load(std::memory_order_relaxed);
                std::memcpy(out_buf + (w << 3), &word, 8u);
            }
            const size_t tail = safe_len & 7u;
            if (tail > 0u) {
                const uint64_t word = slot.words[full_words].load(std::memory_order_relaxed);
                std::memcpy(out_buf + (full_words << 3), &word, tail);
            }

            std::atomic_thread_fence(std::memory_order_acquire);
            if (slot.seq_tag.load(std::memory_order_relaxed) != s1) {
                cached_head_ = h->write_seq.load(std::memory_order_acquire);
                return handle_overrun(h, out_overrun);
            }

            if (out_meta) {
                out_meta->seq                = local_next_seq_;
                out_meta->topic_hash         = thash;
                out_meta->sender_instance_id = sinst;
                out_meta->source_event_seq   = seseq;
                out_meta->data_version       = dver;
                out_meta->pk_generation      = pkgen;
                out_meta->flags              = flgs;
                out_meta->sender_pid         = spid;
            }
            out_len = safe_len;
            advance_consumer_seq();
            return (safe_len > 0u) ? PopStatusV4::OK : PopStatusV4::SKIPPED_FILTERED;
        }
        return PopStatusV4::EMPTY;
    }

    void publish_read_cursor() noexcept {
        auto* h = header();
        if (!h || my_slot_idx_ < 0) return;
        auto& me = subs()[my_slot_idx_];
        me.read_seq.store((local_next_seq_ > 0ULL) ? (local_next_seq_ - 1ULL) : 0ULL,
                          std::memory_order_release);
        me.last_progress_ns.store(steady_now_ns_v4(), std::memory_order_relaxed);
        pops_since_flush_ = 0u;
    }

    // Explicit repair entry point for fault-injection tests (R21)
    bool run_writer_crash_repair_for_test() noexcept {
        auto* h = header();
        if (!h) return false;
        const auto lr = writer_mtx_.lock_ms(2000u);
        if (lr != RobustLockResultV4::ACQUIRED && lr != RobustLockResultV4::RECOVERED_DIRTY) {
            return false;
        }
        const bool ok = repair_after_writer_crash(h);
        if (ok) {
            if (lr == RobustLockResultV4::RECOVERED_DIRTY) writer_mtx_.mark_consistent();
            writer_mtx_.unlock();
        } else {
            poison_ring(h);
            writer_mtx_.unlock_poisoned();
        }
        return ok;
    }

    // Diagnostics / Accessors
    bool     is_attached() const noexcept { return shm_.raw() != nullptr; }
    bool     is_poisoned() const noexcept {
        const auto* h = header();
        return !h || h->ring_state.load(std::memory_order_acquire) == static_cast<uint32_t>(RingStateV4::RING_POISONED);
    }
    int32_t  my_slot_index() const noexcept { return my_slot_idx_; }
    uint32_t my_slot_gen() const noexcept { return my_slot_gen_; }
    uint64_t my_sleep_ticket() const noexcept { return my_sleep_ticket_; }
    uint64_t current_write_seq() const noexcept {
        const auto* h = header();
        return h ? h->write_seq.load(std::memory_order_acquire) : 0ULL;
    }
    uint64_t membership_epoch() const noexcept {
        const auto* h = header();
        return h ? h->membership_epoch.load(std::memory_order_acquire) : 0ULL;
    }
    uint64_t recovery_uncommitted_aborts() const noexcept {
        const auto* h = header();
        return h ? h->recovery_uncommitted_aborts.load(std::memory_order_acquire) : 0ULL;
    }
    MpmcRingHeaderV4* header() const noexcept {
        return shm_.raw() ? reinterpret_cast<MpmcRingHeaderV4*>(shm_.raw()) : nullptr;
    }
    SubscriberSlotV4* subs() const noexcept {
        return shm_.raw() ? reinterpret_cast<SubscriberSlotV4*>(shm_.raw() + RING_V4_SUBS_OFFSET) : nullptr;
    }
    RingSlotV4* slots() const noexcept {
        return shm_.raw() ? reinterpret_cast<RingSlotV4*>(shm_.raw() + RING_V4_SLOTS_OFFSET) : nullptr;
    }

private:
    static constexpr uint64_t kRetiringBit = 1ULL << 63;

    bool try_enter_gate() noexcept {
        uint64_t s = gate_state_.load(std::memory_order_acquire);
        while ((s & kRetiringBit) == 0ULL) {
            if (gate_state_.compare_exchange_weak(s, s + 1ULL,
                                                  std::memory_order_acq_rel,
                                                  std::memory_order_acquire)) {
                return true;
            }
        }
        return false;
    }

    void leave_gate() noexcept {
        const uint64_t prev = gate_state_.fetch_sub(1ULL, std::memory_order_acq_rel);
        const uint64_t after = prev - 1ULL;
        if ((after & kRetiringBit) != 0ULL && (after & ~kRetiringBit) == 0ULL) {
            std::lock_guard<std::mutex> lk(quiesce_mtx_);
            quiesce_cv_.notify_all();
        }
    }

    bool init_mutexes(const RingConfigV4& cfg, bool initialize_new) noexcept {
#ifdef _WIN32
        (void)initialize_new;
        const std::string suffix = "_d" + std::to_string(cfg.domain_id) + "_p" + std::to_string(cfg.ring_id);
        return writer_mtx_.init_named("shm_mpmc_v4_wmtx" + suffix, cfg.use_global_namespace) &&
               registry_mtx_.init_named("shm_mpmc_v4_rmtx" + suffix, cfg.use_global_namespace);
#else
        (void)cfg;
        auto* h = header();
        return writer_mtx_.init_posix(&h->posix_writer_mtx, initialize_new) &&
               registry_mtx_.init_posix(&h->posix_registry_mtx, initialize_new);
#endif
    }

    bool validate_header(const RingConfigV4& cfg, size_t mapped_bytes) const noexcept {
        if (mapped_bytes < sizeof(MpmcRingHeaderV4)) return false;
        const auto* h = header();
        if (!h) return false;
        if (h->init_state.load(std::memory_order_acquire) != static_cast<uint32_t>(InitStateV4::READY)) return false;
        if (h->ring_state.load(std::memory_order_acquire) != static_cast<uint32_t>(RingStateV4::RING_READY)) return false;
        if (h->magic.load(std::memory_order_acquire) != RING_V4_MAGIC) return false;
        if (h->version != RING_V4_VERSION) return false;
        if (h->header_size != sizeof(MpmcRingHeaderV4)) return false;
        if (h->subs_offset != RING_V4_SUBS_OFFSET) return false;
        if (h->slots_offset != RING_V4_SLOTS_OFFSET || (h->slots_offset % 64u) != 0u) return false;
        if (h->slot_stride != sizeof(RingSlotV4)) return false;
        if (h->slot_count != cfg.slot_count || h->slot_mask != (cfg.slot_count - 1u)) return false;
        if (h->ring_id != cfg.ring_id) return false;
        if (h->max_subscribers != MAX_SUBSCRIBERS_V4) return false;
        if (h->abi_flags != compute_abi_flags_v4()) return false;
        if (cfg.xml_config_fingerprint != 0ULL && h->xml_config_fingerprint != cfg.xml_config_fingerprint) return false;

        size_t expected_bytes = 0u;
        if (!compute_ring_total_bytes_v4(h->slot_count, expected_bytes)) return false;
        if (mapped_bytes < expected_bytes) return false;
        return true;
    }

    void poison_ring(MpmcRingHeaderV4* h) noexcept {
        h->ring_state.store(static_cast<uint32_t>(RingStateV4::RING_POISONED), std::memory_order_seq_cst);
        h->init_state.store(static_cast<uint32_t>(InitStateV4::POISONED), std::memory_order_seq_cst);
    }

    // H2-3: Deterministic Writer crash repair table
    bool repair_after_writer_crash(MpmcRingHeaderV4* h) noexcept {
        const uint64_t tx_st = h->writer_journal.tx_state.load(std::memory_order_acquire);
        if (tx_st == static_cast<uint64_t>(TxStateV4::TX_IDLE)) {
            return true;
        }
        if (tx_st != static_cast<uint64_t>(TxStateV4::TX_IN_PROGRESS)) {
            return false; // Corrupted journal state -> poison
        }

        const uint64_t tx_seq = h->writer_journal.tx_seq.load(std::memory_order_acquire);
        const uint64_t wseq   = h->write_seq.load(std::memory_order_acquire);

        if (wseq == tx_seq) {
            // Crashed after write_seq commit, before journal clear
            h->writer_journal.tx_state.store(static_cast<uint64_t>(TxStateV4::TX_IDLE),
                                             std::memory_order_release);
            return true;
        }
        if (wseq + 1ULL == tx_seq) {
            // Crashed before write_seq commit: leave odd_tag > prior expected_even so stale readers detect overrun
            RingSlotV4& slot = slots()[tx_seq & h->slot_mask];
            const uint64_t odd_tag = (tx_seq << 1) - 1ULL;
            slot.seq_tag.store(odd_tag, std::memory_order_release);
            h->recovery_uncommitted_aborts.fetch_add(1ULL, std::memory_order_relaxed);
            h->writer_journal.tx_state.store(static_cast<uint64_t>(TxStateV4::TX_IDLE),
                                             std::memory_order_release);
            return true;
        }
        // Invariant violation -> unrecoverable poison
        return false;
    }

    bool repair_after_registry_crash(MpmcRingHeaderV4* h) noexcept {
        const uint64_t tx_st = h->registry_journal.tx_state.load(std::memory_order_acquire);
        if (tx_st == static_cast<uint64_t>(TxStateV4::TX_IDLE)) return true;
        if (tx_st != static_cast<uint64_t>(TxStateV4::TX_IN_PROGRESS)) return false;

        const int32_t idx = h->registry_journal.tx_slot_idx.load(std::memory_order_acquire);
        if (idx < 0 || idx >= static_cast<int32_t>(MAX_SUBSCRIBERS_V4)) return false;

        auto& s = subs()[idx];
        const uint64_t sw = s.sleep_word.load(std::memory_order_acquire);
        const SlotStateV4 st = sleep_word_state(sw);
        if (st == SlotStateV4::REGISTERING || st == SlotStateV4::REVOKING) {
            const uint32_t word_idx = static_cast<uint32_t>(idx) >> 6;
            const uint64_t bit_mask = 1ULL << (static_cast<uint32_t>(idx) & 63u);
            h->sleeping_mask[word_idx].fetch_and(~bit_mask, std::memory_order_release);
            s.slot_gen.fetch_add(1u, std::memory_order_relaxed);
            s.instance_id.store(0ULL, std::memory_order_relaxed);
            s.pid.store(0u, std::memory_order_relaxed);
            s.peer_flags.store(0u, std::memory_order_relaxed);
            s.sleep_word.store(pack_sleep_word(sleep_word_ticket(sw) + 1ULL, SlotStateV4::FREE),
                               std::memory_order_release);
            h->membership_epoch.fetch_add(1ULL, std::memory_order_seq_cst);
        }
        h->registry_journal.tx_state.store(static_cast<uint64_t>(TxStateV4::TX_IDLE),
                                           std::memory_order_release);
        return true;
    }

    RobustLockResultV4 acquire_writer_lock_us(uint32_t timeout_us) noexcept {
        auto* h = header();
        const auto lr = writer_mtx_.lock_us(timeout_us);
        if (lr == RobustLockResultV4::ACQUIRED) return lr;
        if (lr == RobustLockResultV4::RECOVERED_DIRTY) {
            if (repair_after_writer_crash(h) && writer_mtx_.mark_consistent()) {
                return RobustLockResultV4::ACQUIRED;
            }
            poison_ring(h);
            writer_mtx_.unlock_poisoned();
            return RobustLockResultV4::POISONED;
        }
        return lr;
    }

    RobustLockResultV4 acquire_registry_lock(uint32_t timeout_ms) noexcept {
        auto* h = header();
        const auto lr = registry_mtx_.lock_ms(timeout_ms);
        if (lr == RobustLockResultV4::ACQUIRED) return lr;
        if (lr == RobustLockResultV4::RECOVERED_DIRTY) {
            if (repair_after_registry_crash(h) && registry_mtx_.mark_consistent()) {
                return RobustLockResultV4::ACQUIRED;
            }
            poison_ring(h);
            registry_mtx_.unlock_poisoned();
            return RobustLockResultV4::POISONED;
        }
        return lr;
    }

    void detach_slot_serialized() noexcept {
        auto* h = header();
        if (!h || my_slot_idx_ < 0) return;

        const auto lr = acquire_registry_lock(2000u);
        if (lr != RobustLockResultV4::ACQUIRED) {
            my_slot_idx_ = -1;
            return;
        }
        auto& s = subs()[my_slot_idx_];
        if (s.instance_id.load(std::memory_order_relaxed) == my_instance_id_) {
            h->registry_journal.tx_slot_idx.store(my_slot_idx_, std::memory_order_relaxed);
            h->registry_journal.tx_op.store(static_cast<uint32_t>(RegistryTxOpV4::DETACH), std::memory_order_relaxed);
            h->registry_journal.tx_pid.store(current_pid_v4(), std::memory_order_relaxed);
            h->registry_journal.tx_state.store(static_cast<uint64_t>(TxStateV4::TX_IN_PROGRESS), std::memory_order_release);

            const uint64_t sw = s.sleep_word.load(std::memory_order_acquire);
            const uint64_t t1 = sleep_word_ticket(sw) + 1ULL;
            s.sleep_word.store(pack_sleep_word(t1, SlotStateV4::REVOKING), std::memory_order_seq_cst);

            const uint32_t word_idx = static_cast<uint32_t>(my_slot_idx_) >> 6;
            const uint64_t bit_mask = 1ULL << (static_cast<uint32_t>(my_slot_idx_) & 63u);
            h->sleeping_mask[word_idx].fetch_and(~bit_mask, std::memory_order_release);

            s.slot_gen.fetch_add(1u, std::memory_order_relaxed);
            s.instance_id.store(0ULL, std::memory_order_relaxed);
            s.pid.store(0u, std::memory_order_relaxed);
            s.data_udp_port.store(0u, std::memory_order_relaxed);
            s.doorbell_udp_port.store(0u, std::memory_order_relaxed);
            s.peer_flags.store(0u, std::memory_order_relaxed);

            const uint64_t t2 = t1 + 1ULL;
            s.sleep_word.store(pack_sleep_word(t2, SlotStateV4::FREE), std::memory_order_release);
            h->membership_epoch.fetch_add(1ULL, std::memory_order_seq_cst);
            h->registry_journal.tx_state.store(static_cast<uint64_t>(TxStateV4::TX_IDLE), std::memory_order_release);
        }
        my_slot_idx_ = -1;
        registry_mtx_.unlock();
    }

    PopStatusV4 handle_overrun(MpmcRingHeaderV4* h, OverrunInfoV4* out_overrun) noexcept {
        const uint64_t first_gap = local_next_seq_;
        const uint64_t last_gap  = cached_head_;
        const uint64_t new_seq   = cached_head_ + 1ULL;
        const uint64_t skipped   = (new_seq > local_next_seq_) ? (new_seq - local_next_seq_) : 1ULL;
        local_next_seq_          = new_seq;
        publish_read_cursor();
        if (my_slot_idx_ >= 0) {
            subs()[my_slot_idx_].peer_flags.fetch_and(~PEER_FLAG_STALE_BP_ISOLATED, std::memory_order_relaxed);
        }
        if (out_overrun) {
            out_overrun->gap_first_seq = first_gap;
            out_overrun->gap_last_seq  = last_gap;
            out_overrun->skipped_count = skipped;
        }
        (void)h;
        return PopStatusV4::OVERRUN_LAPPED;
    }

    void advance_consumer_seq() noexcept {
        ++local_next_seq_;
        ++pops_since_flush_;
        if (pops_since_flush_ >= CURSOR_FLUSH_INTERVAL) {
            publish_read_cursor();
        }
    }

    RingConfigV4            cfg_ {};
    ShmMappingV4            shm_;
    ShmRobustMutexV4        writer_mtx_;
    ShmRobustMutexV4        registry_mtx_;
    int32_t                 my_slot_idx_      = -1;
    uint32_t                my_slot_gen_      = 0u;
    uint64_t                my_instance_id_   = 0ULL;
    uint64_t                my_sleep_ticket_  = 0ULL;
    uint64_t                cached_head_      = 0ULL;
    uint64_t                local_next_seq_   = 1ULL;
    uint32_t                pops_since_flush_ = 0u;

    // H5: in_flight_gate
    std::atomic<uint64_t>   gate_state_ {0ULL};
    std::mutex              quiesce_mtx_;
    std::condition_variable quiesce_cv_;
};

} // namespace shm_ipc_v4
