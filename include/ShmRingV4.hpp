#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <mutex>
#include <string>
#include <thread>
#include <type_traits>
#include <vector>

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
// ABI v5: Option A single per-ring mutation_mtx + 128B idempotent RegistryJournalV4
constexpr uint32_t RING_V4_VERSION         = 5u;
constexpr uint32_t MAX_INLINE_PAYLOAD_V4   = 2048u;
constexpr uint32_t MAX_SUBSCRIBERS_V4      = 128u;
constexpr uint32_t MIN_RING_SLOTS_V4       = 64u;
constexpr uint32_t MAX_RING_SLOTS_V4       = 131072u;
constexpr uint32_t CURSOR_FLUSH_INTERVAL   = 64u;

// Explicit saturation bounds before wrap (H1)
constexpr uint64_t MAX_SLEEP_TICKET_V4     = (1ULL << 60);
constexpr uint32_t MAX_SLOT_GEN_V4         = 0xFFFFFF00u;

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

// Crash journal states (H2)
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

constexpr uint32_t REG_PROOF_DEAD_KERNEL  = 1u << 0;
constexpr uint32_t REG_PROOF_CLEAN_DETACH = 1u << 1;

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
    RING_POISONED    = 4u,
    RETIRING         = 5u,
    BUSY             = 6u
};

enum class RetireStatusV4 : uint32_t {
    COMPLETED       = 0u,
    DEFERRED        = 1u, // Called from a thread holding a GatePin (self-callback safe)
    ALREADY_RETIRED = 2u
};

enum class LifecycleStateV4 : uint32_t {
    DETACHED     = 0u,
    INITIALIZING = 1u,
    READY        = 2u,
    RETIRING     = 3u,
    DEFERRED     = 4u,
    FINALIZING   = 5u
};

enum class ReapResultV4 : uint32_t {
    Reaped        = 0u,
    AlreadyAbsent = 1u,
    RetryBusy     = 2u,
    StaleIdentity = 3u,
    Poisoned      = 4u,
    Failed        = 5u
};

class PeerRegistryV4;
class HostWatchdogV4;

// Verified death proof: only PeerRegistryV4 / HostWatchdogV4 can construct a verified proof (P0-3)
class DeadPeerProofV4 final {
public:
    DeadPeerProofV4() noexcept = default; // Unverified default (rejected by reap_dead_instance)

    bool     is_verified() const noexcept { return verified_token_ == kVerifiedMagic && instance_id_ != 0ULL && host_epoch_ != 0ULL; }
    uint64_t host_epoch() const noexcept { return host_epoch_; }
    uint64_t instance_id() const noexcept { return instance_id_; }
    uint32_t pid() const noexcept { return pid_; }
    uint64_t registration_generation() const noexcept { return registration_generation_; }

private:
    friend class PeerRegistryV4;
    friend class HostWatchdogV4;

    static constexpr uint64_t kVerifiedMagic = 0xD3AD900F53484D34ULL;

    DeadPeerProofV4(uint64_t host_epoch, uint64_t instance_id, uint32_t pid, uint64_t reg_gen) noexcept
        : host_epoch_(host_epoch),
          instance_id_(instance_id),
          pid_(pid),
          registration_generation_(reg_gen),
          verified_token_(kVerifiedMagic) {}

    uint64_t host_epoch_              = 0ULL;
    uint64_t instance_id_             = 0ULL;
    uint32_t pid_                     = 0u;
    uint64_t registration_generation_ = 0ULL;
    uint64_t verified_token_          = 0ULL;
};

struct RingConfigV4 {
    int       domain_id              = 0;
    uint32_t  ring_id                = 25511u;
    uint32_t  slot_count             = 4096u;
    uint32_t  hard_watermark_pct     = 80u;
    uint32_t  stale_grace_ms         = 300u;
    uint32_t  stale_backlog_min      = 64u;
    uint32_t  coalesce_us            = 500u;
    uint32_t  idle_timeout_ms        = 100u;
    BpScopeV4 bp_scope               = BpScopeV4::RING_WIDE;
    uint64_t  xml_config_fingerprint = 0ULL;
    bool      use_global_namespace   = false;
};

struct SubSlotRefV4 {
    int32_t  idx         = -1;
    uint32_t slot_gen    = 0u;
    uint64_t instance_id = 0ULL;
};

struct WakeClaimV4 {
    bool     claimed       = false;
    int32_t  slot_idx      = -1;
    uint32_t slot_gen      = 0u;
    uint64_t instance_id   = 0ULL;
    uint64_t sleep_ticket  = 0ULL;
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
// Helpers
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
    uint32_t flags = (1u << 3); // Bit 3: Option A single mutation_mtx ABI
    if (sizeof(void*) == 8u) flags |= (1u << 0);
#ifdef _WIN32
    flags |= (1u << 1);
#else
    flags |= (1u << 2);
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
// SHM4 v2.2 Exact Cache-Line Aligned Layout (512B Header, 128B Sub, 2112B Slot)
// ============================================================================

struct alignas(64) WriterJournalV4 {
    std::atomic<uint64_t> tx_state;           // TxStateV4
    std::atomic<uint64_t> tx_seq;             // Target sequence
    std::atomic<uint64_t> tx_prev_slot_seq;   // Prior slot sequence
    std::atomic<uint64_t> target_abort_count; // Idempotent recovery counter target
    std::atomic<uint32_t> tx_writer_pid;
    uint32_t              reserved;
    uint8_t               pad[24];
};
static_assert(sizeof(WriterJournalV4) == 64u, "WriterJournalV4 must be 64B");

// 128B idempotent RegistryJournalV4 (H2-4.4)
struct alignas(64) RegistryJournalV4 {
    std::atomic<uint64_t> tx_state;           // TxStateV4
    std::atomic<uint64_t> old_instance_id;
    std::atomic<uint64_t> target_instance_id;
    std::atomic<uint64_t> target_ticket;      // Idempotent target sleep_ticket
    std::atomic<uint64_t> target_epoch;       // Idempotent target membership_epoch
    std::atomic<int32_t>  tx_slot_idx;
    std::atomic<uint32_t> tx_op;              // RegistryTxOpV4
    std::atomic<uint32_t> target_slot_gen;    // Idempotent target slot_gen
    std::atomic<uint32_t> proof_flags;        // REG_PROOF_DEAD_KERNEL / REG_PROOF_CLEAN_DETACH
    std::atomic<uint32_t> tx_pid;
    uint32_t              reserved0;
    uint8_t               pad[64];
};
static_assert(sizeof(RegistryJournalV4) == 128u, "RegistryJournalV4 must be 128B");

struct alignas(64) PaddedMutexSlotV4 {
    uint8_t raw[64];
};
static_assert(sizeof(PaddedMutexSlotV4) == 64u, "PaddedMutexSlotV4 must be 64B");
#ifndef _WIN32
static_assert(sizeof(pthread_mutex_t) <= 64u, "pthread_mutex_t must fit in 64B");
#endif

struct alignas(64) MpmcRingHeaderV4 {
    // CL0 (64B)
    std::atomic<uint32_t> magic;
    uint32_t              version;
    std::atomic<uint32_t> init_state;
    std::atomic<uint32_t> ring_state;
    uint32_t              header_size;      // 512
    uint32_t              subs_offset;      // 512
    uint32_t              slots_offset;     // 16896
    uint32_t              slot_stride;      // 2112
    uint32_t              slot_count;
    uint32_t              slot_mask;
    uint32_t              ring_id;
    uint32_t              max_subscribers;  // 128
    uint32_t              abi_flags;
    uint32_t              bp_scope;
    uint64_t              reserved0;

    // CL1 (64B)
    std::atomic<uint64_t> host_epoch;
    uint64_t              xml_config_fingerprint;
    uint64_t              creator_start_ns;
    uint32_t              creator_pid;
    uint32_t              reserved1;
    std::atomic<uint64_t> membership_epoch;
    std::atomic<uint64_t> recovery_uncommitted_aborts;
    std::atomic<uint64_t> owner_dead_observed;
    uint64_t              reserved2;

    // CL2 (64B)
    alignas(64) std::atomic<uint64_t> write_seq;
    uint8_t               pad_cl2[56];

    // CL3 (64B): Reserved for Phase 2 Hint Bitmap (disabled in Phase 1a/1b)
    alignas(64) std::atomic<uint64_t> sleeping_mask[2];
    uint8_t               pad_cl3[48];

    // CL4 (64B): Writer crash journal
    WriterJournalV4       writer_journal;

    // CL5-CL6 (128B): Idempotent Registry crash journal
    RegistryJournalV4     registry_journal;

    // CL7 (64B): Single common POSIX robust mutation_mtx (unused on Windows)
    PaddedMutexSlotV4     posix_mutation_mtx;
};

static_assert(sizeof(MpmcRingHeaderV4) == 512u, "MpmcRingHeaderV4 must be exactly 512B");
static_assert(offsetof(MpmcRingHeaderV4, write_seq) == 128u, "write_seq at 128");
static_assert(offsetof(MpmcRingHeaderV4, sleeping_mask) == 192u, "sleeping_mask at 192");
static_assert(offsetof(MpmcRingHeaderV4, writer_journal) == 256u, "writer_journal at 256");
static_assert(offsetof(MpmcRingHeaderV4, registry_journal) == 320u, "registry_journal at 320");
static_assert(offsetof(MpmcRingHeaderV4, posix_mutation_mtx) == 448u, "posix_mutation_mtx at 448");

struct alignas(64) SubscriberSlotV4 {
    // CL0 (64B)
    std::atomic<uint64_t> sleep_word;
    std::atomic<uint64_t> instance_id;
    std::atomic<uint32_t> pid;
    std::atomic<uint32_t> slot_gen;
    std::atomic<uint32_t> data_udp_port;
    std::atomic<uint32_t> doorbell_udp_port;
    std::atomic<uint32_t> peer_flags;
    uint32_t              reserved0[7];

    // CL1 (64B)
    alignas(64) std::atomic<uint64_t> read_seq;
    std::atomic<uint64_t>             last_progress_ns;
    uint8_t                           pad_cl1[48];
};

static_assert(sizeof(SubscriberSlotV4) == 128u, "SubscriberSlotV4 must be 128B");
static_assert(offsetof(SubscriberSlotV4, read_seq) == 64u, "read_seq at 64");
static_assert(std::atomic<uint64_t>::is_always_lock_free, "atomic<uint64_t> lock-free");
static_assert(std::atomic<uint32_t>::is_always_lock_free, "atomic<uint32_t> lock-free");

struct alignas(64) RingSlotV4 {
    std::atomic<uint64_t> seq_tag;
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
static_assert((sizeof(RingSlotV4) % 64u) == 0u, "RingSlotV4 64B aligned");

constexpr uint32_t RING_V4_SUBS_OFFSET  = static_cast<uint32_t>(sizeof(MpmcRingHeaderV4)); // 512
constexpr uint32_t RING_V4_SLOTS_OFFSET = RING_V4_SUBS_OFFSET + MAX_SUBSCRIBERS_V4 * static_cast<uint32_t>(sizeof(SubscriberSlotV4)); // 16896
static_assert(RING_V4_SLOTS_OFFSET == 16896u, "slots_offset must be 16896B");

inline bool compute_ring_total_bytes_v4(uint32_t slot_count, size_t& out_bytes) noexcept {
    if (!is_power_of_two_v4(slot_count)) return false;
    const uint64_t slots_bytes = static_cast<uint64_t>(slot_count) * static_cast<uint64_t>(sizeof(RingSlotV4));
    const uint64_t total = static_cast<uint64_t>(RING_V4_SLOTS_OFFSET) + slots_bytes;
    if (total > static_cast<uint64_t>(std::numeric_limits<size_t>::max())) return false;
    out_bytes = static_cast<size_t>(total);
    return true;
}

// ============================================================================
// ShmRobustMutexV4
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
    void unlock() noexcept { if (hmutex_) ::ReleaseMutex(hmutex_); }
    void unlock_poisoned() noexcept { if (hmutex_) ::ReleaseMutex(hmutex_); }
    void close() noexcept {
        if (hmutex_) { ::CloseHandle(hmutex_); hmutex_ = nullptr; }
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
        if (timeout_ms == 0u) return map_rc(::pthread_mutex_trylock(mtx_));
        struct timespec ts {};
        ::clock_gettime(CLOCK_REALTIME, &ts);
        ts.tv_sec  += static_cast<time_t>(timeout_ms / 1000u);
        ts.tv_nsec += static_cast<long>((timeout_ms % 1000u) * 1000000L);
        if (ts.tv_nsec >= 1000000000L) { ts.tv_sec += 1; ts.tv_nsec -= 1000000000L; }
        return map_rc(::pthread_mutex_timedlock(mtx_, &ts));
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
        if (ts.tv_nsec >= 1000000000L) { ts.tv_sec += 1; ts.tv_nsec -= 1000000000L; }
        return map_rc(::pthread_mutex_clocklock(mtx_, CLOCK_MONOTONIC, &ts));
#else
        ::clock_gettime(CLOCK_REALTIME, &ts);
        ts.tv_sec  += static_cast<time_t>(timeout_us / 1000000u);
        ts.tv_nsec += static_cast<long>((timeout_us % 1000000u) * 1000L);
        if (ts.tv_nsec >= 1000000000L) { ts.tv_sec += 1; ts.tv_nsec -= 1000000000L; }
        return map_rc(::pthread_mutex_timedlock(mtx_, &ts));
#endif
    }

    bool mark_consistent() noexcept { return mtx_ && (::pthread_mutex_consistent(mtx_) == 0); }
    void unlock() noexcept { if (mtx_) ::pthread_mutex_unlock(mtx_); }
    void unlock_poisoned() noexcept { if (mtx_) ::pthread_mutex_unlock(mtx_); }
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
// ShmMappingV4: Exclusive Creation (No Silent Unlink) & Validated Peer Attach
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

    // Separate explicit administrative cleanup (H7: never invoked silently by default create)
    static void admin_unlink_stale(int domain_id, uint32_t ring_id) noexcept {
#ifndef _WIN32
        const std::string posix_name = "/" + make_shm_name(domain_id, ring_id);
        ::shm_unlink(posix_name.c_str());
#else
        (void)domain_id;
        (void)ring_id;
#endif
    }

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
        if (!base_) { close(); return false; }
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

    bool open_existing(int domain_id, uint32_t ring_id, size_t expected_bytes, bool use_global) noexcept {
        close();
        const std::string base = make_shm_name(domain_id, ring_id);
#ifdef _WIN32
        const std::string win_name = std::string(use_global ? "Global\\" : "Local\\") + base;
        hmap_ = ::OpenFileMappingA(FILE_MAP_ALL_ACCESS, FALSE, win_name.c_str());
        if (!hmap_) return false;
        base_ = ::MapViewOfFile(hmap_, FILE_MAP_ALL_ACCESS, 0, 0, 0);
        if (!base_) { close(); return false; }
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
        if (p == MAP_FAILED) { close(); return false; }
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
// ShmRingV4Bus: v2.2 Option A Single mutation_mtx Engine (H1, H2, H3, H5, H7)
// ============================================================================

class ShmRingV4Bus final {
public:
    ShmRingV4Bus() noexcept = default;
    ~ShmRingV4Bus() { (void)retire_and_detach(); }

    ShmRingV4Bus(const ShmRingV4Bus&) = delete;
    ShmRingV4Bus& operator=(const ShmRingV4Bus&) = delete;

    // Host exclusive creation (H7: never unlinks existing active object; P0-2: DETACHED->INITIALIZING CAS)
    bool create_as_host(const RingConfigV4& cfg,
                        uint64_t host_epoch,
                        uint64_t my_instance_id,
                        uint16_t my_data_port,
                        uint16_t my_doorbell_port) noexcept {
        if (host_epoch == 0ULL) return false;
        if (retire_and_detach() == RetireStatusV4::DEFERRED) return false;

        // Exclusive initialization ownership (gate remains closed until READY)
        uint32_t expected_lc = static_cast<uint32_t>(LifecycleStateV4::DETACHED);
        if (!lifecycle_.compare_exchange_strong(expected_lc,
                                                static_cast<uint32_t>(LifecycleStateV4::INITIALIZING),
                                                std::memory_order_acq_rel,
                                                std::memory_order_acquire)) {
            return false;
        }
        gate_state_.store(kRetiringBit, std::memory_order_release);

        auto rollback_init = [this]() noexcept {
            mutation_mtx_.close();
            shm_.close();
            cached_host_epoch_.store(0ULL, std::memory_order_release);
            gate_state_.store(kRetiringBit, std::memory_order_release);
            lifecycle_.store(static_cast<uint32_t>(LifecycleStateV4::DETACHED), std::memory_order_release);
        };

        size_t total_bytes = 0u;
        if (!compute_ring_total_bytes_v4(cfg.slot_count, total_bytes)) {
            rollback_init();
            return false;
        }
        if (!shm_.create_exclusive(cfg.domain_id, cfg.ring_id, total_bytes, cfg.use_global_namespace)) {
            rollback_init();
            return false;
        }

        std::memset(shm_.raw(), 0, total_bytes);
        auto* h = header_raw();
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
        h->owner_dead_observed.store(0ULL, std::memory_order_relaxed);
        h->write_seq.store(0ULL, std::memory_order_relaxed);
        h->sleeping_mask[0].store(0ULL, std::memory_order_relaxed);
        h->sleeping_mask[1].store(0ULL, std::memory_order_relaxed);
        h->writer_journal.tx_state.store(static_cast<uint64_t>(TxStateV4::TX_IDLE), std::memory_order_relaxed);
        h->registry_journal.tx_state.store(static_cast<uint64_t>(TxStateV4::TX_IDLE), std::memory_order_relaxed);

        for (uint32_t i = 0u; i < MAX_SUBSCRIBERS_V4; ++i) {
            auto& s = subs_raw()[i];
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

        if (!init_mutex(cfg, /*initialize_new=*/true)) {
            h->init_state.store(static_cast<uint32_t>(InitStateV4::FAILED), std::memory_order_release);
            rollback_init();
            return false;
        }

        h->magic.store(RING_V4_MAGIC, std::memory_order_release);
        h->ring_state.store(static_cast<uint32_t>(RingStateV4::RING_READY), std::memory_order_release);
        h->init_state.store(static_cast<uint32_t>(InitStateV4::READY), std::memory_order_release);

        cfg_ = cfg;
        cached_host_epoch_.store(header_raw()->host_epoch.load(std::memory_order_acquire), std::memory_order_release);

        if (my_instance_id != 0ULL) {
            if (!register_slot_pinned(my_instance_id, my_data_port, my_doorbell_port)) {
                rollback_init();
                return false;
            }
        }

        // Open gate and publish READY atomically only after full initialization succeeds
        gate_state_.store(0ULL, std::memory_order_release);
        lifecycle_.store(static_cast<uint32_t>(LifecycleStateV4::READY), std::memory_order_release);
        return true;
    }

    // Peer attach with strict header, host_epoch, ABI, fingerprint, and bounds validation (H7, P0-2)
    bool attach_as_peer(const RingConfigV4& cfg,
                        uint64_t my_instance_id,
                        uint16_t my_data_port,
                        uint16_t my_doorbell_port,
                        bool register_subscriber,
                        uint64_t expected_host_epoch) noexcept {
        if (expected_host_epoch == 0ULL) return false;
        if (retire_and_detach() == RetireStatusV4::DEFERRED) return false;

        uint32_t expected_lc = static_cast<uint32_t>(LifecycleStateV4::DETACHED);
        if (!lifecycle_.compare_exchange_strong(expected_lc,
                                                static_cast<uint32_t>(LifecycleStateV4::INITIALIZING),
                                                std::memory_order_acq_rel,
                                                std::memory_order_acquire)) {
            return false;
        }
        gate_state_.store(kRetiringBit, std::memory_order_release);

        auto rollback_init = [this]() noexcept {
            mutation_mtx_.close();
            shm_.close();
            cached_host_epoch_.store(0ULL, std::memory_order_release);
            gate_state_.store(kRetiringBit, std::memory_order_release);
            lifecycle_.store(static_cast<uint32_t>(LifecycleStateV4::DETACHED), std::memory_order_release);
        };

        size_t expected_bytes = 0u;
        if (!compute_ring_total_bytes_v4(cfg.slot_count, expected_bytes)) {
            rollback_init();
            return false;
        }
        if (!shm_.open_existing(cfg.domain_id, cfg.ring_id, expected_bytes, cfg.use_global_namespace)) {
            rollback_init();
            return false;
        }
        if (!validate_header(cfg, shm_.mapped_bytes(), expected_host_epoch)) {
            rollback_init();
            return false;
        }
        if (!init_mutex(cfg, /*initialize_new=*/false)) {
            rollback_init();
            return false;
        }

        cfg_ = cfg;
        cached_host_epoch_.store(header_raw()->host_epoch.load(std::memory_order_acquire), std::memory_order_release);

        if (register_subscriber && my_instance_id != 0ULL) {
            if (!register_slot_pinned(my_instance_id, my_data_port, my_doorbell_port)) {
                rollback_init();
                return false;
            }
        }

        gate_state_.store(0ULL, std::memory_order_release);
        lifecycle_.store(static_cast<uint32_t>(LifecycleStateV4::READY), std::memory_order_release);
        return true;
    }

    // H5 (F5): Single atomic lifecycle state machine (READY -> RETIRING -> DEFERRED|FINALIZING -> DETACHED)
    RetireStatusV4 retire_and_detach() noexcept {
        uint32_t expected = static_cast<uint32_t>(LifecycleStateV4::READY);
        if (!lifecycle_.compare_exchange_strong(expected,
                                                static_cast<uint32_t>(LifecycleStateV4::RETIRING),
                                                std::memory_order_acq_rel,
                                                std::memory_order_acquire)) {
            return RetireStatusV4::ALREADY_RETIRED;
        }

        // 1) Atomically close gate to block all new external accesses
        gate_state_.fetch_or(kRetiringBit, std::memory_order_seq_cst);

        // 2) Per-bus TLS gate depth check: defer if THIS bus is pinned by current thread
        if (thread_gate_depth_get(this) > 0u) {
            lifecycle_.store(static_cast<uint32_t>(LifecycleStateV4::DEFERRED), std::memory_order_release);
            return RetireStatusV4::DEFERRED;
        }

        lifecycle_.store(static_cast<uint32_t>(LifecycleStateV4::FINALIZING), std::memory_order_release);
        finalize_retire_after_gate_closed();
        return RetireStatusV4::COMPLETED;
    }

    // F5 / P0-2: Reject self-finalization while current thread holds a GatePin (no state mutation, no deadlock)
    bool complete_deferred_retire() noexcept {
        if (thread_gate_depth_get(this) > 0u) {
            return false;
        }
        uint32_t expected = static_cast<uint32_t>(LifecycleStateV4::DEFERRED);
        if (!lifecycle_.compare_exchange_strong(expected,
                                                static_cast<uint32_t>(LifecycleStateV4::FINALIZING),
                                                std::memory_order_acq_rel,
                                                std::memory_order_acquire)) {
            return false;
        }
        finalize_retire_after_gate_closed();
        return true;
    }

    // ========================================================================
    // H1/H2/H3: Serialized Slot Registration & Reclamation under mutation_mtx
    // ========================================================================

    bool register_slot(uint64_t instance_id, uint16_t data_port, uint16_t doorbell_port) noexcept {
        GatePin pin(this);
        if (!pin) return false;
        return register_slot_pinned(instance_id, data_port, doorbell_port);
    }

    bool register_slot_pinned(uint64_t instance_id, uint16_t data_port, uint16_t doorbell_port) noexcept {
        auto* h = header_raw();
        if (!h || instance_id == 0ULL) return false;

        const auto lr = acquire_mutation_lock_ms(2000u);
        if (lr != RobustLockResultV4::ACQUIRED) return false;

        if (is_poisoned_unlocked(h)) {
            mutation_mtx_.unlock();
            return false;
        }

        int32_t candidate = -1;
        for (uint32_t i = 0u; i < MAX_SUBSCRIBERS_V4; ++i) {
            const uint64_t sw = subs_raw()[i].sleep_word.load(std::memory_order_acquire);
            const SlotStateV4 st = sleep_word_state(sw);
            if (st == SlotStateV4::FREE) {
                if (candidate < 0) candidate = static_cast<int32_t>(i);
            } else if (subs_raw()[i].instance_id.load(std::memory_order_relaxed) == instance_id) {
                mutation_mtx_.unlock();
                return false;
            }
        }
        if (candidate < 0) {
            mutation_mtx_.unlock();
            return false;
        }

        auto& s = subs_raw()[candidate];
        const uint64_t old_sw = s.sleep_word.load(std::memory_order_relaxed);
        const uint64_t old_ticket = sleep_word_ticket(old_sw);
        const uint32_t old_gen = s.slot_gen.load(std::memory_order_relaxed);
        if (old_ticket + 4ULL >= MAX_SLEEP_TICKET_V4 || old_gen >= MAX_SLOT_GEN_V4) {
            // H1: Explicit saturation guard before wrap
            mutation_mtx_.unlock();
            return false;
        }

        const uint32_t target_gen    = old_gen + 1u;
        const uint64_t target_ticket = old_ticket + 2ULL;
        const uint64_t target_epoch  = h->membership_epoch.load(std::memory_order_relaxed) + 1ULL;

        // Open idempotent RegistryJournalV4 (H2-4.4)
        h->registry_journal.old_instance_id.store(0ULL, std::memory_order_relaxed);
        h->registry_journal.target_instance_id.store(instance_id, std::memory_order_relaxed);
        h->registry_journal.target_ticket.store(target_ticket, std::memory_order_relaxed);
        h->registry_journal.target_epoch.store(target_epoch, std::memory_order_relaxed);
        h->registry_journal.tx_slot_idx.store(candidate, std::memory_order_relaxed);
        h->registry_journal.tx_op.store(static_cast<uint32_t>(RegistryTxOpV4::REGISTER), std::memory_order_relaxed);
        h->registry_journal.target_slot_gen.store(target_gen, std::memory_order_relaxed);
        h->registry_journal.proof_flags.store(0u, std::memory_order_relaxed);
        h->registry_journal.tx_pid.store(current_pid_v4(), std::memory_order_relaxed);
        h->registry_journal.tx_state.store(static_cast<uint64_t>(TxStateV4::TX_IN_PROGRESS), std::memory_order_release);

        s.sleep_word.store(pack_sleep_word(old_ticket + 1ULL, SlotStateV4::REGISTERING), std::memory_order_release);
        const uint64_t cur_head = h->write_seq.load(std::memory_order_seq_cst);
        s.slot_gen.store(target_gen, std::memory_order_relaxed);
        s.instance_id.store(instance_id, std::memory_order_relaxed);
        s.pid.store(current_pid_v4(), std::memory_order_relaxed);
        s.data_udp_port.store(data_port, std::memory_order_relaxed);
        s.doorbell_udp_port.store(doorbell_port, std::memory_order_relaxed);
        s.peer_flags.store(0u, std::memory_order_relaxed);
        s.read_seq.store(cur_head, std::memory_order_release);
        s.last_progress_ns.store(steady_now_ns_v4(), std::memory_order_relaxed);

        s.sleep_word.store(pack_sleep_word(target_ticket, SlotStateV4::ACTIVE_AWAKE), std::memory_order_seq_cst);
        h->membership_epoch.store(target_epoch, std::memory_order_seq_cst);
        h->registry_journal.tx_state.store(static_cast<uint64_t>(TxStateV4::TX_IDLE), std::memory_order_release);

        my_slot_idx_      = candidate;
        my_slot_gen_      = target_gen;
        my_instance_id_   = instance_id;
        my_sleep_ticket_  = target_ticket;
        cached_head_      = cur_head;
        local_next_seq_   = cur_head + 1ULL;
        pops_since_flush_ = 0u;

        mutation_mtx_.unlock();
        return true;
    }

    // Host central reclamation (P0-3: requires verified DeadPeerProofV4, no default bypass flag)
    ReapResultV4 reap_dead_instance(const DeadPeerProofV4& proof, uint32_t lock_timeout_ms = 200u) noexcept {
        if (!proof.is_verified()) return ReapResultV4::StaleIdentity;

        GatePin pin(this);
        if (!pin) return ReapResultV4::Failed;
        auto* h = header_raw();
        if (!h) return ReapResultV4::Failed;

        if (h->host_epoch.load(std::memory_order_acquire) != proof.host_epoch()) {
            return ReapResultV4::StaleIdentity;
        }

        const auto lr = acquire_mutation_lock_ms(lock_timeout_ms);
        if (lr == RobustLockResultV4::TIMEOUT) return ReapResultV4::RetryBusy;
        if (lr == RobustLockResultV4::POISONED) return ReapResultV4::Poisoned;
        if (lr != RobustLockResultV4::ACQUIRED) return ReapResultV4::Failed;

        if (is_poisoned_unlocked(h)) {
            mutation_mtx_.unlock();
            return ReapResultV4::Poisoned;
        }
        if (h->host_epoch.load(std::memory_order_acquire) != proof.host_epoch()) {
            mutation_mtx_.unlock();
            return ReapResultV4::StaleIdentity;
        }

        ReapResultV4 res = ReapResultV4::AlreadyAbsent;
        for (uint32_t i = 0u; i < MAX_SUBSCRIBERS_V4; ++i) {
            auto& s = subs_raw()[i];
            const uint64_t sw = s.sleep_word.load(std::memory_order_acquire);
            if (sleep_word_state(sw) == SlotStateV4::FREE) continue;
            if (s.instance_id.load(std::memory_order_relaxed) != proof.instance_id()) continue;

            const uint64_t old_ticket    = sleep_word_ticket(sw);
            const uint32_t old_gen       = s.slot_gen.load(std::memory_order_relaxed);
            if (old_ticket + 4ULL >= MAX_SLEEP_TICKET_V4 || old_gen >= MAX_SLOT_GEN_V4) {
                mutation_mtx_.unlock();
                return ReapResultV4::Failed;
            }
            const uint32_t target_gen    = old_gen + 1u;
            const uint64_t target_ticket = old_ticket + 2ULL;
            const uint64_t target_epoch  = h->membership_epoch.load(std::memory_order_relaxed) + 1ULL;

            h->registry_journal.old_instance_id.store(proof.instance_id(), std::memory_order_relaxed);
            h->registry_journal.target_instance_id.store(0ULL, std::memory_order_relaxed);
            h->registry_journal.target_ticket.store(target_ticket, std::memory_order_relaxed);
            h->registry_journal.target_epoch.store(target_epoch, std::memory_order_relaxed);
            h->registry_journal.tx_slot_idx.store(static_cast<int32_t>(i), std::memory_order_relaxed);
            h->registry_journal.tx_op.store(static_cast<uint32_t>(RegistryTxOpV4::REAP), std::memory_order_relaxed);
            h->registry_journal.target_slot_gen.store(target_gen, std::memory_order_relaxed);
            h->registry_journal.proof_flags.store(REG_PROOF_DEAD_KERNEL, std::memory_order_relaxed);
            h->registry_journal.tx_pid.store(current_pid_v4(), std::memory_order_relaxed);
            h->registry_journal.tx_state.store(static_cast<uint64_t>(TxStateV4::TX_IN_PROGRESS), std::memory_order_release);

            s.sleep_word.store(pack_sleep_word(old_ticket + 1ULL, SlotStateV4::REVOKING), std::memory_order_seq_cst);
            s.slot_gen.store(target_gen, std::memory_order_relaxed);
            s.instance_id.store(0ULL, std::memory_order_relaxed);
            s.pid.store(0u, std::memory_order_relaxed);
            s.data_udp_port.store(0u, std::memory_order_relaxed);
            s.doorbell_udp_port.store(0u, std::memory_order_relaxed);
            s.peer_flags.store(0u, std::memory_order_relaxed);
            s.sleep_word.store(pack_sleep_word(target_ticket, SlotStateV4::FREE), std::memory_order_seq_cst);

            h->membership_epoch.store(target_epoch, std::memory_order_seq_cst);
            h->registry_journal.tx_state.store(static_cast<uint64_t>(TxStateV4::TX_IDLE), std::memory_order_release);
            res = ReapResultV4::Reaped;
            break;
        }

        mutation_mtx_.unlock();
        return res;
    }

    // ========================================================================
    // H1: Consumer Sleep/Wake & Publisher Claim (All seq_cst + GatePin)
    // ========================================================================

    bool try_enter_sleep() noexcept {
        GatePin pin(this);
        if (!pin) return false;
        auto* h = header_raw();
        if (!h || my_slot_idx_ < 0 || is_poisoned_unlocked(h)) return false;

        publish_read_cursor_pinned(h);
        auto& me = subs_raw()[my_slot_idx_];
        if (my_sleep_ticket_ + 2ULL >= MAX_SLEEP_TICKET_V4) return false;

        uint64_t expected = pack_sleep_word(my_sleep_ticket_, SlotStateV4::ACTIVE_AWAKE);
        const uint64_t desired = pack_sleep_word(my_sleep_ticket_ + 1ULL, SlotStateV4::ACTIVE_SLEEPING);
        if (!me.sleep_word.compare_exchange_strong(expected, desired,
                                                   std::memory_order_seq_cst,
                                                   std::memory_order_seq_cst)) {
            return false;
        }
        my_sleep_ticket_ += 1ULL;

        cached_head_ = h->write_seq.load(std::memory_order_seq_cst);
        if (cached_head_ >= local_next_seq_) {
            leave_sleep_pinned(h);
            return false;
        }
        return true;
    }

    void leave_sleep() noexcept {
        GatePin pin(this);
        if (!pin) return;
        auto* h = header_raw();
        if (h) leave_sleep_pinned(h);
    }

    WakeClaimV4 try_claim_wake(const SubSlotRefV4& ref) noexcept {
        WakeClaimV4 out {};
        GatePin pin(this);
        if (!pin) return out;
        auto* h = header_raw();
        if (!h || ref.idx < 0 || ref.idx >= static_cast<int32_t>(MAX_SUBSCRIBERS_V4)) return out;

        const auto lr = acquire_mutation_lock_us(250u);
        if (lr != RobustLockResultV4::ACQUIRED) return out;
        if (!is_poisoned_unlocked(h)) {
            out = try_claim_wake_unlocked(h, ref);
        }
        mutation_mtx_.unlock();
        return out;
    }

    // Retry exhaustion: CAS(waking(t), sleeping(t+1), seq_cst) (H1-3.2)
    bool restore_sleep_on_retry_exhausted(int32_t slot_idx, uint64_t sleep_ticket) noexcept {
        GatePin pin(this);
        if (!pin) return false;
        auto* h = header_raw();
        if (!h || slot_idx < 0 || slot_idx >= static_cast<int32_t>(MAX_SUBSCRIBERS_V4)) return false;
        auto& s = subs_raw()[slot_idx];
        uint64_t expected = pack_sleep_word(sleep_ticket, SlotStateV4::WAKING);
        const uint64_t desired = pack_sleep_word(sleep_ticket + 1ULL, SlotStateV4::ACTIVE_SLEEPING);
        return s.sleep_word.compare_exchange_strong(expected, desired,
                                                    std::memory_order_seq_cst,
                                                    std::memory_order_seq_cst);
    }

    SubSlotRefV4 find_sub_by_instance(uint64_t instance_id) noexcept {
        SubSlotRefV4 ref {};
        GatePin pin(this);
        if (!pin) return ref;
        auto* h = header_raw();
        if (!h || instance_id == 0ULL) return ref;
        for (uint32_t i = 0u; i < MAX_SUBSCRIBERS_V4; ++i) {
            const auto& s = subs_raw()[i];
            const uint64_t sw = s.sleep_word.load(std::memory_order_seq_cst);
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
    // H2 + H3 + H5: Single mutation_mtx Publish (Linearized BP + Wake Claims)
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
                                 std::vector<WakeClaimV4>* out_wake_claims = nullptr) noexcept {
        if (!data || len == 0u || len > MAX_INLINE_PAYLOAD_V4) return PublishResultV4::INVALID_ARGUMENT;

        GatePin pin(this);
        if (!pin) return PublishResultV4::RETIRING;
        auto* h = header_raw();
        if (!h) return PublishResultV4::NOT_ATTACHED;

        const auto lr = acquire_mutation_lock_us(lock_timeout_us);
        if (lr == RobustLockResultV4::TIMEOUT) return PublishResultV4::REJECTED_BUSY;
        if (lr == RobustLockResultV4::POISONED) return PublishResultV4::RING_POISONED;
        if (lr != RobustLockResultV4::ACQUIRED) return PublishResultV4::FAILED_OTHER;

        if (is_poisoned_unlocked(h)) {
            mutation_mtx_.unlock();
            return PublishResultV4::RING_POISONED;
        }

        const uint64_t cur_head = h->write_seq.load(std::memory_order_seq_cst);
        const uint64_t next_seq = cur_head + 1ULL;

        // H3: Exact linearized RingWide BP under mutation_mtx (all ACTIVE non-stale peers)
        const uint64_t high_wm = (static_cast<uint64_t>(h->slot_count) * cfg_.hard_watermark_pct) / 100ULL;
        const uint64_t stale_grace_ns = static_cast<uint64_t>(cfg_.stale_grace_ms) * 1000000ULL;
        const uint64_t now_ns = steady_now_ns_v4();

        uint64_t min_read_seq = cur_head;
        for (uint32_t i = 0u; i < MAX_SUBSCRIBERS_V4; ++i) {
            if (static_cast<int32_t>(i) == my_slot_idx_) continue;
            auto& s = subs_raw()[i];
            const uint64_t sw = s.sleep_word.load(std::memory_order_seq_cst);
            const SlotStateV4 st = sleep_word_state(sw);
            if (st != SlotStateV4::ACTIVE_AWAKE &&
                st != SlotStateV4::ACTIVE_SLEEPING &&
                st != SlotStateV4::WAKING) {
                continue;
            }
            const uint64_t rseq = s.read_seq.load(std::memory_order_acquire);
            const uint64_t backlog = (cur_head > rseq) ? (cur_head - rseq) : 0ULL;
            const uint64_t last_ns = s.last_progress_ns.load(std::memory_order_relaxed);
            if (backlog >= cfg_.stale_backlog_min &&
                last_ns > 0ULL && now_ns > last_ns &&
                (now_ns - last_ns) > stale_grace_ns) {
                s.peer_flags.fetch_or(PEER_FLAG_STALE_BP_ISOLATED, std::memory_order_relaxed);
                continue;
            }
            if (rseq < min_read_seq) min_read_seq = rseq;
        }

        if (next_seq > min_read_seq + high_wm) {
            mutation_mtx_.unlock();
            return PublishResultV4::REJECTED_BACKPRESSURE;
        }

        // Open WriterJournalV4
        RingSlotV4& slot = slots_raw()[next_seq & h->slot_mask];
        const uint64_t prev_slot_seq = slot.seq_tag.load(std::memory_order_relaxed) >> 1;
        const uint64_t next_abort_target = h->recovery_uncommitted_aborts.load(std::memory_order_relaxed) + 1ULL;
        h->writer_journal.tx_seq.store(next_seq, std::memory_order_relaxed);
        h->writer_journal.tx_prev_slot_seq.store(prev_slot_seq, std::memory_order_relaxed);
        h->writer_journal.target_abort_count.store(next_abort_target, std::memory_order_relaxed);
        h->writer_journal.tx_writer_pid.store(current_pid_v4(), std::memory_order_relaxed);
        h->writer_journal.tx_state.store(static_cast<uint64_t>(TxStateV4::TX_IN_PROGRESS), std::memory_order_release);

        // Write slot with odd/even seqlock tag
        const uint64_t odd_tag  = (next_seq << 1) - 1ULL;
        const uint64_t even_tag = (next_seq << 1);
        slot.seq_tag.store(odd_tag, std::memory_order_relaxed);
        std::atomic_thread_fence(std::memory_order_release);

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
        }
        const size_t tail = len & 7u;
        if (tail > 0u) {
            uint64_t word = 0ULL;
            std::memcpy(&word, src + (full_words << 3), tail);
            slot.words[full_words].store(word, std::memory_order_relaxed);
        }

        slot.seq_tag.store(even_tag, std::memory_order_release);
        h->write_seq.store(next_seq, std::memory_order_seq_cst);
        h->writer_journal.tx_state.store(static_cast<uint64_t>(TxStateV4::TX_IDLE), std::memory_order_release);

        if (out_committed_seq) *out_committed_seq = next_seq;

        // H1: Collect wake claims & copy metadata under mutation_mtx (UDP send happens AFTER unlock)
        if (out_wake_claims) {
            out_wake_claims->clear();
            for (uint32_t i = 0u; i < MAX_SUBSCRIBERS_V4; ++i) {
                if (static_cast<int32_t>(i) == my_slot_idx_) continue;
                auto& s = subs_raw()[i];
                const uint64_t sw = s.sleep_word.load(std::memory_order_seq_cst);
                if (sleep_word_state(sw) != SlotStateV4::ACTIVE_SLEEPING) continue;
                SubSlotRefV4 ref {};
                ref.idx         = static_cast<int32_t>(i);
                ref.slot_gen    = s.slot_gen.load(std::memory_order_relaxed);
                ref.instance_id = s.instance_id.load(std::memory_order_relaxed);
                auto claim = try_claim_wake_unlocked(h, ref);
                if (claim.claimed) out_wake_claims->push_back(claim);
            }
        }

        mutation_mtx_.unlock();
        return PublishResultV4::COMPLETE;
    }

    // ========================================================================
    // H3-4.2 + H5: Conservative Phase 1a Pop under mutation_mtx (0 data race)
    // ========================================================================

    template <typename TopicFilterFn>
    PopStatusV4 try_pop_filtered(TopicFilterFn&& topic_filter,
                                 uint8_t* out_buf,
                                 size_t out_cap,
                                 size_t& out_len,
                                 PopMetaV4* out_meta = nullptr,
                                 OverrunInfoV4* out_overrun = nullptr) noexcept {
        GatePin pin(this);
        if (!pin) return PopStatusV4::RETIRING;
        auto* h = header_raw();
        if (!h || !out_buf) return PopStatusV4::EMPTY;

        // Fast empty check before acquiring lock
        if (is_poisoned_unlocked(h)) return PopStatusV4::RING_POISONED;
        if (local_next_seq_ > cached_head_) {
            cached_head_ = h->write_seq.load(std::memory_order_seq_cst);
            if (local_next_seq_ > cached_head_) return PopStatusV4::EMPTY;
        }

        // Conservative Phase 1a lock around slot copy -> eliminates STALE payload data race (R23-c)
        const auto lr = acquire_mutation_lock_ms(500u);
        if (lr == RobustLockResultV4::POISONED) return PopStatusV4::RING_POISONED;
        if (lr != RobustLockResultV4::ACQUIRED) return PopStatusV4::BUSY;

        if (is_poisoned_unlocked(h)) {
            mutation_mtx_.unlock();
            return PopStatusV4::RING_POISONED;
        }

        cached_head_ = h->write_seq.load(std::memory_order_seq_cst);
        if (local_next_seq_ > cached_head_) {
            mutation_mtx_.unlock();
            return PopStatusV4::EMPTY;
        }
        if (cached_head_ - local_next_seq_ >= h->slot_count) {
            const auto st = handle_overrun_unlocked(h, out_overrun);
            mutation_mtx_.unlock();
            return st;
        }

        const uint64_t expected_even = (local_next_seq_ << 1);
        const RingSlotV4& slot = slots_raw()[local_next_seq_ & h->slot_mask];
        const uint64_t s1 = slot.seq_tag.load(std::memory_order_acquire);
        if (s1 != expected_even) {
            const auto st = handle_overrun_unlocked(h, out_overrun);
            mutation_mtx_.unlock();
            return st;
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
        if (is_self_echo) {
            advance_consumer_seq_pinned(h);
            mutation_mtx_.unlock();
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

        const uint64_t popped_seq = local_next_seq_;
        advance_consumer_seq_pinned(h);
        mutation_mtx_.unlock();

        // P0-6: Invoke user topic_filter strictly OUTSIDE mutation_mtx_
        if (safe_len == 0u || !topic_filter(thash)) {
            out_len = 0u;
            return PopStatusV4::SKIPPED_FILTERED;
        }
        if (out_meta) {
            out_meta->seq                = popped_seq;
            out_meta->topic_hash         = thash;
            out_meta->sender_instance_id = sinst;
            out_meta->source_event_seq   = seseq;
            out_meta->data_version       = dver;
            out_meta->pk_generation      = pkgen;
            out_meta->flags              = flgs;
            out_meta->sender_pid         = spid;
        }
        out_len = safe_len;
        return PopStatusV4::OK;
    }

    void publish_read_cursor() noexcept {
        GatePin pin(this);
        if (!pin) return;
        auto* h = header_raw();
        if (h) publish_read_cursor_pinned(h);
    }

    // ========================================================================
    // Test-Only Helpers (Compiled only when SHM4_ENABLE_TEST_HOOKS is defined)
    // ========================================================================
#ifdef SHM4_ENABLE_TEST_HOOKS
    // Acquires mutation_mtx and leaves journal in a specific crash state, then calls _exit(99)
    // WITHOUT unlocking -> forces REAL OS EOWNERDEAD / WAIT_ABANDONED in parent process!
    [[noreturn]] void test_crash_holding_writer_tx(int stage, uint64_t topic_hash,
                                                   uint64_t sender_inst, const void* data, size_t len) noexcept {
        auto* h = header_raw();
        (void)mutation_mtx_.lock_ms(2000u);
        const uint64_t next_seq = h->write_seq.load(std::memory_order_seq_cst) + 1ULL;
        RingSlotV4& slot = slots_raw()[next_seq & h->slot_mask];
        h->writer_journal.tx_seq.store(next_seq, std::memory_order_relaxed);
        h->writer_journal.tx_prev_slot_seq.store(slot.seq_tag.load(std::memory_order_relaxed) >> 1, std::memory_order_relaxed);
        h->writer_journal.target_abort_count.store(h->recovery_uncommitted_aborts.load(std::memory_order_relaxed) + 1ULL, std::memory_order_relaxed);
        h->writer_journal.tx_writer_pid.store(current_pid_v4(), std::memory_order_relaxed);
        h->writer_journal.tx_state.store(static_cast<uint64_t>(TxStateV4::TX_IN_PROGRESS), std::memory_order_release);
        if (stage == 1) std::_Exit(99); // Crash right after TX_IN_PROGRESS

        slot.seq_tag.store((next_seq << 1) - 1ULL, std::memory_order_release);
        if (stage == 2) std::_Exit(99); // Crash after odd_tag

        slot.topic_hash.store(topic_hash, std::memory_order_relaxed);
        slot.sender_instance_id.store(sender_inst, std::memory_order_relaxed);
        slot.payload_len.store(static_cast<uint32_t>(len), std::memory_order_relaxed);
        const auto* src = static_cast<const uint8_t*>(data);
        const size_t fw = len >> 3;
        for (size_t w = 0u; w < fw; ++w) {
            uint64_t word = 0ULL;
            std::memcpy(&word, src + (w << 3), 8u);
            slot.words[w].store(word, std::memory_order_relaxed);
            if (stage == 3 && w == fw / 2u) std::_Exit(99); // Crash mid-payload
        }
        slot.seq_tag.store(next_seq << 1, std::memory_order_release);
        if (stage == 4) std::_Exit(99); // Crash after even_tag, before write_seq commit

        h->write_seq.store(next_seq, std::memory_order_seq_cst);
        if (stage == 5) std::_Exit(99); // Crash after write_seq commit, before journal clear

        // Stage 6: corrupt journal -> must trigger persistent RING_POISONED + ENOTRECOVERABLE
        h->writer_journal.tx_seq.store(999999ULL, std::memory_order_relaxed);
        std::_Exit(99);
    }

    // Forces REAL OS EOWNERDEAD during REGISTER right after ACTIVE_AWAKE, BEFORE membership_epoch!
    [[noreturn]] void test_crash_holding_registry_register(uint64_t instance_id, int stage) noexcept {
        auto* h = header_raw();
        (void)mutation_mtx_.lock_ms(2000u);
        int32_t cand = -1;
        for (uint32_t i = 0u; i < MAX_SUBSCRIBERS_V4; ++i) {
            if (sleep_word_state(subs_raw()[i].sleep_word.load(std::memory_order_acquire)) == SlotStateV4::FREE) {
                cand = static_cast<int32_t>(i);
                break;
            }
        }
        auto& s = subs_raw()[cand];
        const uint64_t old_t = sleep_word_ticket(s.sleep_word.load(std::memory_order_relaxed));
        const uint32_t target_gen = s.slot_gen.load(std::memory_order_relaxed) + 1u;
        const uint64_t target_t = old_t + 2ULL;
        const uint64_t target_ep = h->membership_epoch.load(std::memory_order_relaxed) + 1ULL;

        h->registry_journal.old_instance_id.store(0ULL, std::memory_order_relaxed);
        h->registry_journal.target_instance_id.store(instance_id, std::memory_order_relaxed);
        h->registry_journal.target_ticket.store(target_t, std::memory_order_relaxed);
        h->registry_journal.target_epoch.store(target_ep, std::memory_order_relaxed);
        h->registry_journal.tx_slot_idx.store(cand, std::memory_order_relaxed);
        h->registry_journal.tx_op.store(static_cast<uint32_t>(RegistryTxOpV4::REGISTER), std::memory_order_relaxed);
        h->registry_journal.target_slot_gen.store(target_gen, std::memory_order_relaxed);
        h->registry_journal.proof_flags.store(0u, std::memory_order_relaxed);
        h->registry_journal.tx_state.store(static_cast<uint64_t>(TxStateV4::TX_IN_PROGRESS), std::memory_order_release);

        s.sleep_word.store(pack_sleep_word(old_t + 1ULL, SlotStateV4::REGISTERING), std::memory_order_release);
        if (stage == 1) std::_Exit(99); // Crash in REGISTERING

        s.slot_gen.store(target_gen, std::memory_order_relaxed);
        s.instance_id.store(instance_id, std::memory_order_relaxed);
        s.read_seq.store(h->write_seq.load(std::memory_order_seq_cst), std::memory_order_release);
        s.last_progress_ns.store(steady_now_ns_v4(), std::memory_order_relaxed);
        s.sleep_word.store(pack_sleep_word(target_t, SlotStateV4::ACTIVE_AWAKE), std::memory_order_seq_cst);
        // Crash right after ACTIVE_AWAKE, BEFORE membership_epoch update!
        std::_Exit(99);
    }

    // Test helper to simulate self-callback holding a GatePin while calling retire_and_detach()
    // and optionally verifying same-thread complete_deferred_retire() returns false without deadlocking
    RetireStatusV4 test_self_callback_retire(bool* out_same_thread_complete_ok = nullptr) noexcept {
        GatePin pin(this);
        if (!pin) return RetireStatusV4::ALREADY_RETIRED;
        auto st = retire_and_detach();
        if (out_same_thread_complete_ok) {
            *out_same_thread_complete_ok = complete_deferred_retire();
        }
        return st;
    }
#endif

    // Diagnostics / Accessors (P0-6: all SHM reads protected by GatePin)
    bool     is_attached() const noexcept {
        return lifecycle_.load(std::memory_order_acquire) == static_cast<uint32_t>(LifecycleStateV4::READY) &&
               (gate_state_.load(std::memory_order_acquire) & kRetiringBit) == 0ULL;
    }
    int      domain_id() const noexcept { return cfg_.domain_id; }
    uint64_t host_epoch() const noexcept { return cached_host_epoch_.load(std::memory_order_acquire); }
    bool     is_poisoned() noexcept {
        GatePin pin(this);
        if (!pin) return true;
        const auto* h = header_raw();
        return !h || is_poisoned_unlocked(h);
    }
    int32_t  my_slot_index() const noexcept { return my_slot_idx_; }
    uint32_t my_slot_gen() const noexcept { return my_slot_gen_; }
    uint64_t my_sleep_ticket() const noexcept { return my_sleep_ticket_; }
    uint32_t ring_id() const noexcept { return cfg_.ring_id; }
    uint64_t current_write_seq() noexcept {
        GatePin pin(this);
        if (!pin) return 0ULL;
        const auto* h = header_raw();
        return h ? h->write_seq.load(std::memory_order_seq_cst) : 0ULL;
    }
    uint64_t membership_epoch() noexcept {
        GatePin pin(this);
        if (!pin) return 0ULL;
        const auto* h = header_raw();
        return h ? h->membership_epoch.load(std::memory_order_seq_cst) : 0ULL;
    }
    uint64_t recovery_uncommitted_aborts() noexcept {
        GatePin pin(this);
        if (!pin) return 0ULL;
        const auto* h = header_raw();
        return h ? h->recovery_uncommitted_aborts.load(std::memory_order_acquire) : 0ULL;
    }
    uint64_t owner_dead_observed() noexcept {
        GatePin pin(this);
        if (!pin) return 0ULL;
        const auto* h = header_raw();
        return h ? h->owner_dead_observed.load(std::memory_order_acquire) : 0ULL;
    }
#ifdef SHM4_ENABLE_TEST_HOOKS
    MpmcRingHeaderV4* test_header() const noexcept { return header_raw(); }
    bool test_hold_mutation_lock_for_ms(uint32_t ms) noexcept {
        GatePin pin(this);
        if (!pin) return false;
        if (acquire_mutation_lock_ms(500u) != RobustLockResultV4::ACQUIRED) return false;
        std::this_thread::sleep_for(std::chrono::milliseconds(ms));
        mutation_mtx_.unlock();
        return true;
    }
#endif

private:
    static constexpr uint64_t kRetiringBit = 1ULL << 63;

    struct TlsBusDepthEntry {
        const ShmRingV4Bus* bus   = nullptr;
        uint32_t            depth = 0u;
    };

    static TlsBusDepthEntry* thread_gate_table() noexcept {
        thread_local TlsBusDepthEntry tbl[16] {};
        return tbl;
    }

    static bool thread_gate_depth_inc(const ShmRingV4Bus* bus) noexcept {
        auto* tbl = thread_gate_table();
        int free_idx = -1;
        for (int i = 0; i < 16; ++i) {
            if (tbl[i].bus == bus) { ++tbl[i].depth; return true; }
            if (tbl[i].bus == nullptr && free_idx < 0) free_idx = i;
        }
        if (free_idx >= 0) {
            tbl[free_idx].bus = bus;
            tbl[free_idx].depth = 1u;
            return true;
        }
        return false; // P0-2: Refuse silent overflow when all 16 TLS slots are occupied
    }

    static void thread_gate_depth_dec(const ShmRingV4Bus* bus) noexcept {
        auto* tbl = thread_gate_table();
        for (int i = 0; i < 16; ++i) {
            if (tbl[i].bus == bus) {
                if (tbl[i].depth > 0u) --tbl[i].depth;
                if (tbl[i].depth == 0u) tbl[i].bus = nullptr;
                return;
            }
        }
    }

    static uint32_t thread_gate_depth_get(const ShmRingV4Bus* bus) noexcept {
        auto* tbl = thread_gate_table();
        for (int i = 0; i < 16; ++i) {
            if (tbl[i].bus == bus) return tbl[i].depth;
        }
        return 0u;
    }

    class GatePin final {
    public:
        explicit GatePin(ShmRingV4Bus* bus) noexcept : bus_(bus), ok_(bus && bus->try_enter_gate()) {
            if (ok_ && !thread_gate_depth_inc(bus_)) {
                bus_->leave_gate();
                ok_ = false;
            }
        }
        ~GatePin() {
            if (ok_) {
                thread_gate_depth_dec(bus_);
                bus_->leave_gate();
            }
        }
        explicit operator bool() const noexcept { return ok_; }
    private:
        ShmRingV4Bus* bus_;
        bool          ok_;
    };

    MpmcRingHeaderV4* header_raw() const noexcept {
        return shm_.raw() ? reinterpret_cast<MpmcRingHeaderV4*>(shm_.raw()) : nullptr;
    }
    SubscriberSlotV4* subs_raw() const noexcept {
        return shm_.raw() ? reinterpret_cast<SubscriberSlotV4*>(shm_.raw() + RING_V4_SUBS_OFFSET) : nullptr;
    }
    RingSlotV4* slots_raw() const noexcept {
        return shm_.raw() ? reinterpret_cast<RingSlotV4*>(shm_.raw() + RING_V4_SLOTS_OFFSET) : nullptr;
    }

    static bool is_poisoned_unlocked(const MpmcRingHeaderV4* h) noexcept {
        return h->ring_state.load(std::memory_order_acquire) == static_cast<uint32_t>(RingStateV4::RING_POISONED);
    }

    bool try_enter_gate() noexcept {
        uint64_t s = gate_state_.load(std::memory_order_acquire);
        while ((s & kRetiringBit) == 0ULL) {
            if ((s & ~kRetiringBit) >= ((1ULL << 62) - 1ULL)) return false; // Overflow guard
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

    void finalize_retire_after_gate_closed() noexcept {
        {
            std::unique_lock<std::mutex> lk(quiesce_mtx_);
            quiesce_cv_.wait(lk, [this]() {
                return (gate_state_.load(std::memory_order_acquire) & ~kRetiringBit) == 0ULL;
            });
        }
        if (my_slot_idx_ >= 0) {
            detach_slot_serialized();
        }
        mutation_mtx_.close();
        shm_.close();
        cached_host_epoch_.store(0ULL, std::memory_order_release);
        lifecycle_.store(static_cast<uint32_t>(LifecycleStateV4::DETACHED), std::memory_order_release);
    }

    bool init_mutex(const RingConfigV4& cfg, bool initialize_new) noexcept {
#ifdef _WIN32
        (void)initialize_new;
        const std::string suffix = "_d" + std::to_string(cfg.domain_id) + "_p" + std::to_string(cfg.ring_id);
        return mutation_mtx_.init_named("shm_mpmc_v4_mmtx" + suffix, cfg.use_global_namespace);
#else
        (void)cfg;
        return mutation_mtx_.init_posix(&header_raw()->posix_mutation_mtx, initialize_new);
#endif
    }

    bool validate_header(const RingConfigV4& cfg, size_t mapped_bytes, uint64_t expected_host_epoch) const noexcept {
        if (mapped_bytes < sizeof(MpmcRingHeaderV4)) return false;
        const auto* h = header_raw();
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
        if (expected_host_epoch == 0ULL || h->host_epoch.load(std::memory_order_acquire) != expected_host_epoch) return false;

        size_t expected_bytes = 0u;
        if (!compute_ring_total_bytes_v4(h->slot_count, expected_bytes)) return false;
        if (mapped_bytes < expected_bytes) return false;
        return true;
    }

    void poison_ring_unlocked(MpmcRingHeaderV4* h) noexcept {
        h->ring_state.store(static_cast<uint32_t>(RingStateV4::RING_POISONED), std::memory_order_seq_cst);
        h->init_state.store(static_cast<uint32_t>(InitStateV4::POISONED), std::memory_order_seq_cst);
    }

    // H2: Idempotent recovery of both journals under single mutation_mtx
    bool recover_both_journals_unlocked(MpmcRingHeaderV4* h) noexcept {
        if (is_poisoned_unlocked(h)) return false;
        h->owner_dead_observed.fetch_add(1ULL, std::memory_order_relaxed);

        const uint64_t w_st = h->writer_journal.tx_state.load(std::memory_order_acquire);
        const uint64_t r_st = h->registry_journal.tx_state.load(std::memory_order_acquire);

        // Under single mutation_mtx, at most ONE journal may be TX_IN_PROGRESS
        if (w_st != static_cast<uint64_t>(TxStateV4::TX_IDLE) &&
            r_st != static_cast<uint64_t>(TxStateV4::TX_IDLE)) {
            return false;
        }

        // 1) Writer Journal recovery
        if (w_st != static_cast<uint64_t>(TxStateV4::TX_IDLE)) {
            if (w_st != static_cast<uint64_t>(TxStateV4::TX_IN_PROGRESS)) return false;
            const uint64_t tx_seq = h->writer_journal.tx_seq.load(std::memory_order_acquire);
            const uint64_t wseq   = h->write_seq.load(std::memory_order_seq_cst);
            if (wseq == tx_seq) {
                const RingSlotV4& slot = slots_raw()[tx_seq & h->slot_mask];
                if (slot.seq_tag.load(std::memory_order_acquire) != (tx_seq << 1)) return false;
                h->writer_journal.tx_state.store(static_cast<uint64_t>(TxStateV4::TX_IDLE), std::memory_order_release);
            } else if (wseq + 1ULL == tx_seq) {
                RingSlotV4& slot = slots_raw()[tx_seq & h->slot_mask];
                slot.seq_tag.store((tx_seq << 1) - 1ULL, std::memory_order_release);
                const uint64_t target_aborts = h->writer_journal.target_abort_count.load(std::memory_order_acquire);
                h->recovery_uncommitted_aborts.store(target_aborts, std::memory_order_release);
                h->writer_journal.tx_state.store(static_cast<uint64_t>(TxStateV4::TX_IDLE), std::memory_order_release);
            } else {
                return false;
            }
        }

        // 2) Registry Journal idempotent state-table recovery (H2-4.4)
        if (r_st != static_cast<uint64_t>(TxStateV4::TX_IDLE)) {
            if (r_st != static_cast<uint64_t>(TxStateV4::TX_IN_PROGRESS)) return false;
            const int32_t idx = h->registry_journal.tx_slot_idx.load(std::memory_order_acquire);
            if (idx < 0 || idx >= static_cast<int32_t>(MAX_SUBSCRIBERS_V4)) return false;

            const auto op = static_cast<RegistryTxOpV4>(h->registry_journal.tx_op.load(std::memory_order_acquire));
            const uint64_t old_inst      = h->registry_journal.old_instance_id.load(std::memory_order_acquire);
            const uint64_t target_inst   = h->registry_journal.target_instance_id.load(std::memory_order_acquire);
            const uint32_t target_gen    = h->registry_journal.target_slot_gen.load(std::memory_order_acquire);
            const uint64_t target_ticket = h->registry_journal.target_ticket.load(std::memory_order_acquire);
            const uint64_t target_epoch  = h->registry_journal.target_epoch.load(std::memory_order_acquire);
            const uint32_t proof         = h->registry_journal.proof_flags.load(std::memory_order_acquire);

            auto& s = subs_raw()[idx];
            const uint64_t sw = s.sleep_word.load(std::memory_order_acquire);
            const SlotStateV4 st = sleep_word_state(sw);

            if (op == RegistryTxOpV4::REGISTER) {
                if (st == SlotStateV4::FREE || st == SlotStateV4::REGISTERING) {
                    // Roll back incomplete registration with tombstone target_gen/target_ticket
                    s.slot_gen.store(target_gen, std::memory_order_relaxed);
                    s.instance_id.store(0ULL, std::memory_order_relaxed);
                    s.pid.store(0u, std::memory_order_relaxed);
                    s.peer_flags.store(0u, std::memory_order_relaxed);
                    s.sleep_word.store(pack_sleep_word(target_ticket, SlotStateV4::FREE), std::memory_order_seq_cst);
                } else if (st == SlotStateV4::ACTIVE_AWAKE &&
                           s.instance_id.load(std::memory_order_relaxed) == target_inst) {
                    // Complete registration commit (under single mutation_mtx, no other publisher saw intermediate)
                    h->membership_epoch.store(target_epoch, std::memory_order_seq_cst);
                } else {
                    return false;
                }
            } else if (op == RegistryTxOpV4::REAP || op == RegistryTxOpV4::DETACH) {
                if (st == SlotStateV4::ACTIVE_AWAKE || st == SlotStateV4::ACTIVE_SLEEPING || st == SlotStateV4::WAKING) {
                    if (s.instance_id.load(std::memory_order_relaxed) != old_inst || proof == 0u) {
                        return false; // No verified proof -> POISON
                    }
                } else if (st != SlotStateV4::REVOKING && st != SlotStateV4::FREE) {
                    return false;
                }
                // Idempotently finalize FREE state & target_epoch
                s.slot_gen.store(target_gen, std::memory_order_relaxed);
                s.instance_id.store(0ULL, std::memory_order_relaxed);
                s.pid.store(0u, std::memory_order_relaxed);
                s.data_udp_port.store(0u, std::memory_order_relaxed);
                s.doorbell_udp_port.store(0u, std::memory_order_relaxed);
                s.peer_flags.store(0u, std::memory_order_relaxed);
                s.sleep_word.store(pack_sleep_word(target_ticket, SlotStateV4::FREE), std::memory_order_seq_cst);
                h->membership_epoch.store(target_epoch, std::memory_order_seq_cst);
            } else {
                return false;
            }
            h->registry_journal.tx_state.store(static_cast<uint64_t>(TxStateV4::TX_IDLE), std::memory_order_release);
        }

        return true;
    }

    RobustLockResultV4 handle_lock_result(RobustLockResultV4 lr) noexcept {
        if (lr == RobustLockResultV4::ACQUIRED) return lr;
        if (lr == RobustLockResultV4::RECOVERED_DIRTY) {
            auto* h = header_raw();
            if (h && recover_both_journals_unlocked(h) && mutation_mtx_.mark_consistent()) {
                return RobustLockResultV4::ACQUIRED;
            }
            if (h) poison_ring_unlocked(h);
            mutation_mtx_.unlock_poisoned();
            return RobustLockResultV4::POISONED;
        }
        return lr;
    }

    RobustLockResultV4 acquire_mutation_lock_us(uint32_t timeout_us) noexcept {
        return handle_lock_result(mutation_mtx_.lock_us(timeout_us));
    }

    RobustLockResultV4 acquire_mutation_lock_ms(uint32_t timeout_ms) noexcept {
        return handle_lock_result(mutation_mtx_.lock_ms(timeout_ms));
    }

    WakeClaimV4 try_claim_wake_unlocked(MpmcRingHeaderV4* h, const SubSlotRefV4& ref) noexcept {
        WakeClaimV4 out {};
        (void)h;
        auto& s = subs_raw()[ref.idx];
        const uint64_t w = s.sleep_word.load(std::memory_order_seq_cst);
        if (sleep_word_state(w) != SlotStateV4::ACTIVE_SLEEPING) return out;
        if (s.instance_id.load(std::memory_order_relaxed) != ref.instance_id ||
            s.slot_gen.load(std::memory_order_relaxed) != ref.slot_gen) {
            return out;
        }
        const uint16_t dport = static_cast<uint16_t>(s.doorbell_udp_port.load(std::memory_order_relaxed));
        const uint64_t ticket = sleep_word_ticket(w);
        uint64_t expected = pack_sleep_word(ticket, SlotStateV4::ACTIVE_SLEEPING);
        const uint64_t desired = pack_sleep_word(ticket, SlotStateV4::WAKING);
        if (s.sleep_word.compare_exchange_strong(expected, desired,
                                                 std::memory_order_seq_cst,
                                                 std::memory_order_seq_cst)) {
            out.claimed       = true;
            out.slot_idx      = ref.idx;
            out.slot_gen      = ref.slot_gen;
            out.instance_id   = ref.instance_id;
            out.sleep_ticket  = ticket;
            out.doorbell_port = dport;
        }
        return out;
    }

    void leave_sleep_pinned(MpmcRingHeaderV4* h) noexcept {
        (void)h;
        if (my_slot_idx_ < 0) return;
        auto& me = subs_raw()[my_slot_idx_];
        uint64_t w = me.sleep_word.load(std::memory_order_seq_cst);
        while (true) {
            const SlotStateV4 st = sleep_word_state(w);
            if (st != SlotStateV4::ACTIVE_SLEEPING && st != SlotStateV4::WAKING) break;
            const uint64_t next_t = sleep_word_ticket(w) + 1ULL;
            const uint64_t desired = pack_sleep_word(next_t, SlotStateV4::ACTIVE_AWAKE);
            if (me.sleep_word.compare_exchange_weak(w, desired,
                                                    std::memory_order_seq_cst,
                                                    std::memory_order_seq_cst)) {
                my_sleep_ticket_ = next_t;
                break;
            }
        }
        me.last_progress_ns.store(steady_now_ns_v4(), std::memory_order_relaxed);
    }

    void publish_read_cursor_pinned(MpmcRingHeaderV4* h) noexcept {
        (void)h;
        if (my_slot_idx_ < 0) return;
        auto& me = subs_raw()[my_slot_idx_];
        me.read_seq.store((local_next_seq_ > 0ULL) ? (local_next_seq_ - 1ULL) : 0ULL,
                          std::memory_order_release);
        me.last_progress_ns.store(steady_now_ns_v4(), std::memory_order_relaxed);
        pops_since_flush_ = 0u;
    }

    void advance_consumer_seq_pinned(MpmcRingHeaderV4* h) noexcept {
        ++local_next_seq_;
        ++pops_since_flush_;
        if (pops_since_flush_ >= CURSOR_FLUSH_INTERVAL) {
            publish_read_cursor_pinned(h);
        }
    }

    PopStatusV4 handle_overrun_unlocked(MpmcRingHeaderV4* h, OverrunInfoV4* out_overrun) noexcept {
        const uint64_t first_gap = local_next_seq_;
        const uint64_t last_gap  = cached_head_;
        const uint64_t new_seq   = cached_head_ + 1ULL;
        const uint64_t skipped   = (new_seq > local_next_seq_) ? (new_seq - local_next_seq_) : 1ULL;
        local_next_seq_          = new_seq;
        publish_read_cursor_pinned(h);
        if (my_slot_idx_ >= 0) {
            subs_raw()[my_slot_idx_].peer_flags.fetch_and(~PEER_FLAG_STALE_BP_ISOLATED, std::memory_order_relaxed);
        }
        if (out_overrun) {
            out_overrun->gap_first_seq = first_gap;
            out_overrun->gap_last_seq  = last_gap;
            out_overrun->skipped_count = skipped;
        }
        return PopStatusV4::OVERRUN_LAPPED;
    }

    void detach_slot_serialized() noexcept {
        auto* h = header_raw();
        if (!h || my_slot_idx_ < 0) return;

        const auto lr = acquire_mutation_lock_ms(2000u);
        if (lr != RobustLockResultV4::ACQUIRED) {
            my_slot_idx_ = -1;
            return;
        }
        auto& s = subs_raw()[my_slot_idx_];
        if (!is_poisoned_unlocked(h) && s.instance_id.load(std::memory_order_relaxed) == my_instance_id_) {
            const uint64_t sw            = s.sleep_word.load(std::memory_order_acquire);
            const uint64_t old_ticket    = sleep_word_ticket(sw);
            const uint32_t target_gen    = s.slot_gen.load(std::memory_order_relaxed) + 1u;
            const uint64_t target_ticket = old_ticket + 2ULL;
            const uint64_t target_epoch  = h->membership_epoch.load(std::memory_order_relaxed) + 1ULL;

            h->registry_journal.old_instance_id.store(my_instance_id_, std::memory_order_relaxed);
            h->registry_journal.target_instance_id.store(0ULL, std::memory_order_relaxed);
            h->registry_journal.target_ticket.store(target_ticket, std::memory_order_relaxed);
            h->registry_journal.target_epoch.store(target_epoch, std::memory_order_relaxed);
            h->registry_journal.tx_slot_idx.store(my_slot_idx_, std::memory_order_relaxed);
            h->registry_journal.tx_op.store(static_cast<uint32_t>(RegistryTxOpV4::DETACH), std::memory_order_relaxed);
            h->registry_journal.target_slot_gen.store(target_gen, std::memory_order_relaxed);
            h->registry_journal.proof_flags.store(REG_PROOF_CLEAN_DETACH, std::memory_order_relaxed);
            h->registry_journal.tx_pid.store(current_pid_v4(), std::memory_order_relaxed);
            h->registry_journal.tx_state.store(static_cast<uint64_t>(TxStateV4::TX_IN_PROGRESS), std::memory_order_release);

            s.sleep_word.store(pack_sleep_word(old_ticket + 1ULL, SlotStateV4::REVOKING), std::memory_order_seq_cst);
            s.slot_gen.store(target_gen, std::memory_order_relaxed);
            s.instance_id.store(0ULL, std::memory_order_relaxed);
            s.pid.store(0u, std::memory_order_relaxed);
            s.data_udp_port.store(0u, std::memory_order_relaxed);
            s.doorbell_udp_port.store(0u, std::memory_order_relaxed);
            s.peer_flags.store(0u, std::memory_order_relaxed);
            s.sleep_word.store(pack_sleep_word(target_ticket, SlotStateV4::FREE), std::memory_order_seq_cst);

            h->membership_epoch.store(target_epoch, std::memory_order_seq_cst);
            h->registry_journal.tx_state.store(static_cast<uint64_t>(TxStateV4::TX_IDLE), std::memory_order_release);
        }
        my_slot_idx_ = -1;
        mutation_mtx_.unlock();
    }

    RingConfigV4            cfg_ {};
    ShmMappingV4            shm_;
    ShmRobustMutexV4        mutation_mtx_;
    int32_t                 my_slot_idx_      = -1;
    uint32_t                my_slot_gen_      = 0u;
    uint64_t                my_instance_id_   = 0ULL;
    uint64_t                my_sleep_ticket_  = 0ULL;
    uint64_t                cached_head_      = 0ULL;
    uint64_t                local_next_seq_   = 1ULL;
    uint32_t                pops_since_flush_ = 0u;

    // H5 (F5): Single atomic lifecycle state + in_flight_gate
    std::atomic<uint64_t>   cached_host_epoch_ {0ULL};
    std::atomic<uint32_t>   lifecycle_ {static_cast<uint32_t>(LifecycleStateV4::DETACHED)};
    std::atomic<uint64_t>   gate_state_ {kRetiringBit}; // Closed by default until READY
    std::mutex              quiesce_mtx_;
    std::condition_variable quiesce_cv_;
};

} // namespace shm_ipc_v4
