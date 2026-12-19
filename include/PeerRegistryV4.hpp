#pragma once

#include "ShmRingV4.hpp"
#include <algorithm>
#include <cstdio>
#include <functional>
#include <memory>
#include <mutex>
#include <unordered_map>
#include <unordered_set>
#include <deque>
#include <vector>

#ifndef _WIN32
#include <poll.h>
#include <sys/syscall.h>
#endif

namespace shm_ipc_v4 {

constexpr uint32_t PEER_REG_V4_MAGIC   = 0x50524534u; // "PRE4"
constexpr uint32_t PEER_REG_V4_VERSION = 5u;
constexpr uint32_t MAX_PEERS_V4        = 128u;

enum class PeerStateV4 : uint32_t {
    EMPTY             = 0u,
    ALIVE             = 1u,
    STALE             = 2u,
    DEAD_PENDING_REAP = 3u,
    DEAD_REAPED       = 4u,
    UNKNOWN           = 5u
};

enum class RegStateV4 : uint32_t {
    UNINIT   = 0u,
    READY    = 1u,
    POISONED = 2u
};

struct alignas(64) PeerRecordV4 {
    std::atomic<uint64_t> instance_id;
    std::atomic<uint64_t> registration_generation;
    std::atomic<uint32_t> pid;
    std::atomic<uint32_t> data_udp_port;
    std::atomic<uint32_t> doorbell_udp_port;
    std::atomic<uint32_t> state; // PeerStateV4
    std::atomic<uint64_t> start_time_ns;
    std::atomic<uint64_t> last_heartbeat_ns;
    uint8_t               pad[16];
};
static_assert(sizeof(PeerRecordV4) == 64u, "PeerRecordV4 must be 64B");

struct alignas(64) CentralRegJournalV4 {
    std::atomic<uint64_t> tx_state; // TxStateV4
    std::atomic<int32_t>  tx_slot;
    std::atomic<uint32_t> tx_op;    // 1=REGISTER, 2=MARK_PENDING, 3=FINALIZE, 4=MARK_UNKNOWN
    std::atomic<uint64_t> target_instance_id;
    std::atomic<uint64_t> target_reg_version;
    uint8_t               pad[32];
};
static_assert(sizeof(CentralRegJournalV4) == 64u, "CentralRegJournalV4 must be 64B");

struct alignas(64) PeerRegistryRegionV4 {
    std::atomic<uint32_t> magic;
    uint32_t              version;
    std::atomic<uint32_t> init_state; // InitStateV4
    std::atomic<uint32_t> reg_state;  // RegStateV4
    uint32_t              max_peers;
    uint32_t              abi_flags;
    std::atomic<uint64_t> host_epoch;
    std::atomic<uint64_t> next_instance_id;
    std::atomic<uint64_t> registry_version;
    uint8_t               pad_hdr[16];

    CentralRegJournalV4   journal;
    PaddedMutexSlotV4     posix_mtx;
    PeerRecordV4          peers[MAX_PEERS_V4];
};

enum class OsProcessStatusV4 : uint32_t {
    ALIVE   = 0u,
    DEAD    = 1u,
    UNKNOWN = 2u
};

// Host-local OS process identity handle (never stored in SHM)
struct LocalOsProcessIdentityV4 {
    uint32_t pid           = 0u;
    uint64_t os_start_time = 0ULL;
#ifdef _WIN32
    HANDLE   proc_handle   = nullptr;
#else
    int      pidfd         = -1;
#endif

    bool is_valid() const noexcept {
        if (pid == 0u) return false;
#ifdef _WIN32
        return proc_handle != nullptr || os_start_time != 0ULL;
#else
        return pidfd >= 0 || os_start_time != 0ULL;
#endif
    }

    void close() noexcept {
#ifdef _WIN32
        if (proc_handle) {
            ::CloseHandle(proc_handle);
            proc_handle = nullptr;
        }
#else
        if (pidfd >= 0) {
            ::close(pidfd);
            pidfd = -1;
        }
#endif
    }
};

#ifndef _WIN32
inline bool read_linux_proc_starttime(uint32_t pid, uint64_t& out_start) noexcept {
    char path[64] {};
    std::snprintf(path, sizeof(path), "/proc/%u/stat", pid);
    FILE* fp = std::fopen(path, "r");
    if (!fp) return false;
    char buf[1024] {};
    const size_t n = std::fread(buf, 1u, sizeof(buf) - 1u, fp);
    std::fclose(fp);
    if (n == 0u) return false;
    buf[n] = '\0';
    const char* rparen = std::strrchr(buf, ')');
    if (!rparen) return false;
    const char* p = rparen + 1;
    int field = 3;
    while (*p) {
        while (*p == ' ') ++p;
        if (!*p) break;
        if (field == 22) {
            unsigned long long val = 0ULL;
            if (std::sscanf(p, "%llu", &val) == 1) {
                out_start = static_cast<uint64_t>(val);
                return true;
            }
            return false;
        }
        while (*p && *p != ' ') ++p;
        ++field;
    }
    return false;
}
#endif

inline LocalOsProcessIdentityV4 capture_os_process_identity_v4(uint32_t pid) noexcept {
    LocalOsProcessIdentityV4 id {};
    id.pid = pid;
    if (pid == 0u) return id;
#ifdef _WIN32
    HANDLE h = ::OpenProcess(SYNCHRONIZE | PROCESS_QUERY_LIMITED_INFORMATION, FALSE, pid);
    if (h) {
        id.proc_handle = h;
        FILETIME ct {}, et {}, kt {}, ut {};
        if (::GetProcessTimes(h, &ct, &et, &kt, &ut)) {
            id.os_start_time = (static_cast<uint64_t>(ct.dwHighDateTime) << 32) | ct.dwLowDateTime;
        }
    }
#else
#if defined(__linux__) && defined(__NR_pidfd_open)
    const int pfd = static_cast<int>(::syscall(__NR_pidfd_open, static_cast<pid_t>(pid), 0u));
    if (pfd >= 0) {
        id.pidfd = pfd;
    }
#endif
    uint64_t st = 0ULL;
    if (read_linux_proc_starttime(pid, st)) {
        id.os_start_time = st;
    }
#endif
    return id;
}

inline OsProcessStatusV4 inspect_os_process_identity_v4(const LocalOsProcessIdentityV4& id) noexcept {
    if (id.pid == 0u) return OsProcessStatusV4::UNKNOWN;
#ifdef _WIN32
    if (id.proc_handle) {
        const DWORD rc = ::WaitForSingleObject(id.proc_handle, 0);
        if (rc == WAIT_OBJECT_0) return OsProcessStatusV4::DEAD;
        if (rc == WAIT_TIMEOUT) return OsProcessStatusV4::ALIVE;
        return OsProcessStatusV4::UNKNOWN;
    }
    return OsProcessStatusV4::UNKNOWN;
#else
    if (id.pidfd >= 0) {
        struct pollfd p {};
        p.fd = id.pidfd;
        p.events = POLLIN;
        const int prc = ::poll(&p, 1, 0);
        if (prc > 0 && (p.revents & POLLIN) != 0) return OsProcessStatusV4::DEAD;
        if (prc == 0) return OsProcessStatusV4::ALIVE;
        return OsProcessStatusV4::UNKNOWN;
    }
    if (id.os_start_time != 0ULL) {
        uint64_t cur_start = 0ULL;
        if (!read_linux_proc_starttime(id.pid, cur_start)) {
            if (::kill(static_cast<pid_t>(id.pid), 0) != 0 && errno == ESRCH) {
                return OsProcessStatusV4::DEAD;
            }
            return OsProcessStatusV4::UNKNOWN;
        }
        if (cur_start != id.os_start_time) {
            return OsProcessStatusV4::DEAD;
        }
        return OsProcessStatusV4::ALIVE;
    }
    return OsProcessStatusV4::UNKNOWN;
#endif
}

struct RegisteredPeerSnapshotV4 {
    uint64_t    host_epoch              = 0ULL;
    uint64_t    instance_id             = 0ULL;
    uint64_t    registration_generation = 0ULL;
    uint32_t    pid                     = 0u;
    PeerStateV4 state                   = PeerStateV4::EMPTY;
};

struct WatchdogStatsV4 {
    uint64_t dead_detected          = 0ULL;
    uint64_t unknown_count          = 0ULL;
    uint64_t reap_attempts          = 0ULL;
    uint64_t reap_ok                = 0ULL;
    uint64_t reap_already_absent    = 0ULL;
    uint64_t reap_retry_busy        = 0ULL;
    uint64_t reap_identity_mismatch = 0ULL;
    uint64_t pending_reap_count     = 0ULL;
};

// ============================================================================
// PeerRegistryV4: Central SHM Registry (Proof Issuance Restricted to Friends)
// ============================================================================

class PeerRegistryV4 final {
public:
    PeerRegistryV4() noexcept = default;
    ~PeerRegistryV4() { close(); }

    PeerRegistryV4(const PeerRegistryV4&) = delete;
    PeerRegistryV4& operator=(const PeerRegistryV4&) = delete;

    static std::string make_reg_name(int domain_id) {
        return "shm_mpmc_v4_reg_d" + std::to_string(domain_id);
    }

    static void admin_unlink_stale(int domain_id) noexcept {
#ifndef _WIN32
        ::shm_unlink(("/" + make_reg_name(domain_id)).c_str());
#else
        (void)domain_id;
#endif
    }

    bool create_as_host(int domain_id, uint64_t host_epoch, bool use_global = false) noexcept {
        close();
        if (host_epoch == 0ULL) return false;
        const std::string base = make_reg_name(domain_id);
        const size_t total = sizeof(PeerRegistryRegionV4);
#ifdef _WIN32
        const std::string win_name = std::string(use_global ? "Global\\" : "Local\\") + base;
        hmap_ = ::CreateFileMappingA(INVALID_HANDLE_VALUE, nullptr, PAGE_READWRITE, 0,
                                     static_cast<DWORD>(total), win_name.c_str());
        if (!hmap_ || ::GetLastError() == ERROR_ALREADY_EXISTS) { close(); return false; }
        region_ = static_cast<PeerRegistryRegionV4*>(::MapViewOfFile(hmap_, FILE_MAP_ALL_ACCESS, 0, 0, total));
        if (!region_) { close(); return false; }
#else
        (void)use_global;
        fd_ = ::shm_open(("/" + base).c_str(), O_CREAT | O_EXCL | O_RDWR, 0666);
        if (fd_ < 0) return false;
        if (::ftruncate(fd_, static_cast<off_t>(total)) != 0) { close(); admin_unlink_stale(domain_id); return false; }
        void* p = ::mmap(nullptr, total, PROT_READ | PROT_WRITE, MAP_SHARED, fd_, 0);
        if (p == MAP_FAILED) { close(); admin_unlink_stale(domain_id); return false; }
        region_ = static_cast<PeerRegistryRegionV4*>(p);
#endif
        std::memset(static_cast<void*>(region_), 0, total);
        region_->init_state.store(static_cast<uint32_t>(InitStateV4::INITIALIZING), std::memory_order_release);
        region_->reg_state.store(static_cast<uint32_t>(RegStateV4::UNINIT), std::memory_order_relaxed);
        region_->version   = PEER_REG_V4_VERSION;
        region_->max_peers = MAX_PEERS_V4;
        region_->abi_flags = compute_abi_flags_v4();
        region_->host_epoch.store(host_epoch, std::memory_order_relaxed);
        region_->next_instance_id.store(1ULL, std::memory_order_relaxed);
        region_->registry_version.store(1ULL, std::memory_order_relaxed);
        region_->journal.tx_state.store(static_cast<uint64_t>(TxStateV4::TX_IDLE), std::memory_order_relaxed);

#ifdef _WIN32
        if (!mtx_.init_named("shm_mpmc_v4_regmtx_d" + std::to_string(domain_id), use_global)) { close(); return false; }
#else
        if (!mtx_.init_posix(&region_->posix_mtx, true)) { close(); return false; }
#endif
        domain_id_ = domain_id;
        region_->magic.store(PEER_REG_V4_MAGIC, std::memory_order_release);
        region_->reg_state.store(static_cast<uint32_t>(RegStateV4::READY), std::memory_order_release);
        region_->init_state.store(static_cast<uint32_t>(InitStateV4::READY), std::memory_order_release);
        return true;
    }

    // P0-4: Mandatory non-zero expected_host_epoch
    bool attach_as_peer(int domain_id, bool use_global, uint64_t expected_host_epoch) noexcept {
        close();
        if (expected_host_epoch == 0ULL) return false;
        const std::string base = make_reg_name(domain_id);
        const size_t total = sizeof(PeerRegistryRegionV4);
#ifdef _WIN32
        const std::string win_name = std::string(use_global ? "Global\\" : "Local\\") + base;
        hmap_ = ::OpenFileMappingA(FILE_MAP_ALL_ACCESS, FALSE, win_name.c_str());
        if (!hmap_) return false;
        region_ = static_cast<PeerRegistryRegionV4*>(::MapViewOfFile(hmap_, FILE_MAP_ALL_ACCESS, 0, 0, 0));
        if (!region_) { close(); return false; }
        MEMORY_BASIC_INFORMATION mbi {};
        if (::VirtualQuery(region_, &mbi, sizeof(mbi)) == 0 || mbi.RegionSize < total) {
            close();
            return false;
        }
#else
        (void)use_global;
        fd_ = ::shm_open(("/" + base).c_str(), O_RDWR, 0666);
        if (fd_ < 0) return false;
        struct stat st {};
        if (::fstat(fd_, &st) != 0 || static_cast<size_t>(st.st_size) != total) { close(); return false; }
        void* p = ::mmap(nullptr, total, PROT_READ | PROT_WRITE, MAP_SHARED, fd_, 0);
        if (p == MAP_FAILED) { close(); return false; }
        region_ = static_cast<PeerRegistryRegionV4*>(p);
#endif
        if (region_->init_state.load(std::memory_order_acquire) != static_cast<uint32_t>(InitStateV4::READY) ||
            region_->reg_state.load(std::memory_order_acquire) != static_cast<uint32_t>(RegStateV4::READY) ||
            region_->magic.load(std::memory_order_acquire) != PEER_REG_V4_MAGIC ||
            region_->version != PEER_REG_V4_VERSION ||
            region_->abi_flags != compute_abi_flags_v4() ||
            region_->host_epoch.load(std::memory_order_acquire) != expected_host_epoch) {
            close();
            return false;
        }
#ifdef _WIN32
        if (!mtx_.init_named("shm_mpmc_v4_regmtx_d" + std::to_string(domain_id), use_global)) { close(); return false; }
#else
        if (!mtx_.init_posix(&region_->posix_mtx, false)) { close(); return false; }
#endif
        domain_id_ = domain_id;
        return true;
    }

    PeerStateV4 get_peer_state(uint64_t instance_id) noexcept {
        if (!region_ || is_poisoned()) return PeerStateV4::EMPTY;
        if (!acquire_reg_lock(2000u)) return PeerStateV4::EMPTY;
        PeerStateV4 st = PeerStateV4::EMPTY;
        for (uint32_t i = 0u; i < MAX_PEERS_V4; ++i) {
            if (region_->peers[i].instance_id.load(std::memory_order_relaxed) == instance_id) {
                st = static_cast<PeerStateV4>(region_->peers[i].state.load(std::memory_order_acquire));
                break;
            }
        }
        mtx_.unlock();
        return st;
    }

    int domain_id() const noexcept { return domain_id_; }

    uint64_t host_epoch() const noexcept {
        return region_ ? region_->host_epoch.load(std::memory_order_acquire) : 0ULL;
    }

    bool is_poisoned() const noexcept {
        return !region_ ||
               region_->reg_state.load(std::memory_order_acquire) == static_cast<uint32_t>(RegStateV4::POISONED);
    }

    void close() noexcept {
        mtx_.close();
#ifdef _WIN32
        if (region_) { ::UnmapViewOfFile(region_); region_ = nullptr; }
        if (hmap_) { ::CloseHandle(hmap_); hmap_ = nullptr; }
#else
        if (region_) { ::munmap(region_, sizeof(PeerRegistryRegionV4)); region_ = nullptr; }
        if (fd_ >= 0) { ::close(fd_); fd_ = -1; }
#endif
    }

#ifdef SHM4_ENABLE_TEST_HOOKS
    // R21-reg: Forces REAL OS EOWNERDEAD / WAIT_ABANDONED while CentralRegJournalV4 is TX_IN_PROGRESS
    [[noreturn]] void test_crash_holding_journal() noexcept {
        if (mtx_.lock_ms(2000u) != RobustLockResultV4::ACQUIRED) {
            std::_Exit(2);
        }
        open_journal(0, 1u, 9999ULL, region_->registry_version.load(std::memory_order_relaxed) + 1ULL);
        std::_Exit(99);
    }
#endif

private:
    friend class HostWatchdogV4;

    uint64_t register_peer_internal(uint32_t pid, uint16_t data_port, uint16_t doorbell_port,
                                    uint64_t* out_reg_gen = nullptr) noexcept {
        if (!region_ || is_poisoned() || pid == 0u) return 0ULL;
        if (!acquire_reg_lock(2000u)) return 0ULL;

        int32_t slot = -1;
        for (uint32_t i = 0u; i < MAX_PEERS_V4; ++i) {
            const uint32_t st = region_->peers[i].state.load(std::memory_order_acquire);
            if (st == static_cast<uint32_t>(PeerStateV4::EMPTY) ||
                st == static_cast<uint32_t>(PeerStateV4::DEAD_REAPED)) {
                slot = static_cast<int32_t>(i);
                break;
            }
        }
        if (slot < 0) {
            mtx_.unlock();
            return 0ULL;
        }

        const uint64_t inst_id = region_->next_instance_id.fetch_add(1ULL, std::memory_order_relaxed);
        const uint64_t target_ver = region_->registry_version.load(std::memory_order_relaxed) + 1ULL;
        auto& rec = region_->peers[slot];
        const uint64_t new_gen = rec.registration_generation.load(std::memory_order_relaxed) + 1ULL;

        open_journal(slot, 1u, inst_id, target_ver);
        rec.registration_generation.store(new_gen, std::memory_order_relaxed);
        rec.instance_id.store(inst_id, std::memory_order_relaxed);
        rec.pid.store(pid, std::memory_order_relaxed);
        rec.data_udp_port.store(data_port, std::memory_order_relaxed);
        rec.doorbell_udp_port.store(doorbell_port, std::memory_order_relaxed);
        rec.start_time_ns.store(steady_now_ns_v4(), std::memory_order_relaxed);
        rec.last_heartbeat_ns.store(steady_now_ns_v4(), std::memory_order_relaxed);
        rec.state.store(static_cast<uint32_t>(PeerStateV4::ALIVE), std::memory_order_release);
        region_->registry_version.store(target_ver, std::memory_order_seq_cst);
        close_journal();

        if (out_reg_gen) *out_reg_gen = new_gen;
        mtx_.unlock();
        return inst_id;
    }

    std::vector<RegisteredPeerSnapshotV4> snapshot_peers_internal() noexcept {
        std::vector<RegisteredPeerSnapshotV4> out;
        if (!region_ || is_poisoned()) return out;
        if (!acquire_reg_lock(2000u)) return out;

        const uint64_t ep = region_->host_epoch.load(std::memory_order_acquire);
        for (uint32_t i = 0u; i < MAX_PEERS_V4; ++i) {
            const auto& rec = region_->peers[i];
            const auto st = static_cast<PeerStateV4>(rec.state.load(std::memory_order_acquire));
            if (st == PeerStateV4::EMPTY || st == PeerStateV4::DEAD_REAPED) continue;
            RegisteredPeerSnapshotV4 snap {};
            snap.host_epoch              = ep;
            snap.instance_id             = rec.instance_id.load(std::memory_order_relaxed);
            snap.registration_generation = rec.registration_generation.load(std::memory_order_relaxed);
            snap.pid                     = rec.pid.load(std::memory_order_relaxed);
            snap.state                   = st;
            out.push_back(snap);
        }
        mtx_.unlock();
        return out;
    }

    // P0-1: Private! Only HostWatchdogV4 (internal manager) can issue DeadPeerProofV4 after OS DEAD check
    bool mark_dead_pending_reap_internal(const RegisteredPeerSnapshotV4& snap, DeadPeerProofV4& out_proof,
                                         uint32_t lock_timeout_ms = 50u) noexcept {
        if (!region_ || is_poisoned()) return false;
        if (!acquire_reg_lock(lock_timeout_ms)) return false;

        bool ok = false;
        if (region_->host_epoch.load(std::memory_order_acquire) == snap.host_epoch) {
            for (uint32_t i = 0u; i < MAX_PEERS_V4; ++i) {
                auto& rec = region_->peers[i];
                if (rec.instance_id.load(std::memory_order_relaxed) != snap.instance_id ||
                    rec.registration_generation.load(std::memory_order_relaxed) != snap.registration_generation) {
                    continue;
                }
                const auto st = static_cast<PeerStateV4>(rec.state.load(std::memory_order_acquire));
                if (st == PeerStateV4::ALIVE || st == PeerStateV4::STALE ||
                    st == PeerStateV4::UNKNOWN || st == PeerStateV4::DEAD_PENDING_REAP) {
                    const uint64_t target_ver = region_->registry_version.load(std::memory_order_relaxed) + 1ULL;
                    open_journal(static_cast<int32_t>(i), 2u, snap.instance_id, target_ver);
                    rec.state.store(static_cast<uint32_t>(PeerStateV4::DEAD_PENDING_REAP), std::memory_order_release);
                    region_->registry_version.store(target_ver, std::memory_order_seq_cst);
                    close_journal();
                    out_proof = DeadPeerProofV4(snap.host_epoch, snap.instance_id, snap.pid, snap.registration_generation);
                    ok = true;
                }
                break;
            }
        }
        mtx_.unlock();
        return ok;
    }

    bool mark_unknown_internal(const RegisteredPeerSnapshotV4& snap) noexcept {
        if (!region_ || is_poisoned()) return false;
        if (!acquire_reg_lock(2000u)) return false;
        bool ok = false;
        for (uint32_t i = 0u; i < MAX_PEERS_V4; ++i) {
            auto& rec = region_->peers[i];
            if (rec.instance_id.load(std::memory_order_relaxed) == snap.instance_id &&
                rec.registration_generation.load(std::memory_order_relaxed) == snap.registration_generation) {
                const auto st = static_cast<PeerStateV4>(rec.state.load(std::memory_order_acquire));
                if (st == PeerStateV4::ALIVE || st == PeerStateV4::STALE) {
                    rec.state.store(static_cast<uint32_t>(PeerStateV4::UNKNOWN), std::memory_order_release);
                }
                ok = true;
                break;
            }
        }
        mtx_.unlock();
        return ok;
    }

    bool finalize_reaped_internal(const DeadPeerProofV4& proof, uint32_t lock_timeout_ms = 50u) noexcept {
        if (!region_ || is_poisoned() || !proof.is_verified()) return false;
        if (!acquire_reg_lock(lock_timeout_ms)) return false;

        bool ok = false;
        if (region_->host_epoch.load(std::memory_order_acquire) == proof.host_epoch()) {
            for (uint32_t i = 0u; i < MAX_PEERS_V4; ++i) {
                auto& rec = region_->peers[i];
                if (rec.instance_id.load(std::memory_order_relaxed) != proof.instance_id() ||
                    rec.registration_generation.load(std::memory_order_relaxed) != proof.registration_generation()) {
                    continue;
                }
                if (static_cast<PeerStateV4>(rec.state.load(std::memory_order_acquire)) == PeerStateV4::DEAD_PENDING_REAP) {
                    const uint64_t target_ver = region_->registry_version.load(std::memory_order_relaxed) + 1ULL;
                    open_journal(static_cast<int32_t>(i), 3u, proof.instance_id(), target_ver);
                    rec.state.store(static_cast<uint32_t>(PeerStateV4::DEAD_REAPED), std::memory_order_release);
                    region_->registry_version.store(target_ver, std::memory_order_seq_cst);
                    close_journal();
                    ok = true;
                }
                break;
            }
        }
        mtx_.unlock();
        return ok;
    }

    void open_journal(int32_t slot, uint32_t op, uint64_t inst_id, uint64_t target_ver) noexcept {
        region_->journal.tx_slot.store(slot, std::memory_order_relaxed);
        region_->journal.tx_op.store(op, std::memory_order_relaxed);
        region_->journal.target_instance_id.store(inst_id, std::memory_order_relaxed);
        region_->journal.target_reg_version.store(target_ver, std::memory_order_relaxed);
        region_->journal.tx_state.store(static_cast<uint64_t>(TxStateV4::TX_IN_PROGRESS), std::memory_order_release);
    }

    void close_journal() noexcept {
        region_->journal.tx_state.store(static_cast<uint64_t>(TxStateV4::TX_IDLE), std::memory_order_release);
    }

    bool acquire_reg_lock(uint32_t timeout_ms) noexcept {
        const auto lr = mtx_.lock_ms(timeout_ms);
        if (lr == RobustLockResultV4::ACQUIRED) {
            if (is_poisoned()) { mtx_.unlock(); return false; }
            return true;
        }
        if (lr == RobustLockResultV4::RECOVERED_DIRTY) {
            const uint64_t tx_st = region_->journal.tx_state.load(std::memory_order_acquire);
            if (tx_st == static_cast<uint64_t>(TxStateV4::TX_IDLE) && !is_poisoned()) {
                if (mtx_.mark_consistent()) return true;
            }
            region_->reg_state.store(static_cast<uint32_t>(RegStateV4::POISONED), std::memory_order_seq_cst);
            region_->init_state.store(static_cast<uint32_t>(InitStateV4::POISONED), std::memory_order_seq_cst);
            mtx_.unlock_poisoned();
            return false;
        }
        return false;
    }

#ifdef _WIN32
    HANDLE hmap_ = nullptr;
#else
    int    fd_   = -1;
#endif
    int                   domain_id_ = -1;
    PeerRegistryRegionV4* region_    = nullptr;
    ShmRobustMutexV4      mtx_;
};

// ============================================================================
// HostWatchdogV4: Standalone IPC Test/Reference Manager (v2.4 Hardened)
// - Captures OS identity BEFORE publishing ALIVE in central registry (P0-2)
// - Stores shared_ptr<ShmRingV4Bus> for UAF-safe ring reclamation (P0-3)
// - Production build ONLY uses kernel OS inspection; mock inspector is test-only
// ============================================================================

class HostWatchdogV4 final {
public:
    explicit HostWatchdogV4(PeerRegistryV4& registry)
        : registry_(registry) {}

#ifdef SHM4_ENABLE_TEST_HOOKS
    using ProcessInspectorFn = std::function<OsProcessStatusV4(const LocalOsProcessIdentityV4&, uint64_t instance_id)>;
    HostWatchdogV4(PeerRegistryV4& registry, ProcessInspectorFn test_inspector)
        : registry_(registry), test_inspector_(std::move(test_inspector)) {}
#endif

    ~HostWatchdogV4() {
        std::lock_guard<std::mutex> lk(local_mtx_);
        for (auto& kv : local_peers_) {
            kv.second.os_id.close();
        }
        local_peers_.clear();
    }

    HostWatchdogV4(const HostWatchdogV4&) = delete;
    HostWatchdogV4& operator=(const HostWatchdogV4&) = delete;

    // F2: Fixed-domain / fixed-ring registration. Rejects cross-domain, wrong-epoch, or duplicate ring_id replacement.
    bool track_ring(std::shared_ptr<ShmRingV4Bus> ring) {
        if (!ring || !ring->is_attached()) return false;
        if (ring->domain_id() != registry_.domain_id()) return false;
        if (ring->host_epoch() == 0ULL || ring->host_epoch() != registry_.host_epoch()) return false;
        std::lock_guard<std::mutex> lk(local_mtx_);
        const uint32_t rid = ring->ring_id();
        if (tracked_rings_.find(rid) != tracked_rings_.end()) {
            return false; // F2: Refuse silent replacement of an already-tracked ring_id
        }
        tracked_rings_[rid] = std::move(ring);
        return true;
    }

#ifdef SHM4_ENABLE_TEST_HOOKS
    // Test-only: production contract keeps all static XML rings tracked until Host shutdown (P0-1)
    void untrack_ring(uint32_t ring_id) {
        std::lock_guard<std::mutex> lk(local_mtx_);
        tracked_rings_.erase(ring_id);
    }
#endif

    // F4: Capture OS identity AND verify ALIVE before publishing ALIVE in central registry
    uint64_t register_peer(uint32_t pid, uint16_t data_port, uint16_t doorbell_port,
                           const std::vector<uint32_t>& ring_ids) {
        if (pid == 0u) return 0ULL;

        LocalOsProcessIdentityV4 os_id = capture_os_process_identity_v4(pid);
#ifdef SHM4_ENABLE_TEST_HOOKS
        const bool require_os_id = !static_cast<bool>(test_inspector_);
#else
        const bool require_os_id = true;
#endif
        if (require_os_id) {
            if (!os_id.is_valid() || inspect_os_process_identity_v4(os_id) != OsProcessStatusV4::ALIVE) {
                os_id.close();
                return 0ULL;
            }
        }

        std::lock_guard<std::mutex> sweep_guard(sweep_mtx_);
        uint64_t reg_gen = 0ULL;
        const uint64_t inst_id = registry_.register_peer_internal(pid, data_port, doorbell_port, &reg_gen);
        if (inst_id == 0ULL) {
            os_id.close();
            return 0ULL;
        }

        LocalPeerEntry entry {};
        entry.instance_id = inst_id;
        entry.reg_gen     = reg_gen;
        entry.os_id       = os_id;
        (void)ring_ids; // F1: All tracked domain rings are snapshotted on death confirmation

        {
            std::lock_guard<std::mutex> lk(local_mtx_);
            local_peers_[inst_id] = std::move(entry);
        }
        return inst_id;
    }

    // F1 + F3 + P0-3: Existing Host 1-second exit detector calls this on confirmed app exit.
    // Idempotent: duplicate calls for an already-pending peer do NOT re-add completed rings.
    // Bounded central registry lock timeout protects the Host 1s tick.
    bool notify_confirmed_exit(uint64_t instance_id, uint32_t reg_lock_timeout_ms = 50u) {
        std::lock_guard<std::mutex> sweep_guard(sweep_mtx_);
        LocalOsProcessIdentityV4 os_copy {};
        uint64_t reg_gen = 0ULL;
        {
            std::lock_guard<std::mutex> lk(local_mtx_);
            auto it = local_peers_.find(instance_id);
            if (it == local_peers_.end()) return false;
            // P0-3: Idempotent fast-path if already transitioned to DEAD_PENDING_REAP
            if (it->second.proof.is_verified()) return true;
            os_copy = it->second.os_id;
            reg_gen = it->second.reg_gen;
        }

        const OsProcessStatusV4 st = inspect_peer(os_copy, instance_id);
        if (st != OsProcessStatusV4::DEAD) return false;

        RegisteredPeerSnapshotV4 snap {};
        snap.host_epoch              = registry_.host_epoch();
        snap.instance_id             = instance_id;
        snap.registration_generation = reg_gen;
        snap.pid                     = os_copy.pid;
        DeadPeerProofV4 proof;
        if (!registry_.mark_dead_pending_reap_internal(snap, proof, reg_lock_timeout_ms)) return false;

        std::lock_guard<std::mutex> lk(local_mtx_);
        auto it = local_peers_.find(instance_id);
        if (it != local_peers_.end() && !it->second.proof.is_verified()) {
            it->second.proof = proof;
            for (const auto& rkv : tracked_rings_) {
                if (rkv.second) {
                    it->second.pending_ring_ptrs[rkv.first] = rkv.second;
                }
            }
            if (!it->second.in_rr_queue) {
                pending_rr_queue_.push_back(instance_id);
                it->second.in_rr_queue = true;
            }
            ++stats_.dead_detected;
        }
        return true;
    }

    // F3 + P0-3: Cleanup-only API for existing Host 1-second loop (NO OS process scanning).
    // Enforces configurable total elapsed-time budget, clamps individual ring & registry lock waits
    // to remaining budget, and advances peers in fair round-robin order to prevent starvation.
    WatchdogStatsV4 retry_pending_only(uint32_t ring_lock_timeout_ms = 5u,
                                       uint32_t max_budget_ms = 10u,
                                       size_t max_peers_per_call = 64u) {
        std::lock_guard<std::mutex> sweep_guard(sweep_mtx_);
        return retry_pending_locked(ring_lock_timeout_ms, max_budget_ms, max_peers_per_call);
    }

    // Standalone IPC test/reference sweep: OS detection + bounded cleanup (not for production Host loop)
    WatchdogStatsV4 sweep_once(uint32_t ring_lock_timeout_ms = 50u, uint32_t max_budget_ms = 200u) {
        std::lock_guard<std::mutex> sweep_guard(sweep_mtx_);

        const auto snapshots = registry_.snapshot_peers_internal();

        for (const auto& snap : snapshots) {
            if (snap.state == PeerStateV4::DEAD_PENDING_REAP) continue;

            LocalOsProcessIdentityV4 os_copy {};
            bool has_local = false;
            {
                std::lock_guard<std::mutex> lk(local_mtx_);
                auto it = local_peers_.find(snap.instance_id);
                if (it != local_peers_.end()) {
                    os_copy = it->second.os_id;
                    has_local = true;
                }
            }
            if (!has_local) os_copy.pid = snap.pid;

            const OsProcessStatusV4 st = inspect_peer(os_copy, snap.instance_id);

            if (st == OsProcessStatusV4::DEAD) {
                DeadPeerProofV4 proof;
                if (registry_.mark_dead_pending_reap_internal(snap, proof, 50u)) {
                    std::lock_guard<std::mutex> lk(local_mtx_);
                    auto& entry = local_peers_[snap.instance_id];
                    if (!entry.proof.is_verified()) {
                        ++stats_.dead_detected;
                        entry.instance_id = snap.instance_id;
                        entry.reg_gen     = snap.registration_generation;
                        entry.proof       = proof;
                        for (const auto& rkv : tracked_rings_) {
                            if (rkv.second) {
                                entry.pending_ring_ptrs[rkv.first] = rkv.second;
                            }
                        }
                        if (!entry.in_rr_queue) {
                            pending_rr_queue_.push_back(snap.instance_id);
                            entry.in_rr_queue = true;
                        }
                    }
                }
            } else if (st == OsProcessStatusV4::UNKNOWN) {
                {
                    std::lock_guard<std::mutex> lk(local_mtx_);
                    ++stats_.unknown_count;
                }
                (void)registry_.mark_unknown_internal(snap);
            }
        }

        return retry_pending_locked(ring_lock_timeout_ms, max_budget_ms, 64u);
    }

    WatchdogStatsV4 stats() {
        std::lock_guard<std::mutex> lk(local_mtx_);
        return stats_;
    }

private:
    static uint32_t remaining_budget_ms(uint64_t deadline_ns) noexcept {
        if (deadline_ns == 0ULL) return 0xFFFFFFFFu;
        const uint64_t now = steady_now_ns_v4();
        if (now >= deadline_ns) return 0u;
        const uint64_t rem_ns = deadline_ns - now;
        const uint64_t rem_ms = (rem_ns + 999999ULL) / 1000000ULL;
        return (rem_ms > 0xFFFFFFFFULL) ? 0xFFFFFFFFu : static_cast<uint32_t>(rem_ms);
    }

    WatchdogStatsV4 retry_pending_locked(uint32_t ring_lock_timeout_ms,
                                         uint32_t max_budget_ms,
                                         size_t max_peers_per_call) {
        const uint64_t deadline_ns = (max_budget_ms > 0u)
            ? (steady_now_ns_v4() + static_cast<uint64_t>(max_budget_ms) * 1000000ULL)
            : 0ULL;

        size_t queue_snapshot_len = 0u;
        {
            std::lock_guard<std::mutex> lk(local_mtx_);
            queue_snapshot_len = pending_rr_queue_.size();
        }
        const size_t max_visits = std::min(queue_snapshot_len, max_peers_per_call);

        for (size_t visit = 0u; visit < max_visits; ++visit) {
            if (deadline_ns != 0ULL && remaining_budget_ms(deadline_ns) == 0u) break;

            uint64_t iid = 0ULL;
            DeadPeerProofV4 proof;
            std::vector<std::pair<uint32_t, std::shared_ptr<ShmRingV4Bus>>> targets;
            {
                std::lock_guard<std::mutex> lk(local_mtx_);
                if (pending_rr_queue_.empty()) break;
                iid = pending_rr_queue_.front();
                pending_rr_queue_.pop_front();
                auto it = local_peers_.find(iid);
                if (it == local_peers_.end() || !it->second.proof.is_verified()) {
                    if (it != local_peers_.end()) it->second.in_rr_queue = false;
                    continue;
                }
                it->second.in_rr_queue = false;
                proof = it->second.proof;
                for (const auto& rkv : it->second.pending_ring_ptrs) {
                    if (rkv.second) targets.emplace_back(rkv.first, rkv.second);
                }
            }

            std::vector<uint32_t> completed_rings;
            bool any_failed_or_busy = false;
            bool budget_exhausted = false;
            for (const auto& t : targets) {
                const uint32_t rem_ms = remaining_budget_ms(deadline_ns);
                if (deadline_ns != 0ULL && rem_ms == 0u) {
                    budget_exhausted = true;
                    any_failed_or_busy = true;
                    break;
                }
                const uint32_t eff_timeout = std::min(ring_lock_timeout_ms, rem_ms);
                const ReapResultV4 rc = t.second->reap_dead_instance(proof, eff_timeout);
                std::lock_guard<std::mutex> lk(local_mtx_);
                ++stats_.reap_attempts;
                switch (rc) {
                case ReapResultV4::Reaped:
                    ++stats_.reap_ok;
                    completed_rings.push_back(t.first);
                    break;
                case ReapResultV4::AlreadyAbsent:
                    ++stats_.reap_already_absent;
                    completed_rings.push_back(t.first);
                    break;
                case ReapResultV4::RetryBusy:
                    ++stats_.reap_retry_busy;
                    any_failed_or_busy = true;
                    break;
                case ReapResultV4::StaleIdentity:
                    ++stats_.reap_identity_mismatch;
                    any_failed_or_busy = true;
                    break;
                default:
                    any_failed_or_busy = true;
                    break;
                }
            }

            bool all_done = false;
            {
                std::lock_guard<std::mutex> lk(local_mtx_);
                auto it = local_peers_.find(iid);
                if (it != local_peers_.end()) {
                    for (uint32_t rid : completed_rings) it->second.pending_ring_ptrs.erase(rid);
                    all_done = (!any_failed_or_busy && it->second.pending_ring_ptrs.empty());
                }
            }

            bool finalized = false;
            if (all_done) {
                const uint32_t rem_ms = remaining_budget_ms(deadline_ns);
                if (deadline_ns == 0ULL || rem_ms > 0u) {
                    const uint32_t eff_reg_timeout = std::min(ring_lock_timeout_ms > 0u ? ring_lock_timeout_ms : 5u, rem_ms);
                    if (registry_.finalize_reaped_internal(proof, eff_reg_timeout)) {
                        std::lock_guard<std::mutex> lk(local_mtx_);
                        auto it = local_peers_.find(iid);
                        if (it != local_peers_.end()) {
                            it->second.os_id.close();
                            local_peers_.erase(it);
                        }
                        finalized = true;
                    }
                } else {
                    budget_exhausted = true;
                }
            }

            if (!finalized) {
                // Round-robin: re-enqueue unfinished peer at the BACK so other peers make progress
                std::lock_guard<std::mutex> lk(local_mtx_);
                auto it = local_peers_.find(iid);
                if (it != local_peers_.end() && !it->second.in_rr_queue) {
                    pending_rr_queue_.push_back(iid);
                    it->second.in_rr_queue = true;
                }
            }

            if (budget_exhausted) break;
        }

        std::lock_guard<std::mutex> lk(local_mtx_);
        uint64_t remaining = 0ULL;
        for (const auto& kv : local_peers_) {
            if (kv.second.proof.is_verified()) ++remaining;
        }
        stats_.pending_reap_count = remaining;
        return stats_;
    }

    OsProcessStatusV4 inspect_peer(const LocalOsProcessIdentityV4& os_id, uint64_t instance_id) const {
#ifdef SHM4_ENABLE_TEST_HOOKS
        if (test_inspector_) return test_inspector_(os_id, instance_id);
#else
        (void)instance_id;
#endif
        return inspect_os_process_identity_v4(os_id);
    }

    struct LocalPeerEntry {
        uint64_t                                                    instance_id = 0ULL;
        uint64_t                                                    reg_gen     = 0ULL;
        LocalOsProcessIdentityV4                                    os_id {};
        DeadPeerProofV4                                             proof {};
        std::unordered_map<uint32_t, std::shared_ptr<ShmRingV4Bus>> pending_ring_ptrs;
        bool                                                        in_rr_queue = false;
    };

    PeerRegistryV4&                                               registry_;
#ifdef SHM4_ENABLE_TEST_HOOKS
    ProcessInspectorFn                                            test_inspector_;
#endif
    std::mutex                                                    sweep_mtx_;
    std::mutex                                                    local_mtx_;
    std::unordered_map<uint32_t, std::shared_ptr<ShmRingV4Bus>>   tracked_rings_;
    std::unordered_map<uint64_t, LocalPeerEntry>                  local_peers_;
    std::deque<uint64_t>                                          pending_rr_queue_;
    WatchdogStatsV4                                               stats_ {};
};

} // namespace shm_ipc_v4
