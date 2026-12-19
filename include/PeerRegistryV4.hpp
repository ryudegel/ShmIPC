#pragma once

#include "ShmRingV4.hpp"
#include <vector>

#ifndef _WIN32
#include <poll.h>
#include <sys/syscall.h>
#endif

namespace shm_ipc_v4 {

constexpr uint32_t PEER_REG_V4_MAGIC   = 0x50524534u; // "PRE4"
constexpr uint32_t PEER_REG_V4_VERSION = 4u;
constexpr uint32_t MAX_PEERS_V4        = 128u;

enum class PeerStateV4 : uint32_t {
    EMPTY   = 0u,
    ALIVE   = 1u,
    STALE   = 2u,
    DEAD    = 3u,
    UNKNOWN = 4u
};

struct alignas(64) PeerRecordV4 {
    std::atomic<uint64_t> instance_id;
    std::atomic<uint32_t> pid;
    std::atomic<uint32_t> data_udp_port;
    std::atomic<uint32_t> doorbell_udp_port;
    std::atomic<uint32_t> state;          // PeerStateV4
    std::atomic<uint64_t> start_time_ns;
    std::atomic<uint64_t> last_heartbeat_ns;
    uint8_t               pad[24];
};
static_assert(sizeof(PeerRecordV4) == 64u, "PeerRecordV4 must be 64B");

struct alignas(64) PeerRegistryRegionV4 {
    std::atomic<uint32_t> magic;
    uint32_t              version;
    std::atomic<uint32_t> init_state;     // InitStateV4
    uint32_t              max_peers;
    std::atomic<uint64_t> host_epoch;
    std::atomic<uint64_t> next_instance_id;
    std::atomic<uint64_t> registry_version;
    uint8_t               pad_hdr[24];

    PaddedMutexSlotV4     posix_mtx;
    PeerRecordV4          peers[MAX_PEERS_V4];
};

// OS-level kernel exit check (never called from Publisher hot path; Host Watchdog only)
enum class OsProcessStatusV4 : uint32_t {
    ALIVE   = 0u,
    DEAD    = 1u,
    UNKNOWN = 2u
};

inline OsProcessStatusV4 check_os_process_status_v4(uint32_t pid) noexcept {
    if (pid == 0u) return OsProcessStatusV4::DEAD;
#ifdef _WIN32
    HANDLE h = ::OpenProcess(SYNCHRONIZE | PROCESS_QUERY_LIMITED_INFORMATION, FALSE, pid);
    if (!h) {
        const DWORD err = ::GetLastError();
        if (err == ERROR_ACCESS_DENIED) return OsProcessStatusV4::UNKNOWN;
        return OsProcessStatusV4::DEAD;
    }
    const DWORD rc = ::WaitForSingleObject(h, 0);
    ::CloseHandle(h);
    if (rc == WAIT_OBJECT_0) return OsProcessStatusV4::DEAD;
    if (rc == WAIT_TIMEOUT) return OsProcessStatusV4::ALIVE;
    return OsProcessStatusV4::UNKNOWN;
#else
#if defined(__linux__) && defined(__NR_pidfd_open)
    const int pfd = static_cast<int>(::syscall(__NR_pidfd_open, static_cast<pid_t>(pid), 0u));
    if (pfd >= 0) {
        struct pollfd p {};
        p.fd = pfd;
        p.events = POLLIN;
        const int prc = ::poll(&p, 1, 0);
        ::close(pfd);
        if (prc > 0 && (p.revents & POLLIN) != 0) return OsProcessStatusV4::DEAD;
        if (prc == 0) return OsProcessStatusV4::ALIVE;
        return OsProcessStatusV4::UNKNOWN;
    }
    if (errno == ESRCH) return OsProcessStatusV4::DEAD;
    if (errno == EPERM || errno == EACCES) return OsProcessStatusV4::UNKNOWN;
#endif
    if (::kill(static_cast<pid_t>(pid), 0) == 0) return OsProcessStatusV4::ALIVE;
    if (errno == ESRCH) return OsProcessStatusV4::DEAD;
    if (errno == EPERM) return OsProcessStatusV4::UNKNOWN;
    return OsProcessStatusV4::UNKNOWN;
#endif
}

class PeerRegistryV4 final {
public:
    PeerRegistryV4() noexcept = default;
    ~PeerRegistryV4() { close(); }

    PeerRegistryV4(const PeerRegistryV4&) = delete;
    PeerRegistryV4& operator=(const PeerRegistryV4&) = delete;

    static std::string make_reg_name(int domain_id) {
        return "shm_mpmc_v4_reg_d" + std::to_string(domain_id);
    }

    static void unlink_if_needed(int domain_id) noexcept {
#ifndef _WIN32
        ::shm_unlink(("/" + make_reg_name(domain_id)).c_str());
#else
        (void)domain_id;
#endif
    }

    bool create_as_host(int domain_id, uint64_t host_epoch, bool use_global = false, bool unlink_stale = false) noexcept {
        close();
        if (unlink_stale) unlink_if_needed(domain_id);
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
        if (::ftruncate(fd_, static_cast<off_t>(total)) != 0) { close(); unlink_if_needed(domain_id); return false; }
        void* p = ::mmap(nullptr, total, PROT_READ | PROT_WRITE, MAP_SHARED, fd_, 0);
        if (p == MAP_FAILED) { close(); unlink_if_needed(domain_id); return false; }
        region_ = static_cast<PeerRegistryRegionV4*>(p);
#endif
        std::memset(static_cast<void*>(region_), 0, total);
        region_->init_state.store(static_cast<uint32_t>(InitStateV4::INITIALIZING), std::memory_order_release);
        region_->version   = PEER_REG_V4_VERSION;
        region_->max_peers = MAX_PEERS_V4;
        region_->host_epoch.store(host_epoch, std::memory_order_relaxed);
        region_->next_instance_id.store(1ULL, std::memory_order_relaxed);
        region_->registry_version.store(1ULL, std::memory_order_relaxed);

#ifdef _WIN32
        if (!mtx_.init_named("shm_mpmc_v4_regmtx_d" + std::to_string(domain_id), use_global)) { close(); return false; }
#else
        if (!mtx_.init_posix(&region_->posix_mtx, true)) { close(); return false; }
#endif
        region_->magic.store(PEER_REG_V4_MAGIC, std::memory_order_release);
        region_->init_state.store(static_cast<uint32_t>(InitStateV4::READY), std::memory_order_release);
        return true;
    }

    bool attach_as_peer(int domain_id, bool use_global = false) noexcept {
        close();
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
            region_->magic.load(std::memory_order_acquire) != PEER_REG_V4_MAGIC ||
            region_->version != PEER_REG_V4_VERSION) {
            close();
            return false;
        }
#ifdef _WIN32
        if (!mtx_.init_named("shm_mpmc_v4_regmtx_d" + std::to_string(domain_id), use_global)) { close(); return false; }
#else
        if (!mtx_.init_posix(&region_->posix_mtx, false)) { close(); return false; }
#endif
        return true;
    }

    // Issue a unique 64-bit instance_id and register peer
    uint64_t register_peer(uint32_t pid, uint16_t data_port, uint16_t doorbell_port) noexcept {
        if (!region_) return 0ULL;
        const auto lr = mtx_.lock_ms(2000u);
        if (lr == RobustLockResultV4::RECOVERED_DIRTY) mtx_.mark_consistent();
        else if (lr != RobustLockResultV4::ACQUIRED) return 0ULL;

        int32_t slot = -1;
        for (uint32_t i = 0u; i < MAX_PEERS_V4; ++i) {
            const uint32_t st = region_->peers[i].state.load(std::memory_order_acquire);
            if (st == static_cast<uint32_t>(PeerStateV4::EMPTY) ||
                st == static_cast<uint32_t>(PeerStateV4::DEAD)) {
                slot = static_cast<int32_t>(i);
                break;
            }
        }
        if (slot < 0) {
            mtx_.unlock();
            return 0ULL;
        }

        const uint64_t inst_id = region_->next_instance_id.fetch_add(1ULL, std::memory_order_relaxed);
        auto& rec = region_->peers[slot];
        rec.instance_id.store(inst_id, std::memory_order_relaxed);
        rec.pid.store(pid, std::memory_order_relaxed);
        rec.data_udp_port.store(data_port, std::memory_order_relaxed);
        rec.doorbell_udp_port.store(doorbell_port, std::memory_order_relaxed);
        rec.start_time_ns.store(steady_now_ns_v4(), std::memory_order_relaxed);
        rec.last_heartbeat_ns.store(steady_now_ns_v4(), std::memory_order_relaxed);
        rec.state.store(static_cast<uint32_t>(PeerStateV4::ALIVE), std::memory_order_release);
        region_->registry_version.fetch_add(1ULL, std::memory_order_seq_cst);

        mtx_.unlock();
        return inst_id;
    }

    // Host Watchdog sweep: returns list of newly confirmed DEAD instance_ids
    std::vector<uint64_t> sweep_dead_peers() noexcept {
        std::vector<uint64_t> dead_ids;
        if (!region_) return dead_ids;

        const auto lr = mtx_.lock_ms(2000u);
        if (lr == RobustLockResultV4::RECOVERED_DIRTY) mtx_.mark_consistent();
        else if (lr != RobustLockResultV4::ACQUIRED) return dead_ids;

        for (uint32_t i = 0u; i < MAX_PEERS_V4; ++i) {
            auto& rec = region_->peers[i];
            const uint32_t st = rec.state.load(std::memory_order_acquire);
            if (st != static_cast<uint32_t>(PeerStateV4::ALIVE) &&
                st != static_cast<uint32_t>(PeerStateV4::STALE)) {
                continue;
            }
            const uint32_t pid = rec.pid.load(std::memory_order_relaxed);
            const auto os_st = check_os_process_status_v4(pid);
            if (os_st == OsProcessStatusV4::DEAD) {
                const uint64_t iid = rec.instance_id.load(std::memory_order_relaxed);
                rec.state.store(static_cast<uint32_t>(PeerStateV4::DEAD), std::memory_order_release);
                region_->registry_version.fetch_add(1ULL, std::memory_order_seq_cst);
                dead_ids.push_back(iid);
            } else if (os_st == OsProcessStatusV4::UNKNOWN) {
                rec.state.store(static_cast<uint32_t>(PeerStateV4::UNKNOWN), std::memory_order_release);
            }
        }

        mtx_.unlock();
        return dead_ids;
    }

    uint64_t host_epoch() const noexcept {
        return region_ ? region_->host_epoch.load(std::memory_order_acquire) : 0ULL;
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

private:
#ifdef _WIN32
    HANDLE hmap_ = nullptr;
#else
    int    fd_   = -1;
#endif
    PeerRegistryRegionV4* region_ = nullptr;
    ShmRobustMutexV4      mtx_;
};

} // namespace shm_ipc_v4
