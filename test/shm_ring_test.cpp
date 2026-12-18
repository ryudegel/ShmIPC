// shm_ring_test.cpp
// 동일 형상 단일 실행 파일 기반 ShmIPC 통합 검증 및 성능 시험 스위트 (Windows / Linux, C++17)
//
// 지원 역할 (--role):
//   host        : 최우선 실행 (alias: agent). MPMC SHM 링 + SHM 토픽 피어 테이블 생성
//   pub         : 토픽 발행 (단건/매트릭스/연속 발행)
//   sub         : 토픽 구독/수신 (alias: sup). SHM 또는 UDP 채널 선택 가능 (--channel shm|udp)
//   pubsub      : 동시 발행 + 구독 (MPMC 및 자기 에코 0건 검증)
//   bench       : [시험 1] 1~M Pub + N Sub 크기×개수 레이턴시·처리량·CPU·점유율·Doorbell·SlowSub 격리 검증
//   mixed       : [시험 2] 고빈도 가변크기 SHM + 저빈도 UDP + 초당 0건 유휴 앱 혼재 통합 시험
//   chaos       : [시험 3] 복수 Pub + 복수 Sub 동작 중 랜덤 응용 추가 / 정상 종료 / 강제 종료 시험
//   idle        : [시험 4] 1 Host + N Sub 무부하(0 msg/s) 유휴 CPU 0% 검증 시험
//   sustained   : [시험 5] 13단계(100..60,000 msg/s) 초당 평균 정속 지속 반복 시험
//   burst-cycle : [시험 6] 13단계(100..60,000건) 일괄 버스트 + 1초 휴지 반복 시험

#include "ShmMpmcRing.hpp"
#include "SyncTopicRoute.hpp"
#include "AsyncDispatchQueue.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cmath>
#include <csignal>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <map>
#include <mutex>
#include <numeric>
#include <random>
#include <set>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#ifdef _WIN32
  #include <process.h>
  #include <psapi.h>
  #include <mmsystem.h>
  #pragma comment(lib, "ws2_32.lib")
  #pragma comment(lib, "psapi.lib")
  #pragma comment(lib, "winmm.lib")
#else
  #include <poll.h>
  #include <sys/resource.h>
  #include <sys/wait.h>
  #include <unistd.h>
#endif

namespace {

using namespace shm_ipc;

std::atomic<bool> g_sig_stop{false};

void signal_handler(int) {
    g_sig_stop.store(true, std::memory_order_relaxed);
}

struct PlatformGuard {
    PlatformGuard() {
#ifdef _WIN32
        WSADATA wsa{};
        ::WSAStartup(MAKEWORD(2, 2), &wsa);
        ::timeBeginPeriod(1);
#endif
    }
    ~PlatformGuard() {
#ifdef _WIN32
        ::timeEndPeriod(1);
        ::WSACleanup();
#endif
    }
};

// ============================================================================
// 프로세스 CPU 시간(us) 및 메모리(KB) 측정 헬퍼 (Win / Linux)
// ============================================================================
struct ProcResourceUsage {
    uint64_t cpu_us = 0; // user + kernel CPU microseconds
    uint64_t rss_kb = 0; // Linux: VmRSS, Windows: WorkingSetSize
    uint64_t pss_kb = 0; // Linux: Pss (smaps_rollup), Windows: PrivateUsage
};

ProcResourceUsage get_self_resource_usage() noexcept {
    ProcResourceUsage u;
#ifdef _WIN32
    FILETIME ft_create{}, ft_exit{}, ft_kern{}, ft_user{};
    if (::GetProcessTimes(::GetCurrentProcess(), &ft_create, &ft_exit, &ft_kern, &ft_user)) {
        ULARGE_INTEGER k{}, us{};
        k.LowPart  = ft_kern.dwLowDateTime;  k.HighPart  = ft_kern.dwHighDateTime;
        us.LowPart = ft_user.dwLowDateTime;  us.HighPart = ft_user.dwHighDateTime;
        u.cpu_us   = (k.QuadPart + us.QuadPart) / 10ULL;
    }
    PROCESS_MEMORY_COUNTERS_EX pmc{};
    pmc.cb = sizeof(pmc);
    if (::GetProcessMemoryInfo(::GetCurrentProcess(),
                               reinterpret_cast<PROCESS_MEMORY_COUNTERS*>(&pmc), sizeof(pmc))) {
        u.rss_kb = static_cast<uint64_t>(pmc.WorkingSetSize) / 1024ULL;
        u.pss_kb = static_cast<uint64_t>(pmc.PrivateUsage) / 1024ULL;
    }
#else
    struct rusage ru{};
    if (::getrusage(RUSAGE_SELF, &ru) == 0) {
        const uint64_t ut = static_cast<uint64_t>(ru.ru_utime.tv_sec) * 1000000ULL +
                            static_cast<uint64_t>(ru.ru_utime.tv_usec);
        const uint64_t st = static_cast<uint64_t>(ru.ru_stime.tv_sec) * 1000000ULL +
                            static_cast<uint64_t>(ru.ru_stime.tv_usec);
        u.cpu_us = ut + st;
        u.rss_kb = static_cast<uint64_t>(ru.ru_maxrss);
    }
    std::ifstream sm("/proc/self/smaps_rollup");
    std::string line;
    while (std::getline(sm, line)) {
        if (line.rfind("Pss:", 0) == 0) {
            std::istringstream iss(line.substr(4));
            iss >> u.pss_kb;
            break;
        }
    }
    if (u.pss_kb == 0) u.pss_kb = u.rss_kb;
#endif
    return u;
}

// ============================================================================
// 통합 로그-선형 레이턴시 히스토그램 (전체 샘플 통합 P50/P95/P99/P99.9/Max)
// ============================================================================
class LatencyHistogram {
public:
    static constexpr size_t kNumBuckets = 7701;

    void clear() noexcept {
        buckets_.fill(0);
        count_  = 0;
        sum_ns_ = 0;
        min_ns_ = UINT64_MAX;
        max_ns_ = 0;
    }

    void record_ns(uint64_t ns) noexcept {
        ++count_;
        sum_ns_ += ns;
        if (ns < min_ns_) min_ns_ = ns;
        if (ns > max_ns_) max_ns_ = ns;
        ++buckets_[ns_to_bucket(ns)];
    }

    void merge(const LatencyHistogram& other) noexcept {
        if (other.count_ == 0) return;
        count_  += other.count_;
        sum_ns_ += other.sum_ns_;
        if (other.min_ns_ < min_ns_) min_ns_ = other.min_ns_;
        if (other.max_ns_ > max_ns_) max_ns_ = other.max_ns_;
        for (size_t i = 0; i < kNumBuckets; ++i) {
            buckets_[i] += other.buckets_[i];
        }
    }

    void add_bucket_count(size_t idx, uint64_t cnt) noexcept {
        if (idx < kNumBuckets) buckets_[idx] += cnt;
    }

    void set_agg_scalars(uint64_t cnt, uint64_t sum_ns, uint64_t min_ns, uint64_t max_ns) noexcept {
        count_  = cnt;
        sum_ns_ = sum_ns;
        min_ns_ = min_ns;
        max_ns_ = max_ns;
    }

    uint64_t count()  const noexcept { return count_; }
    uint64_t sum_ns() const noexcept { return sum_ns_; }
    uint64_t min_ns() const noexcept { return count_ ? min_ns_ : 0; }
    uint64_t max_ns() const noexcept { return max_ns_; }

    double min_us() const noexcept { return count_ ? (static_cast<double>(min_ns_) / 1000.0) : 0.0; }
    double avg_us() const noexcept { return count_ ? (static_cast<double>(sum_ns_) / (1000.0 * static_cast<double>(count_))) : 0.0; }
    double max_us() const noexcept { return count_ ? (static_cast<double>(max_ns_) / 1000.0) : 0.0; }

    double percentile_us(double p) const noexcept {
        if (count_ == 0) return 0.0;
        const uint64_t target = std::max<uint64_t>(
            1, static_cast<uint64_t>(std::ceil(p * static_cast<double>(count_))));
        uint64_t acc = 0;
        for (size_t i = 0; i < kNumBuckets; ++i) {
            acc += buckets_[i];
            if (acc >= target) {
                const double us = bucket_to_upper_us(i);
                const double mx = max_us();
                return (us > mx) ? mx : us;
            }
        }
        return max_us();
    }

    void write_compact(std::ostream& os) const {
        os << count_ << " " << sum_ns_ << " " << min_ns() << " " << max_ns_;
        for (size_t i = 0; i < kNumBuckets; ++i) {
            if (buckets_[i] > 0) {
                os << " " << i << ":" << buckets_[i];
            }
        }
    }

    void read_compact(std::istream& is) {
        clear();
        uint64_t cnt = 0, sum = 0, mn = 0, mx = 0;
        if (!(is >> cnt >> sum >> mn >> mx)) return;
        set_agg_scalars(cnt, sum, cnt ? mn : UINT64_MAX, mx);
        std::string tok;
        while (is >> tok) {
            const size_t pos = tok.find(':');
            if (pos == std::string::npos) continue;
            const size_t idx = static_cast<size_t>(std::stoul(tok.substr(0, pos)));
            const uint64_t v = std::stoull(tok.substr(pos + 1));
            add_bucket_count(idx, v);
        }
    }

    template <typename Fn>
    void for_each_nonzero(Fn&& fn) const {
        for (size_t i = 0; i < kNumBuckets; ++i) {
            if (buckets_[i] > 0) fn(static_cast<uint16_t>(i), buckets_[i]);
        }
    }

    static double bucket_upper_us(size_t idx) noexcept {
        return bucket_to_upper_us(idx);
    }

private:
    static size_t ns_to_bucket(uint64_t ns) noexcept {
        const uint64_t us = ns / 1000ULL;
        if (us < 1000ULL)    return static_cast<size_t>(us);
        if (us < 10000ULL)   return 1000u + static_cast<size_t>((us - 1000ULL) / 10ULL);
        if (us < 100000ULL)  return 1900u + static_cast<size_t>((us - 10000ULL) / 100ULL);
        if (us < 5000000ULL) return 2800u + static_cast<size_t>((us - 100000ULL) / 1000ULL);
        return kNumBuckets - 1;
    }

    static double bucket_to_upper_us(size_t idx) noexcept {
        if (idx < 1000u) return static_cast<double>(idx + 1);
        if (idx < 1900u) return 1000.0 + static_cast<double>((idx - 1000u + 1) * 10u);
        if (idx < 2800u) return 10000.0 + static_cast<double>((idx - 1900u + 1) * 100u);
        if (idx < kNumBuckets - 1) return 100000.0 + static_cast<double>((idx - 2800u + 1) * 1000u);
        return 5000000.0;
    }

    std::array<uint64_t, kNumBuckets> buckets_{};
    uint64_t count_  = 0;
    uint64_t sum_ns_ = 0;
    uint64_t min_ns_ = UINT64_MAX;
    uint64_t max_ns_ = 0;
};

// 완료된 Run 요약 보관용 희소 히스토그램 (런당 61.6KB 밀집 배열 -> ~1-3KB로 95%+ 절감)
class SparseHistogram {
public:
    void clear() noexcept {
        bins_.clear();
        count_  = 0;
        sum_ns_ = 0;
        min_ns_ = UINT64_MAX;
        max_ns_ = 0;
    }

    static SparseHistogram from_dense(const LatencyHistogram& h) {
        SparseHistogram s;
        s.count_  = h.count();
        s.sum_ns_ = h.sum_ns();
        s.min_ns_ = h.count() ? h.min_ns() : UINT64_MAX;
        s.max_ns_ = h.max_ns();
        h.for_each_nonzero([&](uint16_t idx, uint64_t cnt) {
            s.bins_.emplace_back(idx, cnt);
        });
        return s;
    }

    void merge_into(LatencyHistogram& dst) const noexcept {
        if (count_ == 0) return;
        LatencyHistogram tmp;
        tmp.set_agg_scalars(count_, sum_ns_, min_ns_, max_ns_);
        for (const auto& kv : bins_) {
            tmp.add_bucket_count(kv.first, kv.second);
        }
        dst.merge(tmp);
    }

    uint64_t count() const noexcept { return count_; }
    double avg_us() const noexcept {
        return count_ ? (static_cast<double>(sum_ns_) / (1000.0 * static_cast<double>(count_))) : 0.0;
    }
    double max_us() const noexcept {
        return count_ ? (static_cast<double>(max_ns_) / 1000.0) : 0.0;
    }
    double percentile_us(double p) const noexcept {
        if (count_ == 0) return 0.0;
        const uint64_t target = std::max<uint64_t>(
            1, static_cast<uint64_t>(std::ceil(p * static_cast<double>(count_))));
        uint64_t acc = 0;
        for (const auto& kv : bins_) {
            acc += kv.second;
            if (acc >= target) {
                const double us = LatencyHistogram::bucket_upper_us(kv.first);
                const double mx = max_us();
                return (us > mx) ? mx : us;
            }
        }
        return max_us();
    }

    void write_compact(std::ostream& os) const {
        os << count_ << " " << sum_ns_ << " " << (count_ ? min_ns_ : 0ULL) << " " << max_ns_;
        for (const auto& kv : bins_) {
            os << " " << kv.first << ":" << kv.second;
        }
    }

    void read_compact(std::istream& is) {
        clear();
        uint64_t cnt = 0, sum = 0, mn = 0, mx = 0;
        if (!(is >> cnt >> sum >> mn >> mx)) return;
        count_  = cnt;
        sum_ns_ = sum;
        min_ns_ = cnt ? mn : UINT64_MAX;
        max_ns_ = mx;
        std::string tok;
        while (is >> tok) {
            const size_t pos = tok.find(':');
            if (pos == std::string::npos) continue;
            const uint16_t idx = static_cast<uint16_t>(std::stoul(tok.substr(0, pos)));
            const uint64_t v   = std::stoull(tok.substr(pos + 1));
            if (idx < LatencyHistogram::kNumBuckets && v > 0) {
                bins_.emplace_back(idx, v);
            }
        }
    }

private:
    std::vector<std::pair<uint16_t, uint64_t>> bins_;
    uint64_t count_  = 0;
    uint64_t sum_ns_ = 0;
    uint64_t min_ns_ = UINT64_MAX;
    uint64_t max_ns_ = 0;
};

// ============================================================================
// SHM 토픽별 IPC 포트 관리 테이블 + 기동/스테이지 완료 Barrier / 종료 신호
// ============================================================================
constexpr uint32_t PEER_REG_MAGIC    = 0x50524534u; // "PRE4"
constexpr uint32_t MAX_TOPICS_IN_REG = 64;
constexpr uint32_t MAX_PEERS_PER_TOP = 128;

struct PeerPortRecord {
    uint32_t pid;
    uint16_t port;
    uint16_t active;
};

struct TopicPeerSlot {
    uint64_t       topic_hash;
    uint32_t       in_use;
    uint32_t       reserved;
    PeerPortRecord peers[MAX_PEERS_PER_TOP];
};

struct PeerRegistryShm {
    std::atomic<uint32_t> magic;
    std::atomic<uint32_t> ready_sub_count; // 기동 완료 Barrier 카운터
    std::atomic<uint32_t> stop_all_flag;   // 크로스플랫폼 즉시 정상 종료 플래그
    uint32_t              reserved;
    std::atomic<uint64_t> run_done_count;  // 스테이지/사이클 완료 동기화 Barrier 카운터
#ifndef _WIN32
    pthread_mutex_t       mtx;
#endif
    TopicPeerSlot         topics[MAX_TOPICS_IN_REG];
};

class PeerRegistry {
public:
    ~PeerRegistry() { close(); }

    bool open(int domain_id, bool create_mode) {
        close();
        const size_t sz = sizeof(PeerRegistryShm);
        const std::string name = "shm_test_peer_reg_v5_d" + std::to_string(domain_id);
#ifdef _WIN32
        const std::string wname = "Local\\" + name;
        if (create_mode) {
            hmap_ = ::CreateFileMappingA(INVALID_HANDLE_VALUE, nullptr, PAGE_READWRITE,
                                         0, static_cast<DWORD>(sz), wname.c_str());
        } else {
            hmap_ = ::OpenFileMappingA(FILE_MAP_ALL_ACCESS, FALSE, wname.c_str());
        }
        if (!hmap_) return false;
        ptr_ = static_cast<PeerRegistryShm*>(
            ::MapViewOfFile(hmap_, FILE_MAP_ALL_ACCESS, 0, 0, sz));
        if (!ptr_) { close(); return false; }
#else
        const std::string pname = "/" + name;
        if (create_mode) {
            fd_ = ::shm_open(pname.c_str(), O_CREAT | O_RDWR, 0666);
            if (fd_ < 0) return false;
            struct stat st{};
            if (::fstat(fd_, &st) != 0) { close(); return false; }
            if (st.st_size == 0) {
                if (::ftruncate(fd_, static_cast<off_t>(sz)) != 0) { close(); return false; }
            }
        } else {
            fd_ = ::shm_open(pname.c_str(), O_RDWR, 0666);
            if (fd_ < 0) return false;
        }
        void* p = ::mmap(nullptr, sz, PROT_READ | PROT_WRITE, MAP_SHARED, fd_, 0);
        if (p == MAP_FAILED) { close(); return false; }
        ptr_ = static_cast<PeerRegistryShm*>(p);
#endif
        bool fresh = false;
        if (create_mode) {
            uint32_t m = 0;
            std::memcpy(&m, ptr_, sizeof(m));
            fresh = (m == 0);
            if (fresh) {
                std::memset(static_cast<void*>(ptr_), 0, sz);
                ::new (static_cast<void*>(ptr_)) PeerRegistryShm;
                ptr_->magic.store(0, std::memory_order_relaxed);
                ptr_->ready_sub_count.store(0, std::memory_order_relaxed);
                ptr_->stop_all_flag.store(0, std::memory_order_relaxed);
                ptr_->run_done_count.store(0, std::memory_order_relaxed);
            }
        } else {
            for (int i = 0; i < 500; ++i) {
                if (ptr_->magic.load(std::memory_order_acquire) == PEER_REG_MAGIC) break;
                std::this_thread::sleep_for(std::chrono::milliseconds(10));
            }
            if (ptr_->magic.load(std::memory_order_acquire) != PEER_REG_MAGIC) {
                close();
                return false;
            }
        }
#ifdef _WIN32
        if (!mtx_.init_named("shm_test_peer_reg_v5_mtx_d" + std::to_string(domain_id))) {
            close();
            return false;
        }
#else
        if (!mtx_.init_posix(&ptr_->mtx, fresh)) { close(); return false; }
#endif
        if (fresh) {
            ptr_->magic.store(PEER_REG_MAGIC, std::memory_order_release);
        }
        return true;
    }

    static void unlink_posix(int domain_id) noexcept {
#ifndef _WIN32
        const std::string pname = "/shm_test_peer_reg_v5_d" + std::to_string(domain_id);
        ::shm_unlink(pname.c_str());
#else
        (void)domain_id;
#endif
    }

    void close() noexcept {
        mtx_.close();
#ifdef _WIN32
        if (ptr_)  { ::UnmapViewOfFile(ptr_); ptr_  = nullptr; }
        if (hmap_) { ::CloseHandle(hmap_);    hmap_ = nullptr; }
#else
        if (ptr_)    { ::munmap(ptr_, sizeof(PeerRegistryShm)); ptr_ = nullptr; }
        if (fd_ >= 0){ ::close(fd_); fd_ = -1; }
#endif
    }

    void mark_sub_ready() noexcept {
        if (ptr_) ptr_->ready_sub_count.fetch_add(1, std::memory_order_release);
    }
    uint32_t ready_sub_count() const noexcept {
        return ptr_ ? ptr_->ready_sub_count.load(std::memory_order_acquire) : 0;
    }
    void mark_run_done() noexcept {
        if (ptr_) ptr_->run_done_count.fetch_add(1, std::memory_order_release);
    }
    uint64_t run_done_count() const noexcept {
        return ptr_ ? ptr_->run_done_count.load(std::memory_order_acquire) : 0;
    }
    void request_stop_all() noexcept {
        if (ptr_) ptr_->stop_all_flag.store(1, std::memory_order_release);
    }
    bool is_stop_all_requested() const noexcept {
        return ptr_ && ptr_->stop_all_flag.load(std::memory_order_acquire) != 0;
    }

    std::vector<uint16_t> register_topic_and_get_peers(uint64_t topic_hash,
                                                       uint32_t my_pid,
                                                       uint16_t my_port) {
        std::vector<uint16_t> out;
        if (!ptr_) return out;
        const auto lr = mtx_.lock(2000);
        if (lr != RobustLockResult::ACQUIRED && lr != RobustLockResult::RECOVERED) return out;

        TopicPeerSlot* slot = nullptr;
        for (auto& t : ptr_->topics) {
            if (t.in_use && t.topic_hash == topic_hash) { slot = &t; break; }
        }
        if (!slot) {
            for (auto& t : ptr_->topics) {
                if (!t.in_use) {
                    t.in_use     = 1;
                    t.topic_hash = topic_hash;
                    std::memset(t.peers, 0, sizeof(t.peers));
                    slot = &t;
                    break;
                }
            }
        }
        if (slot) {
            int free_idx = -1;
            bool exists = false;
            for (int i = 0; i < static_cast<int>(MAX_PEERS_PER_TOP); ++i) {
                auto& p = slot->peers[i];
                if (p.active) {
                    if (!is_pid_alive(p.pid)) {
                        p.active = 0; p.pid = 0; p.port = 0;
                        if (free_idx < 0) free_idx = i;
                        continue;
                    }
                    if (p.port == my_port) {
                        p.pid  = my_pid;
                        exists = true;
                    } else {
                        out.push_back(p.port);
                    }
                } else if (free_idx < 0) {
                    free_idx = i;
                }
            }
            if (!exists && free_idx >= 0) {
                slot->peers[free_idx].pid    = my_pid;
                slot->peers[free_idx].port   = my_port;
                slot->peers[free_idx].active = 1;
            }
        }
        mtx_.unlock();
        return out;
    }

    void unregister_port(uint64_t topic_hash, uint16_t my_port) noexcept {
        if (!ptr_) return;
        const auto lr = mtx_.lock(500);
        if (lr != RobustLockResult::ACQUIRED && lr != RobustLockResult::RECOVERED) return;
        for (auto& t : ptr_->topics) {
            if (t.in_use && t.topic_hash == topic_hash) {
                for (auto& p : t.peers) {
                    if (p.active && p.port == my_port) {
                        p.active = 0; p.pid = 0; p.port = 0;
                    }
                }
            }
        }
        mtx_.unlock();
    }

    std::vector<uint16_t> snapshot_active_peers(uint64_t topic_hash, uint16_t exclude_port) {
        std::vector<uint16_t> out;
        if (!ptr_) return out;
        const auto lr = mtx_.lock(2000);
        if (lr != RobustLockResult::ACQUIRED && lr != RobustLockResult::RECOVERED) return out;
        for (auto& t : ptr_->topics) {
            if (t.in_use && t.topic_hash == topic_hash) {
                for (auto& p : t.peers) {
                    if (p.active && is_pid_alive(p.pid) && p.port != exclude_port) {
                        out.push_back(p.port);
                    }
                }
                break;
            }
        }
        mtx_.unlock();
        return out;
    }

    std::vector<uint16_t> snapshot_all_active_ports() {
        std::vector<uint16_t> out;
        if (!ptr_) return out;
        const auto lr = mtx_.lock(1000);
        if (lr != RobustLockResult::ACQUIRED && lr != RobustLockResult::RECOVERED) return out;
        std::set<uint16_t> uniq;
        for (auto& t : ptr_->topics) {
            if (!t.in_use) continue;
            for (auto& p : t.peers) {
                if (p.active && is_pid_alive(p.pid) && p.port != 0) {
                    uniq.insert(p.port);
                }
            }
        }
        mtx_.unlock();
        out.assign(uniq.begin(), uniq.end());
        return out;
    }

private:
    PeerRegistryShm* ptr_ = nullptr;
    ShmRobustMutex   mtx_;
#ifdef _WIN32
    HANDLE hmap_ = nullptr;
#else
    int fd_ = -1;
#endif
};

// ============================================================================
// 시험 패킷 프로토콜 및 경량/정밀 체크섬
// ============================================================================
constexpr uint32_t TEST_PKT_MAGIC = 0x54504B32u; // "TPK2"

enum class TestMsgType : uint32_t {
    DATA                = 1,
    TOPIC_CREATE_NOTICE = 2,
    RUN_START           = 3,
    RUN_END             = 4,
    STOP_NODE           = 5
};

enum class VerifyMode : uint8_t {
    FAST64 = 0, // 64-bit 워드 XOR+회전 누적 (~15ns/1400B, 100% 비트 손상 탐지)
    FNV    = 1, // 바이트 단위 FNV-1a
    NONE   = 2  // 체크섬 생략
};

#pragma pack(push, 1)
struct TestPacketHeader {
    uint32_t magic;
    uint32_t msg_type;
    uint32_t run_id;
    uint32_t sender_pid;
    uint16_t sender_port;
    uint8_t  verify_mode;
    uint8_t  reserved;
    uint32_t msg_size;
    uint32_t expected_count;
    uint64_t topic_hash;
    uint64_t seq;
    uint64_t send_ts_ns;
    uint64_t checksum;
};
#pragma pack(pop)
static_assert(sizeof(TestPacketHeader) == 60, "TestPacketHeader size check");

inline uint64_t calc_checksum_fast64(const uint8_t* data, size_t len, uint64_t seed) noexcept {
    uint64_t h = 0x9E3779B97F4A7C15ULL ^ seed ^ (static_cast<uint64_t>(len) << 32);
    const size_t words = len >> 3;
    for (size_t i = 0; i < words; ++i) {
        uint64_t w = 0;
        std::memcpy(&w, data + (i << 3), 8);
        h ^= w + 0x9E3779B97F4A7C15ULL + (h << 6) + (h >> 2);
    }
    const size_t tail = len & 7u;
    if (tail > 0) {
        uint64_t w = 0;
        std::memcpy(&w, data + (words << 3), tail);
        h ^= w + 0x9E3779B97F4A7C15ULL + (h << 6) + (h >> 2);
    }
    return h;
}

inline uint64_t calc_checksum_fnv(const uint8_t* data, size_t len, uint64_t seed) noexcept {
    uint64_t h = 14695981039346656037ULL ^ seed;
    for (size_t i = 0; i < len; ++i) {
        h ^= data[i];
        h *= 1099511628211ULL;
    }
    return h;
}

inline uint64_t calc_payload_checksum(const uint8_t* data, size_t len,
                                      uint64_t seed, VerifyMode mode) noexcept {
    if (mode == VerifyMode::NONE)   return seed;
    if (mode == VerifyMode::FAST64) return calc_checksum_fast64(data, len, seed);
    return calc_checksum_fnv(data, len, seed);
}

// ============================================================================
// Run 통계 구조체 (수신 스레드 무락 집계 + 1초 창 드리프트 + Cold Wake-up)
// ============================================================================
struct LatencySummary {
    uint32_t run_id           = 0;
    uint32_t msg_size         = 0;
    uint32_t expected_count   = 0;
    uint64_t received_count   = 0;
    uint64_t loss_count       = 0;
    uint64_t dup_count        = 0;
    uint64_t corrupt_count    = 0;
    uint64_t self_echo_count  = 0;
    uint64_t overrun_events   = 0;
    uint64_t overrun_skipped  = 0;
    uint64_t first_recv_ns    = 0;
    uint64_t last_recv_ns     = 0;
    uint64_t cold_wake_ns     = 0;     // seq==1 수신 지연 (1초 휴지 후 기상 지연)
    uint64_t run_cpu_us       = 0;     // 이 Run 구간 중 소비된 CPU (us)
    uint64_t rest_cpu_us      = 0;     // 직전 Run 종료 ~ 이 Run 시작 사이 휴지 CPU (us)
    uint64_t pss_kb           = 0;     // Run 종료 시점 PSS (메모리 드리프트 추적)
    double   p99_1s_min_us    = 0.0;   // 1초 창 P99 최솟값
    double   p99_1s_max_us    = 0.0;   // 1초 창 P99 최댓값
    double   throughput_mps   = 0.0;
    SparseHistogram hist;
};

struct RunTracker {
    uint32_t run_id           = 0;
    uint32_t msg_size         = 0;
    uint32_t expected_count   = 0;
    uint64_t first_recv_ns    = 0;
    uint64_t last_recv_ns     = 0;
    uint64_t cold_wake_ns     = 0;
    uint64_t start_cpu_us     = 0;
    uint64_t rest_cpu_us      = 0;
    uint64_t received         = 0;
    uint64_t corrupt          = 0;
    uint64_t dups             = 0;
    uint64_t gaps             = 0;
    uint64_t overrun_ev_base  = 0;
    uint64_t overrun_sk_base  = 0;
    uint32_t last_pub_pid     = 0;
    uint64_t last_pub_seq     = 0;
    std::map<uint32_t, uint64_t> extra_pub_seqs;
    LatencyHistogram hist;
    uint64_t         win_start_ns  = 0;
    LatencyHistogram win_hist;
    double           p99_1s_min_us = 1e18;
    double           p99_1s_max_us = 0.0;
    bool             has_1s_win    = false;
    bool             finalized     = false;

    void flush_1s_window_if_needed(uint64_t now_ns, bool force) noexcept {
        if (win_start_ns == 0) {
            win_start_ns = now_ns;
            return;
        }
        if (force || (now_ns > win_start_ns && (now_ns - win_start_ns) >= 1000000000ULL)) {
            if (win_hist.count() > 0) {
                const double p99 = win_hist.percentile_us(0.99);
                if (p99 < p99_1s_min_us) p99_1s_min_us = p99;
                if (p99 > p99_1s_max_us) p99_1s_max_us = p99;
                has_1s_win = true;
                win_hist.clear();
            }
            win_start_ns = now_ns;
        }
    }

    LatencySummary finalize(uint64_t cur_ov_ev, uint64_t cur_ov_sk,
                            uint64_t self_echoes, const ProcResourceUsage& res) {
        flush_1s_window_if_needed(last_recv_ns, /*force=*/true);
        LatencySummary s;
        s.run_id          = run_id;
        s.msg_size        = msg_size;
        s.expected_count  = expected_count;
        s.received_count  = received;
        s.corrupt_count   = corrupt;
        s.dup_count       = dups;
        s.self_echo_count = self_echoes;
        s.overrun_events  = (cur_ov_ev >= overrun_ev_base) ? (cur_ov_ev - overrun_ev_base) : 0;
        s.overrun_skipped = (cur_ov_sk >= overrun_sk_base) ? (cur_ov_sk - overrun_sk_base) : 0;
        s.first_recv_ns   = first_recv_ns;
        s.last_recv_ns    = last_recv_ns;
        s.cold_wake_ns    = cold_wake_ns;
        s.run_cpu_us      = (res.cpu_us >= start_cpu_us) ? (res.cpu_us - start_cpu_us) : 0;
        s.rest_cpu_us     = rest_cpu_us;
        s.pss_kb          = res.pss_kb;
        s.p99_1s_min_us   = has_1s_win ? p99_1s_min_us : 0.0;
        s.p99_1s_max_us   = has_1s_win ? p99_1s_max_us : 0.0;
        if (expected_count > 0) {
            s.loss_count = (expected_count > received) ? (expected_count - received) : 0;
        } else {
            s.loss_count = gaps;
        }
        if (received > 1 && last_recv_ns > first_recv_ns) {
            const double sec = static_cast<double>(last_recv_ns - first_recv_ns) / 1e9;
            s.throughput_mps = static_cast<double>(received) / sec;
        }
        s.hist = SparseHistogram::from_dense(hist);
        finalized = true;
        return s;
    }
};

// ============================================================================
// 단일 IPC 테스트 노드 (Host / Pub / Sub / PubSub 공용, SHM / UDP 2채널 지원)
// ============================================================================
struct NodeOptions {
    bool       sync_route            = false;
    uint32_t   writer_lock_wait_us   = IpcRingBridge::kDefaultSyncWriterWaitUs;
    uint32_t   send_retry_limit      = 0;
    uint32_t   send_retry_budget_us  = 50000;
    int        domain_id             = 77;
    std::string topic_name           = "SensorPoseTopic";
    bool       is_host               = false;
    bool       use_shm_ring          = true;
    bool       verbose               = false;
    bool       mark_ready_as_sub     = false;
    bool       signal_run_done       = false;
    uint32_t   coalesce_us           = 1000;
    size_t     coalesce_min_peers    = 16;
    uint32_t   idle_poll_ms          = 500;
    uint32_t   stall_ms              = 0;
    uint32_t   stall_after           = 500;
    BackpressureConfig bp_cfg{};
};

class TestIpcNode {
public:
    explicit TestIpcNode(NodeOptions opt)
        : opt_(std::move(opt)),
          topic_hash_(hash_topic(opt_.topic_name)),
          my_pid_(current_pid()),
          route_(topic_hash_, opt_.use_shm_ring ? TopicTransport::Ring : TopicTransport::Udp,
                 SyncSendPolicy{opt_.writer_lock_wait_us}) {}

    ~TestIpcNode() { stop(); }

    bool start() {
        sock_ = ::socket(AF_INET, SOCK_DGRAM, IPPROTO_UDP);
        if (sock_ == SHM_INVALID_NATIVE_SOCKET) return false;
        configure_udp_socket_for_doorbell(sock_, opt_.idle_poll_ms);
        last_timeout_ms_ = opt_.idle_poll_ms;
        if (opt_.sync_route) {
#ifdef _WIN32
            u_long mode = 1;
            if (::ioctlsocket(sock_, FIONBIO, &mode) != 0) {
#else
            const int flags = ::fcntl(sock_, F_GETFL, 0);
            if (flags < 0 || ::fcntl(sock_, F_SETFL, flags | O_NONBLOCK) != 0) {
#endif
                close_sock();
                return false;
            }
        }

        sockaddr_in addr{};
        addr.sin_family      = AF_INET;
        addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        addr.sin_port        = htons(0);
        if (::bind(sock_, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0) {
            close_sock();
            return false;
        }
        sockaddr_in bound{};
#ifdef _WIN32
        int alen = sizeof(bound);
#else
        socklen_t alen = sizeof(bound);
#endif
        if (::getsockname(sock_, reinterpret_cast<sockaddr*>(&bound), &alen) == 0) {
            my_port_ = ntohs(bound.sin_port);
        }

        patch_.setBackpressureConfig(opt_.bp_cfg);
        patch_.setIdlePollTimeoutMs(opt_.idle_poll_ms);
        if (opt_.is_host || opt_.use_shm_ring) {
            if (!patch_.start(opt_.domain_id, my_port_, opt_.is_host, /*attachWaitMs=*/5000)) {
                close_sock();
                return false;
            }
            if (opt_.coalesce_us > 0) {
                ShmNativeSocket sock_copy = sock_;
                patch_.enableDoorbellCoalescing(
                    opt_.coalesce_us, opt_.coalesce_min_peers,
                    [sock_copy](uint16_t port, uint8_t byte) noexcept -> bool {
                        return send_udp_loopback_raw(sock_copy, port, &byte, 1);
                    });
            }
        }

        if (!peer_reg_.open(opt_.domain_id, opt_.is_host)) {
            patch_.stop();
            close_sock();
            return false;
        }

        auto existing_ports = peer_reg_.register_topic_and_get_peers(topic_hash_, my_pid_, my_port_);
        {
            std::lock_guard<std::mutex> lk(peers_mtx_);
            peers_.clear();
            peers_.reserve(existing_ports.size() + 8);
            for (uint16_t p : existing_ports) {
                if (p != 0 && p != my_port_) {
                    add_peer_locked(p);
                }
            }
        }

        TestPacketHeader notice{};
        notice.magic       = TEST_PKT_MAGIC;
        notice.msg_type    = static_cast<uint32_t>(TestMsgType::TOPIC_CREATE_NOTICE);
        notice.sender_pid  = my_pid_;
        notice.sender_port = my_port_;
        notice.topic_hash  = topic_hash_;
        for (uint16_t p : existing_ports) {
            if (p != 0 && p != my_port_) {
                send_udp_loopback_raw(sock_, p, &notice, sizeof(notice));
            }
        }

        running_.store(true, std::memory_order_release);
        recv_thread_ = std::thread(&TestIpcNode::recv_loop, this);

        if (opt_.mark_ready_as_sub) {
            peer_reg_.mark_sub_ready();
        }
        return true;
    }

    void stop() {
        if (running_.exchange(false, std::memory_order_acq_rel)) {
            const uint8_t b = DOORBELL_BYTE;
            send_udp_loopback_raw(sock_, my_port_, &b, 1);
            if (recv_thread_.joinable()) recv_thread_.join();
        }
        peer_reg_.unregister_port(topic_hash_, my_port_);
        patch_.stop();
        peer_reg_.close();
        close_sock();
    }

    uint64_t send_failures()            const noexcept { return send_failures_; }
    uint64_t send_retries()             const noexcept { return send_retries_; }
    uint64_t retry_success()            const noexcept { return retry_success_; }
    uint64_t retry_fail()               const noexcept { return retry_fail_; }
    uint64_t late_after_finalize()      const noexcept { return late_after_finalize_.load(std::memory_order_relaxed); }
    uint64_t late_dup_after_finalize()  const noexcept { return late_dup_after_finalize_.load(std::memory_order_relaxed); }
    uint64_t recovered_notifications()  const noexcept { return patch_.recoveredNotifications(); }
    double   doorbell_delay_avg_us()    const noexcept { return patch_.doorbellDelayAvgUs(); }
    double   doorbell_delay_p99_us()    const noexcept { return patch_.doorbellDelayP99Us(); }
    double   doorbell_delay_max_us()    const noexcept { return patch_.doorbellDelayMaxUs(); }
    const LatencyHistogram& send_latency() const noexcept { return send_latency_; }

    bool publish_packet(const void* data, size_t len, bool is_control) {
        if (opt_.sync_route) {
            const uint64_t start_ns = steady_now_ns();
            auto udp = [this](uint16_t port, const void* buf, size_t size) noexcept {
                return send_udp_loopback_raw(sock_, port, buf, size);
            };
            auto result = route_.trySendStoredPacket(patch_, data, len, is_control, udp);
            bool did_retry = false;
            for (uint32_t attempt = 0;
                 !result.complete() && result.retryable() && attempt < opt_.send_retry_limit &&
                 (steady_now_ns() - start_ns) < static_cast<uint64_t>(opt_.send_retry_budget_us) * 1000ULL;
                 ++attempt) {
                did_retry = true;
                ++send_retries_;
                if (result.status == SendStatus::Backpressure) {
                    std::this_thread::sleep_for(std::chrono::microseconds(200));
                } else {
                    std::this_thread::yield();
                }
                result = route_.trySendStoredPacket(patch_, data, len, is_control, udp);
            }
            if (!is_control) send_latency_.record_ns(steady_now_ns() - start_ns);
            if (!result.complete()) {
                ++send_failures_;
                if (did_retry) ++retry_fail_;
                return false;
            }
            if (did_retry) ++retry_success_;
            if (!is_control && !opt_.use_shm_ring)
                udp_data_published_.fetch_add(1, std::memory_order_relaxed);
            return true;
        }
        std::lock_guard<std::mutex> lk(peers_mtx_);
        if (is_control || !opt_.use_shm_ring) {
            for (const auto& peer : peers_) {
                if (peer.udp_port != 0 && peer.udp_port != my_port_) {
                    send_udp_loopback_raw(sock_, peer.udp_port, data, len);
                }
            }
            if (!is_control) {
                udp_data_published_.fetch_add(1, std::memory_order_relaxed);
            }
            return true;
        }
        auto notifyDoorbell = [this](uint16_t port, uint8_t byte) noexcept -> bool {
            return send_udp_loopback_raw(sock_, port, &byte, 1);
        };
        return patch_.trySendStoredPacket(topic_hash_, data, len, /*control=*/false,
                                          peers_, notifyDoorbell);
    }

    void refresh_peers_from_shm() {
        auto active_ports = peer_reg_.snapshot_active_peers(topic_hash_, my_port_);
        std::lock_guard<std::mutex> lk(peers_mtx_);
        for (uint16_t p : active_ports) add_peer_locked(p);
    }

    uint64_t current_run_done_count() const noexcept { return peer_reg_.run_done_count(); }

    bool is_stop_signaled() const noexcept {
        return stop_requested_.load(std::memory_order_acquire) ||
               peer_reg_.is_stop_all_requested();
    }

    uint16_t port()       const noexcept { return my_port_; }
    uint32_t pid()        const noexcept { return my_pid_; }
    uint64_t topic_hash() const noexcept { return topic_hash_; }

    uint64_t published_count()    const noexcept {
        return opt_.use_shm_ring ? patch_.publishedCount() : udp_data_published_.load(std::memory_order_relaxed);
    }
    uint64_t doorbell_count()     const noexcept { return patch_.doorbellSentCount(); }
    uint64_t overrun_events()     const noexcept { return patch_.overrunCount(); }
    uint64_t overrun_skipped()    const noexcept { return patch_.overrunSkippedMsgs(); }
    uint64_t backpressure_waits() const noexcept { return patch_.backpressureWaits(); }
    uint64_t max_ring_occupancy() const noexcept { return patch_.maxRingOccupancy(); }
    uint64_t total_received()     const noexcept { return total_received_.load(std::memory_order_relaxed); }
    uint64_t total_corrupt()      const noexcept { return total_corrupt_.load(std::memory_order_relaxed); }
    uint64_t total_self_echo()    const noexcept { return total_self_echo_.load(std::memory_order_relaxed); }
    uint32_t finalized_runs()     const noexcept { return finalized_run_cnt_.load(std::memory_order_acquire); }

    size_t peer_count() {
        std::lock_guard<std::mutex> lk(peers_mtx_);
        return opt_.sync_route ? route_.size() : peers_.size();
    }

    size_t distinct_publishers_seen() const noexcept { return seen_publishers_.size(); }

    std::vector<LatencySummary> collect_summaries_after_stop(bool finalize_open_runs = true) {
        std::vector<LatencySummary> res = finalized_summaries_;
        if (finalize_open_runs) {
            const auto cur_res = get_self_resource_usage();
            for (auto& kv : active_runs_) {
                if (!kv.second.finalized && kv.second.received > 0) {
                    res.push_back(kv.second.finalize(
                        patch_.overrunCount(),
                        patch_.overrunSkippedMsgs(),
                        total_self_echo_.load(std::memory_order_relaxed),
                        cur_res));
                }
            }
        }
        return res;
    }

private:
    void add_peer_locked(uint16_t port) {
        if (port == 0 || port == my_port_) return;
        if (opt_.sync_route) {
            route_.registerPeer(patch_, port, opt_.use_shm_ring);
            return;
        }
        for (auto& e : peers_) {
            if (e.udp_port == port) {
                e.slot_ref   = patch_.makePeerEntry(port).slot_ref;
                e.miss_count = 0;
                return;
            }
        }
        peers_.push_back(patch_.makePeerEntry(port));
    }

    void handle_packet(const uint8_t* data, size_t len, bool from_ring) {
        if (len < sizeof(TestPacketHeader)) return;
        TestPacketHeader hdr{};
        std::memcpy(&hdr, data, sizeof(hdr));
        if (hdr.magic != TEST_PKT_MAGIC) return;

        const auto type = static_cast<TestMsgType>(hdr.msg_type);
        if (type == TestMsgType::TOPIC_CREATE_NOTICE) {
            if (hdr.topic_hash == topic_hash_ && hdr.sender_port != my_port_) {
                std::lock_guard<std::mutex> lk(peers_mtx_);
                add_peer_locked(hdr.sender_port);
            }
            return;
        }
        if (type == TestMsgType::STOP_NODE) {
            stop_requested_.store(true, std::memory_order_release);
            return;
        }
        if (hdr.topic_hash != topic_hash_) return;

        if (type == TestMsgType::RUN_START) {
            if (finalized_run_ids_.count(hdr.run_id)) return;
            auto& rt = active_runs_[hdr.run_id];
            if (!rt.finalized && rt.received == 0 && rt.start_cpu_us == 0) {
                const auto cur_res = get_self_resource_usage();
                rt.run_id          = hdr.run_id;
                rt.msg_size        = hdr.msg_size;
                rt.expected_count  = hdr.expected_count;
                rt.overrun_ev_base = patch_.overrunCount();
                rt.overrun_sk_base = patch_.overrunSkippedMsgs();
                rt.start_cpu_us    = cur_res.cpu_us;
                if (has_prev_run_end_cpu_) {
                    rt.rest_cpu_us = (cur_res.cpu_us >= prev_run_end_cpu_us_)
                                         ? (cur_res.cpu_us - prev_run_end_cpu_us_) : 0;
                }
            }
            return;
        }
        if (type == TestMsgType::RUN_END) {
            if (finalized_run_ids_.count(hdr.run_id)) return;
            auto& rt = active_runs_[hdr.run_id];
            if (opt_.use_shm_ring && !from_ring && patch_.overrunCount() == rt.overrun_ev_base) {
                const uint64_t now_ns = steady_now_ns();
                const bool idle_enough = (rt.last_recv_ns > 0 && now_ns > rt.last_recv_ns &&
                                         (now_ns - rt.last_recv_ns) >= 2000000000ULL);
                const bool done_all    = (hdr.expected_count > 0 && rt.received >= hdr.expected_count);
                if (!idle_enough && !done_all) return;
            }
            if (!rt.finalized) {
                rt.run_id = hdr.run_id;
                if (rt.msg_size == 0)       rt.msg_size       = hdr.msg_size;
                if (hdr.expected_count > 0) rt.expected_count = hdr.expected_count;
                const auto cur_res = get_self_resource_usage();
                prev_run_end_cpu_us_  = cur_res.cpu_us;
                has_prev_run_end_cpu_ = true;

                LatencySummary sum = rt.finalize(
                    patch_.overrunCount(),
                    patch_.overrunSkippedMsgs(),
                    total_self_echo_.load(std::memory_order_relaxed),
                    cur_res);
                finalized_summaries_.push_back(std::move(sum));
                finalized_run_ids_.insert(hdr.run_id);
                auto& fseq = finalized_max_seq_[hdr.run_id];
                if (rt.last_pub_pid != 0) fseq[rt.last_pub_pid] = rt.last_pub_seq;
                for (const auto& kv : rt.extra_pub_seqs) fseq[kv.first] = kv.second;
                if (cached_run_id_ == hdr.run_id) {
                    cached_run_id_  = 0;
                    cached_run_ptr_ = nullptr;
                }
                active_runs_.erase(hdr.run_id);
                finalized_run_cnt_.fetch_add(1, std::memory_order_release);
                if (opt_.signal_run_done) {
                    peer_reg_.mark_run_done();
                }

                if (opt_.verbose) {
                    const auto& lsum = finalized_summaries_.back();
                    std::cout << "[SUB pid=" << my_pid_ << " port=" << my_port_
                              << "] run=" << lsum.run_id
                              << " size=" << lsum.msg_size << "B"
                              << " recv=" << lsum.received_count << "/" << lsum.expected_count
                              << " loss=" << lsum.loss_count
                              << " corrupt=" << lsum.corrupt_count
                              << " ov=" << lsum.overrun_events << "(" << lsum.overrun_skipped << ")"
                              << " lat(us) avg=" << std::fixed << std::setprecision(1) << lsum.hist.avg_us()
                              << " p99=" << lsum.hist.percentile_us(0.99)
                              << " max=" << lsum.hist.max_us() << "\n"
                              << std::flush;
                }
            }
            return;
        }
        if (type == TestMsgType::DATA) {
            const uint64_t now_ns = steady_now_ns();
            if (hdr.sender_pid == my_pid_ && hdr.sender_port == my_port_) {
                total_self_echo_.fetch_add(1, std::memory_order_relaxed);
                return;
            }
            if (hdr.run_id == 0) {
                return;
            }
            if (finalized_run_ids_.count(hdr.run_id)) {
                const size_t body_len = len - sizeof(TestPacketHeader);
                const auto vmode = static_cast<VerifyMode>(hdr.verify_mode);
                const uint64_t expect_csum = calc_payload_checksum(
                    data + sizeof(TestPacketHeader), body_len,
                    hdr.seq ^ (static_cast<uint64_t>(hdr.sender_pid) << 32) ^ hdr.run_id, vmode);
                if ((len != hdr.msg_size) || (expect_csum != hdr.checksum)) {
                    total_corrupt_.fetch_add(1, std::memory_order_relaxed);
                }
                bool is_dup = false;
                auto rit = finalized_max_seq_.find(hdr.run_id);
                if (rit != finalized_max_seq_.end()) {
                    auto pit = rit->second.find(hdr.sender_pid);
                    if (pit != rit->second.end() && hdr.seq <= pit->second) {
                        is_dup = true;
                    }
                }
                if (is_dup) late_dup_after_finalize_.fetch_add(1, std::memory_order_relaxed);
                else        late_after_finalize_.fetch_add(1, std::memory_order_relaxed);
                return;
            }

            const size_t body_len = len - sizeof(TestPacketHeader);
            const auto vmode = static_cast<VerifyMode>(hdr.verify_mode);
            const uint64_t expect_csum = calc_payload_checksum(
                data + sizeof(TestPacketHeader), body_len,
                hdr.seq ^ (static_cast<uint64_t>(hdr.sender_pid) << 32) ^ hdr.run_id, vmode);
            const bool bad = (len != hdr.msg_size) || (expect_csum != hdr.checksum);
            if (bad) total_corrupt_.fetch_add(1, std::memory_order_relaxed);
            total_received_.fetch_add(1, std::memory_order_relaxed);

            seen_publishers_.insert(hdr.sender_pid);

            RunTracker* rt = (cached_run_ptr_ && cached_run_id_ == hdr.run_id)
                ? cached_run_ptr_ : nullptr;
            if (!rt) {
                rt              = &active_runs_[hdr.run_id];
                cached_run_id_  = hdr.run_id;
                cached_run_ptr_ = rt;
                if (rt->start_cpu_us == 0) {
                    const auto cur_res = get_self_resource_usage();
                    rt->start_cpu_us    = cur_res.cpu_us;
                    rt->overrun_ev_base = patch_.overrunCount();
                    rt->overrun_sk_base = patch_.overrunSkippedMsgs();
                }
            }
            if (rt->run_id == 0 && hdr.run_id != 0) rt->run_id = hdr.run_id;
            if (rt->msg_size == 0)       rt->msg_size       = hdr.msg_size;
            if (rt->expected_count == 0) rt->expected_count = hdr.expected_count;
            if (rt->first_recv_ns == 0)  rt->first_recv_ns  = now_ns;
            rt->last_recv_ns = now_ns;
            ++rt->received;
            if (bad) ++rt->corrupt;

            if (rt->last_pub_pid == 0 || rt->last_pub_pid == hdr.sender_pid) {
                if (rt->last_pub_pid == hdr.sender_pid) {
                    if (hdr.seq <= rt->last_pub_seq) ++rt->dups;
                    else if (hdr.seq > rt->last_pub_seq + 1) rt->gaps += (hdr.seq - rt->last_pub_seq - 1);
                }
                rt->last_pub_pid = hdr.sender_pid;
                if (hdr.seq > rt->last_pub_seq) rt->last_pub_seq = hdr.seq;
            } else {
                auto it = rt->extra_pub_seqs.find(hdr.sender_pid);
                if (it != rt->extra_pub_seqs.end()) {
                    if (hdr.seq <= it->second) ++rt->dups;
                    else if (hdr.seq > it->second + 1) rt->gaps += (hdr.seq - it->second - 1);
                    if (hdr.seq > it->second) it->second = hdr.seq;
                } else {
                    rt->extra_pub_seqs[hdr.sender_pid] = hdr.seq;
                }
            }

            if (now_ns >= hdr.send_ts_ns) {
                const uint64_t lat_ns = now_ns - hdr.send_ts_ns;
                if (hdr.seq == 1 && rt->cold_wake_ns == 0) {
                    rt->cold_wake_ns = lat_ns;
                }
                rt->hist.record_ns(lat_ns);
                rt->win_hist.record_ns(lat_ns);
                if ((rt->received & 63ULL) == 0) {
                    rt->flush_1s_window_if_needed(now_ns, /*force=*/false);
                }
            }

            if (opt_.stall_ms > 0 && !stall_injected_ && rt->received == opt_.stall_after) {
                stall_injected_ = true;
                std::this_thread::sleep_for(std::chrono::milliseconds(opt_.stall_ms));
            }
        }
    }

    void poll_udp_impl(uint32_t timeout_ms, std::vector<uint8_t>& udp_buf) {
        if (timeout_ms > 0) {
            if (opt_.sync_route) {
#ifdef _WIN32
                fd_set reads;
                FD_ZERO(&reads);
                FD_SET(sock_, &reads);
                timeval tv{static_cast<long>(timeout_ms / 1000),
                           static_cast<long>((timeout_ms % 1000) * 1000)};
                if (::select(0, &reads, nullptr, nullptr, &tv) <= 0) return;
#else
                pollfd input{sock_, POLLIN, 0};
                if (::poll(&input, 1, static_cast<int>(timeout_ms)) <= 0) return;
#endif
            } else if (last_timeout_ms_ != timeout_ms) {
                configure_udp_socket_for_doorbell(sock_, timeout_ms);
                last_timeout_ms_ = timeout_ms;
            }
            const int n = static_cast<int>(::recvfrom(
                sock_, reinterpret_cast<char*>(udp_buf.data()),
                static_cast<int>(udp_buf.size()), 0, nullptr, nullptr));
            if (n > 0 && !IpcRingBridge::isDoorbell(udp_buf.data(), static_cast<size_t>(n))) {
                handle_packet(udp_buf.data(), static_cast<size_t>(n), false);
            }
        }
        for (int iter = 0; iter < 64; ++iter) {
#ifdef _WIN32
            u_long avail = 0;
            if (::ioctlsocket(sock_, FIONREAD, &avail) != 0 || avail == 0) break;
#else
            pollfd pfd{};
            pfd.fd     = sock_;
            pfd.events = POLLIN;
            if (::poll(&pfd, 1, 0) <= 0) break;
#endif
            const int n = static_cast<int>(::recvfrom(
                sock_, reinterpret_cast<char*>(udp_buf.data()),
                static_cast<int>(udp_buf.size()), 0, nullptr, nullptr));
            if (n <= 0) break;
            if (!IpcRingBridge::isDoorbell(udp_buf.data(), static_cast<size_t>(n))) {
                handle_packet(udp_buf.data(), static_cast<size_t>(n), false);
            }
        }
    }

    void recv_loop() {
        std::vector<uint8_t> udp_buf(4096);
        auto filter = [this](uint64_t th) noexcept { return route_.acceptsRing(th); };
        auto on_recv = [this](const uint8_t* d, size_t l) { handle_packet(d, l, true); };
        auto on_ov   = []() noexcept {};
        auto on_ref  = [this]() { refresh_peers_from_shm(); };
        auto on_poll = [this, &udp_buf](uint32_t ms) { poll_udp_impl(ms, udp_buf); };

        while (running_.load(std::memory_order_acquire) &&
               !g_sig_stop.load(std::memory_order_relaxed)) {
            if (opt_.use_shm_ring || opt_.is_host) {
                patch_.receiveOnce(filter, on_recv, on_ov, on_ref, on_poll);
            } else {
                poll_udp_impl(opt_.idle_poll_ms, udp_buf);
            }
        }
    }

    void close_sock() noexcept {
        if (sock_ != SHM_INVALID_NATIVE_SOCKET) {
#ifdef _WIN32
            ::closesocket(sock_);
#else
            ::close(sock_);
#endif
            sock_ = SHM_INVALID_NATIVE_SOCKET;
        }
    }

    NodeOptions     opt_;
    uint64_t        topic_hash_      = 0;
    uint32_t        my_pid_          = 0;
    uint16_t        my_port_         = 0;
    uint32_t        last_timeout_ms_ = 500;
    ShmNativeSocket sock_            = SHM_INVALID_NATIVE_SOCKET;
    IpcRingBridge   patch_;
    SyncTopicRoute  route_;
    uint64_t send_failures_ = 0;
    uint64_t send_retries_  = 0;
    uint64_t retry_success_ = 0;
    uint64_t retry_fail_    = 0;
    LatencyHistogram send_latency_;
    PeerRegistry    peer_reg_;

    std::mutex                 peers_mtx_;
    std::vector<RingPeerEntry> peers_;

    std::atomic<bool>     running_{false};
    std::atomic<bool>     stop_requested_{false};
    std::thread           recv_thread_;

    std::atomic<uint64_t> udp_data_published_{0};
    std::atomic<uint64_t> total_received_{0};
    std::atomic<uint64_t> total_corrupt_{0};
    std::atomic<uint64_t> total_self_echo_{0};
    std::atomic<uint64_t> late_after_finalize_{0};
    std::atomic<uint64_t> late_dup_after_finalize_{0};
    std::atomic<uint32_t> finalized_run_cnt_{0};

    std::set<uint32_t>             seen_publishers_;
    std::set<uint32_t>             finalized_run_ids_;
    std::map<uint32_t, std::map<uint32_t, uint64_t>> finalized_max_seq_;
    std::map<uint32_t, RunTracker> active_runs_;
    uint32_t                       cached_run_id_        = 0;
    RunTracker*                    cached_run_ptr_       = nullptr;
    uint64_t                       prev_run_end_cpu_us_  = 0;
    bool                           has_prev_run_end_cpu_ = false;
    bool                           stall_injected_       = false;
    std::vector<LatencySummary>    finalized_summaries_;
};

// ============================================================================
// 패킷 생성 & 정밀 페이싱 헬퍼
// ============================================================================
void fill_data_packet(std::vector<uint8_t>& buf,
                      uint32_t run_id,
                      uint32_t pid,
                      uint16_t port,
                      uint64_t topic_hash,
                      uint64_t seq,
                      uint32_t msg_size,
                      uint32_t expected_count,
                      VerifyMode vmode) {
    if (msg_size < sizeof(TestPacketHeader)) msg_size = sizeof(TestPacketHeader);
    if (msg_size > MAX_INLINE_PAYLOAD)       msg_size = MAX_INLINE_PAYLOAD;
    buf.resize(msg_size);
    const size_t body_len = msg_size - sizeof(TestPacketHeader);
    if (vmode != VerifyMode::NONE) {
        const uint8_t pat = static_cast<uint8_t>((seq * 31u) & 0xFFu);
        std::memset(buf.data() + sizeof(TestPacketHeader), pat, body_len);
        if (body_len >= 8) {
            std::memcpy(buf.data() + sizeof(TestPacketHeader), &seq, 8);
        }
    }

    TestPacketHeader hdr{};
    hdr.magic          = TEST_PKT_MAGIC;
    hdr.msg_type       = static_cast<uint32_t>(TestMsgType::DATA);
    hdr.run_id         = run_id;
    hdr.sender_pid     = pid;
    hdr.sender_port    = port;
    hdr.verify_mode    = static_cast<uint8_t>(vmode);
    hdr.msg_size       = msg_size;
    hdr.expected_count = expected_count;
    hdr.topic_hash     = topic_hash;
    hdr.seq            = seq;
    hdr.send_ts_ns     = steady_now_ns();
    hdr.checksum       = calc_payload_checksum(
        buf.data() + sizeof(TestPacketHeader), body_len,
        seq ^ (static_cast<uint64_t>(pid) << 32) ^ run_id, vmode);
    std::memcpy(buf.data(), &hdr, sizeof(hdr));
}

// [v3.2] 7k+ msg/s에서 100% 1코어 스핀(yield) 왜곡 제거:
// - target_ns까지 남은 시간이 pace_quantum_us 미만이면 즉시 진행하고,
//   다음 메시지 누적 목표가 pace_quantum_us 이상 앞서면 clock_nanosleep(TIMER_ABSTIME)으로 커널 수면!
inline void pace_until_ns(uint64_t target_ns, uint32_t pace_quantum_us = 200) noexcept {
    const uint64_t now = steady_now_ns();
    if (now >= target_ns) return;
#ifdef _WIN32
    const uint64_t rem = target_ns - now;
    if (pace_quantum_us > 0) {
        // timeBeginPeriod(1) 기준 1.5ms 양자화 수면 -> 다중 Pub 환경 스핀 CPU 0%
        const uint64_t win_quantum_ns =
            std::max<uint64_t>(static_cast<uint64_t>(pace_quantum_us) * 1000ULL, 1500000ULL);
        if (rem < win_quantum_ns) return;
        DWORD sleep_ms = static_cast<DWORD>(rem / 1000000ULL);
        if (sleep_ms > 1) --sleep_ms;
        if (sleep_ms == 0) sleep_ms = 1;
        ::Sleep(sleep_ms);
        return;
    }
    while (!g_sig_stop.load(std::memory_order_relaxed)) {
        const uint64_t cur = steady_now_ns();
        if (cur >= target_ns) break;
        const uint64_t left = target_ns - cur;
        if (left > 2000000ULL) {
            ::Sleep(1);
        } else {
            std::this_thread::yield();
        }
    }
#else
    const uint64_t rem = target_ns - now;
    const uint64_t quantum_ns = static_cast<uint64_t>(pace_quantum_us) * 1000ULL;
    if (quantum_ns > 0 && rem < quantum_ns) {
        return; // 누적 target_ns가 quantum 이상 앞설 때 1회 커널 수면 (스핀 CPU 0%)
    }
    struct timespec ts{};
    ::clock_gettime(CLOCK_MONOTONIC, &ts);
    const uint64_t abs_ns = static_cast<uint64_t>(ts.tv_sec) * 1000000000ULL +
                            static_cast<uint64_t>(ts.tv_nsec) + rem;
    ts.tv_sec  = static_cast<time_t>(abs_ns / 1000000000ULL);
    ts.tv_nsec = static_cast<long>(abs_ns % 1000000000ULL);
    while (!g_sig_stop.load(std::memory_order_relaxed)) {
        const int rc = ::clock_nanosleep(CLOCK_MONOTONIC, TIMER_ABSTIME, &ts, nullptr);
        if (rc == 0 || rc != EINTR) break;
    }
#endif
}

// ============================================================================
// CLI 파싱
// ============================================================================
struct Config {
    int apps=20, hf_topics=1, overlap=1, node_index=-1;
    bool topology_duplex = false;
    int topo_hf_receivers = -1, topo_lf_topics = 4, topo_lf_rate = 5;
    int topo_burst_cycles = 0;
    std::string topo_layout = "balanced";
    bool sync_route = false;
    uint32_t writer_lock_wait_us  = IpcRingBridge::kDefaultSyncWriterWaitUs;
    uint32_t send_retry_limit     = 0;
    uint32_t send_retry_budget_us = 50000;
    std::string role       = "bench";
    int         domain_id  = 77;
    std::string topic      = "SensorPoseTopic";
    std::string channel    = "shm";
    VerifyMode  vmode      = VerifyMode::FAST64;
    std::vector<uint32_t> sizes  = {1400};
    std::vector<uint32_t> counts = {100,1000,3000,5000,7000,10000,15000,20000,25000,30000,40000,50000,60000};
    std::vector<uint32_t> rates  = {100,1000,3000,5000,7000,10000,15000,20000,25000,30000,40000,50000,60000};
    uint32_t    size       = 1400;
    uint32_t    count      = 10000;
    uint32_t    rate       = 0;
    int         subs       = 10;
    int         pubs       = 1;
    bool        pubs_explicit = false;
    int         slow_subs  = 0;
    uint32_t    stall_ms   = 0;
    uint32_t    stall_after= 500;
    int         hf_pubs    = 2;
    int         hf_subs    = 16;
    int         lf_subs    = 4;
    int         idle_subs  = 4;
    int         stage_sec       = 5;
    int         warmup_sec      = 1;
    int         rounds          = 1;
    int         cycles          = 5;
    int         warmup_cycles   = 0;
    int         rest_ms         = 1000;
    uint32_t    strict_max_rate = 25000;
    uint32_t    strict_max_burst= 25000;
    int         duration_s      = 6;
    int         interval_ms     = 300;
    int         warmup_ms       = 120;
    int         expect_runs     = 0;
    int         expect_subs     = 0;
    uint32_t    coalesce_us        = 1000; // Run 50229705310 기반 기본값 2000->1000us (지연/CPU 최적 균형)
    size_t      coalesce_min_peers = 16;
    uint32_t    idle_poll_ms       = 500;
    uint32_t    pace_quantum_us    = 200;  // 0=per-msg sleep, 200=200us 양자화 커널 수면(스핀 0%)
    uint32_t    bp_pct             = 80;
    uint32_t    bp_soft_pct        = 35;   // Run 50229705310 기반 기본값 25->35% (느린 앱 조기 전파 완화)
    uint32_t    bp_soft_grace_ms   = 0;    // 0=stale_grace_ms(300ms) 동일 사용
    bool        bp_enabled         = true;
    bool        mixed_sizes        = false;
    bool        via_async_queue    = false;
    bool        mark_ready         = false;
    bool        signal_run_done    = false;
    bool        suppress_run_ctrl  = false;
    bool        allow_overrun      = false;
    bool        quiet              = false;
    std::string stats_file;
    std::string exe_path;
};

std::vector<uint32_t> parse_csv_u32(const std::string& s) {
    std::vector<uint32_t> out;
    std::stringstream ss(s);
    std::string item;
    while (std::getline(ss, item, ',')) {
        if (!item.empty()) out.push_back(static_cast<uint32_t>(std::stoul(item)));
    }
    return out;
}

std::string join_u32_csv(const std::vector<uint32_t>& v) {
    std::ostringstream oss;
    for (size_t i = 0; i < v.size(); ++i) {
        if (i) oss << ",";
        oss << v[i];
    }
    return oss.str();
}

void print_usage(const char* prog) {
    std::cout
        << "Usage: " << prog << " --role <host|agent|pub|sub|sup|pubsub|bench|mixed|chaos|idle|sustained|burst-cycle> [options]\n"
        << "  --role topology --apps N --hf-topics N --overlap N --pubs N\n"
        << "  --duplex --topo-hf-receivers N --lf-topics N --lf-rate N --topology-layout balanced|hotspot|same|disjoint --topo-burst-cycles N\n"
        << "  --writer-lock-wait-us <us> SyncTopicRoute writer lock wait cap (default: 250, 0=trylock)\n"
        << "  --send-retry-limit <n>     App-level retry attempts for retryable statuses (default: 0)\n"
        << "  --domain <id>              SHM domain id (default: 77)\n"
        << "  --topic <name>             Topic name (default: SensorPoseTopic)\n"
        << "  --channel <shm|udp>        Transport channel for pub/sub (default: shm)\n"
        << "  --verify-mode <fast64|fnv|none> Checksum mode (default: fast64)\n"
        << "  --sizes <csv>              Sweep sizes in bytes (default: 1400)\n"
        << "  --counts <csv>             Sweep/burst-cycle counts (default: 100..60000 13-stage)\n"
        << "  --rates <csv>              Sustained rates msg/s (default: 100..60000 13-stage)\n"
        << "  --size <bytes>             Single/chaos/sustained message size (default: 1400)\n"
        << "  --count <n>                Single pub message count (default: 10000)\n"
        << "  --rate <msg/s>             Target publish rate, 0=max burst (default: 0)\n"
        << "  --subs <n>                 Sub count (default: 10)\n"
        << "  --pubs <n>                 Pub count (bench default: 1, chaos default: 4)\n"
        << "  --slow-subs <n>            Inject stall into last N subs for isolation test\n"
        << "  --stall-ms <ms>            Stall duration for slow subs (default: 0)\n"
        << "  --stall-after <n>          Trigger stall after N received msgs (default: 500)\n"
        << "  --stage-sec <sec>          Duration per rate stage in sustained test (default: 5)\n"
        << "  --warmup-sec <sec>         Warmup seconds before sustained sweep (default: 1)\n"
        << "  --rounds <n>               Number of full sweep rounds in sustained test (default: 1)\n"
        << "  --cycles <n>               Repeat cycles per count in burst-cycle test (default: 5)\n"
        << "  --rest-ms <ms>             Idle rest duration between burst cycles (default: 1000)\n"
        << "  --strict-max-rate <r>      Hard 0-loss gate ceiling for sustained (default: 25000, 0=all)\n"
        << "  --strict-max-burst <n>     Hard 0-loss gate ceiling for burst-cycle (default: 25000, 0=all)\n"
        << "  --coalesce-us <us>         Doorbell coalescing window, 0=off (default: 1000)\n"
        << "  --coalesce-min-peers <n>   Min peers to activate coalescing (default: 16)\n"
        << "  --pace-quantum-us <us>     Linux absolute-sleep pacing quantum (default: 200, 0=per-msg)\n"
        << "  --warmup-cycles <n>        Warmup cycles excluded from burst-cycle stats (default: 0)\n"
        << "  --bp-pct <pct>             Hard backpressure HWM % (default: 80)\n"
        << "  --bp-soft-pct <pct>        Soft backpressure pacing % (default: 35, 0=off)\n"
        << "  --bp-soft-grace-ms <ms>    Soft-tier stale grace ms (default: 0=follow 300ms)\n"
        << "  --no-backpressure          Disable bounded backpressure\n"
        << "  --sync-route               Mixed: single-attempt synchronous routing after storage\n"
        << "  --via-async-queue          Route publish through AsyncDispatchQueue\n"
        << "  --stats-file <path>        Output machine-readable stats file\n"
        << "  --quiet                    Reduce per-process logs\n";
}

Config parse_args(int argc, char* argv[]) {
    Config c;
    c.exe_path = (argc > 0 && argv[0]) ? argv[0] : "./shm_ring_test";
    bool explicit_size = false, explicit_count = false;
    bool explicit_sizes = false, explicit_counts = false;

    for (int i = 1; i < argc; ++i) {
        std::string a = argv[i];
        auto need = [&]() -> std::string {
            if (i + 1 >= argc) { print_usage(argv[0]); std::exit(1); }
            return argv[++i];
        };
        if      (a == "--role")               c.role             = need();
        else if (a == "--duplex") c.topology_duplex=true;
        else if (a == "--topo-hf-receivers") c.topo_hf_receivers=std::stoi(need());
        else if (a == "--lf-topics") c.topo_lf_topics=std::stoi(need());
        else if (a == "--lf-rate") c.topo_lf_rate=std::stoi(need());
        else if (a == "--topo-burst-cycles") c.topo_burst_cycles=std::stoi(need());
        else if (a == "--topology-layout") c.topo_layout=need();
        else if (a == "--writer-lock-wait-us") c.writer_lock_wait_us=static_cast<uint32_t>(std::stoul(need()));
        else if (a == "--send-retry-limit") c.send_retry_limit=static_cast<uint32_t>(std::stoul(need()));
        else if (a == "--send-retry-budget-us") c.send_retry_budget_us=static_cast<uint32_t>(std::stoul(need()));
        else if (a == "--apps") c.apps=std::stoi(need());
        else if (a == "--hf-topics") c.hf_topics=std::stoi(need());
        else if (a == "--overlap") c.overlap=std::stoi(need());
        else if (a == "--node-index") c.node_index=std::stoi(need());
        else if (a == "--domain")             c.domain_id        = std::stoi(need());
        else if (a == "--topic")              c.topic            = need();
        else if (a == "--channel")            c.channel          = need();
        else if (a == "--verify-mode") {
            const std::string m = need();
            if      (m == "fnv")  c.vmode = VerifyMode::FNV;
            else if (m == "none") c.vmode = VerifyMode::NONE;
            else                  c.vmode = VerifyMode::FAST64;
        }
        else if (a == "--sizes")             { c.sizes           = parse_csv_u32(need()); explicit_sizes = true; }
        else if (a == "--counts")            { c.counts          = parse_csv_u32(need()); explicit_counts = true; }
        else if (a == "--rates")             { c.rates           = parse_csv_u32(need()); }
        else if (a == "--size")              { c.size            = static_cast<uint32_t>(std::stoul(need())); explicit_size = true; }
        else if (a == "--count")             { c.count           = static_cast<uint32_t>(std::stoul(need())); explicit_count = true; }
        else if (a == "--rate")               c.rate             = static_cast<uint32_t>(std::stoul(need()));
        else if (a == "--subs")               c.subs             = std::stoi(need());
        else if (a == "--pubs")              { c.pubs            = std::stoi(need()); c.pubs_explicit = true; }
        else if (a == "--slow-subs")          c.slow_subs        = std::stoi(need());
        else if (a == "--stall-ms")           c.stall_ms         = static_cast<uint32_t>(std::stoul(need()));
        else if (a == "--stall-after")        c.stall_after      = static_cast<uint32_t>(std::stoul(need()));
        else if (a == "--hf-pubs")            c.hf_pubs          = std::stoi(need());
        else if (a == "--hf-subs")            c.hf_subs          = std::stoi(need());
        else if (a == "--lf-subs")            c.lf_subs          = std::stoi(need());
        else if (a == "--idle-subs")          c.idle_subs        = std::stoi(need());
        else if (a == "--stage-sec")          c.stage_sec        = std::stoi(need());
        else if (a == "--warmup-sec")         c.warmup_sec       = std::stoi(need());
        else if (a == "--rounds")             c.rounds           = std::stoi(need());
        else if (a == "--cycles")             c.cycles           = std::stoi(need());
        else if (a == "--rest-ms")            c.rest_ms          = std::stoi(need());
        else if (a == "--strict-max-rate")    c.strict_max_rate  = static_cast<uint32_t>(std::stoul(need()));
        else if (a == "--strict-max-burst")   c.strict_max_burst = static_cast<uint32_t>(std::stoul(need()));
        else if (a == "--duration")           c.duration_s       = std::stoi(need());
        else if (a == "--interval-ms")        c.interval_ms      = std::stoi(need());
        else if (a == "--warmup-ms")          c.warmup_ms        = std::stoi(need());
        else if (a == "--expect-runs")        c.expect_runs      = std::stoi(need());
        else if (a == "--expect-subs")        c.expect_subs      = std::stoi(need());
        else if (a == "--coalesce-us")        c.coalesce_us      = static_cast<uint32_t>(std::stoul(need()));
        else if (a == "--coalesce-min-peers") c.coalesce_min_peers = static_cast<size_t>(std::stoul(need()));
        else if (a == "--idle-poll-ms")       c.idle_poll_ms     = static_cast<uint32_t>(std::stoul(need()));
        else if (a == "--pace-quantum-us")    c.pace_quantum_us  = static_cast<uint32_t>(std::stoul(need()));
        else if (a == "--warmup-cycles")      c.warmup_cycles    = std::stoi(need());
        else if (a == "--bp-pct")             c.bp_pct           = static_cast<uint32_t>(std::stoul(need()));
        else if (a == "--bp-soft-pct")        c.bp_soft_pct      = static_cast<uint32_t>(std::stoul(need()));
        else if (a == "--bp-soft-grace-ms")   c.bp_soft_grace_ms = static_cast<uint32_t>(std::stoul(need()));
        else if (a == "--no-backpressure")    c.bp_enabled       = false;
        else if (a == "--sync-route")         c.sync_route = true;
        else if (a == "--mixed-sizes")        c.mixed_sizes      = true;
        else if (a == "--via-async-queue")    c.via_async_queue  = true;
        else if (a == "--mark-ready")         c.mark_ready       = true;
        else if (a == "--signal-run-done")    c.signal_run_done  = true;
        else if (a == "--suppress-run-ctrl")  c.suppress_run_ctrl= true;
        else if (a == "--allow-overrun")      c.allow_overrun    = true;
        else if (a == "--quiet")              c.quiet            = true;
        else if (a == "--stats-file")         c.stats_file       = need();
        else if (a == "--help" || a == "-h") { print_usage(argv[0]); std::exit(0); }
    }
    if (c.sync_route && (c.via_async_queue || (c.role != "mixed" && c.role != "pub"))) {
        std::cerr << "--sync-route requires mixed or pub without --via-async-queue\n";
        std::exit(1);
    }
    if (c.role == "sup")  c.role = "sub";
    if (c.role == "host") c.role = "agent";
    if (c.role == "chaos" && !c.pubs_explicit) c.pubs = 4;
    if (c.role == "bench" && !explicit_counts && !explicit_count) c.counts = {10000};
    if (explicit_size && !explicit_sizes)   c.sizes  = {c.size};
    if (explicit_count && !explicit_counts) c.counts = {c.count};
    return c;
}

NodeOptions make_node_options(const Config& cfg, bool is_host) {
    NodeOptions o;
    o.sync_route           = cfg.sync_route;
    o.writer_lock_wait_us  = cfg.writer_lock_wait_us;
    o.send_retry_limit     = cfg.send_retry_limit;
    o.send_retry_budget_us = cfg.send_retry_budget_us;
    o.domain_id                 = cfg.domain_id;
    o.topic_name                = cfg.topic;
    o.is_host                   = is_host;
    o.use_shm_ring              = (cfg.channel != "udp");
    o.verbose                   = !cfg.quiet;
    o.mark_ready_as_sub         = cfg.mark_ready;
    o.signal_run_done           = cfg.signal_run_done;
    o.coalesce_us               = cfg.coalesce_us;
    o.coalesce_min_peers        = cfg.coalesce_min_peers;
    o.idle_poll_ms              = cfg.idle_poll_ms;
    o.stall_ms                  = cfg.stall_ms;
    o.stall_after               = cfg.stall_after;
    o.bp_cfg.enabled            = cfg.bp_enabled;
    o.bp_cfg.soft_watermark_pct  = cfg.bp_soft_pct;
    o.bp_cfg.high_watermark_pct  = cfg.bp_pct;
    o.bp_cfg.soft_stale_grace_ms = cfg.bp_soft_grace_ms;
    return o;
}

// ============================================================================
// 통계 파일 직렬화 / 역직렬화
// ============================================================================
struct PubRunRecord {
    uint32_t run_id        = 0;
    uint32_t stage_id      = 0;
    uint32_t target_rate   = 0;
    uint32_t msg_size      = 0;
    uint32_t count         = 0;
    uint32_t target_count  = 0;
    uint64_t t0_ns         = 0;
    uint64_t t1_ns         = 0;
    uint64_t all_sub_ns    = 0;
    uint64_t doorbells     = 0;
    uint64_t bp_waits      = 0;
    uint64_t max_occ       = 0;
    uint64_t run_cpu_us    = 0;
    double   api_avg_us    = 0.0;
    double   api_p99_us    = 0.0;
    double   gap_ms        = 0.0;
    std::vector<uint64_t> sec_bins;
};

void write_stats_file(const std::string& path,
                      const std::string& role,
                      const TestIpcNode& node,
                      const std::vector<LatencySummary>& sums,
                      const std::vector<PubRunRecord>& pub_runs,
                      const ProcResourceUsage& res) {
    if (path.empty()) return;
    std::ofstream ofs(path);
    if (!ofs) return;
    ofs << "ROLE " << role
        << " PID " << node.pid()
        << " PORT " << node.port()
        << " PUB " << node.published_count()
        << " DOORBELL " << node.doorbell_count()
        << " RECV " << node.total_received()
        << " CORRUPT " << node.total_corrupt()
        << " SELFECHO " << node.total_self_echo()
        << " OV_EV " << node.overrun_events()
        << " OV_SK " << node.overrun_skipped()
        << " BP_WAITS " << node.backpressure_waits()
        << " MAX_OCC " << node.max_ring_occupancy()
        << " PUBS_SEEN " << node.distinct_publishers_seen()
        << " CPU_US " << res.cpu_us
        << " RSS_KB " << res.rss_kb
        << " PSS_KB " << res.pss_kb << "\n";

    ofs << "EXTRA " << node.late_after_finalize() << " " << node.late_dup_after_finalize()
        << " " << node.send_retries() << " " << node.retry_success() << " " << node.retry_fail()
        << " " << node.recovered_notifications()
        << " " << std::fixed << std::setprecision(2)
        << node.doorbell_delay_avg_us() << " " << node.doorbell_delay_p99_us()
        << " " << node.doorbell_delay_max_us() << "\n";

    if (node.send_latency().count() || node.send_failures()) {
        ofs << "SEND " << node.send_failures() << " ";
        node.send_latency().write_compact(ofs);
        ofs << "\n";
    }
    for (const auto& pr : pub_runs) {
        ofs << "PUBRUN " << pr.run_id << " " << pr.stage_id << " " << pr.target_rate << " "
            << pr.msg_size << " " << pr.count << " " << pr.target_count << " "
            << pr.t0_ns << " " << pr.t1_ns << " " << pr.all_sub_ns << " "
            << pr.doorbells << " " << pr.bp_waits << " " << pr.max_occ << " "
            << pr.run_cpu_us << " "
            << std::fixed << std::setprecision(3) << pr.api_avg_us << " " << pr.api_p99_us
            << " " << pr.gap_ms << "\n";
        if (!pr.sec_bins.empty()) {
            ofs << "PUBBINS " << pr.run_id;
            for (uint64_t b : pr.sec_bins) ofs << " " << b;
            ofs << "\n";
        }
    }

    for (const auto& s : sums) {
        ofs << "RUN " << s.run_id << " " << s.msg_size << " " << s.expected_count << " "
            << s.received_count << " " << s.loss_count << " " << s.dup_count << " "
            << s.corrupt_count << " " << s.self_echo_count << " "
            << s.overrun_events << " " << s.overrun_skipped << " "
            << s.first_recv_ns << " " << s.last_recv_ns << " "
            << s.cold_wake_ns << " " << s.run_cpu_us << " " << s.rest_cpu_us << " "
            << s.pss_kb << " "
            << std::fixed << std::setprecision(3)
            << s.p99_1s_min_us << " " << s.p99_1s_max_us << " " << s.throughput_mps << "\n";
        ofs << "HIST " << s.run_id << " ";
        s.hist.write_compact(ofs);
        ofs << "\n";
    }
}

struct ParsedStats {
    uint64_t send_failures = 0;
    uint64_t send_retries  = 0;
    uint64_t retry_success = 0;
    uint64_t retry_fail    = 0;
    uint64_t late_after_finalize = 0;
    uint64_t late_dup_after_finalize = 0;
    uint64_t recovered_notifications = 0;
    double   db_delay_avg_us = 0.0;
    double   db_delay_p99_us = 0.0;
    double   db_delay_max_us = 0.0;
    std::shared_ptr<LatencyHistogram> send_latency;
    std::string role;
    uint32_t pid = 0;
    uint16_t port = 0;
    uint64_t pub = 0, doorbell = 0, recv = 0, corrupt = 0, self_echo = 0;
    uint64_t ov_ev = 0, ov_sk = 0, bp_waits = 0, max_occ = 0, pubs_seen = 0;
    uint64_t cpu_us = 0, rss_kb = 0, pss_kb = 0;
    std::vector<PubRunRecord>   pub_runs;
    std::vector<LatencySummary> runs;
};

ParsedStats load_stats_file(const std::string& path) {
    ParsedStats ps;
    std::ifstream ifs(path);
    std::string line;
    std::map<uint32_t, size_t> run_idx;
    while (std::getline(ifs, line)) {
        if (line.empty()) continue;
        std::istringstream iss(line);
        std::string tag;
        iss >> tag;
        if (tag == "ROLE") {
            std::string k;
            iss >> ps.role >> k >> ps.pid >> k >> ps.port
                >> k >> ps.pub >> k >> ps.doorbell
                >> k >> ps.recv >> k >> ps.corrupt
                >> k >> ps.self_echo >> k >> ps.ov_ev
                >> k >> ps.ov_sk >> k >> ps.bp_waits
                >> k >> ps.max_occ >> k >> ps.pubs_seen
                >> k >> ps.cpu_us >> k >> ps.rss_kb >> k >> ps.pss_kb;
        } else if (tag == "EXTRA") {
            iss >> ps.late_after_finalize >> ps.late_dup_after_finalize
                >> ps.send_retries >> ps.retry_success >> ps.retry_fail
                >> ps.recovered_notifications
                >> ps.db_delay_avg_us >> ps.db_delay_p99_us >> ps.db_delay_max_us;
        } else if (tag == "SEND") {
            iss >> ps.send_failures;
            ps.send_latency = std::make_shared<LatencyHistogram>();
            ps.send_latency->read_compact(iss);
        } else if (tag == "PUBRUN") {
            PubRunRecord pr;
            iss >> pr.run_id >> pr.stage_id >> pr.target_rate >> pr.msg_size >> pr.count >> pr.target_count
                >> pr.t0_ns >> pr.t1_ns >> pr.all_sub_ns
                >> pr.doorbells >> pr.bp_waits >> pr.max_occ >> pr.run_cpu_us
                >> pr.api_avg_us >> pr.api_p99_us >> pr.gap_ms;
            if (iss) ps.pub_runs.push_back(pr);
        } else if (tag == "PUBBINS") {
            uint32_t rid = 0;
            iss >> rid;
            for (auto& pr : ps.pub_runs) {
                if (pr.run_id == rid) {
                    uint64_t b = 0;
                    while (iss >> b) pr.sec_bins.push_back(b);
                    break;
                }
            }
        } else if (tag == "RUN") {
            LatencySummary s;
            iss >> s.run_id >> s.msg_size >> s.expected_count >> s.received_count
                >> s.loss_count >> s.dup_count >> s.corrupt_count >> s.self_echo_count
                >> s.overrun_events >> s.overrun_skipped >> s.first_recv_ns >> s.last_recv_ns
                >> s.cold_wake_ns >> s.run_cpu_us >> s.rest_cpu_us >> s.pss_kb
                >> s.p99_1s_min_us >> s.p99_1s_max_us >> s.throughput_mps;
            if (!iss) continue;
            run_idx[s.run_id] = ps.runs.size();
            ps.runs.push_back(s);
        } else if (tag == "HIST") {
            uint32_t rid = 0;
            iss >> rid;
            auto it = run_idx.find(rid);
            if (it != run_idx.end()) {
                ps.runs[it->second].hist.read_compact(iss);
            }
        }
    }
    return ps;
}

// ============================================================================
// 크로스플랫폼 자식 프로세스 관리 (병렬 대기 -> 행/프리징 제거)
// ============================================================================
struct ChildProc {
    std::string role;
    std::string stats_file;
    bool        alive       = false;
    bool        killed_hard = false;
    bool        is_slow     = false;
#ifdef _WIN32
    HANDLE      hProcess    = nullptr;
    DWORD       pid         = 0;
#else
    pid_t       pid         = -1;
#endif
};

ChildProc spawn_self(const std::string& exe, const std::vector<std::string>& args,
                     const std::string& role, const std::string& stats_file) {
    ChildProc cp;
    cp.role       = role;
    cp.stats_file = stats_file;
#ifdef _WIN32
    std::ostringstream cmd;
    cmd << "\"" << exe << "\"";
    for (const auto& a : args) cmd << " \"" << a << "\"";
    std::string cmd_str = cmd.str();
    std::vector<char> mutable_cmd(cmd_str.begin(), cmd_str.end());
    mutable_cmd.push_back('\0');
    STARTUPINFOA si{};
    si.cb = sizeof(si);
    PROCESS_INFORMATION pi{};
    if (::CreateProcessA(nullptr, mutable_cmd.data(), nullptr, nullptr, FALSE,
                         0, nullptr, nullptr, &si, &pi)) {
        ::CloseHandle(pi.hThread);
        cp.hProcess = pi.hProcess;
        cp.pid      = pi.dwProcessId;
        cp.alive    = true;
    }
#else
    pid_t pid = ::fork();
    if (pid == 0) {
        std::vector<char*> cargs;
        cargs.push_back(const_cast<char*>(exe.c_str()));
        for (const auto& a : args) cargs.push_back(const_cast<char*>(a.c_str()));
        cargs.push_back(nullptr);
        ::execv(exe.c_str(), cargs.data());
        ::_exit(127);
    } else if (pid > 0) {
        cp.pid   = pid;
        cp.alive = true;
    }
#endif
    return cp;
}

bool poll_child_exited(ChildProc& cp) noexcept {
    if (!cp.alive) return true;
#ifdef _WIN32
    if (::WaitForSingleObject(cp.hProcess, 0) == WAIT_OBJECT_0) {
        ::CloseHandle(cp.hProcess);
        cp.hProcess = nullptr;
        cp.alive    = false;
        return true;
    }
    return false;
#else
    int st = 0;
    pid_t r = ::waitpid(cp.pid, &st, WNOHANG);
    if (r == cp.pid || r < 0) {
        cp.alive = false;
        return true;
    }
    return false;
#endif
}

bool wait_child(ChildProc& cp, uint32_t timeout_ms) {
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
    while (!poll_child_exited(cp)) {
        if (std::chrono::steady_clock::now() >= deadline) return false;
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    return true;
}

void wait_children_parallel(std::vector<ChildProc>& procs, uint32_t total_timeout_ms) {
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(total_timeout_ms);
    while (true) {
        bool any_alive = false;
        for (auto& cp : procs) {
            if (!poll_child_exited(cp)) any_alive = true;
        }
        if (!any_alive || std::chrono::steady_clock::now() >= deadline) break;
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
}

void kill_child_hard(ChildProc& cp) {
    if (!cp.alive) return;
    cp.killed_hard = true;
#ifdef _WIN32
    ::TerminateProcess(cp.hProcess, 9);
    wait_child(cp, 2000);
#else
    ::kill(cp.pid, SIGKILL);
    wait_child(cp, 2000);
#endif
}

void stop_child_graceful(ChildProc& cp, uint32_t wait_ms = 2000) {
    if (!cp.alive) return;
#ifdef _WIN32
    if (!wait_child(cp, wait_ms)) kill_child_hard(cp);
#else
    ::kill(cp.pid, SIGTERM);
    if (!wait_child(cp, wait_ms)) kill_child_hard(cp);
#endif
}

void signal_domain_stop_and_wait(int domain_id,
                                 std::vector<ChildProc>& procs,
                                 ChildProc* host_proc,
                                 uint32_t wait_ms = 3000) {
    PeerRegistry reg;
    if (reg.open(domain_id, /*create_mode=*/false)) {
        reg.request_stop_all();
        auto ports = reg.snapshot_all_active_ports();
        ShmNativeSocket s = ::socket(AF_INET, SOCK_DGRAM, IPPROTO_UDP);
        if (s != SHM_INVALID_NATIVE_SOCKET) {
            TestPacketHeader stop_pkt{};
            stop_pkt.magic    = TEST_PKT_MAGIC;
            stop_pkt.msg_type = static_cast<uint32_t>(TestMsgType::STOP_NODE);
            for (uint16_t p : ports) {
                send_udp_loopback_raw(s, p, &stop_pkt, sizeof(stop_pkt));
            }
#ifdef _WIN32
            ::closesocket(s);
#else
            ::close(s);
#endif
        }
        reg.close();
    }
#ifndef _WIN32
    for (auto& cp : procs) if (cp.alive) ::kill(cp.pid, SIGTERM);
    if (host_proc && host_proc->alive) ::kill(host_proc->pid, SIGTERM);
#endif
    wait_children_parallel(procs, wait_ms);
    if (host_proc && host_proc->alive) wait_child(*host_proc, 2000);
    for (auto& cp : procs) if (cp.alive) kill_child_hard(cp);
    if (host_proc && host_proc->alive) kill_child_hard(*host_proc);
}

bool wait_for_ready_subs_barrier(int domain_id, uint32_t expected_subs, uint32_t timeout_ms = 20000) {
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
    PeerRegistry reg;
    while (std::chrono::steady_clock::now() < deadline) {
        if (reg.open(domain_id, /*create_mode=*/false)) break;
        std::this_thread::sleep_for(std::chrono::milliseconds(15));
    }
    while (std::chrono::steady_clock::now() < deadline) {
        if (reg.ready_sub_count() >= expected_subs) {
            reg.close();
            return true;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    reg.close();
    return false;
}

#ifndef _WIN32
std::string stats_tmp_prefix(const char* name) {
    const char* tmp = std::getenv("TMPDIR");
    std::string dir = (tmp && *tmp) ? tmp : "/tmp";
    if (dir.back() != '/') dir += '/';
    return dir + name;
}
#endif

// Each subscriber must report each measured run exactly once.
using RunReports = std::map<uint32_t, std::vector<const LatencySummary*>>;
RunReports index_run_reports(const std::vector<ParsedStats>& stats, size_t run_count) {
    RunReports reports;
    for (const auto& st : stats) {
        std::vector<const LatencySummary*> rows(run_count, nullptr);
        std::vector<bool> duplicate(run_count, false);
        for (const auto& r : st.runs) {
            if (!r.run_id || r.run_id > run_count) continue;
            const size_t i = r.run_id - 1;
            if (rows[i]) duplicate[i] = true;
            rows[i] = &r;
        }
        for (size_t i = 0; i < run_count; ++i) {
            if (rows[i] && !duplicate[i]) reports[rows[i]->run_id].push_back(rows[i]);
        }
    }
    return reports;
}

uint64_t wait_for_run_done_barrier(TestIpcNode& node,
                                   uint64_t target_done,
                                   const TestPacketHeader& run_end_ctrl,
                                   uint32_t timeout_ms = 10000) {
    const uint64_t start_ns    = steady_now_ns();
    const uint64_t deadline_ns = start_ns + static_cast<uint64_t>(timeout_ms) * 1000000ULL;
    bool backup_sent = false;
    while (!g_sig_stop.load(std::memory_order_relaxed) && !node.is_stop_signaled()) {
        if (node.current_run_done_count() >= target_done) {
            return steady_now_ns();
        }
        const uint64_t now = steady_now_ns();
        if (!backup_sent && (now - start_ns) >= 350000000ULL) {
            backup_sent = true;
            node.publish_packet(&run_end_ctrl, sizeof(run_end_ctrl), /*is_control=*/true);
        }
        if (now >= deadline_ns) break;
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    return 0; // No completion timestamp on timeout or shutdown.
}

// ============================================================================
// 개별 역할 실행기: host / sub / pub / pub-sustained / pub-burst-cycle
// ============================================================================
int run_host(const Config& cfg) {
    TestIpcNode node(make_node_options(cfg, /*is_host=*/true));
    if (!node.start()) {
        std::cerr << "[HOST] Failed to start on domain " << cfg.domain_id << "\n";
        return 1;
    }
    if (!cfg.quiet) {
        std::cout << "[HOST] Started (pid=" << node.pid() << ", port=" << node.port()
                  << ", domain=" << cfg.domain_id << ", topic=" << cfg.topic << ")\n" << std::flush;
    }
    const auto res_start = get_self_resource_usage();
    const auto end_tp = (cfg.duration_s > 0)
        ? (std::chrono::steady_clock::now() + std::chrono::seconds(cfg.duration_s))
        : std::chrono::steady_clock::time_point::max();

    while (!g_sig_stop.load(std::memory_order_relaxed) &&
           !node.is_stop_signaled() &&
           std::chrono::steady_clock::now() < end_tp) {
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }
    auto res = get_self_resource_usage();
    res.cpu_us = (res.cpu_us >= res_start.cpu_us) ? (res.cpu_us - res_start.cpu_us) : 0;
    node.stop();
    auto sums = node.collect_summaries_after_stop(true);
    write_stats_file(cfg.stats_file, "host", node, sums, {}, res);
    return 0;
}

int run_sub(const Config& cfg) {
    TestIpcNode node(make_node_options(cfg, /*is_host=*/false));
    if (!node.start()) {
        std::cerr << "[SUB] Failed to start on domain " << cfg.domain_id
                  << " (is --role host running?)\n";
        return 1;
    }
    if (!cfg.quiet) {
        std::cout << "[SUB] Ready (pid=" << node.pid() << ", port=" << node.port()
                  << ", ch=" << cfg.channel << ", peers=" << node.peer_count() << ")\n" << std::flush;
    }
    const auto res_start = get_self_resource_usage();
    const auto end_tp = (cfg.duration_s > 0)
        ? (std::chrono::steady_clock::now() + std::chrono::seconds(cfg.duration_s))
        : std::chrono::steady_clock::time_point::max();

    while (!g_sig_stop.load(std::memory_order_relaxed) &&
           !node.is_stop_signaled() &&
           std::chrono::steady_clock::now() < end_tp) {
        if (cfg.expect_runs > 0 &&
            static_cast<int>(node.finalized_runs()) >= cfg.expect_runs) {
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(cfg.expect_runs > 0 ? 20 : 100));
    }
    auto res = get_self_resource_usage();
    res.cpu_us = (res.cpu_us >= res_start.cpu_us) ? (res.cpu_us - res_start.cpu_us) : 0;
    node.stop();
    auto sums = node.collect_summaries_after_stop(true);
    write_stats_file(cfg.stats_file, "sub", node, sums, {}, res);
    return (node.total_corrupt() == 0 && node.total_self_echo() == 0) ? 0 : 2;
}

int run_pub(const Config& cfg, bool continuous_mode = false) {
    TestIpcNode node(make_node_options(cfg, /*is_host=*/false));
    if (!node.start()) {
        std::cerr << "[PUB] Failed to start on domain " << cfg.domain_id << "\n";
        return 1;
    }

    std::unique_ptr<AsyncDispatchQueue> async_q;
    if (cfg.via_async_queue) {
        auto save_fn = [](const AsyncDispatchQueue::Sample&) noexcept { return true; };
        auto send_fn = [&node](const AsyncDispatchQueue::Sample& s) {
            return node.publish_packet(s.data(), s.length, s.critical);
        };
        async_q = std::make_unique<AsyncDispatchQueue>(save_fn, send_fn, 4096);
    }

    if (cfg.warmup_ms > 0) {
        std::this_thread::sleep_for(std::chrono::milliseconds(cfg.warmup_ms));
    }
    const auto res_start = get_self_resource_usage();
    node.refresh_peers_from_shm();

    std::vector<uint8_t> pkt;
    std::vector<PubRunRecord> pub_runs;

    auto send_one = [&](const std::vector<uint8_t>& p, LatencyHistogram* api_hist) {
        const uint64_t a0 = steady_now_ns();
        if (cfg.sync_route) {
            // Count a failed admission once. Never retry a partial UDP fanout.
            node.publish_packet(p.data(), p.size(), false);
        } else if (async_q) {
            while (!async_q->Enqueue(cfg.topic, p.data(), p.size(), false)) {
                if (g_sig_stop.load(std::memory_order_relaxed) || node.is_stop_signaled()) break;
                std::this_thread::yield();
            }
        } else {
            while (!node.publish_packet(p.data(), p.size(), false)) {
                if (g_sig_stop.load(std::memory_order_relaxed) || node.is_stop_signaled()) break;
                std::this_thread::yield();
            }
        }
        if (api_hist) api_hist->record_ns(steady_now_ns() - a0);
    };

    const bool run_continuous = continuous_mode ||
        (cfg.duration_s > 0 && cfg.role == "pub" && cfg.counts.size() == 1 && cfg.count == 0);

    if (run_continuous) {
        const std::vector<uint32_t> size_pool = cfg.mixed_sizes
            ? std::vector<uint32_t>{64, 128, 256, 512, 1024, 1400, 1900}
            : std::vector<uint32_t>{cfg.size};
        const auto end_tp = std::chrono::steady_clock::now() + std::chrono::seconds(cfg.duration_s);
        const uint64_t interval_ns = (cfg.rate > 0) ? (1000000000ULL / cfg.rate) : 0;
        uint64_t seq = 1;
        uint64_t next_ns = steady_now_ns();
        while (!g_sig_stop.load(std::memory_order_relaxed) &&
               !node.is_stop_signaled() &&
               std::chrono::steady_clock::now() < end_tp) {
            const uint32_t cur_sz = size_pool[static_cast<size_t>((seq - 1) % size_pool.size())];
            fill_data_packet(pkt, /*run_id=*/999, node.pid(), node.port(),
                             node.topic_hash(), seq++, cur_sz, 0, cfg.vmode);
            send_one(pkt, nullptr);
            if (interval_ns > 0) {
                next_ns += interval_ns;
                pace_until_ns(next_ns, cfg.pace_quantum_us);
            }
        }
    } else {
        uint32_t run_id = 1;
        for (uint32_t sz : cfg.sizes) {
            for (uint32_t cnt : cfg.counts) {
                if (g_sig_stop.load(std::memory_order_relaxed) || node.is_stop_signaled()) break;

                TestPacketHeader ctrl{};
                ctrl.magic          = TEST_PKT_MAGIC;
                ctrl.msg_type       = static_cast<uint32_t>(TestMsgType::RUN_START);
                ctrl.run_id         = run_id;
                ctrl.sender_pid     = node.pid();
                ctrl.sender_port    = node.port();
                ctrl.msg_size       = sz;
                ctrl.expected_count = cnt * static_cast<uint32_t>(std::max(1, cfg.pubs));
                ctrl.topic_hash     = node.topic_hash();
                if (!cfg.suppress_run_ctrl) {
                    node.publish_packet(&ctrl, sizeof(ctrl), /*is_control=*/true);
                }
                std::this_thread::sleep_for(std::chrono::milliseconds(30));

                const uint64_t db_before   = node.doorbell_count();
                const uint64_t bp_before   = node.backpressure_waits();
                const uint64_t done_before = async_q ? async_q->GetCompletedCount() : 0;
                const uint64_t cpu_before  = get_self_resource_usage().cpu_us;
                LatencyHistogram api_hist;

                const uint64_t t0_ns       = steady_now_ns();
                const uint64_t interval_ns = (cfg.rate > 0) ? (1000000000ULL / cfg.rate) : 0;
                uint64_t next_ns = t0_ns;

                for (uint32_t seq = 1; seq <= cnt; ++seq) {
                    fill_data_packet(pkt, run_id, node.pid(), node.port(),
                                     node.topic_hash(), seq, sz,
                                     ctrl.expected_count, cfg.vmode);
                    send_one(pkt, &api_hist);
                    if (interval_ns > 0) {
                        next_ns += interval_ns;
                        pace_until_ns(next_ns, cfg.pace_quantum_us);
                    }
                }
                if (async_q) {
                    while (async_q->GetCompletedCount() < done_before + cnt &&
                           !g_sig_stop.load(std::memory_order_relaxed) &&
                           !node.is_stop_signaled()) {
                        std::this_thread::yield();
                    }
                }
                const uint64_t t1_ns     = steady_now_ns();
                const uint64_t cpu_after = get_self_resource_usage().cpu_us;

                PubRunRecord pr;
                pr.run_id      = run_id;
                pr.stage_id    = run_id;
                pr.target_rate = cfg.rate;
                pr.msg_size    = sz;
                pr.count       = cnt;
                pr.t0_ns       = t0_ns;
                pr.t1_ns       = t1_ns;
                pr.doorbells   = node.doorbell_count() - db_before;
                pr.bp_waits    = node.backpressure_waits() - bp_before;
                pr.max_occ     = node.max_ring_occupancy();
                pr.run_cpu_us  = (cpu_after >= cpu_before) ? (cpu_after - cpu_before) : 0;
                pr.api_avg_us  = api_hist.avg_us();
                pr.api_p99_us  = api_hist.percentile_us(0.99);
                pub_runs.push_back(pr);

                if (!cfg.suppress_run_ctrl) {
                    if (cfg.pubs > 1) {
                        std::this_thread::sleep_for(std::chrono::milliseconds(200));
                    }
                    ctrl.msg_type = static_cast<uint32_t>(TestMsgType::RUN_END);
                    node.publish_packet(&ctrl, sizeof(ctrl), /*is_control=*/false);
                    std::this_thread::sleep_for(std::chrono::milliseconds(220));
                    node.publish_packet(&ctrl, sizeof(ctrl), /*is_control=*/true);
                }

                if (!cfg.quiet) {
                    const double sec = std::max(1e-9, static_cast<double>(t1_ns - t0_ns) / 1e9);
                    std::cout << "[PUB] run=" << run_id
                              << " size=" << sz << "B count=" << cnt
                              << " pub_rate=" << static_cast<uint64_t>(cnt / sec) << " msg/s"
                              << " api_avg=" << std::fixed << std::setprecision(2) << pr.api_avg_us << "us"
                              << " doorbells=" << pr.doorbells << " bp=" << pr.bp_waits << "\n"
                              << std::flush;
                }
                std::this_thread::sleep_for(std::chrono::milliseconds(60));
                ++run_id;
            }
        }
    }

    if (async_q) async_q->Stop();
    auto res = get_self_resource_usage();
    res.cpu_us = (res.cpu_us >= res_start.cpu_us) ? (res.cpu_us - res_start.cpu_us) : 0;
    node.stop();
    auto sums = node.collect_summaries_after_stop(true);
    write_stats_file(cfg.stats_file, cfg.role, node, sums, pub_runs, res);
    return node.send_failures() ? 1 : 0;
}

int run_pub_sustained_worker(const Config& cfg) {
    TestIpcNode node(make_node_options(cfg, /*is_host=*/false));
    if (!node.start()) return 1;

    std::unique_ptr<AsyncDispatchQueue> async_q;
    if (cfg.via_async_queue) {
        auto save_fn = [](const AsyncDispatchQueue::Sample&) noexcept { return true; };
        auto send_fn = [&node](const AsyncDispatchQueue::Sample& s) {
            return node.publish_packet(s.data(), s.length, s.critical);
        };
        async_q = std::make_unique<AsyncDispatchQueue>(save_fn, send_fn, 4096);
    }

    node.refresh_peers_from_shm();
    std::vector<uint8_t> pkt;
    auto send_one = [&](const std::vector<uint8_t>& p, LatencyHistogram* api_hist) {
        const uint64_t a0 = steady_now_ns();
        if (async_q) {
            while (!async_q->Enqueue(cfg.topic, p.data(), p.size(), false)) {
                if (g_sig_stop.load(std::memory_order_relaxed) || node.is_stop_signaled()) break;
                std::this_thread::yield();
            }
        } else {
            while (!node.publish_packet(p.data(), p.size(), false)) {
                if (g_sig_stop.load(std::memory_order_relaxed) || node.is_stop_signaled()) break;
                std::this_thread::yield();
            }
        }
        if (api_hist) api_hist->record_ns(steady_now_ns() - a0);
    };

    if (cfg.warmup_sec > 0) {
        const uint64_t w_end = steady_now_ns() + static_cast<uint64_t>(cfg.warmup_sec) * 1000000000ULL;
        uint64_t seq = 1;
        uint64_t next_ns = steady_now_ns();
        while (steady_now_ns() < w_end && !g_sig_stop.load(std::memory_order_relaxed)) {
            fill_data_packet(pkt, /*run_id=*/0, node.pid(), node.port(),
                             node.topic_hash(), seq++, cfg.size, 0, cfg.vmode);
            send_one(pkt, nullptr);
            next_ns += 500000ULL;
            pace_until_ns(next_ns, cfg.pace_quantum_us);
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(150));
    }

    const auto res_start = get_self_resource_usage();
    std::vector<PubRunRecord> pub_runs;
    uint32_t run_id = 1;

    for (int rd = 0; rd < cfg.rounds; ++rd) {
        for (size_t sidx = 0; sidx < cfg.rates.size(); ++sidx) {
            if (g_sig_stop.load(std::memory_order_relaxed) || node.is_stop_signaled()) break;
            const uint32_t target_rate = cfg.rates[sidx];
            const uint64_t stage_ns    = static_cast<uint64_t>(std::max(1, cfg.stage_sec)) * 1000000000ULL;

            TestPacketHeader ctrl{};
            ctrl.magic          = TEST_PKT_MAGIC;
            ctrl.msg_type       = static_cast<uint32_t>(TestMsgType::RUN_START);
            ctrl.run_id         = run_id;
            ctrl.sender_pid     = node.pid();
            ctrl.sender_port    = node.port();
            ctrl.msg_size       = cfg.size;
            ctrl.expected_count = 0;
            ctrl.topic_hash     = node.topic_hash();
            node.publish_packet(&ctrl, sizeof(ctrl), /*is_control=*/true);
            std::this_thread::sleep_for(std::chrono::milliseconds(20));

            const uint64_t db_before    = node.doorbell_count();
            const uint64_t bp_before    = node.backpressure_waits();
            const uint64_t done_before  = async_q ? async_q->GetCompletedCount() : 0;
            const uint64_t rdone_before = node.current_run_done_count();
            const uint64_t cpu_before   = get_self_resource_usage().cpu_us;
            LatencyHistogram api_hist;

            const uint64_t target_count = (target_rate > 0)
                ? (static_cast<uint64_t>(target_rate) * static_cast<uint64_t>(std::max(1, cfg.stage_sec)))
                : 0;
            const size_t num_bins = static_cast<size_t>(std::max(1, cfg.stage_sec)) + 1;
            std::vector<uint64_t> sec_bins(num_bins, 0);

            const uint64_t t0_ns = steady_now_ns();
            const uint64_t t_end = t0_ns + stage_ns;
            uint64_t sent = 0;

            while (!g_sig_stop.load(std::memory_order_relaxed) && !node.is_stop_signaled()) {
                if (target_count > 0) {
                    if (sent >= target_count) break;
                } else {
                    if (steady_now_ns() >= t_end) break;
                }
                ++sent;
                fill_data_packet(pkt, run_id, node.pid(), node.port(),
                                 node.topic_hash(), sent, cfg.size,
                                 static_cast<uint32_t>(target_count), cfg.vmode);
                send_one(pkt, &api_hist);

                const uint64_t after_ns = steady_now_ns();
                const size_t bin_idx = (after_ns > t0_ns)
                    ? std::min(num_bins - 1, static_cast<size_t>((after_ns - t0_ns) / 1000000000ULL))
                    : 0;
                ++sec_bins[bin_idx];

                if (target_rate > 0 && sent < target_count) {
                    const uint64_t target_ns = t0_ns +
                        static_cast<uint64_t>((static_cast<double>(sent) * 1e9) /
                                              static_cast<double>(target_rate));
                    pace_until_ns(target_ns, cfg.pace_quantum_us);
                }
            }
            if (async_q) {
                while (async_q->GetCompletedCount() < done_before + sent &&
                       !g_sig_stop.load(std::memory_order_relaxed) &&
                       !node.is_stop_signaled()) {
                    std::this_thread::yield();
                }
            }
            const uint64_t t1_ns = steady_now_ns();

            ctrl.msg_type       = static_cast<uint32_t>(TestMsgType::RUN_END);
            ctrl.expected_count = static_cast<uint32_t>(sent);
            node.publish_packet(&ctrl, sizeof(ctrl), /*is_control=*/false);

            const uint64_t all_sub_ns = wait_for_run_done_barrier(
                node, rdone_before + static_cast<uint64_t>(std::max(1, cfg.expect_subs)),
                ctrl, 10000);
            const uint64_t cpu_after = get_self_resource_usage().cpu_us;

            PubRunRecord pr;
            pr.run_id      = run_id;
            pr.stage_id    = static_cast<uint32_t>(sidx);
            pr.target_rate = target_rate;
            pr.msg_size    = cfg.size;
            pr.count        = static_cast<uint32_t>(sent);
            pr.target_count = static_cast<uint32_t>(target_count);
            pr.sec_bins     = std::move(sec_bins);
            pr.t0_ns        = t0_ns;
            pr.t1_ns       = t1_ns;
            pr.all_sub_ns  = all_sub_ns;
            pr.doorbells   = node.doorbell_count() - db_before;
            pr.bp_waits    = node.backpressure_waits() - bp_before;
            pr.max_occ     = node.max_ring_occupancy();
            pr.run_cpu_us  = (cpu_after >= cpu_before) ? (cpu_after - cpu_before) : 0;
            pr.api_avg_us  = api_hist.avg_us();
            pr.api_p99_us  = api_hist.percentile_us(0.99);
            pub_runs.push_back(pr);

            std::this_thread::sleep_for(std::chrono::milliseconds(100));
            ++run_id;
        }
    }

    if (async_q) async_q->Stop();
    auto res = get_self_resource_usage();
    res.cpu_us = (res.cpu_us >= res_start.cpu_us) ? (res.cpu_us - res_start.cpu_us) : 0;
    node.stop();
    write_stats_file(cfg.stats_file, "pub_sustained", node, {}, pub_runs, res);
    return 0;
}

int run_pub_burst_cycle_worker(const Config& cfg) {
    TestIpcNode node(make_node_options(cfg, /*is_host=*/false));
    if (!node.start()) return 1;

    std::unique_ptr<AsyncDispatchQueue> async_q;
    if (cfg.via_async_queue) {
        auto save_fn = [](const AsyncDispatchQueue::Sample&) noexcept { return true; };
        auto send_fn = [&node](const AsyncDispatchQueue::Sample& s) {
            return node.publish_packet(s.data(), s.length, s.critical);
        };
        async_q = std::make_unique<AsyncDispatchQueue>(save_fn, send_fn, 4096);
    }

    node.refresh_peers_from_shm();
    std::vector<uint8_t> pkt;
    auto send_one = [&](const std::vector<uint8_t>& p, LatencyHistogram* api_hist) {
        const uint64_t a0 = steady_now_ns();
        if (async_q) {
            while (!async_q->Enqueue(cfg.topic, p.data(), p.size(), false)) {
                if (g_sig_stop.load(std::memory_order_relaxed) || node.is_stop_signaled()) break;
                std::this_thread::yield();
            }
        } else {
            while (!node.publish_packet(p.data(), p.size(), false)) {
                if (g_sig_stop.load(std::memory_order_relaxed) || node.is_stop_signaled()) break;
                std::this_thread::yield();
            }
        }
        if (api_hist) api_hist->record_ns(steady_now_ns() - a0);
    };

    // 선택적 콜드 스타트 워밍업 사이클 (run_id == 0 -> 통계 제외, SHM 페이지 폴트 사전 해소)
    if (cfg.warmup_cycles > 0 && !cfg.counts.empty()) {
        const uint32_t wcnt = std::min<uint32_t>(cfg.counts.front(), 1000);
        for (int wc = 0; wc < cfg.warmup_cycles && !g_sig_stop.load(std::memory_order_relaxed); ++wc) {
            for (uint32_t seq = 1; seq <= wcnt; ++seq) {
                fill_data_packet(pkt, /*run_id=*/0, node.pid(), node.port(),
                                 node.topic_hash(), seq, cfg.size, 0, cfg.vmode);
                send_one(pkt, nullptr);
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(150));
        }
    }

    const auto res_start = get_self_resource_usage();
    std::vector<PubRunRecord> pub_runs;
    uint32_t run_id = 1;
    uint64_t prev_t1_ns = 0;

    for (size_t cidx = 0; cidx < cfg.counts.size(); ++cidx) {
        const uint32_t burst_cnt = cfg.counts[cidx];
        for (int cyc = 0; cyc < cfg.cycles; ++cyc) {
            if (g_sig_stop.load(std::memory_order_relaxed) || node.is_stop_signaled()) break;

            if (run_id > 1 && cfg.rest_ms > 0) {
                std::this_thread::sleep_for(std::chrono::milliseconds(cfg.rest_ms));
            } else if (run_id == 1) {
                std::this_thread::sleep_for(std::chrono::milliseconds(200));
            }

            TestPacketHeader ctrl{};
            ctrl.magic          = TEST_PKT_MAGIC;
            ctrl.msg_type       = static_cast<uint32_t>(TestMsgType::RUN_START);
            ctrl.run_id         = run_id;
            ctrl.sender_pid     = node.pid();
            ctrl.sender_port    = node.port();
            ctrl.msg_size       = cfg.size;
            ctrl.expected_count = burst_cnt;
            ctrl.topic_hash     = node.topic_hash();
            node.publish_packet(&ctrl, sizeof(ctrl), /*is_control=*/true);
            std::this_thread::sleep_for(std::chrono::milliseconds(10));

            const uint64_t db_before    = node.doorbell_count();
            const uint64_t bp_before    = node.backpressure_waits();
            const uint64_t done_before  = async_q ? async_q->GetCompletedCount() : 0;
            const uint64_t rdone_before = node.current_run_done_count();
            const uint64_t cpu_before   = get_self_resource_usage().cpu_us;
            LatencyHistogram api_hist;

            const uint64_t t0_ns = steady_now_ns();
            for (uint32_t seq = 1; seq <= burst_cnt; ++seq) {
                fill_data_packet(pkt, run_id, node.pid(), node.port(),
                                 node.topic_hash(), seq, cfg.size, burst_cnt, cfg.vmode);
                send_one(pkt, &api_hist);
            }
            if (async_q) {
                while (async_q->GetCompletedCount() < done_before + burst_cnt &&
                       !g_sig_stop.load(std::memory_order_relaxed) &&
                       !node.is_stop_signaled()) {
                    std::this_thread::yield();
                }
            }
            const uint64_t t1_ns = steady_now_ns();

            ctrl.msg_type = static_cast<uint32_t>(TestMsgType::RUN_END);
            node.publish_packet(&ctrl, sizeof(ctrl), /*is_control=*/false);

            const uint64_t all_sub_ns = wait_for_run_done_barrier(
                node, rdone_before + static_cast<uint64_t>(std::max(1, cfg.expect_subs)),
                ctrl, 15000);
            const uint64_t cpu_after = get_self_resource_usage().cpu_us;

            PubRunRecord pr;
            pr.run_id      = run_id;
            pr.stage_id    = static_cast<uint32_t>(cidx);
            pr.target_rate = 0;
            pr.msg_size    = cfg.size;
            pr.count        = burst_cnt;
            pr.target_count = burst_cnt;
            pr.gap_ms       = (prev_t1_ns > 0 && t0_ns > prev_t1_ns)
                                  ? (static_cast<double>(t0_ns - prev_t1_ns) / 1e6) : 0.0;
            prev_t1_ns      = t1_ns;
            pr.t0_ns        = t0_ns;
            pr.t1_ns        = t1_ns;
            pr.all_sub_ns  = all_sub_ns;
            pr.doorbells   = node.doorbell_count() - db_before;
            pr.bp_waits    = node.backpressure_waits() - bp_before;
            pr.max_occ     = node.max_ring_occupancy();
            pr.run_cpu_us  = (cpu_after >= cpu_before) ? (cpu_after - cpu_before) : 0;
            pr.api_avg_us  = api_hist.avg_us();
            pr.api_p99_us  = api_hist.percentile_us(0.99);
            pub_runs.push_back(pr);

            ++run_id;
        }
    }

    if (async_q) async_q->Stop();
    auto res = get_self_resource_usage();
    res.cpu_us = (res.cpu_us >= res_start.cpu_us) ? (res.cpu_us - res_start.cpu_us) : 0;
    node.stop();
    write_stats_file(cfg.stats_file, "pub_burst_cycle", node, {}, pub_runs, res);
    return 0;
}

// ============================================================================
// [시험 1] bench: 1~M Pub + N Sub
// ============================================================================
int run_bench_suite(const Config& cfg) {
    ShmMapping::unlink_posix_if_needed(cfg.domain_id);
    PeerRegistry::unlink_posix(cfg.domain_id);

    const std::string base_tmp =
#ifdef _WIN32
        "shm_bench_tmp_";
#else
        stats_tmp_prefix("shm_bench_tmp_");
#endif
    const std::string dom_s   = std::to_string(cfg.domain_id);
    const std::string sizes_s = join_u32_csv(cfg.sizes);
    const std::string cnts_s  = join_u32_csv(cfg.counts);
    const std::string vmode_s = (cfg.vmode == VerifyMode::FNV) ? "fnv"
                              : (cfg.vmode == VerifyMode::NONE) ? "none" : "fast64";
    const int num_pubs        = std::max(1, cfg.pubs);
    const int num_slow        = std::min(std::max(0, cfg.slow_subs), cfg.subs);
    const int num_healthy     = cfg.subs - num_slow;

    std::cout << "==========================================================================================================\n"
              << " [TEST 1] " << num_pubs << "-Pub -> " << cfg.subs << "-Sub Multi-Process Matrix"
              << (num_slow > 0 ? (" (SlowSubs=" + std::to_string(num_slow) + ", Stall=" + std::to_string(cfg.stall_ms) + "ms)") : "") << "\n"
              << "  Domain  : " << cfg.domain_id << " | Channel: " << cfg.channel
              << " | Verify: " << vmode_s
              << " | Rate: " << (cfg.rate ? (std::to_string(cfg.rate) + " msg/s/pub") : "MAX BURST")
              << (cfg.via_async_queue ? " | AsyncDispatchQueue" : " | Direct")
              << " | Coalesce: " << cfg.coalesce_us << "us(>=" << cfg.coalesce_min_peers << ")"
              << " | BP: " << (cfg.bp_enabled ? ("Soft " + std::to_string(cfg.bp_soft_pct) + "% / Hard " + std::to_string(cfg.bp_pct) + "%") : "OFF") << "\n"
              << "  Sizes   : " << sizes_s << " bytes | Counts: " << cnts_s << " msgs/pub\n"
              << "==========================================================================================================\n"
              << std::flush;

    const uint64_t wall_t0 = steady_now_ns();

    std::string host_sf = base_tmp + dom_s + "_host.txt";
    std::remove(host_sf.c_str());
    ChildProc host = spawn_self(cfg.exe_path,
        {"--role", "host", "--domain", dom_s, "--topic", "__bench_host__",
         "--idle-poll-ms", std::to_string(cfg.idle_poll_ms),
         "--duration", "180", "--quiet", "--stats-file", host_sf},
        "host", host_sf);
    std::this_thread::sleep_for(std::chrono::milliseconds(100));

    std::vector<ChildProc> subs;
    subs.reserve(static_cast<size_t>(cfg.subs));
    const std::string expect_runs_s = std::to_string(cfg.sizes.size() * cfg.counts.size());
    for (int i = 0; i < cfg.subs; ++i) {
        std::string sf = base_tmp + dom_s + "_sub_" + std::to_string(i) + ".txt";
        std::remove(sf.c_str());
        const bool is_slow = (i >= num_healthy);
        std::vector<std::string> sargs = {
            "--role", "sub", "--domain", dom_s, "--topic", cfg.topic,
            "--channel", cfg.channel, "--verify-mode", vmode_s,
            "--idle-poll-ms", std::to_string(cfg.idle_poll_ms),
            "--expect-runs", expect_runs_s, "--mark-ready",
            "--duration", "180", "--quiet", "--stats-file", sf
        };
        if (is_slow && cfg.stall_ms > 0) {
            sargs.push_back("--stall-ms");    sargs.push_back(std::to_string(cfg.stall_ms));
            sargs.push_back("--stall-after"); sargs.push_back(std::to_string(cfg.stall_after));
        }
        ChildProc cp = spawn_self(cfg.exe_path, sargs, "sub", sf);
        cp.is_slow = is_slow;
        subs.push_back(cp);
    }

    if (!wait_for_ready_subs_barrier(cfg.domain_id, static_cast<uint32_t>(cfg.subs), 20000)) {
        std::cerr << "[BENCH] Warning: Not all subs reached ready barrier in time!\n";
    }

    std::vector<ChildProc> pubs;
    pubs.reserve(static_cast<size_t>(num_pubs));
    for (int p = 0; p < num_pubs; ++p) {
        std::string pub_sf = base_tmp + dom_s + "_pub_" + std::to_string(p) + ".txt";
        std::remove(pub_sf.c_str());
        std::vector<std::string> pub_args = {
            "--role", "pub", "--domain", dom_s, "--topic", cfg.topic,
            "--channel", cfg.channel, "--verify-mode", vmode_s,
            "--sizes", sizes_s, "--counts", cnts_s,
            "--pubs", std::to_string(num_pubs),
            "--rate", std::to_string(cfg.rate),
            "--coalesce-us", std::to_string(cfg.coalesce_us),
            "--coalesce-min-peers", std::to_string(cfg.coalesce_min_peers),
            "--bp-pct", std::to_string(cfg.bp_pct),
            "--bp-soft-pct", std::to_string(cfg.bp_soft_pct),
            "--bp-soft-grace-ms", std::to_string(cfg.bp_soft_grace_ms),
            "--pace-quantum-us", std::to_string(cfg.pace_quantum_us),
            "--warmup-ms", "80", "--quiet", "--stats-file", pub_sf
        };
        if (p > 0)               pub_args.push_back("--suppress-run-ctrl");
        if (!cfg.bp_enabled)     pub_args.push_back("--no-backpressure");
        if (cfg.via_async_queue) pub_args.push_back("--via-async-queue");
        pubs.push_back(spawn_self(cfg.exe_path, pub_args, "pub", pub_sf));
    }

    wait_children_parallel(pubs, 180000);
    wait_children_parallel(subs, 8000);
    signal_domain_stop_and_wait(cfg.domain_id, subs, &host, 3000);
    const uint64_t wall_t1 = steady_now_ns();
    const double wall_sec  = std::max(1e-6, static_cast<double>(wall_t1 - wall_t0) / 1e9);

    ParsedStats host_st = load_stats_file(host_sf);
    std::remove(host_sf.c_str());

    uint64_t total_cpu_us = host_st.cpu_us;
    uint64_t pub_cpu_us   = 0;
    uint64_t sub_cpu_us   = 0;
    uint64_t total_pub_cnt = 0, total_doorbells = 0, total_bp_waits = 0, total_rec_db = 0;
    double   max_db_delay_avg = 0.0, max_db_delay_p99 = 0.0;
    std::map<uint32_t, PubRunRecord> pub_run_map;
    for (auto& p : pubs) {
        ParsedStats pst = load_stats_file(p.stats_file);
        std::remove(p.stats_file.c_str());
        pub_cpu_us      += pst.cpu_us;
        total_cpu_us    += pst.cpu_us;
        total_pub_cnt   += pst.pub;
        total_doorbells += pst.doorbell;
        total_bp_waits  += pst.bp_waits;
        total_rec_db    += pst.recovered_notifications;
        if (pst.db_delay_avg_us > max_db_delay_avg) max_db_delay_avg = pst.db_delay_avg_us;
        if (pst.db_delay_p99_us > max_db_delay_p99) max_db_delay_p99 = pst.db_delay_p99_us;
        for (const auto& pr : pst.pub_runs) {
            auto& dst = pub_run_map[pr.run_id];
            if (dst.run_id == 0) {
                dst = pr;
            } else {
                dst.count     += pr.count;
                dst.t0_ns      = std::min(dst.t0_ns, pr.t0_ns);
                dst.t1_ns      = std::max(dst.t1_ns, pr.t1_ns);
                dst.doorbells += pr.doorbells;
                dst.bp_waits  += pr.bp_waits;
                dst.max_occ    = std::max(dst.max_occ, pr.max_occ);
                dst.api_avg_us = (dst.api_avg_us + pr.api_avg_us) * 0.5;
                dst.api_p99_us = std::max(dst.api_p99_us, pr.api_p99_us);
            }
        }
    }

    struct AggRun {
        uint32_t msg_size = 0, expected = 0;
        uint64_t sum_recv = 0, sum_dup = 0, sum_corrupt = 0;
        uint64_t sum_ov_ev = 0, sum_ov_sk = 0;
        uint64_t min_first_ns = UINT64_MAX, max_last_ns = 0;
        LatencyHistogram pooled_hist;
    };
    std::map<uint32_t, AggRun> agg;

    uint64_t sum_sub_pss_kb = 0, sub_loaded = 0;
    uint64_t total_corrupt  = 0, total_self_echo = 0, total_loss = 0, total_ov_ev = 0, total_ov_sk = 0;
    uint64_t total_late_fin = 0, total_late_dup = 0;
    uint64_t total_expected_msgs = 0, total_received_msgs = 0;
    uint64_t slow_sub_recv = 0, slow_sub_ov = 0;

    for (auto& s : subs) {
        ParsedStats st = load_stats_file(s.stats_file);
        std::remove(s.stats_file.c_str());
        sub_cpu_us      += st.cpu_us;
        total_cpu_us    += st.cpu_us;
        total_corrupt   += st.corrupt;
        total_self_echo += st.self_echo;
        total_late_fin  += st.late_after_finalize;
        total_late_dup  += st.late_dup_after_finalize;
        if (st.pid != 0) {
            sum_sub_pss_kb += st.pss_kb;
            ++sub_loaded;
        }
        if (s.is_slow) {
            slow_sub_recv += st.recv;
            slow_sub_ov   += st.ov_ev;
            continue;
        }
        for (const auto& r : st.runs) {
            auto& a = agg[r.run_id];
            a.msg_size     = r.msg_size;
            a.expected     = r.expected_count;
            a.sum_recv    += r.received_count;
            a.sum_dup     += r.dup_count;
            a.sum_corrupt += r.corrupt_count;
            a.sum_ov_ev   += r.overrun_events;
            a.sum_ov_sk   += r.overrun_skipped;
            if (r.first_recv_ns > 0 && r.first_recv_ns < a.min_first_ns) a.min_first_ns = r.first_recv_ns;
            if (r.last_recv_ns > a.max_last_ns) a.max_last_ns = r.last_recv_ns;
            r.hist.merge_into(a.pooled_hist);
        }
    }

    std::cout << std::left
              << std::setw(6)  << "Size"
              << std::setw(7)  << "Count"
              << std::setw(17) << "Recv/Total"
              << std::setw(10) << "Ov(Skip)"
              << std::setw(8)  << "Pub(ms)"
              << std::setw(9)  << "AllSubms"
              << std::setw(8)  << "Avg(us)"
              << std::setw(8)  << "P50(us)"
              << std::setw(8)  << "P95(us)"
              << std::setw(8)  << "P99(us)"
              << std::setw(9)  << "P99.9us"
              << std::setw(9)  << "Max(us)"
              << "Occ%\n"
              << std::string(112, '-') << "\n";

    double last_avg_us = 0, last_p99_us = 0, last_p999_us = 0, last_all_sub_ms = 0, last_pub_ms = 0;
    double last_api_avg_us = 0, last_api_p99_us = 0, max_occ_pct = 0;

    for (auto& kv : agg) {
        auto& a = kv.second;
        const uint64_t exp_total = static_cast<uint64_t>(a.expected) * static_cast<uint64_t>(num_healthy);
        const uint64_t loss      = (exp_total > a.sum_recv) ? (exp_total - a.sum_recv) : 0;
        total_expected_msgs     += exp_total;
        total_received_msgs     += a.sum_recv;
        total_loss              += loss;
        total_ov_ev             += a.sum_ov_ev;
        total_ov_sk             += a.sum_ov_sk;

        const auto pit = pub_run_map.find(kv.first);
        double pub_ms = 0.0, all_sub_ms = 0.0, occ_pct = 0.0;
        if (pit != pub_run_map.end()) {
            const auto& pr = pit->second;
            pub_ms = static_cast<double>(pr.t1_ns - pr.t0_ns) / 1e6;
            if (a.max_last_ns > pr.t0_ns) {
                all_sub_ms = static_cast<double>(a.max_last_ns - pr.t0_ns) / 1e6;
            }
            occ_pct = 100.0 * static_cast<double>(pr.max_occ) / static_cast<double>(RING_SLOT_COUNT);
            last_api_avg_us = pr.api_avg_us;
            last_api_p99_us = pr.api_p99_us;
        }
        if (occ_pct > max_occ_pct) max_occ_pct = occ_pct;
        last_pub_ms     = pub_ms;
        last_all_sub_ms = all_sub_ms;
        last_avg_us     = a.pooled_hist.avg_us();
        last_p99_us     = a.pooled_hist.percentile_us(0.99);
        last_p999_us    = a.pooled_hist.percentile_us(0.999);

        std::ostringstream ratio, ov_s;
        ratio << a.sum_recv << "/" << exp_total;
        ov_s  << a.sum_ov_ev << "(" << a.sum_ov_sk << ")";

        std::cout << std::left
                  << std::setw(6)  << a.msg_size
                  << std::setw(7)  << a.expected
                  << std::setw(17) << ratio.str()
                  << std::setw(10) << ov_s.str()
                  << std::fixed << std::setprecision(1)
                  << std::setw(8)  << pub_ms
                  << std::setw(9)  << all_sub_ms
                  << std::setw(8)  << a.pooled_hist.avg_us()
                  << std::setw(8)  << a.pooled_hist.percentile_us(0.50)
                  << std::setw(8)  << a.pooled_hist.percentile_us(0.95)
                  << std::setw(8)  << a.pooled_hist.percentile_us(0.99)
                  << std::setw(9)  << a.pooled_hist.percentile_us(0.999)
                  << std::setw(9)  << a.pooled_hist.max_us()
                  << std::setprecision(1) << occ_pct << "%\n";
    }

    const uint64_t legacy_sendto = total_pub_cnt * static_cast<uint64_t>(cfg.subs);
    const double db_ratio = legacy_sendto
        ? (100.0 * static_cast<double>(total_doorbells) / static_cast<double>(legacy_sendto)) : 0.0;
    const double pub_cpu_pct   = 100.0 * (static_cast<double>(pub_cpu_us) / 1e6) / wall_sec;
    const double sub_cpu_pct   = 100.0 * (static_cast<double>(sub_cpu_us) / 1e6) / wall_sec;
    const double total_cpu_pct = 100.0 * (static_cast<double>(total_cpu_us) / 1e6) / wall_sec;
    const uint64_t avg_sub_pss_kb = sub_loaded ? (sum_sub_pss_kb / sub_loaded) : 0;

    const bool pass = !agg.empty() &&
                      (total_received_msgs == total_expected_msgs) &&
                      (total_loss == 0) &&
                      (total_corrupt == 0) &&
                      (total_self_echo == 0) &&
                      (total_late_fin == 0) &&
                      (total_late_dup == 0) &&
                      (cfg.allow_overrun || total_ov_ev == 0);

    std::cout << std::string(112, '-') << "\n"
              << "Pub API Time  : avg=" << std::fixed << std::setprecision(2) << last_api_avg_us
              << "us, p99=" << last_api_p99_us << "us | BP Waits=" << total_bp_waits
              << " (Soft=" << cfg.bp_soft_pct << "%/Hard=" << cfg.bp_pct << "%)"
              << " | MaxRingOcc=" << std::setprecision(1) << max_occ_pct << "%\n"
              << "Doorbell UDP  : " << total_doorbells << " / " << legacy_sendto
              << " (" << std::setprecision(3) << db_ratio << "%)\n"
              << "Resource      : TotalCPU=" << std::setprecision(1) << total_cpu_pct
              << "% (Pub=" << pub_cpu_pct << "%, Sub=" << sub_cpu_pct
              << "%, procs=" << (cfg.subs + num_pubs + 1) << ") | HostRSS=" << host_st.rss_kb
              << "KB | AvgSubPSS=" << avg_sub_pss_kb << "KB\n";
    if (num_slow > 0) {
        std::cout << "Slow Isolation: HealthySubs=" << num_healthy << " (loss=" << total_loss
                  << ") | SlowSubs=" << num_slow << " (recv=" << slow_sub_recv
                  << ", ov=" << slow_sub_ov << ")\n";
    }
    std::cout << "Integrity     : loss=" << total_loss << ", corrupt=" << total_corrupt
              << ", self_echo=" << total_self_echo << ", ov=" << total_ov_ev
              << "(" << total_ov_sk << ") -> " << (pass ? "[PASS]" : "[FAIL]") << "\n";

    std::cout << "PERF_JSON {\"test\":\"bench\",\"pubs\":" << num_pubs
              << ",\"subs\":" << cfg.subs
              << ",\"slow_subs\":" << num_slow
              << ",\"rate\":" << cfg.rate
              << ",\"async\":" << (cfg.via_async_queue ? "true" : "false")
              << ",\"channel\":\"" << cfg.channel << "\""
              << ",\"coalesce_us\":" << cfg.coalesce_us
              << ",\"soft_bp_pct\":" << cfg.bp_soft_pct
              << ",\"soft_grace_ms\":" << cfg.bp_soft_grace_ms
              << ",\"bp_waits\":" << total_bp_waits
              << ",\"expected\":" << total_expected_msgs
              << ",\"received\":" << total_received_msgs
              << ",\"loss\":" << total_loss
              << ",\"corrupt\":" << total_corrupt
              << ",\"self_echo\":" << total_self_echo
              << ",\"overrun_events\":" << total_ov_ev
              << ",\"overrun_skipped\":" << total_ov_sk
              << ",\"pub_api_avg_us\":" << std::setprecision(2) << last_api_avg_us
              << ",\"pub_ms\":" << std::setprecision(2) << last_pub_ms
              << ",\"all_sub_ms\":" << std::setprecision(2) << last_all_sub_ms
              << ",\"avg_us\":" << std::setprecision(2) << last_avg_us
              << ",\"p99_us\":" << std::setprecision(2) << last_p99_us
              << ",\"p999_us\":" << std::setprecision(2) << last_p999_us
              << ",\"late_after_finalize\":" << total_late_fin
              << ",\"late_duplicates\":" << total_late_dup
              << ",\"recovered_notifications\":" << total_rec_db
              << ",\"doorbell_delay_avg_us\":" << std::setprecision(2) << max_db_delay_avg
              << ",\"doorbell_delay_p99_us\":" << std::setprecision(2) << max_db_delay_p99
              << ",\"doorbell_pct\":" << std::setprecision(3) << db_ratio
              << ",\"max_ring_occ_pct\":" << std::setprecision(2) << max_occ_pct
              << ",\"pub_cpu_pct\":" << std::setprecision(2) << pub_cpu_pct
              << ",\"sub_cpu_pct\":" << std::setprecision(2) << sub_cpu_pct
              << ",\"total_cpu_pct\":" << std::setprecision(2) << total_cpu_pct
              << ",\"avg_sub_pss_kb\":" << avg_sub_pss_kb
              << ",\"pass\":" << (pass ? "true" : "false") << "}\n\n";

    ShmMapping::unlink_posix_if_needed(cfg.domain_id);
    PeerRegistry::unlink_posix(cfg.domain_id);
    return pass ? 0 : 1;
}

// ============================================================================
// [시험 5] 13단계 초당 평균 정속 지속 반복 시험 (--role sustained)
// ============================================================================
int run_sustained_suite(const Config& cfg) {
    ShmMapping::unlink_posix_if_needed(cfg.domain_id);
    PeerRegistry::unlink_posix(cfg.domain_id);

    const std::string base_tmp =
#ifdef _WIN32
        "shm_sust_tmp_";
#else
        stats_tmp_prefix("shm_sust_tmp_");
#endif
    const std::string dom_s   = std::to_string(cfg.domain_id);
    const std::string rates_s = join_u32_csv(cfg.rates);
    const std::string vmode_s = (cfg.vmode == VerifyMode::FNV) ? "fnv"
                              : (cfg.vmode == VerifyMode::NONE) ? "none" : "fast64";
    const int total_runs = static_cast<int>(cfg.rates.size()) * std::max(1, cfg.rounds);
    const int safe_dur_s = std::max(120, cfg.warmup_sec + total_runs * (cfg.stage_sec + 5) + 60);

    std::cout << "======================================================================================================================\n"
              << " [TEST 5] Sustained Rate Multi-Stage Test (" << cfg.rates.size() << " stages x " << cfg.stage_sec
              << "s x " << cfg.rounds << " round(s) | " << cfg.subs << " Subs | " << cfg.size << "B)\n"
              << "  Rates   : " << rates_s << " msg/s\n"
              << "  Policy  : Coalesce=" << cfg.coalesce_us << "us | BP=Soft " << cfg.bp_soft_pct
              << "%/Hard " << cfg.bp_pct << "% | Strict 0-Loss Ceiling<="
              << (cfg.strict_max_rate ? std::to_string(cfg.strict_max_rate) : "ALL") << " msg/s\n"
              << "======================================================================================================================\n"
              << std::flush;

    std::string host_sf = base_tmp + dom_s + "_host.txt";
    std::remove(host_sf.c_str());
    ChildProc host = spawn_self(cfg.exe_path,
        {"--role", "host", "--domain", dom_s, "--topic", "__sust_host__",
         "--idle-poll-ms", std::to_string(cfg.idle_poll_ms),
         "--duration", std::to_string(safe_dur_s), "--quiet", "--stats-file", host_sf},
        "host", host_sf);
    std::this_thread::sleep_for(std::chrono::milliseconds(100));

    std::vector<ChildProc> subs;
    subs.reserve(static_cast<size_t>(cfg.subs));
    for (int i = 0; i < cfg.subs; ++i) {
        std::string sf = base_tmp + dom_s + "_sub_" + std::to_string(i) + ".txt";
        std::remove(sf.c_str());
        subs.push_back(spawn_self(cfg.exe_path,
            {"--role", "sub", "--domain", dom_s, "--topic", cfg.topic,
             "--channel", cfg.channel, "--verify-mode", vmode_s,
             "--idle-poll-ms", std::to_string(cfg.idle_poll_ms),
             "--expect-runs", std::to_string(total_runs),
             "--mark-ready", "--signal-run-done",
             "--duration", std::to_string(safe_dur_s), "--quiet", "--stats-file", sf},
            "sub", sf));
    }
    wait_for_ready_subs_barrier(cfg.domain_id, static_cast<uint32_t>(cfg.subs), 20000);

    std::string pub_sf = base_tmp + dom_s + "_pub.txt";
    std::remove(pub_sf.c_str());
    std::vector<std::string> pub_args = {
        "--role", "pub-sustained", "--domain", dom_s, "--topic", cfg.topic,
        "--channel", cfg.channel, "--verify-mode", vmode_s,
        "--size", std::to_string(cfg.size),
        "--rates", rates_s,
        "--stage-sec", std::to_string(cfg.stage_sec),
        "--warmup-sec", std::to_string(cfg.warmup_sec),
        "--rounds", std::to_string(cfg.rounds),
        "--expect-subs", std::to_string(cfg.subs),
        "--coalesce-us", std::to_string(cfg.coalesce_us),
        "--coalesce-min-peers", std::to_string(cfg.coalesce_min_peers),
        "--bp-pct", std::to_string(cfg.bp_pct),
        "--bp-soft-pct", std::to_string(cfg.bp_soft_pct),
        "--bp-soft-grace-ms", std::to_string(cfg.bp_soft_grace_ms),
        "--pace-quantum-us", std::to_string(cfg.pace_quantum_us),
        "--quiet", "--stats-file", pub_sf
    };
    if (!cfg.bp_enabled)     pub_args.push_back("--no-backpressure");
    if (cfg.via_async_queue) pub_args.push_back("--via-async-queue");
    ChildProc pub = spawn_self(cfg.exe_path, pub_args, "pub_sustained", pub_sf);

    const bool pub_finished = wait_child(pub, static_cast<uint32_t>(safe_dur_s * 1000));
    if (!pub_finished) kill_child_hard(pub);
    wait_children_parallel(subs, 8000);
    signal_domain_stop_and_wait(cfg.domain_id, subs, &host, 3000);

    ParsedStats host_st = load_stats_file(host_sf); std::remove(host_sf.c_str());
    ParsedStats pub_st  = load_stats_file(pub_sf);  std::remove(pub_sf.c_str());

    std::vector<ParsedStats> sub_stats;
    sub_stats.reserve(subs.size());
    uint64_t total_late_fin = 0, total_late_dup = 0;
    for (auto& s : subs) {
        sub_stats.push_back(load_stats_file(s.stats_file));
        total_late_fin += sub_stats.back().late_after_finalize;
        total_late_dup += sub_stats.back().late_dup_after_finalize;
        std::remove(s.stats_file.c_str());
    }

    const auto sub_by_run = index_run_reports(sub_stats, static_cast<size_t>(total_runs));

    std::cout << std::left
              << std::setw(8)  << "Target"
              << std::setw(9)  << "Achieved"
              << std::setw(18) << "Recv/Expected"
              << std::setw(9)  << "Ov(Sk)"
              << std::setw(7)  << "BP"
              << std::setw(8)  << "Avg(us)"
              << std::setw(8)  << "P99(us)"
              << std::setw(9)  << "P99.9us"
              << std::setw(13) << "1sP99Min/Max"
              << std::setw(7)  << "DB%"
              << std::setw(7)  << "Occ%"
              << std::setw(7)  << "CPU%"
              << "Status\n"
              << std::string(126, '-') << "\n";

    bool overall_pass = pub_finished && total_runs > 0 &&
                        total_late_fin == 0 && total_late_dup == 0 &&
                        pub_st.pub_runs.size() == static_cast<size_t>(total_runs);
    size_t run_index = 0;
    uint64_t pss_first_kb = 0, pss_last_kb = 0;

    for (const auto& pr : pub_st.pub_runs) {
        const double stage_sec = std::max(1e-6, static_cast<double>(pr.t1_ns - pr.t0_ns) / 1e9);
        const double achieved  = static_cast<double>(pr.count) / stage_sec;
        const uint64_t exp_tot = static_cast<uint64_t>(pr.count) * static_cast<uint64_t>(cfg.subs);

        uint64_t recv_tot = 0, dup_tot = 0, corrupt_tot = 0, echo_tot = 0, ov_ev = 0, ov_sk = 0;
        uint64_t sub_cpu_us_sum = 0;
        bool counts_ok = true;
        uint64_t max_sub_last_ns = pr.all_sub_ns;
        uint64_t pss_sum = 0, pss_cnt = 0;
        double   p99_1s_min = 1e18, p99_1s_max = 0.0;
        LatencyHistogram pooled;

        auto it = sub_by_run.find(pr.run_id);
        if (it != sub_by_run.end()) {
            for (const LatencySummary* r : it->second) {
                if (r->received_count > pr.count) counts_ok = false;
                recv_tot       += r->received_count;
                dup_tot        += r->dup_count;
                corrupt_tot    += r->corrupt_count;
                echo_tot       += r->self_echo_count;
                ov_ev          += r->overrun_events;
                ov_sk          += r->overrun_skipped;
                sub_cpu_us_sum += r->run_cpu_us;
                if (r->last_recv_ns > max_sub_last_ns) max_sub_last_ns = r->last_recv_ns;
                if (r->pss_kb > 0) { pss_sum += r->pss_kb; ++pss_cnt; }
                if (r->p99_1s_min_us > 0.0 && r->p99_1s_min_us < p99_1s_min) p99_1s_min = r->p99_1s_min_us;
                if (r->p99_1s_max_us > p99_1s_max) p99_1s_max = r->p99_1s_max_us;
                r->hist.merge_into(pooled);
            }
        }
        const uint64_t loss = (exp_tot > recv_tot) ? (exp_tot - recv_tot) : 0;
        const uint64_t avg_pss = pss_cnt ? (pss_sum / pss_cnt) : 0;
        if (pss_first_kb == 0 && avg_pss > 0) pss_first_kb = avg_pss;
        if (avg_pss > 0) pss_last_kb = avg_pss;

        const double db_pct      = exp_tot ? (100.0 * static_cast<double>(pr.doorbells) / static_cast<double>(exp_tot)) : 0.0;
        const double occ_pct     = 100.0 * static_cast<double>(pr.max_occ) / static_cast<double>(RING_SLOT_COUNT);
        const double pub_cpu_pct = 100.0 * (static_cast<double>(pr.run_cpu_us) / 1e6) / stage_sec;
        const double sub_cpu_pct = 100.0 * (static_cast<double>(sub_cpu_us_sum) / 1e6) / stage_sec;
        const double cpu_pct     = pub_cpu_pct + sub_cpu_pct;
        const double pub_ms      = stage_sec * 1000.0;
        const double all_sub_ms  = (max_sub_last_ns > pr.t0_ns)
                                       ? (static_cast<double>(max_sub_last_ns - pr.t0_ns) / 1e6) : pub_ms;
        const bool rate_met      = (pr.target_count == 0) ||
                                   (pr.count >= pr.target_count && achieved >= static_cast<double>(pr.target_rate) * 0.99);
        std::ostringstream bins_ss;
        bins_ss << "[";
        for (size_t bi = 0; bi < pr.sec_bins.size(); ++bi) {
            if (bi) bins_ss << ",";
            bins_ss << pr.sec_bins[bi];
        }
        bins_ss << "]";
        const bool is_strict  = (cfg.strict_max_rate == 0) || (pr.target_rate <= cfg.strict_max_rate);
        const bool stage_pass = !cfg.rates.empty() && pr.run_id == run_index + 1 &&
            pr.stage_id == run_index % cfg.rates.size() && pr.target_rate == cfg.rates[pr.stage_id] &&
            pr.all_sub_ns >= pr.t1_ns && pr.t1_ns > pr.t0_ns && pr.count > 0 &&
            (!pr.target_count || pr.count == pr.target_count) &&
            counts_ok && it != sub_by_run.end() && it->second.size() == static_cast<size_t>(cfg.subs) &&
            dup_tot == 0 && corrupt_tot == 0 && echo_tot == 0 && recv_tot <= exp_tot &&
            (!is_strict || (rate_met && loss == 0 && ov_ev == 0 && ov_sk == 0));
        ++run_index;
        if (!stage_pass) overall_pass = false;

        std::ostringstream ratio, ov_s, w_s;
        ratio << recv_tot << "/" << exp_tot;
        ov_s  << ov_ev << "(" << ov_sk << ")";
        if (p99_1s_min < 1e17) {
            w_s << static_cast<uint64_t>(p99_1s_min) << "/" << static_cast<uint64_t>(p99_1s_max);
        } else {
            w_s << "-";
        }

        std::cout << std::left
                  << std::setw(8)  << pr.target_rate
                  << std::setw(9)  << static_cast<uint64_t>(achieved)
                  << std::setw(18) << ratio.str()
                  << std::setw(9)  << ov_s.str()
                  << std::setw(7)  << pr.bp_waits
                  << std::fixed << std::setprecision(1)
                  << std::setw(8)  << pooled.avg_us()
                  << std::setw(8)  << pooled.percentile_us(0.99)
                  << std::setw(9)  << pooled.percentile_us(0.999)
                  << std::setw(13) << w_s.str()
                  << std::setw(7)  << db_pct
                  << std::setw(7)  << occ_pct
                  << std::setw(7)  << cpu_pct
                  << (stage_pass ? (is_strict ? "PASS" : "STRESS_OK") : "FAIL") << "\n";

        std::cout << "PERF_JSON {\"test\":\"sustained\",\"run_id\":" << pr.run_id
                  << ",\"subs\":" << cfg.subs
                  << ",\"size\":" << cfg.size
                  << ",\"stage_sec\":" << cfg.stage_sec
                  << ",\"target_rate\":" << pr.target_rate
                  << ",\"target_count\":" << pr.target_count
                  << ",\"published\":" << pr.count
                  << ",\"pub_ms\":" << std::setprecision(2) << pub_ms
                  << ",\"barrier_complete\":" << (pr.all_sub_ns ? "true" : "false")
                  << ",\"all_sub_ms\":" << std::setprecision(2) << all_sub_ms
                  << ",\"rate_met\":" << (rate_met ? "true" : "false")
                  << ",\"publish_completed_per_second\":" << bins_ss.str()
                  << ",\"duplicates\":" << dup_tot
                  << ",\"achieved_rate\":" << std::setprecision(1) << achieved
                  << ",\"coalesce_us\":" << cfg.coalesce_us
                  << ",\"soft_bp_pct\":" << cfg.bp_soft_pct
                  << ",\"pace_quantum_us\":" << cfg.pace_quantum_us
                  << ",\"expected\":" << exp_tot
                  << ",\"received\":" << recv_tot
                  << ",\"loss\":" << loss
                  << ",\"corrupt\":" << corrupt_tot
                  << ",\"self_echo\":" << echo_tot
                  << ",\"overrun_events\":" << ov_ev
                  << ",\"overrun_skipped\":" << ov_sk
                  << ",\"bp_waits\":" << pr.bp_waits
                  << ",\"pub_api_avg_us\":" << std::setprecision(2) << pr.api_avg_us
                  << ",\"avg_us\":" << std::setprecision(2) << pooled.avg_us()
                  << ",\"p99_us\":" << std::setprecision(2) << pooled.percentile_us(0.99)
                  << ",\"p999_us\":" << std::setprecision(2) << pooled.percentile_us(0.999)
                  << ",\"p99_1s_min_us\":" << std::setprecision(1) << (p99_1s_min < 1e17 ? p99_1s_min : 0.0)
                  << ",\"p99_1s_max_us\":" << std::setprecision(1) << p99_1s_max
                  << ",\"late_after_finalize\":" << total_late_fin
                  << ",\"late_duplicates\":" << total_late_dup
                  << ",\"doorbell_delay_avg_us\":" << std::setprecision(2) << pub_st.db_delay_avg_us
                  << ",\"doorbell_delay_p99_us\":" << std::setprecision(2) << pub_st.db_delay_p99_us
                  << ",\"doorbell_pct\":" << std::setprecision(3) << db_pct
                  << ",\"max_ring_occ_pct\":" << std::setprecision(2) << occ_pct
                  << ",\"pub_cpu_pct\":" << std::setprecision(2) << pub_cpu_pct
                  << ",\"sub_cpu_pct\":" << std::setprecision(2) << sub_cpu_pct
                  << ",\"total_cpu_pct\":" << std::setprecision(2) << cpu_pct
                  << ",\"avg_sub_pss_kb\":" << avg_pss
                  << ",\"strict_gate\":" << (is_strict ? "true" : "false")
                  << ",\"pass\":" << (stage_pass ? "true" : "false") << "}\n";
    }

    std::cout << std::string(126, '-') << "\n"
              << "PSS Drift     : FirstStageAvg=" << pss_first_kb << "KB -> LastStageAvg=" << pss_last_kb
              << "KB | HostRSS=" << host_st.rss_kb << "KB | Overall=" << (overall_pass ? "[PASS]" : "[FAIL]") << "\n\n";

    ShmMapping::unlink_posix_if_needed(cfg.domain_id);
    PeerRegistry::unlink_posix(cfg.domain_id);
    return overall_pass ? 0 : 1;
}

// ============================================================================
// [시험 6] 13단계 일괄 버스트 + 1초 휴지 반복 시험 (--role burst-cycle)
// ============================================================================
int run_burst_cycle_suite(const Config& cfg) {
    ShmMapping::unlink_posix_if_needed(cfg.domain_id);
    PeerRegistry::unlink_posix(cfg.domain_id);

    const std::string base_tmp =
#ifdef _WIN32
        "shm_bcyc_tmp_";
#else
        stats_tmp_prefix("shm_bcyc_tmp_");
#endif
    const std::string dom_s   = std::to_string(cfg.domain_id);
    const std::string cnts_s  = join_u32_csv(cfg.counts);
    const std::string vmode_s = (cfg.vmode == VerifyMode::FNV) ? "fnv"
                              : (cfg.vmode == VerifyMode::NONE) ? "none" : "fast64";
    const int total_runs = static_cast<int>(cfg.counts.size()) * std::max(1, cfg.cycles);
    const int safe_dur_s = std::max(120, total_runs * ((cfg.rest_ms / 1000) + 5) + 60);

    std::cout << "======================================================================================================================\n"
              << " [TEST 6] Periodic Burst + " << cfg.rest_ms << "ms Rest Cycle Test ("
              << cfg.counts.size() << " stages x " << cfg.cycles << " cycles | "
              << cfg.subs << " Subs | " << cfg.size << "B)\n"
              << "  Counts  : " << cnts_s << " msgs/cycle\n"
              << "  Policy  : Coalesce=" << cfg.coalesce_us << "us | BP=Soft " << cfg.bp_soft_pct
              << "%/Hard " << cfg.bp_pct << "% | Strict 0-Loss Ceiling<="
              << (cfg.strict_max_burst ? std::to_string(cfg.strict_max_burst) : "ALL") << " msgs\n"
              << "======================================================================================================================\n"
              << std::flush;

    std::string host_sf = base_tmp + dom_s + "_host.txt";
    std::remove(host_sf.c_str());
    ChildProc host = spawn_self(cfg.exe_path,
        {"--role", "host", "--domain", dom_s, "--topic", "__bcyc_host__",
         "--idle-poll-ms", std::to_string(cfg.idle_poll_ms),
         "--duration", std::to_string(safe_dur_s), "--quiet", "--stats-file", host_sf},
        "host", host_sf);
    std::this_thread::sleep_for(std::chrono::milliseconds(100));

    std::vector<ChildProc> subs;
    subs.reserve(static_cast<size_t>(cfg.subs));
    for (int i = 0; i < cfg.subs; ++i) {
        std::string sf = base_tmp + dom_s + "_sub_" + std::to_string(i) + ".txt";
        std::remove(sf.c_str());
        subs.push_back(spawn_self(cfg.exe_path,
            {"--role", "sub", "--domain", dom_s, "--topic", cfg.topic,
             "--channel", cfg.channel, "--verify-mode", vmode_s,
             "--idle-poll-ms", std::to_string(cfg.idle_poll_ms),
             "--expect-runs", std::to_string(total_runs),
             "--mark-ready", "--signal-run-done",
             "--duration", std::to_string(safe_dur_s), "--quiet", "--stats-file", sf},
            "sub", sf));
    }
    wait_for_ready_subs_barrier(cfg.domain_id, static_cast<uint32_t>(cfg.subs), 20000);

    std::string pub_sf = base_tmp + dom_s + "_pub.txt";
    std::remove(pub_sf.c_str());
    std::vector<std::string> pub_args = {
        "--role", "pub-burst-cycle", "--domain", dom_s, "--topic", cfg.topic,
        "--channel", cfg.channel, "--verify-mode", vmode_s,
        "--size", std::to_string(cfg.size),
        "--counts", cnts_s,
        "--cycles", std::to_string(cfg.cycles),
        "--warmup-cycles", std::to_string(cfg.warmup_cycles),
        "--rest-ms", std::to_string(cfg.rest_ms),
        "--expect-subs", std::to_string(cfg.subs),
        "--coalesce-us", std::to_string(cfg.coalesce_us),
        "--coalesce-min-peers", std::to_string(cfg.coalesce_min_peers),
        "--bp-pct", std::to_string(cfg.bp_pct),
        "--bp-soft-pct", std::to_string(cfg.bp_soft_pct),
        "--bp-soft-grace-ms", std::to_string(cfg.bp_soft_grace_ms),
        "--pace-quantum-us", std::to_string(cfg.pace_quantum_us),
        "--quiet", "--stats-file", pub_sf
    };
    if (!cfg.bp_enabled)     pub_args.push_back("--no-backpressure");
    if (cfg.via_async_queue) pub_args.push_back("--via-async-queue");
    ChildProc pub = spawn_self(cfg.exe_path, pub_args, "pub_burst_cycle", pub_sf);

    const bool pub_finished = wait_child(pub, static_cast<uint32_t>(safe_dur_s * 1000));
    if (!pub_finished) kill_child_hard(pub);
    wait_children_parallel(subs, 8000);
    signal_domain_stop_and_wait(cfg.domain_id, subs, &host, 3000);

    ParsedStats host_st = load_stats_file(host_sf); std::remove(host_sf.c_str());
    ParsedStats pub_st  = load_stats_file(pub_sf);  std::remove(pub_sf.c_str());

    std::vector<ParsedStats> sub_stats;
    sub_stats.reserve(subs.size());
    uint64_t total_late_fin = 0, total_late_dup = 0;
    for (auto& s : subs) {
        sub_stats.push_back(load_stats_file(s.stats_file));
        total_late_fin += sub_stats.back().late_after_finalize;
        total_late_dup += sub_stats.back().late_dup_after_finalize;
        std::remove(s.stats_file.c_str());
    }

    const auto sub_by_run = index_run_reports(sub_stats, static_cast<size_t>(total_runs));

    std::map<uint32_t, std::vector<const PubRunRecord*>> pub_by_stage;
    for (const auto& pr : pub_st.pub_runs) {
        pub_by_stage[pr.stage_id].push_back(&pr);
    }

    std::cout << std::left
              << std::setw(7)  << "Burst"
              << std::setw(18) << "Recv/Expected"
              << std::setw(8)  << "Ov(Sk)"
              << std::setw(7)  << "BP"
              << std::setw(9)  << "PubAvgMs"
              << std::setw(10) << "SubAvgMs"
              << std::setw(10) << "SubP95Ms"
              << std::setw(9)  << "WakeP99"
              << std::setw(8)  << "P99(us)"
              << std::setw(9)  << "P99.9us"
              << std::setw(7)  << "Occ%"
              << std::setw(9)  << "RestCPU%"
              << "Status\n"
              << std::string(126, '-') << "\n";

    bool overall_pass = pub_finished && total_runs > 0 &&
                        total_late_fin == 0 && total_late_dup == 0 &&
                        pub_by_stage.size() == cfg.counts.size() &&
                        pub_st.pub_runs.size() == static_cast<size_t>(total_runs);
    uint64_t pss_first_kb = 0, pss_last_kb = 0;

    for (const auto& kv : pub_by_stage) {
        const auto& prs = kv.second;
        if (prs.empty()) continue;
        if (kv.first >= cfg.counts.size()) {
            overall_pass = false;
            continue;
        }
        const uint32_t burst_cnt = cfg.counts[kv.first];
        bool cycles_ok = prs.size() == static_cast<size_t>(cfg.cycles);
        size_t expected_id = static_cast<size_t>(kv.first) * static_cast<size_t>(cfg.cycles) + 1;

        uint64_t exp_tot = 0, recv_tot = 0, corrupt_tot = 0, echo_tot = 0;
        uint64_t ov_ev = 0, ov_sk = 0, bp_sum = 0, db_sum = 0, max_occ = 0;
        uint64_t rest_cpu_us_sum = 0, rest_samples = 0;
        uint64_t pss_sum = 0, pss_cnt = 0;
        std::vector<double> pub_ms_vec, sub_ms_vec;
        LatencyHistogram pooled, wake_hist;

        for (const PubRunRecord* pr : prs) {
            exp_tot += static_cast<uint64_t>(pr->count) * static_cast<uint64_t>(cfg.subs);
            bp_sum  += pr->bp_waits;
            db_sum  += pr->doorbells;
            if (pr->max_occ > max_occ) max_occ = pr->max_occ;

            const double p_ms = static_cast<double>(pr->t1_ns - pr->t0_ns) / 1e6;
            pub_ms_vec.push_back(p_ms);

            const uint64_t cyc_exp = static_cast<uint64_t>(pr->count) * static_cast<uint64_t>(cfg.subs);
            uint64_t cyc_recv = 0, cyc_dup = 0, cyc_corrupt = 0, cyc_echo = 0, cyc_ov_ev = 0, cyc_ov_sk = 0;
            uint64_t cyc_sub_cpu_us = 0;
            LatencyHistogram cyc_hist;

            bool counts_ok = true;
            uint64_t max_sub_last_ns = pr->all_sub_ns;
            auto it = sub_by_run.find(pr->run_id);
            if (it != sub_by_run.end()) {
                for (const LatencySummary* r : it->second) {
                    if (r->received_count > pr->count) counts_ok = false;
                    cyc_recv       += r->received_count;
                    cyc_dup        += r->dup_count;
                    cyc_corrupt    += r->corrupt_count;
                    cyc_echo       += r->self_echo_count;
                    cyc_ov_ev      += r->overrun_events;
                    cyc_ov_sk      += r->overrun_skipped;
                    cyc_sub_cpu_us += r->run_cpu_us;
                    r->hist.merge_into(cyc_hist);

                    recv_tot    += r->received_count;
                    corrupt_tot += r->corrupt_count;
                    echo_tot    += r->self_echo_count;
                    ov_ev       += r->overrun_events;
                    ov_sk       += r->overrun_skipped;
                    if (r->last_recv_ns > max_sub_last_ns) max_sub_last_ns = r->last_recv_ns;
                    if (r->cold_wake_ns > 0) wake_hist.record_ns(r->cold_wake_ns);
                    if (pr->run_id > 1) {
                        rest_cpu_us_sum += r->rest_cpu_us;
                        ++rest_samples;
                    }
                    if (r->pss_kb > 0) { pss_sum += r->pss_kb; ++pss_cnt; }
                    r->hist.merge_into(pooled);
                }
            }
            const double s_ms = (max_sub_last_ns > pr->t0_ns)
                ? (static_cast<double>(max_sub_last_ns - pr->t0_ns) / 1e6) : p_ms;
            sub_ms_vec.push_back(s_ms);

            const uint64_t cyc_loss = (cyc_exp > cyc_recv) ? (cyc_exp - cyc_recv) : 0;
            const bool cyc_strict = (cfg.strict_max_burst == 0) || (burst_cnt <= cfg.strict_max_burst);
            const bool cyc_pass = pr->run_id == expected_id && pr->count == burst_cnt &&
                pr->all_sub_ns >= pr->t1_ns && pr->t1_ns > pr->t0_ns &&
                counts_ok && it != sub_by_run.end() && it->second.size() == static_cast<size_t>(cfg.subs) &&
                cyc_dup == 0 && cyc_corrupt == 0 && cyc_echo == 0 && cyc_recv <= cyc_exp &&
                (!cyc_strict || (cyc_loss == 0 && cyc_ov_ev == 0 && cyc_ov_sk == 0));
            ++expected_id;
            if (!cyc_pass) cycles_ok = false;
            const double cyc_sec  = std::max(1e-6, s_ms / 1000.0);
            const double cyc_pub_cpu = 100.0 * (static_cast<double>(pr->run_cpu_us) / 1e6) / cyc_sec;
            const double cyc_sub_cpu = 100.0 * (static_cast<double>(cyc_sub_cpu_us) / 1e6) / cyc_sec;
            std::cout << "PERF_JSON {\"test\":\"burst_run\",\"run_id\":" << pr->run_id
                      << ",\"subs\":" << cfg.subs
                      << ",\"burst_count\":" << burst_cnt
                      << ",\"expected\":" << cyc_exp
                      << ",\"received\":" << cyc_recv
                      << ",\"loss\":" << cyc_loss
                      << ",\"duplicates\":" << cyc_dup
                      << ",\"corrupt\":" << cyc_corrupt
                      << ",\"self_echo\":" << cyc_echo
                      << ",\"overrun_events\":" << cyc_ov_ev
                      << ",\"overrun_skipped\":" << cyc_ov_sk
                      << ",\"pub_ms\":" << std::fixed << std::setprecision(3) << p_ms
                      << ",\"barrier_complete\":" << (pr->all_sub_ns ? "true" : "false")
                      << ",\"all_sub_ms\":" << std::setprecision(3) << s_ms
                      << ",\"gap_ms\":" << std::setprecision(2) << pr->gap_ms
                      << ",\"avg_us\":" << std::setprecision(2) << cyc_hist.avg_us()
                      << ",\"p99_us\":" << std::setprecision(2) << cyc_hist.percentile_us(0.99)
                      << ",\"p999_us\":" << std::setprecision(2) << cyc_hist.percentile_us(0.999)
                      << ",\"pub_cpu_pct\":" << std::setprecision(1) << cyc_pub_cpu
                      << ",\"sub_cpu_pct\":" << std::setprecision(1) << cyc_sub_cpu
                      << ",\"pass\":" << (cyc_pass ? "true" : "false") << "}\n";
        }

        auto vec_avg = [](const std::vector<double>& v) {
            return v.empty() ? 0.0 : (std::accumulate(v.begin(), v.end(), 0.0) / static_cast<double>(v.size()));
        };
        auto vec_pct = [](std::vector<double> v, double p) {
            if (v.empty()) return 0.0;
            std::sort(v.begin(), v.end());
            const size_t idx = std::min(v.size() - 1,
                static_cast<size_t>(std::ceil(p * static_cast<double>(v.size())) - 1));
            return v[idx];
        };

        const double pub_avg_ms  = vec_avg(pub_ms_vec);
        const double sub_avg_ms  = vec_avg(sub_ms_vec);
        const double sub_p95_ms  = vec_pct(sub_ms_vec, 0.95);
        const double sub_max_ms  = vec_pct(sub_ms_vec, 1.00);
        const double wake_p99_us = wake_hist.percentile_us(0.99);
        const double occ_pct     = 100.0 * static_cast<double>(max_occ) / static_cast<double>(RING_SLOT_COUNT);
        const double db_pct      = exp_tot ? (100.0 * static_cast<double>(db_sum) / static_cast<double>(exp_tot)) : 0.0;
        const double rest_sec    = std::max(0.001, static_cast<double>(cfg.rest_ms) / 1000.0);
        const double rest_cpu_per_proc_pct = rest_samples
            ? (100.0 * (static_cast<double>(rest_cpu_us_sum) / (1e6 * static_cast<double>(rest_samples))) / rest_sec) : 0.0;
        const uint64_t avg_pss   = pss_cnt ? (pss_sum / pss_cnt) : 0;
        if (pss_first_kb == 0 && avg_pss > 0) pss_first_kb = avg_pss;
        if (avg_pss > 0) pss_last_kb = avg_pss;

        const uint64_t loss    = (exp_tot > recv_tot) ? (exp_tot - recv_tot) : 0;
        const bool is_strict   = (cfg.strict_max_burst == 0) || (burst_cnt <= cfg.strict_max_burst);
        const bool stage_pass  = cycles_ok && (corrupt_tot == 0 && echo_tot == 0) &&
                                 (!is_strict || (loss == 0 && ov_ev == 0));
        if (!stage_pass) overall_pass = false;

        std::ostringstream ratio, ov_s;
        ratio << recv_tot << "/" << exp_tot;
        ov_s  << ov_ev << "(" << ov_sk << ")";

        std::cout << std::left
                  << std::setw(7)  << burst_cnt
                  << std::setw(18) << ratio.str()
                  << std::setw(8)  << ov_s.str()
                  << std::setw(7)  << bp_sum
                  << std::fixed << std::setprecision(1)
                  << std::setw(9)  << pub_avg_ms
                  << std::setw(10) << sub_avg_ms
                  << std::setw(10) << sub_p95_ms
                  << std::setw(9)  << wake_p99_us
                  << std::setw(8)  << pooled.percentile_us(0.99)
                  << std::setw(9)  << pooled.percentile_us(0.999)
                  << std::setw(7)  << occ_pct
                  << std::setprecision(2) << std::setw(9) << rest_cpu_per_proc_pct
                  << (stage_pass ? (is_strict ? "PASS" : "STRESS_OK") : "FAIL") << "\n";

        std::cout << "PERF_JSON {\"test\":\"burst_cycle\",\"subs\":" << cfg.subs
                  << ",\"size\":" << cfg.size
                  << ",\"burst_count\":" << burst_cnt
                  << ",\"cycles\":" << prs.size()
                  << ",\"rest_ms\":" << cfg.rest_ms
                  << ",\"coalesce_us\":" << cfg.coalesce_us
                  << ",\"soft_bp_pct\":" << cfg.bp_soft_pct
                  << ",\"expected\":" << exp_tot
                  << ",\"received\":" << recv_tot
                  << ",\"loss\":" << loss
                  << ",\"corrupt\":" << corrupt_tot
                  << ",\"self_echo\":" << echo_tot
                  << ",\"overrun_events\":" << ov_ev
                  << ",\"overrun_skipped\":" << ov_sk
                  << ",\"bp_waits\":" << bp_sum
                  << ",\"cycle_pub_ms_avg\":" << std::setprecision(2) << pub_avg_ms
                  << ",\"cycle_all_sub_ms_avg\":" << std::setprecision(2) << sub_avg_ms
                  << ",\"cycle_all_sub_ms_p95\":" << std::setprecision(2) << sub_p95_ms
                  << ",\"cycle_all_sub_ms_max\":" << std::setprecision(2) << sub_max_ms
                  << ",\"cycle_1_all_sub_ms\":" << std::setprecision(2) << (sub_ms_vec.empty() ? 0.0 : sub_ms_vec.front())
                  << ",\"cold_wake_p99_us\":" << std::setprecision(1) << wake_p99_us
                  << ",\"avg_us\":" << std::setprecision(2) << pooled.avg_us()
                  << ",\"p99_us\":" << std::setprecision(2) << pooled.percentile_us(0.99)
                  << ",\"p999_us\":" << std::setprecision(2) << pooled.percentile_us(0.999)
                  << ",\"late_after_finalize\":" << total_late_fin
                  << ",\"late_duplicates\":" << total_late_dup
                  << ",\"doorbell_delay_avg_us\":" << std::setprecision(2) << pub_st.db_delay_avg_us
                  << ",\"doorbell_delay_p99_us\":" << std::setprecision(2) << pub_st.db_delay_p99_us
                  << ",\"doorbell_pct\":" << std::setprecision(3) << db_pct
                  << ",\"max_ring_occ_pct\":" << std::setprecision(2) << occ_pct
                  << ",\"rest_idle_cpu_per_proc_pct\":" << std::setprecision(3) << rest_cpu_per_proc_pct
                  << ",\"avg_sub_pss_kb\":" << avg_pss
                  << ",\"strict_gate\":" << (is_strict ? "true" : "false")
                  << ",\"pass\":" << (stage_pass ? "true" : "false") << "}\n";
    }

    std::cout << std::string(126, '-') << "\n"
              << "PSS Drift     : FirstStageAvg=" << pss_first_kb << "KB -> LastStageAvg=" << pss_last_kb
              << "KB | HostRSS=" << host_st.rss_kb << "KB | Overall=" << (overall_pass ? "[PASS]" : "[FAIL]") << "\n\n";

    ShmMapping::unlink_posix_if_needed(cfg.domain_id);
    PeerRegistry::unlink_posix(cfg.domain_id);
    return overall_pass ? 0 : 1;
}

// ============================================================================
// [시험 2] 혼재 통합 시험 (--role mixed)
// ============================================================================
int run_mixed_suite(const Config& cfg) {
    ShmMapping::unlink_posix_if_needed(cfg.domain_id);
    PeerRegistry::unlink_posix(cfg.domain_id);

    const std::string base_tmp =
#ifdef _WIN32
        "shm_mixed_tmp_";
#else
        stats_tmp_prefix("shm_mixed_tmp_");
#endif
    const std::string dom_s   = std::to_string(cfg.domain_id);
    const uint32_t total_rate = (cfg.rate > 0) ? cfg.rate : 10000;
    if (cfg.duration_s <= 0 || cfg.hf_pubs <= 0 || cfg.hf_subs <= 0 ||
        static_cast<uint32_t>(cfg.hf_pubs) > total_rate) return 1;
    const uint32_t per_hf_pub = total_rate / static_cast<uint32_t>(cfg.hf_pubs);
    const uint32_t remainder = total_rate % static_cast<uint32_t>(cfg.hf_pubs);
    const std::string dur_s   = std::to_string(cfg.duration_s + 30);

    std::cout << "==========================================================================================================\n"
              << " [TEST 2] Mixed Workload Test (High-Freq Varied-Size SHM + Low-Freq UDP + 0-msg/s Idle Apps)\n"
              << "  High-Freq SHM : " << cfg.hf_pubs << " Pubs (" << per_hf_pub << " msg/s each, 64..1900B mixed) -> "
              << cfg.hf_subs << " Subs (Coalesce=" << cfg.coalesce_us << "us)\n"
              << "  Low-Freq  UDP : 1 Pub (5 msg/s, 256B) -> " << cfg.lf_subs << " Subs\n"
              << "  Idle Apps UDP : " << cfg.idle_subs << " Subs (0 msg/s during storm, 1 sporadic msg at end)\n"
              << "  Duration      : " << cfg.duration_s << "s\n"
              << "==========================================================================================================\n"
              << std::flush;

    const uint64_t wall_t0 = steady_now_ns();

    std::string host_sf = base_tmp + dom_s + "_host.txt";
    std::remove(host_sf.c_str());
    ChildProc host = spawn_self(cfg.exe_path,
        {"--role", "host", "--domain", dom_s, "--topic", "TopicHighFreq",
         "--duration", dur_s, "--quiet", "--stats-file", host_sf},
        "host", host_sf);
    std::this_thread::sleep_for(std::chrono::milliseconds(100));

    std::vector<ChildProc> hf_subs, lf_subs, idle_subs;
    for (int i = 0; i < cfg.hf_subs; ++i) {
        std::string sf = base_tmp + dom_s + "_hf_sub_" + std::to_string(i) + ".txt";
        std::remove(sf.c_str());
        hf_subs.push_back(spawn_self(cfg.exe_path,
            {"--role", "sub", "--domain", dom_s, "--topic", "TopicHighFreq",
             "--channel", "shm", "--mark-ready", "--duration", dur_s, "--quiet", "--stats-file", sf},
            "hf_sub", sf));
    }
    for (int i = 0; i < cfg.lf_subs; ++i) {
        std::string sf = base_tmp + dom_s + "_lf_sub_" + std::to_string(i) + ".txt";
        std::remove(sf.c_str());
        lf_subs.push_back(spawn_self(cfg.exe_path,
            {"--role", "sub", "--domain", dom_s, "--topic", "TopicLowFreq",
             "--channel", "udp", "--mark-ready", "--duration", dur_s, "--quiet", "--stats-file", sf},
            "lf_sub", sf));
    }
    for (int i = 0; i < cfg.idle_subs; ++i) {
        std::string sf = base_tmp + dom_s + "_idle_sub_" + std::to_string(i) + ".txt";
        std::remove(sf.c_str());
        idle_subs.push_back(spawn_self(cfg.exe_path,
            {"--role", "sub", "--domain", dom_s, "--topic", "TopicIdleSporadic",
             "--channel", "udp", "--mark-ready", "--duration", dur_s, "--quiet", "--stats-file", sf},
            "idle_sub", sf));
    }

    const uint32_t total_expected_subs = static_cast<uint32_t>(cfg.hf_subs + cfg.lf_subs + cfg.idle_subs);
    wait_for_ready_subs_barrier(cfg.domain_id, total_expected_subs, 15000);

    auto launch = [&](std::vector<std::string> args, const char* role, const std::string& file) {
        if (cfg.sync_route) {
            args.push_back("--sync-route");
            args.push_back("--writer-lock-wait-us");
            args.push_back(std::to_string(cfg.writer_lock_wait_us));
            args.push_back("--send-retry-limit");
            args.push_back(std::to_string(cfg.send_retry_limit));
            args.push_back("--send-retry-budget-us");
            args.push_back(std::to_string(cfg.send_retry_budget_us));
        }
        return spawn_self(cfg.exe_path, args, role, file);
    };
    std::vector<ChildProc> hf_pubs;
    for (int i = 0; i < cfg.hf_pubs; ++i) {
        std::string sf = base_tmp + dom_s + "_hf_pub_" + std::to_string(i) + ".txt";
        std::remove(sf.c_str());
        hf_pubs.push_back(launch(
            {"--role", "pub", "--domain", dom_s, "--topic", "TopicHighFreq",
             "--channel", "shm", "--count", "0", "--mixed-sizes",
             "--rate", std::to_string(per_hf_pub + (static_cast<uint32_t>(i) < remainder ? 1u : 0u)),
             "--coalesce-us", std::to_string(cfg.coalesce_us),
             "--coalesce-min-peers", std::to_string(cfg.coalesce_min_peers),
             "--bp-soft-pct", std::to_string(cfg.bp_soft_pct),
            "--bp-soft-grace-ms", std::to_string(cfg.bp_soft_grace_ms),
            "--pace-quantum-us", std::to_string(cfg.pace_quantum_us),
             "--duration", std::to_string(cfg.duration_s),
             "--warmup-ms", "50", "--quiet", "--stats-file", sf},
            "hf_pub", sf));
    }

    const uint32_t lf_count = static_cast<uint32_t>(std::max(5, cfg.duration_s * 5));
    std::string lf_pub_sf = base_tmp + dom_s + "_lf_pub.txt";
    std::remove(lf_pub_sf.c_str());
    ChildProc lf_pub = launch(
        {"--role", "pub", "--domain", dom_s, "--topic", "TopicLowFreq",
         "--channel", "udp", "--sizes", "256", "--counts", std::to_string(lf_count),
         "--rate", "5", "--warmup-ms", "50", "--quiet", "--stats-file", lf_pub_sf},
        "lf_pub", lf_pub_sf);

    wait_children_parallel(hf_pubs, static_cast<uint32_t>((cfg.duration_s + 15) * 1000));
    wait_child(lf_pub, 15000);

    std::string idle_pub_sf = base_tmp + dom_s + "_idle_pub.txt";
    std::remove(idle_pub_sf.c_str());
    ChildProc idle_pub = launch(
        {"--role", "pub", "--domain", dom_s, "--topic", "TopicIdleSporadic",
         "--channel", "udp", "--sizes", "128", "--counts", "1",
         "--rate", "0", "--warmup-ms", "50", "--quiet", "--stats-file", idle_pub_sf},
        "idle_pub", idle_pub_sf);
    wait_child(idle_pub, 5000);
    std::this_thread::sleep_for(std::chrono::milliseconds(200));

    std::vector<ChildProc> all_subs;
    all_subs.insert(all_subs.end(), hf_subs.begin(), hf_subs.end());
    all_subs.insert(all_subs.end(), lf_subs.begin(), lf_subs.end());
    all_subs.insert(all_subs.end(), idle_subs.begin(), idle_subs.end());
    signal_domain_stop_and_wait(cfg.domain_id, all_subs, &host, 3000);
    const double wall_sec = std::max(1e-6, static_cast<double>(steady_now_ns() - wall_t0) / 1e9);

    LatencyHistogram send_latency;
    uint64_t send_failures = 0, send_retries = 0, retry_success = 0, retry_fail = 0;
    uint64_t hf_pub_total = 0, hf_db_total = 0, hf_bp_total = 0;
    uint64_t total_cpu_us = 0, idle_cpu_us = 0;
    ParsedStats host_st = load_stats_file(host_sf);
    total_cpu_us += host_st.cpu_us;
    std::remove(host_sf.c_str());

    for (auto& p : hf_pubs) {
        ParsedStats st = load_stats_file(p.stats_file);
        if (st.send_latency) send_latency.merge(*st.send_latency);
        send_failures += st.send_failures;
        send_retries  += st.send_retries;
        retry_success += st.retry_success;
        retry_fail    += st.retry_fail;
        hf_pub_total += st.pub;
        hf_db_total  += st.doorbell;
        hf_bp_total  += st.bp_waits;
        total_cpu_us += st.cpu_us;
        std::remove(p.stats_file.c_str());
    }
    ParsedStats lf_pub_st   = load_stats_file(lf_pub_sf);   std::remove(lf_pub_sf.c_str());
    ParsedStats idle_pub_st = load_stats_file(idle_pub_sf); std::remove(idle_pub_sf.c_str());
    total_cpu_us += lf_pub_st.cpu_us + idle_pub_st.cpu_us;
    send_failures += lf_pub_st.send_failures + idle_pub_st.send_failures;

    uint64_t hf_recv = 0, hf_ov = 0, hf_corrupt = 0;
    uint64_t lf_recv = 0, lf_ov = 0, lf_corrupt = 0;
    uint64_t idle_recv = 0, idle_ov = 0, idle_corrupt = 0;
    int hf_ok = 0, lf_ok = 0, idle_ok = 0;

    for (size_t i = 0; i < all_subs.size(); ++i) {
        ParsedStats st = load_stats_file(all_subs[i].stats_file);
        std::remove(all_subs[i].stats_file.c_str());
        total_cpu_us += st.cpu_us;
        if (all_subs[i].role == "hf_sub") {
            hf_recv += st.recv; hf_ov += st.ov_ev; hf_corrupt += st.corrupt;
            if (st.recv == hf_pub_total && st.recv > 0 && st.corrupt == 0 && st.self_echo == 0) ++hf_ok;
        } else if (all_subs[i].role == "lf_sub") {
            lf_recv += st.recv; lf_ov += st.ov_ev; lf_corrupt += st.corrupt;
            if (st.recv == lf_count && st.corrupt == 0) ++lf_ok;
        } else {
            idle_recv += st.recv; idle_ov += st.ov_ev; idle_corrupt += st.corrupt;
            idle_cpu_us += st.cpu_us;
            if (st.recv == 1 && st.ov_ev == 0 && st.corrupt == 0) ++idle_ok;
        }
    }

    const uint64_t hf_expected   = hf_pub_total * static_cast<uint64_t>(cfg.hf_subs);
    const uint64_t lf_expected   = static_cast<uint64_t>(lf_count) * static_cast<uint64_t>(cfg.lf_subs);
    const uint64_t idle_expected = static_cast<uint64_t>(cfg.idle_subs);
    const double   idle_cpu_pct  = 100.0 * (static_cast<double>(idle_cpu_us) / 1e6) / wall_sec;
    const double   total_cpu_pct = 100.0 * (static_cast<double>(total_cpu_us) / 1e6) / wall_sec;
    const double   db_pct        = hf_expected
        ? (100.0 * static_cast<double>(hf_db_total) / static_cast<double>(hf_expected)) : 0.0;

    const uint64_t target = static_cast<uint64_t>(total_rate) * cfg.duration_s;
    const bool rate_met = target > 0 && static_cast<double>(hf_pub_total) >= 0.99 * static_cast<double>(target);
    const bool pass = rate_met && send_failures == 0 &&
                      (!cfg.sync_route || send_latency.count() == hf_pub_total) &&
                      (hf_corrupt == 0 && lf_corrupt == 0 && idle_corrupt == 0) &&
                      (hf_ok == cfg.hf_subs) &&
                      (lf_ok == cfg.lf_subs) &&
                      (idle_ok == cfg.idle_subs) &&
                      (idle_ov == 0 && lf_ov == 0) &&
                      (hf_ov == 0) &&
                      (hf_recv >= hf_expected);

    std::cout << "  [High-Freq SHM] Pub=" << hf_pub_total
              << " | Recv=" << hf_recv << "/" << hf_expected
              << " | Ov=" << hf_ov << " | BP=" << hf_bp_total
              << " | Doorbell=" << hf_db_total << " (" << std::fixed << std::setprecision(2) << db_pct << "%)\n"
              << "  [Low-Freq  UDP] Pub=" << lf_pub_st.pub
              << " | Recv=" << lf_recv << "/" << lf_expected
              << " | Healthy=" << lf_ok << "/" << cfg.lf_subs << " | Ov=" << lf_ov << "\n"
              << "  [Idle 0/s  UDP] SporadicRecv=" << idle_recv << "/" << idle_expected
              << " | Healthy=" << idle_ok << "/" << cfg.idle_subs
              << " | FalseOv=" << idle_ov
              << " | IdleGroupCPU=" << std::setprecision(2) << idle_cpu_pct << "%\n"
              << "  [System       ] TotalCPU=" << total_cpu_pct
              << "% | Corrupt=" << (hf_corrupt + lf_corrupt + idle_corrupt)
              << " -> " << (pass ? "[PASS]" : "[FAIL]") << "\n";

    std::cout << "PERF_JSON {\"test\":\"mixed\",\"hf_subs\":" << cfg.hf_subs
              << ",\"lf_subs\":" << cfg.lf_subs << ",\"idle_subs\":" << cfg.idle_subs
              << ",\"duration_s\":" << cfg.duration_s
              << ",\"sync_route\":" << (cfg.sync_route ? "true" : "false")
              << ",\"hf_target\":" << target << ",\"hf_published\":" << hf_pub_total
              << ",\"rate_met\":" << (rate_met ? "true" : "false")
              << ",\"writer_lock_wait_us\":" << cfg.writer_lock_wait_us
              << ",\"retry_limit\":" << cfg.send_retry_limit
              << ",\"send_failures\":" << send_failures
              << ",\"send_retries\":" << send_retries
              << ",\"retry_success\":" << retry_success
              << ",\"retry_fail\":" << retry_fail
              << ",\"hf_api_samples\":" << send_latency.count()
              << ",\"hf_api_avg_us\":" << send_latency.avg_us()
              << ",\"hf_api_p99_us\":" << send_latency.percentile_us(0.99)
              << ",\"hf_api_max_us\":" << send_latency.max_us()
              << ",\"hf_recv\":" << hf_recv << ",\"hf_expected\":" << hf_expected
              << ",\"lf_recv\":" << lf_recv << ",\"lf_expected\":" << lf_expected
              << ",\"idle_recv\":" << idle_recv << ",\"idle_expected\":" << idle_expected
              << ",\"hf_ov\":" << hf_ov << ",\"idle_ov\":" << idle_ov
              << ",\"bp_waits\":" << hf_bp_total
              << ",\"doorbell_pct\":" << std::setprecision(3) << db_pct
              << ",\"idle_cpu_pct\":" << std::setprecision(2) << idle_cpu_pct
              << ",\"total_cpu_pct\":" << std::setprecision(2) << total_cpu_pct
              << ",\"pass\":" << (pass ? "true" : "false") << "}\n\n";

    ShmMapping::unlink_posix_if_needed(cfg.domain_id);
    PeerRegistry::unlink_posix(cfg.domain_id);
    return pass ? 0 : 1;
}

// ============================================================================
// [시험 3] 복수 Pub + 복수 Sub 동적 랜덤 추가/정상삭제/강제종료 (--role chaos)
// ============================================================================
int run_chaos_suite(const Config& cfg) {
    ShmMapping::unlink_posix_if_needed(cfg.domain_id);
    PeerRegistry::unlink_posix(cfg.domain_id);

    const std::string base_tmp =
#ifdef _WIN32
        "shm_chaos_tmp_";
#else
        stats_tmp_prefix("shm_chaos_tmp_");
#endif
    const std::string dom_s  = std::to_string(cfg.domain_id);
    const uint32_t pub_rate  = (cfg.rate > 0) ? cfg.rate : 1500;
    const std::string dur_s  = std::to_string(cfg.duration_s + 30);

    std::cout << "==========================================================================================================\n"
              << " [TEST 3] Multi-Pub / Multi-Sub Dynamic Random Add & Delete/Hard-Kill Chaos Test\n"
              << "  Initial : 1 Host + " << cfg.pubs << " Pubs + " << cfg.subs << " Subs"
              << " | Size: " << cfg.size << "B | Per-Pub Rate: " << pub_rate << " msg/s\n"
              << "  Chaos   : Duration=" << cfg.duration_s << "s | Event Interval=" << cfg.interval_ms << "ms\n"
              << "==========================================================================================================\n"
              << std::flush;

    std::string host_sf = base_tmp + dom_s + "_host.txt";
    std::remove(host_sf.c_str());
    ChildProc host = spawn_self(cfg.exe_path,
        {"--role", "host", "--domain", dom_s, "--topic", cfg.topic,
         "--duration", dur_s, "--quiet", "--stats-file", host_sf},
        "host", host_sf);
    std::this_thread::sleep_for(std::chrono::milliseconds(100));

    int next_id = 0;
    std::vector<ChildProc> pubs, subs;
    std::vector<std::string> completed_sub_files, dynamic_sub_files;

    auto spawn_pub_child = [&]() {
        std::string sf = base_tmp + dom_s + "_pub_" + std::to_string(next_id++) + ".txt";
        std::remove(sf.c_str());
        pubs.push_back(spawn_self(cfg.exe_path,
            {"--role", "pub", "--domain", dom_s, "--topic", cfg.topic,
             "--size", std::to_string(cfg.size), "--count", "0",
             "--rate", std::to_string(pub_rate), "--duration", dur_s,
             "--coalesce-us", std::to_string(cfg.coalesce_us),
             "--warmup-ms", "40", "--quiet", "--stats-file", sf},
            "pub", sf));
    };

    auto spawn_sub_child = [&](bool is_dynamic) {
        std::string sf = base_tmp + dom_s + "_sub_" + std::to_string(next_id++) + ".txt";
        std::remove(sf.c_str());
        subs.push_back(spawn_self(cfg.exe_path,
            {"--role", "sub", "--domain", dom_s, "--topic", cfg.topic,
             "--mark-ready", "--duration", dur_s, "--quiet", "--stats-file", sf},
            "sub", sf));
        if (is_dynamic) dynamic_sub_files.push_back(sf);
    };

    for (int i = 0; i < cfg.subs; ++i) spawn_sub_child(false);
    wait_for_ready_subs_barrier(cfg.domain_id, static_cast<uint32_t>(cfg.subs), 10000);
    for (int i = 0; i < cfg.pubs; ++i) spawn_pub_child();

    std::mt19937 rng(20261218u);
    int ev_add_pub = 0, ev_add_sub = 0;
    int ev_del_pub = 0, ev_kill_pub = 0;
    int ev_del_sub = 0, ev_kill_sub = 0;

    const auto start_tp = std::chrono::steady_clock::now();
    const auto end_tp   = start_tp + std::chrono::seconds(cfg.duration_s);

    while (std::chrono::steady_clock::now() < end_tp) {
        std::this_thread::sleep_for(std::chrono::milliseconds(cfg.interval_ms));
        const int action = static_cast<int>(rng() % 6);
        const double elapsed_s = std::chrono::duration<double>(
            std::chrono::steady_clock::now() - start_tp).count();

        if (action == 0 && pubs.size() < 12) {
            spawn_pub_child();
            ++ev_add_pub;
            std::cout << "  [t=" << std::fixed << std::setprecision(1) << elapsed_s
                      << "s] + ADD_PUB       (pubs=" << pubs.size() << ", subs=" << subs.size() << ")\n" << std::flush;
        } else if (action == 1 && subs.size() < 32) {
            spawn_sub_child(true);
            ++ev_add_sub;
            std::cout << "  [t=" << std::fixed << std::setprecision(1) << elapsed_s
                      << "s] + ADD_SUB       (pubs=" << pubs.size() << ", subs=" << subs.size() << ")\n" << std::flush;
        } else if (action == 2 && pubs.size() > 2) {
            const size_t idx = rng() % pubs.size();
            stop_child_graceful(pubs[idx], 1500);
            std::remove(pubs[idx].stats_file.c_str());
            pubs.erase(pubs.begin() + static_cast<std::ptrdiff_t>(idx));
            ++ev_del_pub;
            std::cout << "  [t=" << std::fixed << std::setprecision(1) << elapsed_s
                      << "s] - DEL_PUB(norm) (pubs=" << pubs.size() << ", subs=" << subs.size() << ")\n" << std::flush;
        } else if (action == 3 && pubs.size() > 2) {
            const size_t idx = rng() % pubs.size();
            kill_child_hard(pubs[idx]);
            std::remove(pubs[idx].stats_file.c_str());
            pubs.erase(pubs.begin() + static_cast<std::ptrdiff_t>(idx));
            ++ev_kill_pub;
            std::cout << "  [t=" << std::fixed << std::setprecision(1) << elapsed_s
                      << "s] ! KILL_PUB(hard)(pubs=" << pubs.size() << ", subs=" << subs.size() << ") -> RobustMutex\n" << std::flush;
        } else if (action == 4 && subs.size() > 3) {
            const size_t idx = rng() % subs.size();
            stop_child_graceful(subs[idx], 1500);
            completed_sub_files.push_back(subs[idx].stats_file);
            subs.erase(subs.begin() + static_cast<std::ptrdiff_t>(idx));
            ++ev_del_sub;
            std::cout << "  [t=" << std::fixed << std::setprecision(1) << elapsed_s
                      << "s] - DEL_SUB(norm) (pubs=" << pubs.size() << ", subs=" << subs.size() << ")\n" << std::flush;
        } else if (action == 5 && subs.size() > 3) {
            const size_t idx = rng() % subs.size();
            kill_child_hard(subs[idx]);
            std::remove(subs[idx].stats_file.c_str());
            subs.erase(subs.begin() + static_cast<std::ptrdiff_t>(idx));
            ++ev_kill_sub;
            std::cout << "  [t=" << std::fixed << std::setprecision(1) << elapsed_s
                      << "s] ! KILL_SUB(hard)(pubs=" << pubs.size() << ", subs=" << subs.size() << ") -> ZombieReclaim\n" << std::flush;
        }
    }

    std::this_thread::sleep_for(std::chrono::milliseconds(500));

    std::vector<ChildProc> all_children;
    all_children.insert(all_children.end(), pubs.begin(), pubs.end());
    all_children.insert(all_children.end(), subs.begin(), subs.end());
    signal_domain_stop_and_wait(cfg.domain_id, all_children, &host, 3000);

    ParsedStats host_st = load_stats_file(host_sf);
    std::remove(host_sf.c_str());

    uint64_t total_pub_msgs = 0, total_pub_db = 0;
    for (const auto& p : pubs) {
        ParsedStats st = load_stats_file(p.stats_file);
        total_pub_msgs += st.pub;
        total_pub_db   += st.doorbell;
        std::remove(p.stats_file.c_str());
    }

    uint64_t sum_sub_recv = 0, sum_corrupt = host_st.corrupt, sum_self_echo = host_st.self_echo;
    int surviving_subs_ok = 0, dynamic_subs_ok = 0, dynamic_subs_checked = 0;
    std::set<std::string> dyn_set(dynamic_sub_files.begin(), dynamic_sub_files.end());

    auto inspect_sub = [&](const std::string& sf, bool is_surviving) {
        ParsedStats st = load_stats_file(sf);
        std::remove(sf.c_str());
        if (st.pid == 0) return;
        sum_sub_recv  += st.recv;
        sum_corrupt   += st.corrupt;
        sum_self_echo += st.self_echo;
        if (is_surviving && st.recv > 0 && st.corrupt == 0 && st.self_echo == 0) ++surviving_subs_ok;
        if (dyn_set.count(sf)) {
            ++dynamic_subs_checked;
            if (st.recv > 0 && st.corrupt == 0) ++dynamic_subs_ok;
        }
    };
    for (const auto& s : subs)               inspect_sub(s.stats_file, true);
    for (const auto& sf : completed_sub_files) inspect_sub(sf, false);

    const bool pass = (sum_corrupt == 0) && (sum_self_echo == 0) && (host_st.recv > 0) &&
                      (surviving_subs_ok == static_cast<int>(subs.size())) &&
                      (dynamic_subs_ok == dynamic_subs_checked);

    std::cout << std::string(106, '-') << "\n"
              << "Chaos Events   : +PUB=" << ev_add_pub << " +SUB=" << ev_add_sub
              << " | -PUB=" << ev_del_pub << " !KILL_PUB=" << ev_kill_pub
              << " | -SUB=" << ev_del_sub << " !KILL_SUB=" << ev_kill_sub << "\n"
              << "Surviving Pubs : " << pubs.size() << " (pub=" << total_pub_msgs << ", db=" << total_pub_db << ")\n"
              << "Surviving Subs : " << surviving_subs_ok << "/" << subs.size() << " healthy (total_recv=" << sum_sub_recv << ")\n"
              << "Dynamic +Subs  : " << dynamic_subs_ok << "/" << dynamic_subs_checked << " received live traffic\n"
              << "Host Recv      : " << host_st.recv << " msgs (from " << host_st.pubs_seen << " distinct pubs)\n"
              << "Integrity      : corrupt=" << sum_corrupt << ", self_echo=" << sum_self_echo
              << " -> " << (pass ? "[PASS]" : "[FAIL]") << "\n";

    std::cout << "PERF_JSON {\"test\":\"chaos\",\"surviving_subs_ok\":" << surviving_subs_ok
              << ",\"surviving_subs\":" << subs.size()
              << ",\"dynamic_subs_ok\":" << dynamic_subs_ok
              << ",\"dynamic_subs\":" << dynamic_subs_checked
              << ",\"host_recv\":" << host_st.recv
              << ",\"corrupt\":" << sum_corrupt << ",\"self_echo\":" << sum_self_echo
              << ",\"pass\":" << (pass ? "true" : "false") << "}\n\n";

    ShmMapping::unlink_posix_if_needed(cfg.domain_id);
    PeerRegistry::unlink_posix(cfg.domain_id);
    return pass ? 0 : 1;
}

// ============================================================================
// [시험 4] 무부하 유휴 CPU 0% 검증 (--role idle)
// ============================================================================
int run_idle_suite(const Config& cfg) {
    ShmMapping::unlink_posix_if_needed(cfg.domain_id);
    PeerRegistry::unlink_posix(cfg.domain_id);

    const std::string base_tmp =
#ifdef _WIN32
        "shm_idle_tmp_";
#else
        stats_tmp_prefix("shm_idle_tmp_");
#endif
    const std::string dom_s = std::to_string(cfg.domain_id);
    const int dur_sec = std::max(2, cfg.duration_s);

    std::cout << "==========================================================================================================\n"
              << " [TEST 4] Zero-Traffic Idle CPU Verification (1 Host + " << cfg.subs
              << " Subs, Duration=" << dur_sec << "s)\n"
              << "==========================================================================================================\n"
              << std::flush;

    std::string host_sf = base_tmp + dom_s + "_host.txt";
    std::remove(host_sf.c_str());
    ChildProc host = spawn_self(cfg.exe_path,
        {"--role", "host", "--domain", dom_s, "--topic", cfg.topic,
         "--idle-poll-ms", std::to_string(cfg.idle_poll_ms),
         "--duration", std::to_string(dur_sec + 20), "--quiet", "--stats-file", host_sf},
        "host", host_sf);
    std::this_thread::sleep_for(std::chrono::milliseconds(100));

    std::vector<ChildProc> subs;
    for (int i = 0; i < cfg.subs; ++i) {
        std::string sf = base_tmp + dom_s + "_sub_" + std::to_string(i) + ".txt";
        std::remove(sf.c_str());
        subs.push_back(spawn_self(cfg.exe_path,
            {"--role", "sub", "--domain", dom_s, "--topic", cfg.topic,
             "--idle-poll-ms", std::to_string(cfg.idle_poll_ms),
             "--mark-ready", "--duration", std::to_string(dur_sec + 20), "--quiet", "--stats-file", sf},
            "sub", sf));
    }
    wait_for_ready_subs_barrier(cfg.domain_id, static_cast<uint32_t>(cfg.subs), 15000);

    const uint64_t t0 = steady_now_ns();
    std::this_thread::sleep_for(std::chrono::seconds(dur_sec));
    const uint64_t t1 = steady_now_ns();
    const double wall_sec = std::max(1e-6, static_cast<double>(t1 - t0) / 1e9);

    signal_domain_stop_and_wait(cfg.domain_id, subs, &host, 3000);

    ParsedStats host_st = load_stats_file(host_sf);
    std::remove(host_sf.c_str());
    uint64_t total_cpu_us = host_st.cpu_us;
    for (auto& s : subs) {
        ParsedStats st = load_stats_file(s.stats_file);
        std::remove(s.stats_file.c_str());
        total_cpu_us += st.cpu_us;
    }

    const double total_cpu_pct = 100.0 * (static_cast<double>(total_cpu_us) / 1e6) / wall_sec;
    const double per_proc_pct  = total_cpu_pct / static_cast<double>(cfg.subs + 1);
    const bool pass = (per_proc_pct < 1.0);

    std::cout << "  Idle Wall     : " << std::fixed << std::setprecision(2) << wall_sec << "s\n"
              << "  Sum CPU Time  : " << (static_cast<double>(total_cpu_us) / 1000.0) << " ms"
              << " (Total=" << total_cpu_pct << "%, PerProc=" << per_proc_pct << "%)\n"
              << "  Result        : " << (pass ? "[PASS]" : "[FAIL]") << "\n"
              << "PERF_JSON {\"test\":\"idle\",\"subs\":" << cfg.subs
              << ",\"wall_s\":" << wall_sec
              << ",\"total_cpu_pct\":" << total_cpu_pct
              << ",\"per_proc_cpu_pct\":" << per_proc_pct
              << ",\"pass\":" << (pass ? "true" : "false") << "}\n\n";

    ShmMapping::unlink_posix_if_needed(cfg.domain_id);
    PeerRegistry::unlink_posix(cfg.domain_id);
    return pass ? 0 : 1;
}

// Exercise SyncTopicRoute & IpcRingBridge contracts:
//  1) Dual Ring+UDP routing, legacy UDP peer, non-retryable partial UDP failure, control UDP
//  2) Dynamic topic register/unregister (incl. 1-arg unregisterPeer reg_version BP invalidation),
//     peer restart & slot reuse
//  3) Doorbell failure injection (fail first 3 notifications -> automatic recovery < 250ms vs 500ms timeout)
//  4) Coalescing-active multi-publisher + Backpressure saturation + post-lock HWM enforcement
int run_route_check(const Config& cfg) {
    bool pass = true;
    bool sub_basic_ok = false;
    bool sub_dynamic_ok = false;
    bool sub_doorbell_fail_ok = false;
    bool sub_bp_sat_ok = false;
    uint64_t db_failed_cnt = 0, db_recovered_cnt = 0;
    uint64_t bp_sat_rejected = 0, bp_sat_published = 0, bp_sat_max_occ = 0;

    // --- [1 & 2] Basic dual routing + Dynamic register/unregister + Peer restart/slot reuse ---
    {
        ShmMapping::unlink_posix_if_needed(cfg.domain_id);
        IpcRingBridge host, peer;
        bool ok = host.start(cfg.domain_id, 31001, true) &&
                  peer.start(cfg.domain_id, 31002, false);
        if (ok) {
            const auto hi = hash_topic("route-high");
            const auto lo = hash_topic("route-low");
            SyncTopicRoute high(hi, TopicTransport::Ring, SyncSendPolicy{0u});
            SyncTopicRoute low(lo, TopicTransport::Udp, SyncSendPolicy{0u});
            high.registerPeer(host, 31002, true);
            high.registerPeer(host, 31003, false);
            low.registerPeer(host, 31002, true);
            const uint32_t packet = 0x12345678u;
            size_t legacy = 0, low_udp = 0;
            auto udp = [&](uint16_t port, const void*, size_t len) {
                if (len == 1) return true;
                if (port == 31003) { ++legacy; return true; }
                if (port == 31002) { ++low_udp; return true; }
                return false;
            };
            const auto a = high.trySendStoredPacket(host, &packet, sizeof(packet), false, udp);
            const auto b = low.trySendStoredPacket(host, &packet, sizeof(packet), false, udp);
            uint64_t read_topic = 0;
            uint32_t read_packet = 0;
            size_t length = 0;
            auto filter = [&](uint64_t topic) { return high.acceptsRing(topic) || low.acceptsRing(topic); };
            const auto popped = peer.bus().try_pop_filtered(filter, current_pid(), 31002,
                reinterpret_cast<uint8_t*>(&read_packet), sizeof(read_packet), length, &read_topic);
            ok = a.complete() && a.ring_published && a.udp_sent == 1 &&
                 b.complete() && !b.ring_published && b.udp_sent == 1 &&
                 legacy == 1 && low_udp == 1 && popped == PopStatus::OK &&
                 read_topic == hi && read_packet == packet && length == sizeof(packet) &&
                 host.publishedCount() == 1;
            auto fail_udp = [](uint16_t, const void*, size_t len) { return len == 1; };
            const auto partial = high.trySendStoredPacket(host, &packet, sizeof(packet), false, fail_udp);
            ok = ok && partial.status == SendStatus::UdpFailure && partial.ring_published &&
                 partial.udp_failed == 1 && !partial.retryable();
            high.unregisterPeer(host, 31003);
            const auto control = high.trySendStoredPacket(host, &packet, sizeof(packet), true, udp);
            ok = ok && control.complete() && !control.ring_published && control.udp_sent == 1 &&
                 host.publishedCount() == 2;
            sub_basic_ok = ok;

            const uint64_t ver_before = high.registrationVersion();
            high.unregisterPeer(31002);
            const uint64_t ver_after_unreg = high.registrationVersion();
            peer.stop();
            bool dyn = (ver_after_unreg > ver_before) &&
                       peer.start(cfg.domain_id, 31002, false);
            high.registerPeer(host, 31002, true);
            const uint64_t ver_after_reg = high.registrationVersion();
            dyn = dyn && (ver_after_reg > ver_after_unreg);
            const auto after_restart = high.trySendStoredPacket(host, &packet, sizeof(packet), false, udp);
            size_t len2 = 0;
            uint32_t read_pkt2 = 0;
            uint64_t read_topic2 = 0;
            const auto popped2 = peer.bus().try_pop_filtered(filter, current_pid(), 31002,
                reinterpret_cast<uint8_t*>(&read_pkt2), sizeof(read_pkt2), len2, &read_topic2);
            dyn = dyn && after_restart.complete() && after_restart.ring_published &&
                  popped2 == PopStatus::OK && read_topic2 == hi && read_pkt2 == packet &&
                  len2 == sizeof(packet) && host.publishedCount() == 3;
            sub_dynamic_ok = dyn;
        }
        peer.stop();
        host.stop();
        ShmMapping::unlink_posix_if_needed(cfg.domain_id);
    }

    // --- [3] Doorbell Failure Injection & Automatic Recovery ---
    {
        const int dom2 = cfg.domain_id + 1000;
        ShmMapping::unlink_posix_if_needed(dom2);
        ShmNativeSocket sub_sock = ::socket(AF_INET, SOCK_DGRAM, IPPROTO_UDP);
        ShmNativeSocket pub_sock = ::socket(AF_INET, SOCK_DGRAM, IPPROTO_UDP);
        uint16_t sub_port = 0, pub_port = 0;
        bool sock_ok = (sub_sock != SHM_INVALID_NATIVE_SOCKET && pub_sock != SHM_INVALID_NATIVE_SOCKET);
        if (sock_ok) {
            configure_udp_socket_for_doorbell(sub_sock, 500);
            configure_udp_socket_for_doorbell(pub_sock, 500);
            sockaddr_in sa{}; sa.sin_family = AF_INET; sa.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
            sockaddr_in pa{}; pa.sin_family = AF_INET; pa.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
            if (::bind(sub_sock, reinterpret_cast<sockaddr*>(&sa), sizeof(sa)) == 0 &&
                ::bind(pub_sock, reinterpret_cast<sockaddr*>(&pa), sizeof(pa)) == 0) {
#ifdef _WIN32
                int slen = sizeof(sa), plen = sizeof(pa);
#else
                socklen_t slen = sizeof(sa), plen = sizeof(pa);
#endif
                if (::getsockname(sub_sock, reinterpret_cast<sockaddr*>(&sa), &slen) == 0 &&
                    ::getsockname(pub_sock, reinterpret_cast<sockaddr*>(&pa), &plen) == 0) {
                    sub_port = ntohs(sa.sin_port);
                    pub_port = ntohs(pa.sin_port);
                }
            }
        }
        if (sub_port != 0 && pub_port != 0) {
            IpcRingBridge pub_b, sub_b;
            if (pub_b.start(dom2, pub_port, true) && sub_b.start(dom2, sub_port, false)) {
                sub_b.setIdlePollTimeoutMs(500);
                std::atomic<int> inject_fails{3};
                pub_b.enableDoorbellCoalescing(1000, 1, [&](uint16_t port, uint8_t byte) noexcept -> bool {
                    if (inject_fails.fetch_sub(1, std::memory_order_acq_rel) > 0) {
                        return false;
                    }
                    return send_udp_loopback_raw(pub_sock, port, &byte, 1);
                });
                const uint64_t tid = hash_topic("doorbell-fail-inject");
                SyncTopicRoute route(tid, TopicTransport::Ring, SyncSendPolicy{250u});
                route.registerPeer(pub_b, sub_port, true);

                std::atomic<bool> sub_stop{false};
                std::atomic<uint32_t> recv_val{0};
                std::atomic<uint64_t> recv_ts{0};
                std::thread sub_thr([&] {
                    std::array<uint8_t, 64> ubuf{};
                    auto flt = [&](uint64_t t) noexcept { return t == tid; };
                    auto on_rx = [&](const uint8_t* d, size_t n) {
                        if (n == sizeof(uint32_t)) {
                            uint32_t v = 0;
                            std::memcpy(&v, d, sizeof(v));
                            recv_val.store(v, std::memory_order_release);
                            recv_ts.store(steady_now_ns(), std::memory_order_release);
                            sub_stop.store(true, std::memory_order_release);
                        }
                    };
                    auto on_poll = [&](uint32_t ms) {
                        configure_udp_socket_for_doorbell(sub_sock, ms ? ms : 1);
                        (void)::recvfrom(sub_sock, reinterpret_cast<char*>(ubuf.data()),
                                         static_cast<int>(ubuf.size()), 0, nullptr, nullptr);
                    };
                    while (!sub_stop.load(std::memory_order_acquire)) {
                        sub_b.receiveOnce(flt, on_rx, []() {}, []() {}, on_poll);
                    }
                });

                const uint64_t wait_dl = steady_now_ns() + 1000000000ULL;
                while (!pub_b.bus().has_any_sleeper() && steady_now_ns() < wait_dl) {
                    std::this_thread::sleep_for(std::chrono::milliseconds(1));
                }
                const uint64_t send_ts = steady_now_ns();
                const uint32_t payload = 0xCAFEBABEu;
                auto send_udp = [&](uint16_t port, const void* data, size_t len) noexcept {
                    return send_udp_loopback_raw(pub_sock, port, data, len);
                };
                const auto sr = route.trySendStoredPacket(pub_b, &payload, sizeof(payload), false, send_udp);

                const uint64_t rx_dl = steady_now_ns() + 1500000000ULL;
                while (!sub_stop.load(std::memory_order_acquire) && steady_now_ns() < rx_dl) {
                    std::this_thread::sleep_for(std::chrono::milliseconds(1));
                }
                sub_stop.store(true, std::memory_order_release);
                const uint8_t wb = DOORBELL_BYTE;
                send_udp_loopback_raw(pub_sock, sub_port, &wb, 1);
                sub_thr.join();

                const uint64_t wake_ms = (recv_ts.load() > send_ts)
                    ? ((recv_ts.load() - send_ts) / 1000000ULL) : 9999ULL;
                db_failed_cnt    = pub_b.failedNotifications();
                db_recovered_cnt = pub_b.recoveredNotifications();
                sub_doorbell_fail_ok = sr.complete() && (recv_val.load() == payload) &&
                                       (db_failed_cnt == 3) && (db_recovered_cnt >= 1) &&
                                       (wake_ms < 250ULL);
            }
            sub_b.stop();
            pub_b.stop();
        }
        if (sub_sock != SHM_INVALID_NATIVE_SOCKET) {
#ifdef _WIN32
            ::closesocket(sub_sock);
#else
            ::close(sub_sock);
#endif
        }
        if (pub_sock != SHM_INVALID_NATIVE_SOCKET) {
#ifdef _WIN32
            ::closesocket(pub_sock);
#else
            ::close(pub_sock);
#endif
        }
        ShmMapping::unlink_posix_if_needed(dom2);
    }

    // --- [4] Coalescing-Active Multi-Pub + Backpressure Saturation + Post-Lock HWM Enforcement ---
    {
        const int dom3 = cfg.domain_id + 1001;
        ShmMapping::unlink_posix_if_needed(dom3);
        IpcRingBridge host, sub;
        if (host.start(dom3, 31101, true) && sub.start(dom3, 31102, false)) {
            BackpressureConfig bp{};
            bp.enabled            = true;
            bp.soft_watermark_pct = 0;
            bp.high_watermark_pct = 1; // 1% of 16384 = 163 slots
            bp.stale_grace_ms     = 5000;
            host.setBackpressureConfig(bp);
            host.enableDoorbellCoalescing(500, 1, [](uint16_t, uint8_t) noexcept { return true; });

            const uint64_t tid = hash_topic("bp-saturation-topic");
            SyncTopicRoute route(tid, TopicTransport::Ring, SyncSendPolicy{2000u});
            route.registerPeer(host, 31102, true);

            const uint64_t high_wm = (static_cast<uint64_t>(RING_SLOT_COUNT) * 1ULL) / 100ULL;
            std::atomic<uint64_t> pub_ok{0}, bp_rej{0}, other_err{0};
            std::vector<std::thread> writers;
            for (int w = 0; w < 4; ++w) {
                writers.emplace_back([&, w] {
                    uint64_t msg = static_cast<uint64_t>(w + 1);
                    auto noop_udp = [](uint16_t, const void*, size_t) noexcept { return true; };
                    for (int k = 0; k < 100; ++k) {
                        const auto res = route.trySendStoredPacket(host, &msg, sizeof(msg), false, noop_udp);
                        if (res.complete()) {
                            pub_ok.fetch_add(1, std::memory_order_relaxed);
                        } else if (res.status == SendStatus::Backpressure) {
                            bp_rej.fetch_add(1, std::memory_order_relaxed);
                        } else if (res.status == SendStatus::RouteBusy || res.status == SendStatus::WriterBusy) {
                            std::this_thread::yield();
                        } else {
                            other_err.fetch_add(1, std::memory_order_relaxed);
                        }
                    }
                });
            }
            for (auto& t : writers) t.join();

            bp_sat_published = pub_ok.load();
            bp_sat_rejected  = bp_rej.load();
            bp_sat_max_occ   = host.bus().current_write_seq();
            const bool strictly_bounded = (bp_sat_max_occ <= high_wm) &&
                                          (bp_sat_published == bp_sat_max_occ) &&
                                          (bp_sat_rejected > 0) &&
                                          (other_err.load() == 0);

            uint64_t drained = 0;
            std::array<uint8_t, 64> buf{};
            auto flt = [&](uint64_t t) noexcept { return t == tid; };
            for (;;) {
                size_t len = 0;
                const auto st = sub.bus().try_pop_filtered(flt, current_pid(), 31102,
                                                           buf.data(), buf.size(), len);
                if (st == PopStatus::OK) ++drained;
                else break;
            }
            sub.bus().publish_read_cursor();

            uint64_t resume_msg = 0x9999ULL;
            auto noop_udp = [](uint16_t, const void*, size_t) noexcept { return true; };
            const auto resumed = route.trySendStoredPacket(host, &resume_msg, sizeof(resume_msg), false, noop_udp);
            sub_bp_sat_ok = strictly_bounded && (drained == bp_sat_published) &&
                            (sub.overrunCount() == 0) && resumed.complete();
        }
        sub.stop();
        host.stop();
        ShmMapping::unlink_posix_if_needed(dom3);
    }

    pass = sub_basic_ok && sub_dynamic_ok && sub_doorbell_fail_ok && sub_bp_sat_ok;
    std::cout << "PERF_JSON {\"test\":\"route_check\""
              << ",\"basic\":" << (sub_basic_ok ? "true" : "false")
              << ",\"dynamic_restart\":" << (sub_dynamic_ok ? "true" : "false")
              << ",\"doorbell_fail_recovery\":" << (sub_doorbell_fail_ok ? "true" : "false")
              << ",\"doorbell_failed\":" << db_failed_cnt
              << ",\"doorbell_recovered\":" << db_recovered_cnt
              << ",\"bp_saturation_post_lock\":" << (sub_bp_sat_ok ? "true" : "false")
              << ",\"bp_sat_published\":" << bp_sat_published
              << ",\"bp_sat_rejected\":" << bp_sat_rejected
              << ",\"bp_sat_max_occ\":" << bp_sat_max_occ
              << ",\"pass\":" << (pass ? "true" : "false") << "}\n";
    return pass ? 0 : 1;
}

#include "topology_suite.inc"

} // namespace

int main(int argc, char* argv[]) {
    PlatformGuard guard;
    std::signal(SIGINT, signal_handler);
    std::signal(SIGTERM, signal_handler);

    Config cfg = parse_args(argc, argv);
    if (cfg.role == "agent")           return run_host(cfg);
    if (cfg.role == "sub")             return run_sub(cfg);
    if (cfg.role == "pub")             return run_pub(cfg, /*continuous_mode=*/false);
    if (cfg.role == "pubsub")          return run_pub(cfg, /*continuous_mode=*/true);
    if (cfg.role == "pub-sustained")   return run_pub_sustained_worker(cfg);
    if (cfg.role == "pub-burst-cycle") return run_pub_burst_cycle_worker(cfg);
    if (cfg.role == "bench")           return run_bench_suite(cfg);
    if (cfg.role == "topology") return run_topology(cfg);
    if (cfg.role == "topology-worker") return run_topology_worker(cfg);
    if (cfg.role == "route-check")     return run_route_check(cfg);
    if (cfg.role == "mixed")           return run_mixed_suite(cfg);
    if (cfg.role == "chaos")           return run_chaos_suite(cfg);
    if (cfg.role == "idle")            return run_idle_suite(cfg);
    if (cfg.role == "sustained")       return run_sustained_suite(cfg);
    if (cfg.role == "burst-cycle")     return run_burst_cycle_suite(cfg);

    print_usage(argv[0]);
    return 1;
}
