// shm_ring_test.cpp
// 동일 형상 단일 실행 파일 기반 MPMC 링버퍼 시험 프로그램 (Windows / Linux, C++17)
//
// 지원 역할 (--role):
//   host   : 최우선 실행 (alias: agent). MPMC SHM 링 + SHM 토픽 피어 테이블 생성
//   pub    : 토픽 생성/발행 (단건 또는 메시지 크기 x 개수 매트릭스 스윕 / 연속 발행)
//   sub    : 토픽 구독/수신 (alias: sup). 메시지 크기/개수별 레이턴시(Min/Avg/P50/P95/P99/Max),
//            처리량, 무결성(체크섬), 유실/오버런/자기에코 검증
//   pubsub : 동시 발행 + 구독 (MPMC 및 자기 에코 0건 검증)
//   bench  : [자동 시험 1] 동일 실행파일로 1 Host + 1 Pub + N Sub 프로세스 구동 후
//            메시지 크기별 x 개수별 레이턴시 종합 리포트 출력
//   chaos  : [자동 시험 2] 동일 실행파일로 복수 Pub + 복수 Sub 동작 중 랜덤하게
//            응용 추가(Spawn) / 정상 종료(Graceful Del) / 강제 종료(Hard Kill) 수행 후
//            무결성·무정지·동적 수신 정상 동작 검증

#include "ShmMpmcRing.hpp"
#include "IpcRingBridge.hpp"
#include "AsyncDispatchQueue.hpp"

#if defined(SHM_IPC_REQUIRE_BOOST) && (!defined(SHM_IPC_HAS_BOOST_INTERPROCESS) || !defined(SHM_IPC_HAS_BOOST_LOCKFREE))
#error "Both Boost.Interprocess and Boost.Lockfree headers are required"
#endif

#include <algorithm>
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
  #pragma comment(lib, "ws2_32.lib")
#else
  #include <poll.h>
  #include <sys/wait.h>
  #include <unistd.h>
#endif

namespace {

using namespace shm_ipc;

std::atomic<bool> g_sig_stop{false};

#ifdef _WIN32
// The parent can request a graceful exit without killing the child before
// its statistics have been written. Hard-kill tests still use TerminateProcess.
std::string stop_event_name(uint32_t pid) {
    return "Local\\ShmIPC_test_stop_" + std::to_string(pid);
}
struct StopEventGuard {
    HANDLE handle = ::CreateEventA(nullptr, TRUE, FALSE,
                                   stop_event_name(current_pid()).c_str());
    ~StopEventGuard() { if (handle) ::CloseHandle(handle); }
};
HANDLE g_stop_event = nullptr;
#endif

bool stop_signal_requested() noexcept {
#ifdef _WIN32
    if (g_stop_event && ::WaitForSingleObject(g_stop_event, 0) == WAIT_OBJECT_0)
        return true;
#endif
    return g_sig_stop.load(std::memory_order_relaxed);
}

void signal_handler(int) {
    g_sig_stop.store(true, std::memory_order_relaxed);
}

struct NetGuard {
    NetGuard() {
#ifdef _WIN32
        WSADATA wsa{};
        ::WSAStartup(MAKEWORD(2, 2), &wsa);
#endif
    }
    ~NetGuard() {
#ifdef _WIN32
        ::WSACleanup();
#endif
    }
};

// ============================================================================
// SHM 토픽별 IPC 포트 관리 리스트 모사 (ShmRobustMutex 보호)
// ============================================================================
constexpr uint32_t PEER_REG_MAGIC    = 0x50524547u; // "PREG"
constexpr uint32_t MAX_TOPICS_IN_REG = 16;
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
    uint32_t              reserved;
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
        const std::string name = "shm_test_peer_reg_d" + std::to_string(domain_id);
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
            }
        } else {
            // Agent 초기화 완료 대기
            for (int i = 0; i < 200; ++i) {
                if (ptr_->magic.load(std::memory_order_acquire) == PEER_REG_MAGIC) break;
                std::this_thread::sleep_for(std::chrono::milliseconds(10));
            }
            if (ptr_->magic.load(std::memory_order_acquire) != PEER_REG_MAGIC) {
                close();
                return false;
            }
        }
#ifdef _WIN32
        if (!mtx_.init_named("shm_test_peer_reg_mtx_d" + std::to_string(domain_id))) {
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
        const std::string pname = "/shm_test_peer_reg_d" + std::to_string(domain_id);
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

    // 최초 토픽 생성 시에만 호출: 죽은 PID 포트 삭제 + 자기 포트 추가 + 현재 활성 포트 목록 반환
    std::vector<uint16_t> register_topic_and_get_peers(uint64_t topic_hash,
                                                       uint32_t my_pid,
                                                       uint16_t my_port) {
        std::vector<uint16_t> out;
        if (!ptr_) return out;
        auto lr = mtx_.lock(2000);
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
                        // 종료된 응용의 포트 삭제
                        p.active = 0;
                        p.pid    = 0;
                        p.port   = 0;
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

    // 종료 시 자기 포트 제거 (정상 삭제 시뮬레이션)
    void unregister_port(uint64_t topic_hash, uint16_t my_port) noexcept {
        if (!ptr_) return;
        auto lr = mtx_.lock(500);
        if (lr != RobustLockResult::ACQUIRED && lr != RobustLockResult::RECOVERED) return;
        for (auto& t : ptr_->topics) {
            if (t.in_use && t.topic_hash == topic_hash) {
                for (auto& p : t.peers) {
                    if (p.active && p.port == my_port) {
                        p.active = 0;
                        p.pid    = 0;
                        p.port   = 0;
                    }
                }
            }
        }
        mtx_.unlock();
    }

    std::vector<uint16_t> snapshot_active_peers(uint64_t topic_hash, uint16_t exclude_port) {
        std::vector<uint16_t> out;
        if (!ptr_) return out;
        auto lr = mtx_.lock(2000);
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

private:
    PeerRegistryShm* ptr_ = nullptr;
    ShmRobustMutex        mtx_;
#ifdef _WIN32
    HANDLE hmap_ = nullptr;
#else
    int fd_ = -1;
#endif
};

// ============================================================================
// 시험 패킷 프로토콜 (UDP 제어 패킷 & SHM 링 데이터 패킷)
// ============================================================================
constexpr uint32_t TEST_PKT_MAGIC = 0x54504B31u; // "TPK1"

enum class TestMsgType : uint32_t {
    DATA               = 1,
    TOPIC_CREATE_NOTICE= 2,
    RUN_START          = 3,
    RUN_END            = 4,
    STOP_NODE          = 5
};

#pragma pack(push, 1)
struct TestPacketHeader {
    uint32_t magic;
    uint32_t msg_type;
    uint32_t run_id;
    uint32_t sender_pid;
    uint16_t sender_port;
    uint16_t reserved;
    uint32_t msg_size;
    uint32_t expected_count;
    uint64_t topic_hash;
    uint64_t seq;
    uint64_t send_ts_ns;
    uint64_t checksum;
};
#pragma pack(pop)

static_assert(sizeof(TestPacketHeader) == 60, "TestPacketHeader size check");

inline uint64_t calc_payload_checksum(const uint8_t* data, size_t len, uint64_t seed) noexcept {
    uint64_t h = 14695981039346656037ULL ^ seed;
    for (size_t i = 0; i < len; ++i) {
        h ^= data[i];
        h *= 1099511628211ULL;
    }
    return h;
}

// ============================================================================
// 레이턴시 통계 (Run별 / 전체)
// ============================================================================
struct LatencySummary {
    uint32_t run_id         = 0;
    uint32_t msg_size       = 0;
    uint32_t expected_count = 0;
    uint64_t received_count = 0;
    uint64_t loss_count     = 0;
    uint64_t dup_count      = 0;
    uint64_t corrupt_count  = 0;
    uint64_t self_echo_count= 0;
    uint64_t overrun_count  = 0;
    double   min_us         = 0.0;
    double   avg_us         = 0.0;
    double   p50_us         = 0.0;
    double   p95_us         = 0.0;
    double   p99_us         = 0.0;
    double   max_us         = 0.0;
    double   throughput_mps = 0.0;
};

struct RunTracker {
    uint32_t run_id         = 0;
    uint32_t msg_size       = 0;
    uint32_t expected_count = 0;
    uint64_t first_recv_ns  = 0;
    uint64_t last_recv_ns   = 0;
    uint64_t received       = 0;
    uint64_t corrupt        = 0;
    uint64_t dups           = 0;
    uint64_t gaps           = 0;
    uint64_t overrun_base   = 0;
    std::map<uint32_t, uint64_t> last_seq_by_pub;
    std::vector<uint32_t> latencies_ns; // 1ns 해상도 (최대 ~4.2초)
    bool finalized = false;

    LatencySummary finalize(uint64_t current_overruns, uint64_t self_echoes) {
        LatencySummary s;
        s.run_id          = run_id;
        s.msg_size        = msg_size;
        s.expected_count  = expected_count;
        s.received_count  = received;
        s.corrupt_count   = corrupt;
        s.dup_count       = dups;
        s.self_echo_count = self_echoes;
        s.overrun_count   = (current_overruns >= overrun_base) ? (current_overruns - overrun_base) : 0;
        if (expected_count > 0) {
            s.loss_count = (expected_count > received) ? (expected_count - received) : 0;
        } else {
            s.loss_count = gaps;
        }
        if (!latencies_ns.empty()) {
            std::sort(latencies_ns.begin(), latencies_ns.end());
            double sum = 0.0;
            for (uint32_t v : latencies_ns) sum += static_cast<double>(v);
            auto pct = [&](double p) -> double {
                const size_t idx = std::min(latencies_ns.size() - 1,
                    static_cast<size_t>(std::floor(p * static_cast<double>(latencies_ns.size() - 1))));
                return static_cast<double>(latencies_ns[idx]) / 1000.0;
            };
            s.min_us = static_cast<double>(latencies_ns.front()) / 1000.0;
            s.avg_us = (sum / static_cast<double>(latencies_ns.size())) / 1000.0;
            s.p50_us = pct(0.50);
            s.p95_us = pct(0.95);
            s.p99_us = pct(0.99);
            s.max_us = static_cast<double>(latencies_ns.back()) / 1000.0;
        }
        if (received > 1 && last_recv_ns > first_recv_ns) {
            const double sec = static_cast<double>(last_recv_ns - first_recv_ns) / 1e9;
            s.throughput_mps = static_cast<double>(received) / sec;
        }
        finalized = true;
        return s;
    }
};

// ============================================================================
// 단일 IPC 테스트 노드 (Agent / Pub / Sub / PubSub 공용)
// ============================================================================
class TestIpcNode {
public:
    TestIpcNode(int domain_id, std::string topic_name, bool is_agent, bool verbose)
        : domain_id_(domain_id),
          topic_name_(std::move(topic_name)),
          topic_hash_(hash_topic(topic_name_)),
          is_agent_(is_agent),
          verbose_(verbose),
          my_pid_(current_pid()) {}

    ~TestIpcNode() { stop(); }

    bool start() {
        // 1) UDP 소켓 오픈 (포트 0 -> OS 자동 할당, 충돌 방지)
        sock_ = ::socket(AF_INET, SOCK_DGRAM, IPPROTO_UDP);
        if (sock_ == SHM_INVALID_NATIVE_SOCKET) return false;
        configure_udp_socket_for_doorbell(sock_, 50);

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

        // 2) MPMC 링버퍼 시작 (Agent는 생성, 앱은 Attach)
        if (!patch_.start(domain_id_, my_port_, is_agent_, /*attachWaitMs=*/5000)) {
            close_sock();
            return false;
        }

        // 3) SHM 토픽 피어 테이블 열기
        if (!peer_reg_.open(domain_id_, is_agent_)) {
            patch_.stop();
            close_sock();
            return false;
        }

        // 4) 최초 토픽 생성 시퀀스:
        //    SHM 토픽 리스트 갱신(죽은 PID 삭제) -> 로컬 맵 로드 -> 기존 앱에 UDP 알림
        auto existing_ports = peer_reg_.register_topic_and_get_peers(topic_hash_, my_pid_, my_port_);
        {
            std::lock_guard<std::mutex> lk(peers_mtx_);
            peers_.clear();
            peers_.reserve(existing_ports.size() + 8);
            for (uint16_t p : existing_ports) {
                if (p != 0 && p != my_port_) {
                    peers_.push_back(patch_.makePeerEntry(p));
                }
            }
        }

        // 기존 생성된 응용 SW들에 "토픽 생성됨(내 포트)" 알림 UDP 전송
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

        // 5) 수신 스레드 시작 (IpcRingBridge::receiveOnce 루프)
        running_.store(true, std::memory_order_release);
        recv_thread_ = std::thread(&TestIpcNode::recv_loop, this);
        return true;
    }

    void stop() {
        if (running_.exchange(false, std::memory_order_acq_rel)) {
            // 블로킹 중인 recvfrom 즉시 깨우기
            const uint8_t b = DOORBELL_BYTE;
            send_udp_loopback_raw(sock_, my_port_, &b, 1);
            if (recv_thread_.joinable()) recv_thread_.join();
        }
        peer_reg_.unregister_port(topic_hash_, my_port_);
        patch_.stop();
        peer_reg_.close();
        close_sock();
    }

    bool publish_packet(const void* data, size_t len, bool is_control) {
        std::lock_guard<std::mutex> lk(peers_mtx_);
        if (is_control) {
            for (const auto& peer : peers_) {
                if (peer.udp_port != 0 && peer.udp_port != my_port_) {
                    send_udp_loopback_raw(sock_, peer.udp_port, data, len);
                }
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
        for (uint16_t p : active_ports) {
            add_peer_locked(p);
        }
    }

    uint16_t port()       const noexcept { return my_port_; }
    uint32_t pid()        const noexcept { return my_pid_; }
    uint64_t topic_hash() const noexcept { return topic_hash_; }

    uint64_t published_count() const noexcept { return patch_.publishedCount(); }
    uint64_t doorbell_count()  const noexcept { return patch_.doorbellSentCount(); }
    uint64_t overrun_count()   const noexcept { return patch_.overrunCount(); }
    uint64_t total_received()  const noexcept { return total_received_.load(std::memory_order_relaxed); }
    uint64_t total_corrupt()   const noexcept { return total_corrupt_.load(std::memory_order_relaxed); }
    uint64_t total_self_echo() const noexcept { return total_self_echo_.load(std::memory_order_relaxed); }
    bool     stop_requested()  const noexcept { return stop_requested_.load(std::memory_order_acquire); }

    size_t peer_count() {
        std::lock_guard<std::mutex> lk(peers_mtx_);
        return peers_.size();
    }

    size_t finalized_run_count() {
        std::lock_guard<std::mutex> lk(stats_mtx_);
        return finalized_summaries_.size();
    }

    size_t distinct_publishers_seen() {
        std::lock_guard<std::mutex> lk(stats_mtx_);
        return seen_publishers_.size();
    }

    std::vector<LatencySummary> collect_summaries(bool finalize_open_runs = true) {
        std::lock_guard<std::mutex> lk(stats_mtx_);
        std::vector<LatencySummary> res = finalized_summaries_;
        if (finalize_open_runs) {
            for (auto& kv : active_runs_) {
                if (!kv.second.finalized && kv.second.received > 0) {
                    res.push_back(kv.second.finalize(
                        patch_.overrunCount(),
                        total_self_echo_.load(std::memory_order_relaxed)));
                }
            }
        }
        return res;
    }

private:
    void add_peer_locked(uint16_t port) {
        if (port == 0 || port == my_port_) return;
        for (auto& e : peers_) {
            if (e.udp_port == port) {
                // 재기동된 동일 포트일 수 있으므로 슬롯 참조 갱신
                e.slot_ref = patch_.makePeerEntry(port).slot_ref;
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
        if (type == TestMsgType::RUN_START) {
            std::lock_guard<std::mutex> lk(stats_mtx_);
            auto& rt = active_runs_[hdr.run_id];
            if (!rt.finalized && rt.received == 0) {
                rt.run_id         = hdr.run_id;
                rt.msg_size       = hdr.msg_size;
                rt.expected_count = hdr.expected_count;
                rt.overrun_base   = patch_.overrunCount();
                if (hdr.expected_count > 0 && hdr.expected_count <= 200000) {
                    rt.latencies_ns.reserve(hdr.expected_count);
                }
            }
            return;
        }
        if (type == TestMsgType::RUN_END) {
            LatencySummary sum;
            bool should_print = false;
            {
                std::lock_guard<std::mutex> lk(stats_mtx_);
                auto& rt = active_runs_[hdr.run_id];
                // 오버런이 없다면 링 인밴드 RUN_END가 반드시 FIFO로 도착하므로 조기 UDP 백업은 무시
                if (!from_ring && patch_.overrunCount() == rt.overrun_base) {
                    return;
                }
                if (!rt.finalized) {
                    rt.run_id         = hdr.run_id;
                    if (rt.msg_size == 0)       rt.msg_size       = hdr.msg_size;
                    if (rt.expected_count == 0) rt.expected_count = hdr.expected_count;
                    sum = rt.finalize(patch_.overrunCount(),
                                      total_self_echo_.load(std::memory_order_relaxed));
                    finalized_summaries_.push_back(sum);
                    should_print = verbose_;
                }
            }
            if (should_print) {
                std::cout << "[SUB pid=" << my_pid_ << " port=" << my_port_
                          << "] run=" << sum.run_id
                          << " size=" << sum.msg_size << "B"
                          << " recv=" << sum.received_count << "/" << sum.expected_count
                          << " loss=" << sum.loss_count
                          << " corrupt=" << sum.corrupt_count
                          << " ov=" << sum.overrun_count
                          << " lat(us) min=" << std::fixed << std::setprecision(1) << sum.min_us
                          << " avg=" << sum.avg_us
                          << " p50=" << sum.p50_us
                          << " p95=" << sum.p95_us
                          << " p99=" << sum.p99_us
                          << " max=" << sum.max_us
                          << " rate=" << static_cast<uint64_t>(sum.throughput_mps) << " msg/s\n"
                          << std::flush;
            }
            return;
        }
        if (type == TestMsgType::DATA) {
            const uint64_t now_ns = steady_now_ns();
            if (hdr.sender_pid == my_pid_ && hdr.sender_port == my_port_) {
                total_self_echo_.fetch_add(1, std::memory_order_relaxed);
                return;
            }
            const size_t body_len = len - sizeof(TestPacketHeader);
            const uint64_t expect_csum = calc_payload_checksum(
                data + sizeof(TestPacketHeader), body_len,
                hdr.seq ^ (static_cast<uint64_t>(hdr.sender_pid) << 32) ^ hdr.run_id);
            const bool bad = (len != hdr.msg_size) || (expect_csum != hdr.checksum);
            if (bad) {
                total_corrupt_.fetch_add(1, std::memory_order_relaxed);
            }
            total_received_.fetch_add(1, std::memory_order_relaxed);

            std::lock_guard<std::mutex> lk(stats_mtx_);
            seen_publishers_.insert(hdr.sender_pid);
            auto& rt = active_runs_[hdr.run_id];
            if (rt.run_id == 0 && hdr.run_id != 0) rt.run_id = hdr.run_id;
            if (rt.msg_size == 0) rt.msg_size = hdr.msg_size;
            if (rt.expected_count == 0) rt.expected_count = hdr.expected_count;
            if (rt.first_recv_ns == 0) rt.first_recv_ns = now_ns;
            rt.last_recv_ns = now_ns;
            ++rt.received;
            if (bad) ++rt.corrupt;

            auto it = rt.last_seq_by_pub.find(hdr.sender_pid);
            if (it != rt.last_seq_by_pub.end()) {
                if (hdr.seq <= it->second) ++rt.dups;
                else if (hdr.seq > it->second + 1) rt.gaps += (hdr.seq - it->second - 1);
                if (hdr.seq > it->second) it->second = hdr.seq;
            } else {
                rt.last_seq_by_pub[hdr.sender_pid] = hdr.seq;
            }

            if (now_ns >= hdr.send_ts_ns) {
                const uint64_t diff = now_ns - hdr.send_ts_ns;
                const uint32_t clamped = (diff > 0xFFFFFFFFULL)
                    ? 0xFFFFFFFFu : static_cast<uint32_t>(diff);
                if (rt.latencies_ns.size() < 250000) {
                    rt.latencies_ns.push_back(clamped);
                }
            }
        }
    }

    void poll_udp_impl(uint32_t timeout_ms, std::vector<uint8_t>& udp_buf) {
        if (timeout_ms > 0) {
            if (last_timeout_ms_ != timeout_ms) {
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
        // 잔여 논블로킹 UDP 드레인 (Doorbell 폐기, 제어 패킷은 보존)
        for (int iter = 0; iter < 64; ++iter) {
#ifdef _WIN32
            fd_set rfds;
            FD_ZERO(&rfds);
            FD_SET(sock_, &rfds);
            timeval tv{0, 0};
            if (::select(0, &rfds, nullptr, nullptr, &tv) <= 0) break;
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
        const uint64_t my_thash = topic_hash_;
        auto filter   = [my_thash](uint64_t th) noexcept { return th == my_thash; };
        auto on_recv  = [this](const uint8_t* d, size_t l) { handle_packet(d, l, true); };
        auto on_ov    = []() noexcept {};
        auto on_ref   = [this]() { refresh_peers_from_shm(); };
        auto on_poll  = [this, &udp_buf](uint32_t ms) { poll_udp_impl(ms, udp_buf); };

        while (running_.load(std::memory_order_acquire) &&
               !stop_signal_requested()) {
            patch_.receiveOnce(filter, on_recv, on_ov, on_ref, on_poll);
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

    int                domain_id_;
    std::string        topic_name_;
    uint64_t           topic_hash_;
    bool               is_agent_;
    bool               verbose_;
    uint32_t           my_pid_          = 0;
    uint16_t           my_port_         = 0;
    uint32_t           last_timeout_ms_ = 50;
    ShmNativeSocket    sock_            = SHM_INVALID_NATIVE_SOCKET;
    IpcRingBridge patch_;
    PeerRegistry peer_reg_;

    std::mutex                 peers_mtx_;
    std::vector<RingPeerEntry> peers_;

    std::atomic<bool>     running_{false};
    std::atomic<bool>     stop_requested_{false};
    std::thread           recv_thread_;

    std::atomic<uint64_t> total_received_{0};
    std::atomic<uint64_t> total_corrupt_{0};
    std::atomic<uint64_t> total_self_echo_{0};

    std::mutex                    stats_mtx_;
    std::set<uint32_t>            seen_publishers_;
    std::map<uint32_t, RunTracker> active_runs_;
    std::vector<LatencySummary>   finalized_summaries_;
};

// ============================================================================
// 패킷 생성 & 발행 헬퍼
// ============================================================================
void fill_data_packet(std::vector<uint8_t>& buf,
                      uint32_t run_id,
                      uint32_t pid,
                      uint16_t port,
                      uint64_t topic_hash,
                      uint64_t seq,
                      uint32_t msg_size,
                      uint32_t expected_count) {
    if (msg_size < sizeof(TestPacketHeader)) msg_size = sizeof(TestPacketHeader);
    if (msg_size > MAX_INLINE_PAYLOAD)       msg_size = MAX_INLINE_PAYLOAD;
    buf.resize(msg_size);
    const size_t body_len = msg_size - sizeof(TestPacketHeader);
    for (size_t i = 0; i < body_len; ++i) {
        buf[sizeof(TestPacketHeader) + i] = static_cast<uint8_t>((seq + i) & 0xFFu);
    }

    TestPacketHeader hdr{};
    hdr.magic          = TEST_PKT_MAGIC;
    hdr.msg_type       = static_cast<uint32_t>(TestMsgType::DATA);
    hdr.run_id         = run_id;
    hdr.sender_pid     = pid;
    hdr.sender_port    = port;
    hdr.msg_size       = msg_size;
    hdr.expected_count = expected_count;
    hdr.topic_hash     = topic_hash;
    hdr.seq            = seq;
    hdr.send_ts_ns     = steady_now_ns();
    hdr.checksum       = calc_payload_checksum(
        buf.data() + sizeof(TestPacketHeader), body_len,
        seq ^ (static_cast<uint64_t>(pid) << 32) ^ run_id);
    std::memcpy(buf.data(), &hdr, sizeof(hdr));
}

// ============================================================================
// CLI 파싱 및 유틸리티
// ============================================================================
struct Config {
    std::string role       = "bench";
    int         domain_id  = 77;
    std::string topic      = "SensorPoseTopic";
    std::vector<uint32_t> sizes  = {128, 512, 1024, 1400, 1900};
    std::vector<uint32_t> counts = {1000, 5000, 10000};
    uint32_t    size       = 1400;
    uint32_t    count      = 10000;
    uint32_t    rate       = 0;     // 0 = 최대 버스트, >0 = 초당 목표 송신 건수
    int         subs       = 10;    // bench/chaos용 구독자 수
    int         pubs       = 4;     // chaos용 초기 발행자 수
    int         duration_s = 8;     // continuous / chaos 실행 시간(초)
    int         interval_ms= 350;   // chaos 이벤트 주기(ms)
    int         warmup_ms  = 250;
    int         expect_runs= 0;
    bool        via_async_queue = false;
    bool        quiet      = false;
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

void print_usage(const char* prog) {
    std::cout
        << "Usage: " << prog << " --role <host|agent|pub|sub|sup|pubsub|bench|chaos> [options]\n"
        << "  --domain <id>           SHM domain id (default: 77)\n"
        << "  --topic <name>          Topic name (default: SensorPoseTopic)\n"
        << "  --sizes <csv>           Sweep sizes in bytes (default: 128,512,1024,1400,1900)\n"
        << "  --counts <csv>          Sweep counts (default: 1000,5000,10000)\n"
        << "  --size <bytes>          Single/chaos message size (default: 1400)\n"
        << "  --count <n>             Single pub message count (default: 10000)\n"
        << "  --rate <msg/s>          Target publish rate, 0=max burst (default: 0)\n"
        << "  --subs <n>              Number of sub processes for bench/chaos (default: 10)\n"
        << "  --pubs <n>              Initial pub processes for chaos (default: 4)\n"
        << "  --duration <sec>        Duration for continuous pub/sub/chaos (default: 8)\n"
        << "  --interval-ms <ms>      Random add/del/kill interval for chaos (default: 350)\n"
        << "  --via-async-queue       Route publish through AsyncDispatchQueue\n"
        << "  --stats-file <path>     Output machine-readable stats file\n"
        << "  --quiet                 Reduce per-process logs\n";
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
        if      (a == "--role")            c.role        = need();
        else if (a == "--domain")          c.domain_id   = std::stoi(need());
        else if (a == "--topic")           c.topic       = need();
        else if (a == "--sizes")          { c.sizes      = parse_csv_u32(need()); explicit_sizes = true; }
        else if (a == "--counts")         { c.counts     = parse_csv_u32(need()); explicit_counts = true; }
        else if (a == "--size")           { c.size       = static_cast<uint32_t>(std::stoul(need())); explicit_size = true; }
        else if (a == "--count")          { c.count      = static_cast<uint32_t>(std::stoul(need())); explicit_count = true; }
        else if (a == "--rate")            c.rate        = static_cast<uint32_t>(std::stoul(need()));
        else if (a == "--subs")            c.subs        = std::stoi(need());
        else if (a == "--pubs")            c.pubs        = std::stoi(need());
        else if (a == "--duration")        c.duration_s  = std::stoi(need());
        else if (a == "--interval-ms")     c.interval_ms = std::stoi(need());
        else if (a == "--warmup-ms")       c.warmup_ms   = std::stoi(need());
        else if (a == "--expect-runs")     c.expect_runs = std::stoi(need());
        else if (a == "--via-async-queue") c.via_async_queue = true;
        else if (a == "--quiet")           c.quiet       = true;
        else if (a == "--stats-file")      c.stats_file  = need();
        else if (a == "--help" || a == "-h") { print_usage(argv[0]); std::exit(0); }
    }
    if (c.role == "sup")  c.role = "sub";
    if (c.role == "host") c.role = "agent";
    if (explicit_size && !explicit_sizes)   c.sizes  = {c.size};
    if (explicit_count && !explicit_counts) c.counts = {c.count};
    return c;
}

void write_stats_file(const std::string& path,
                      const std::string& role,
                      TestIpcNode& node,
                      const std::vector<LatencySummary>& sums) {
    if (path.empty()) return;
    std::ofstream ofs(path);
    if (!ofs) { std::cerr << "Cannot write statistics: " << path << "\n"; return; }
    ofs << "ROLE " << role << " PID " << node.pid() << " PORT " << node.port()
        << " PUB " << node.published_count()
        << " DOORBELL " << node.doorbell_count()
        << " RECV " << node.total_received()
        << " CORRUPT " << node.total_corrupt()
        << " SELFECHO " << node.total_self_echo()
        << " OVERRUN " << node.overrun_count()
        << " PUBS_SEEN " << node.distinct_publishers_seen() << "\n";
    for (const auto& s : sums) {
        ofs << "RUN " << s.run_id << " " << s.msg_size << " " << s.expected_count << " "
            << s.received_count << " " << s.loss_count << " " << s.corrupt_count << " "
            << s.self_echo_count << " " << s.overrun_count << " " << s.dup_count << " "
            << std::fixed << std::setprecision(3)
            << s.min_us << " " << s.avg_us << " " << s.p50_us << " "
            << s.p95_us << " " << s.p99_us << " " << s.max_us << " "
            << s.throughput_mps << "\n";
    }
}

// ============================================================================
// 크로스플랫폼 자식 프로세스 생성/정상종료/강제종료 (bench & chaos 공용)
// ============================================================================
struct ChildProc {
    std::string role;
    std::string stats_file;
    bool        alive = false;
    int         exit_code = -1;
    bool        killed_hard = false;
#ifdef _WIN32
    HANDLE      hProcess = nullptr;
    DWORD       pid      = 0;
#else
    pid_t       pid      = -1;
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

bool wait_child(ChildProc& cp, uint32_t timeout_ms) {
    if (!cp.alive) return true;
#ifdef _WIN32
    DWORD rc = ::WaitForSingleObject(cp.hProcess, timeout_ms);
    if (rc == WAIT_OBJECT_0) {
        DWORD code = 0;
        if (::GetExitCodeProcess(cp.hProcess, &code))
            cp.exit_code = static_cast<int>(code);
        ::CloseHandle(cp.hProcess);
        cp.hProcess = nullptr;
        cp.alive    = false;
        return true;
    }
    return false;
#else
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
    while (true) {
        int st = 0;
        pid_t r = ::waitpid(cp.pid, &st, WNOHANG);
        if (r == cp.pid || r < 0) {
            if (r == cp.pid && WIFEXITED(st)) cp.exit_code = WEXITSTATUS(st);
            cp.alive = false;
            return true;
        }
        if (std::chrono::steady_clock::now() >= deadline) return false;
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
#endif
}

void stop_child_graceful(ChildProc& cp, uint32_t wait_ms = 3000) {
    if (!cp.alive) return;
#ifdef _WIN32
    HANDLE event = ::OpenEventA(EVENT_MODIFY_STATE, FALSE,
                                stop_event_name(static_cast<uint32_t>(cp.pid)).c_str());
    if (event) {
        ::SetEvent(event);
        ::CloseHandle(event);
    }
    if (!wait_child(cp, wait_ms)) {
        ::TerminateProcess(cp.hProcess, 1);
        wait_child(cp, 1000);
    }
#else
    ::kill(cp.pid, SIGTERM);
    if (!wait_child(cp, wait_ms)) {
        ::kill(cp.pid, SIGKILL);
        wait_child(cp, 1000);
    }
#endif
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

// ============================================================================
// 개별 역할 실행기: agent / sub / pub / pubsub
// ============================================================================
int run_agent(const Config& cfg) {
    TestIpcNode node(cfg.domain_id, cfg.topic, /*is_agent=*/true, !cfg.quiet);
    if (!node.start()) {
        std::cerr << "[HOST] Failed to start on domain " << cfg.domain_id << "\n";
        return 1;
    }
    if (!cfg.quiet) {
        std::cout << "[HOST] Started (pid=" << node.pid() << ", port=" << node.port()
                  << ", domain=" << cfg.domain_id << ", topic=" << cfg.topic << ")\n" << std::flush;
    }
    const auto end_tp = (cfg.duration_s > 0)
        ? (std::chrono::steady_clock::now() + std::chrono::seconds(cfg.duration_s))
        : std::chrono::steady_clock::time_point::max();

    while (!stop_signal_requested() &&
           !node.stop_requested() &&
           std::chrono::steady_clock::now() < end_tp) {
        if (cfg.expect_runs > 0 &&
            static_cast<int>(node.finalized_run_count()) >= cfg.expect_runs) {
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    auto sums = node.collect_summaries(true);
    write_stats_file(cfg.stats_file, "agent", node, sums);
    node.stop();
    return 0;
}

int run_sub(const Config& cfg) {
    TestIpcNode node(cfg.domain_id, cfg.topic, /*is_agent=*/false, !cfg.quiet);
    if (!node.start()) {
        std::cerr << "[SUB] Failed to attach to domain " << cfg.domain_id
                  << " (is --role host running?)\n";
        return 1;
    }
    if (!cfg.quiet) {
        std::cout << "[SUB] Ready (pid=" << node.pid() << ", port=" << node.port()
                  << ", peers=" << node.peer_count() << ")\n" << std::flush;
    }
    const auto end_tp = (cfg.duration_s > 0)
        ? (std::chrono::steady_clock::now() + std::chrono::seconds(cfg.duration_s))
        : std::chrono::steady_clock::time_point::max();

    while (!stop_signal_requested() &&
           !node.stop_requested() &&
           std::chrono::steady_clock::now() < end_tp) {
        if (cfg.expect_runs > 0 &&
            static_cast<int>(node.finalized_run_count()) >= cfg.expect_runs) {
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    auto sums = node.collect_summaries(true);
    write_stats_file(cfg.stats_file, "sub", node, sums);
    if (!cfg.quiet && sums.empty()) {
        std::cout << "[SUB pid=" << node.pid() << "] exit: recv=" << node.total_received()
                  << " corrupt=" << node.total_corrupt()
                  << " self_echo=" << node.total_self_echo()
                  << " overruns=" << node.overrun_count()
                  << " pubs_seen=" << node.distinct_publishers_seen() << "\n" << std::flush;
    }
    node.stop();
    return (node.total_corrupt() == 0 && node.total_self_echo() == 0) ? 0 : 2;
}

int run_pub(const Config& cfg, bool also_sub_continuous = false) {
    TestIpcNode node(cfg.domain_id, cfg.topic, /*is_agent=*/false, !cfg.quiet);
    if (!node.start()) {
        std::cerr << "[PUB] Failed to attach to domain " << cfg.domain_id << "\n";
        return 1;
    }

    // 선택 옵션: AsyncDispatchQueue 큐를 경유해 발행 (Agent 파이프라인 검증)
    std::unique_ptr<AsyncDispatchQueue> agent_queue;
    if (cfg.via_async_queue) {
        auto save_fn = [](const AsyncDispatchQueue::Sample&) noexcept { return true; };
        auto send_fn = [&node](const AsyncDispatchQueue::Sample& s) {
            return node.publish_packet(s.data(), s.length, s.critical);
        };
        agent_queue = std::make_unique<AsyncDispatchQueue>(save_fn, send_fn, 16384);
    }

    if (cfg.warmup_ms > 0) {
        std::this_thread::sleep_for(std::chrono::milliseconds(cfg.warmup_ms));
    }
    node.refresh_peers_from_shm();

    std::vector<uint8_t> pkt;
    auto send_one = [&](const std::vector<uint8_t>& p) {
        if (agent_queue) {
            while (!agent_queue->Enqueue(cfg.topic, p.data(), p.size(), false)) {
                if (stop_signal_requested()) break;
                std::this_thread::yield();
            }
        } else {
            while (!node.publish_packet(p.data(), p.size(), false)) {
                if (stop_signal_requested()) break;
                std::this_thread::yield();
            }
        }
    };

    if (also_sub_continuous || (cfg.duration_s > 0 && cfg.role == "pub" && cfg.counts.size() == 1 && cfg.count == 0)) {
        // 연속 시간 기반 발행 모드 (chaos / pubsub)
        const auto end_tp = std::chrono::steady_clock::now() + std::chrono::seconds(cfg.duration_s);
        const uint64_t interval_ns = (cfg.rate > 0) ? (1000000000ULL / cfg.rate) : 0;
        uint64_t seq = 1;
        uint64_t next_ns = steady_now_ns();
        while (!stop_signal_requested() &&
               !node.stop_requested() &&
               std::chrono::steady_clock::now() < end_tp) {
            fill_data_packet(pkt, /*run_id=*/999, node.pid(), node.port(),
                             node.topic_hash(), seq++, cfg.size, 0);
            send_one(pkt);
            if (interval_ns > 0) {
                next_ns += interval_ns;
                while (steady_now_ns() < next_ns && !stop_signal_requested()) {
                    if (next_ns - steady_now_ns() > 200000ULL) {
                        std::this_thread::sleep_for(std::chrono::microseconds(50));
                    } else {
                        std::this_thread::yield();
                    }
                }
            }
        }
    } else {
        // 메시지 크기별 x 메시지 개수별 레이턴시 매트릭스 스윕 모드
        uint32_t run_id = 1;
        for (uint32_t sz : cfg.sizes) {
            for (uint32_t cnt : cfg.counts) {
                if (stop_signal_requested()) break;

                TestPacketHeader ctrl{};
                ctrl.magic          = TEST_PKT_MAGIC;
                ctrl.msg_type       = static_cast<uint32_t>(TestMsgType::RUN_START);
                ctrl.run_id         = run_id;
                ctrl.sender_pid     = node.pid();
                ctrl.sender_port    = node.port();
                ctrl.msg_size       = sz;
                ctrl.expected_count = cnt;
                ctrl.topic_hash     = node.topic_hash();
                node.publish_packet(&ctrl, sizeof(ctrl), /*is_control=*/true);
                std::this_thread::sleep_for(std::chrono::milliseconds(30));

                const uint64_t db_before  = node.doorbell_count();
                const uint64_t pub_before = node.published_count();
                const uint64_t t0_ns      = steady_now_ns();
                const uint64_t interval_ns= (cfg.rate > 0) ? (1000000000ULL / cfg.rate) : 0;
                uint64_t next_ns = t0_ns;

                for (uint32_t seq = 1; seq <= cnt; ++seq) {
                    fill_data_packet(pkt, run_id, node.pid(), node.port(),
                                     node.topic_hash(), seq, sz, cnt);
                    send_one(pkt);
                    if (interval_ns > 0) {
                        next_ns += interval_ns;
                        while (steady_now_ns() < next_ns) {
                            if (next_ns - steady_now_ns() > 200000ULL) {
                                std::this_thread::sleep_for(std::chrono::microseconds(50));
                            } else {
                                std::this_thread::yield();
                            }
                        }
                    }
                }
                if (agent_queue) {
                    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
                    while (node.published_count() < pub_before + cnt) {
                        if (stop_signal_requested() || agent_queue->GetSendFailureCount() != 0 ||
                            std::chrono::steady_clock::now() >= deadline) {
                            std::cerr << "Async publisher failed to drain\n";
                            agent_queue->Stop();
                            return 2;
                        }
                        std::this_thread::yield();
                    }
                }
                const uint64_t t1_ns   = steady_now_ns();
                const uint64_t db_used = node.doorbell_count() - db_before;
                const double   sec     = std::max(1e-9, static_cast<double>(t1_ns - t0_ns) / 1e9);

                // FIFO 순서 보장을 위해 RUN_END를 SHM 링 인밴드로 1회 발행 (1..cnt 모두 소비 후 확정)
                ctrl.msg_type = static_cast<uint32_t>(TestMsgType::RUN_END);
                node.publish_packet(&ctrl, sizeof(ctrl), /*is_control=*/false);
                // 오버런으로 인밴드 RUN_END를 건너뛴 구독자를 위한 지연 UDP 백업 알림
                std::this_thread::sleep_for(std::chrono::milliseconds(250));
                node.publish_packet(&ctrl, sizeof(ctrl), /*is_control=*/true);

                if (!cfg.quiet) {
                    std::cout << "[PUB] run=" << run_id
                              << " size=" << sz << "B count=" << cnt
                              << " pub_rate=" << static_cast<uint64_t>(cnt / sec) << " msg/s"
                              << " doorbells=" << db_used
                              << " (legacy_udp=" << (static_cast<uint64_t>(cnt) * node.peer_count()) << ")\n"
                              << std::flush;
                }
                std::this_thread::sleep_for(std::chrono::milliseconds(80));
                ++run_id;
            }
        }
    }

    if (agent_queue) agent_queue->Stop();
    auto sums = node.collect_summaries(true);
    write_stats_file(cfg.stats_file, cfg.role, node, sums);
    node.stop();
    return 0;
}

// ============================================================================
// [자동 시험 1] 1 Pub + N Sub 메시지 크기별 x 개수별 레이턴시 스윕 (--role bench)
// ============================================================================
struct ParsedStats {
    std::string role;
    uint32_t pid = 0;
    uint64_t pub = 0, doorbell = 0, recv = 0, corrupt = 0, self_echo = 0, overrun = 0, pubs_seen = 0;
    std::vector<LatencySummary> runs;
};

ParsedStats load_stats_file(const std::string& path) {
    ParsedStats ps;
    std::ifstream ifs(path);
    std::string tag;
    while (ifs >> tag) {
        if (tag == "ROLE") {
            std::string k;
            ifs >> ps.role >> k >> ps.pid >> k >> k /*port*/
                >> k >> ps.pub >> k >> ps.doorbell
                >> k >> ps.recv >> k >> ps.corrupt
                >> k >> ps.self_echo >> k >> ps.overrun
                >> k >> ps.pubs_seen;
        } else if (tag == "RUN") {
            LatencySummary s;
            ifs >> s.run_id >> s.msg_size >> s.expected_count >> s.received_count
                >> s.loss_count >> s.corrupt_count >> s.self_echo_count >> s.overrun_count >> s.dup_count
                >> s.min_us >> s.avg_us >> s.p50_us >> s.p95_us >> s.p99_us >> s.max_us
                >> s.throughput_mps;
            ps.runs.push_back(s);
        }
    }
    return ps;
}

std::string join_u32_csv(const std::vector<uint32_t>& v) {
    std::ostringstream oss;
    for (size_t i = 0; i < v.size(); ++i) {
        if (i) oss << ",";
        oss << v[i];
    }
    return oss.str();
}

int run_bench_suite(const Config& cfg) {
    ShmMapping::unlink_posix_if_needed(cfg.domain_id);
    PeerRegistry::unlink_posix(cfg.domain_id);

    // Keep stats in the writable test working directory on both platforms.
    const std::string base_tmp = "shm_bench_tmp_";
    const std::string dom_s   = std::to_string(cfg.domain_id);
    const std::string sizes_s = join_u32_csv(cfg.sizes);
    const std::string cnts_s  = join_u32_csv(cfg.counts);

    std::cout << "=====================================================================================\n"
              << " [TEST 1] 1-Pub -> " << cfg.subs << "-Sub Multi-Process Latency Matrix\n"
              << "  Binary  : " << cfg.exe_path << " (identical executable for Host / Pub / Sub)\n"
              << "  Domain  : " << cfg.domain_id << " | Topic: " << cfg.topic
              << " | Rate: " << (cfg.rate ? (std::to_string(cfg.rate) + " msg/s") : "MAX BURST")
              << (cfg.via_async_queue ? " | Via AsyncDispatchQueue" : "") << "\n"
              << "  Sizes   : " << sizes_s << " bytes\n"
              << "  Counts  : " << cnts_s << " msgs\n"
              << "=====================================================================================\n"
              << std::flush;

    // 1) Agent 최우선 실행
    std::string agent_sf = base_tmp + dom_s + "_agent.txt";
    std::remove(agent_sf.c_str());
    ChildProc agent = spawn_self(cfg.exe_path,
        {"--role", "agent", "--domain", dom_s, "--topic", cfg.topic,
         "--duration", "120", "--quiet", "--stats-file", agent_sf},
        "agent", agent_sf);
    std::this_thread::sleep_for(std::chrono::milliseconds(150));

    // 2) N개 Sub 프로세스 기동
    std::vector<ChildProc> subs;
    subs.reserve(cfg.subs);
    const std::string expect_runs_s = std::to_string(cfg.sizes.size() * cfg.counts.size());
    for (int i = 0; i < cfg.subs; ++i) {
        std::string sf = base_tmp + dom_s + "_sub_" + std::to_string(i) + ".txt";
        std::remove(sf.c_str());
        subs.push_back(spawn_self(cfg.exe_path,
            {"--role", "sub", "--domain", dom_s, "--topic", cfg.topic,
             "--duration", "120", "--expect-runs", expect_runs_s, "--quiet", "--stats-file", sf},
            "sub", sf));
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(300));

    // 3) 1개 Pub 프로세스 실행 및 스윕 완료 대기
    std::string pub_sf = base_tmp + dom_s + "_pub.txt";
    std::remove(pub_sf.c_str());
    std::vector<std::string> pub_args = {
        "--role", "pub", "--domain", dom_s, "--topic", cfg.topic,
        "--sizes", sizes_s, "--counts", cnts_s,
        "--rate", std::to_string(cfg.rate),
        "--warmup-ms", "200", "--quiet", "--stats-file", pub_sf
    };
    if (cfg.via_async_queue) pub_args.push_back("--via-async-queue");
    ChildProc pub = spawn_self(cfg.exe_path, pub_args, "pub", pub_sf);

    if (!wait_child(pub, 120000)) {
        std::cerr << "Publisher timed out\n";
        kill_child_hard(pub);
    }

    // 4) 모든 Sub이 링버퍼 잔여분 소비 후 자체 종료할 때까지 대기 (최대 10초), 미종료 시 정상 종료
    for (auto& s : subs) {
        if (!wait_child(s, 10000)) stop_child_graceful(s, 2000);
    }
    stop_child_graceful(agent, 3000);

    // 5) 결과 집계 및 테이블 출력
    ParsedStats pub_st = load_stats_file(pub_sf);
    std::remove(pub_sf.c_str());

    struct AggRun {
        uint32_t msg_size = 0, expected = 0;
        uint64_t sum_recv = 0, sum_loss = 0, sum_corrupt = 0, sum_ov = 0, sub_ok = 0;
        double   min_us = 1e18, sum_avg = 0, sum_p50 = 0, sum_p95 = 0, sum_p99 = 0, max_us = 0;
        double   sum_rate = 0;
    };
    std::map<uint32_t, AggRun> agg;

    ParsedStats agent_st = load_stats_file(agent_sf);
    uint64_t total_corrupt = agent_st.corrupt + pub_st.corrupt;
    uint64_t total_self_echo = agent_st.self_echo + pub_st.self_echo;
    uint64_t total_loss = 0, total_overrun = agent_st.overrun + pub_st.overrun;
    uint64_t total_dups = 0;
    uint64_t expected_data = 0;
    for (uint32_t size : cfg.sizes) {
        (void)size;
        for (uint32_t count : cfg.counts) expected_data += count;
    }
    const size_t expected_runs = cfg.sizes.size() * cfg.counts.size();
    // PublishedCount includes the in-band RUN_END for every sweep.
    bool complete = cfg.subs > 0 && expected_runs > 0 &&
                    pub.exit_code == 0 && agent.exit_code == 0 &&
                    pub_st.pid != 0 && agent_st.pid != 0 &&
                    pub_st.pub == expected_data + expected_runs &&
                    agent_st.recv == expected_data;
    for (auto& s : subs) {
        ParsedStats st = load_stats_file(s.stats_file);
        std::remove(s.stats_file.c_str());
        total_corrupt   += st.corrupt;
        total_self_echo += st.self_echo;
        total_overrun += st.overrun;
        complete = complete && s.exit_code == 0 && st.pid != 0 &&
                   st.recv == expected_data && st.runs.size() == expected_runs;
        std::set<uint32_t> run_ids;
        for (const auto& r : st.runs) {
            const size_t idx = r.run_id ? static_cast<size_t>(r.run_id - 1) : expected_runs;
            const bool valid_run = idx < expected_runs && run_ids.insert(r.run_id).second &&
                r.msg_size == cfg.sizes[idx / cfg.counts.size()] &&
                r.expected_count == cfg.counts[idx % cfg.counts.size()];
            complete = complete && valid_run && r.received_count == r.expected_count &&
                r.corrupt_count == 0 && r.self_echo_count == 0 && r.overrun_count == 0;
            total_loss += r.loss_count;
            total_dups += r.dup_count;
            auto& a = agg[r.run_id];
            a.msg_size = r.msg_size;
            a.expected = r.expected_count;
            a.sum_recv    += r.received_count;
            a.sum_loss    += r.loss_count;
            a.sum_corrupt += r.corrupt_count;
            a.sum_ov      += r.overrun_count;
            if (r.received_count > 0) {
                a.min_us    = std::min(a.min_us, r.min_us);
                a.sum_avg  += r.avg_us;
                a.sum_p50  += r.p50_us;
                a.sum_p95  += r.p95_us;
                a.sum_p99  += r.p99_us;
                a.max_us    = std::max(a.max_us, r.max_us);
                a.sum_rate += r.throughput_mps;
                ++a.sub_ok;
            }
        }
    }
    std::remove(agent_sf.c_str());

    std::cout << std::left
              << std::setw(7)  << "Size(B)"
              << std::setw(8)  << "Count"
              << std::setw(14) << "Recv/Total"
              << std::setw(7)  << "Ov"
              << std::setw(9)  << "Min(us)"
              << std::setw(9)  << "Avg(us)"
              << std::setw(9)  << "P50(us)"
              << std::setw(9)  << "P95(us)"
              << std::setw(9)  << "P99(us)"
              << std::setw(10) << "Max(us)"
              << "AvgSubRate\n"
              << std::string(100, '-') << "\n";

    uint64_t total_expected_all = 0;
    for (const auto& kv : agg) {
        const auto& a = kv.second;
        const uint64_t exp_total = static_cast<uint64_t>(a.expected) * static_cast<uint64_t>(cfg.subs);
        total_expected_all += exp_total;
        const double d = a.sub_ok ? static_cast<double>(a.sub_ok) : 1.0;
        std::ostringstream ratio;
        ratio << a.sum_recv << "/" << exp_total;
        std::cout << std::left
                  << std::setw(7)  << a.msg_size
                  << std::setw(8)  << a.expected
                  << std::setw(14) << ratio.str()
                  << std::setw(7)  << a.sum_ov
                  << std::fixed << std::setprecision(1)
                  << std::setw(9)  << (a.sub_ok ? a.min_us : 0.0)
                  << std::setw(9)  << (a.sum_avg / d)
                  << std::setw(9)  << (a.sum_p50 / d)
                  << std::setw(9)  << (a.sum_p95 / d)
                  << std::setw(9)  << (a.sum_p99 / d)
                  << std::setw(10) << a.max_us
                  << static_cast<uint64_t>(a.sum_rate / d) << " msg/s\n";
    }

    const uint64_t legacy_sendto = pub_st.pub * (static_cast<uint64_t>(cfg.subs) + 1); // include Host
    const double db_ratio = legacy_sendto
        ? (100.0 * static_cast<double>(pub_st.doorbell) / static_cast<double>(legacy_sendto)) : 0.0;

    const bool pass = complete && total_corrupt == 0 && total_self_echo == 0 &&
                      total_loss == 0 && total_overrun == 0 && total_dups == 0 &&
                      agg.size() == expected_runs &&
                      total_expected_all == expected_data * static_cast<uint64_t>(cfg.subs);
    std::cout << std::string(100, '-') << "\n"
              << "Pub Published : " << pub_st.pub
              << " | Actual Doorbell UDP : " << pub_st.doorbell
              << " / Legacy UDP " << legacy_sendto
              << " (" << std::fixed << std::setprecision(3) << db_ratio << "%)\n"
              << "Integrity     : corrupt=" << total_corrupt
              << ", self_echo=" << total_self_echo
              << ", loss=" << total_loss << ", overrun=" << total_overrun
              << ", duplicate=" << total_dups << ", complete=" << complete
              << " -> " << (pass ? "[PASS]" : "[FAIL]")
              << "\n\n";

    ShmMapping::unlink_posix_if_needed(cfg.domain_id);
    PeerRegistry::unlink_posix(cfg.domain_id);
    return pass ? 0 : 1;
}

// ============================================================================
// [자동 시험 2] 복수 Pub + 복수 Sub 동작 중 랜덤 응용 추가/정상삭제/강제종료 (--role chaos)
// ============================================================================
int run_chaos_suite(const Config& cfg) {
    ShmMapping::unlink_posix_if_needed(cfg.domain_id);
    PeerRegistry::unlink_posix(cfg.domain_id);

    const std::string base_tmp = "shm_chaos_tmp_";
    const std::string dom_s  = std::to_string(cfg.domain_id);
    const uint32_t pub_rate  = (cfg.rate > 0) ? cfg.rate : 1500;
    const std::string dur_s  = std::to_string(cfg.duration_s + 30);

    std::cout << "=====================================================================================\n"
              << " [TEST 2] Multi-Pub / Multi-Sub Dynamic Random Add & Delete/Hard-Kill Chaos Test\n"
              << "  Initial : 1 Host + " << cfg.pubs << " Pubs + " << cfg.subs << " Subs"
              << " | Size: " << cfg.size << "B | Per-Pub Rate: " << pub_rate << " msg/s\n"
              << "  Chaos   : Duration=" << cfg.duration_s << "s | Event Interval=" << cfg.interval_ms << "ms\n"
              << "=====================================================================================\n"
              << std::flush;

    // 1) Agent 최우선 실행
    std::string agent_sf = base_tmp + dom_s + "_agent.txt";
    std::remove(agent_sf.c_str());
    ChildProc agent = spawn_self(cfg.exe_path,
        {"--role", "agent", "--domain", dom_s, "--topic", cfg.topic,
         "--duration", dur_s, "--quiet", "--stats-file", agent_sf},
        "agent", agent_sf);
    std::this_thread::sleep_for(std::chrono::milliseconds(150));

    int next_id = 0;
    std::vector<ChildProc> pubs;
    std::vector<ChildProc> subs;
    std::vector<std::string> completed_sub_files;
    std::vector<std::string> dynamic_sub_files;

    auto spawn_pub_child = [&]() {
        std::string sf = base_tmp + dom_s + "_pub_" + std::to_string(next_id++) + ".txt";
        std::remove(sf.c_str());
        pubs.push_back(spawn_self(cfg.exe_path,
            {"--role", "pub", "--domain", dom_s, "--topic", cfg.topic,
             "--size", std::to_string(cfg.size), "--count", "0",
             "--rate", std::to_string(pub_rate), "--duration", dur_s,
             "--warmup-ms", "50", "--quiet", "--stats-file", sf},
            "pub", sf));
    };

    auto spawn_sub_child = [&](bool is_dynamic) {
        std::string sf = base_tmp + dom_s + "_sub_" + std::to_string(next_id++) + ".txt";
        std::remove(sf.c_str());
        subs.push_back(spawn_self(cfg.exe_path,
            {"--role", "sub", "--domain", dom_s, "--topic", cfg.topic,
             "--duration", dur_s, "--quiet", "--stats-file", sf},
            "sub", sf));
        if (is_dynamic) dynamic_sub_files.push_back(sf);
    };

    for (int i = 0; i < cfg.subs; ++i) spawn_sub_child(false);
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
    for (int i = 0; i < cfg.pubs; ++i) spawn_pub_child();

    std::mt19937 rng(20261218u);
    bool children_ok = true;
    int ev_add_pub = 0, ev_add_sub = 0;
    int ev_del_pub = 0, ev_kill_pub = 0;
    int ev_del_sub = 0, ev_kill_sub = 0;

    const auto start_tp = std::chrono::steady_clock::now();
    const auto end_tp   = start_tp + std::chrono::seconds(cfg.duration_s);

    // 2) 정상 동작 중 랜덤하게 응용 추가 / 정상 삭제 / 강제 종료(SIGKILL/TerminateProcess)
    while (std::chrono::steady_clock::now() < end_tp) {
        std::this_thread::sleep_for(std::chrono::milliseconds(cfg.interval_ms));
        const int action = static_cast<int>(rng() % 6);
        const double elapsed_s = std::chrono::duration<double>(
            std::chrono::steady_clock::now() - start_tp).count();

        if (action == 0 && pubs.size() < 12) {
            spawn_pub_child();
            ++ev_add_pub;
            std::cout << "  [t=" << std::fixed << std::setprecision(1) << elapsed_s
                      << "s] + ADD_PUB       (active pubs=" << pubs.size()
                      << ", subs=" << subs.size() << ")\n" << std::flush;
        } else if (action == 1 && subs.size() < 32) {
            spawn_sub_child(true);
            ++ev_add_sub;
            std::cout << "  [t=" << std::fixed << std::setprecision(1) << elapsed_s
                      << "s] + ADD_SUB       (active pubs=" << pubs.size()
                      << ", subs=" << subs.size() << ")\n" << std::flush;
        } else if (action == 2 && pubs.size() > 2) {
            const size_t idx = rng() % pubs.size();
            stop_child_graceful(pubs[idx], 2000);
            ParsedStats st = load_stats_file(pubs[idx].stats_file);
            children_ok = children_ok && pubs[idx].exit_code == 0 &&
                st.pid != 0 && st.corrupt == 0 && st.self_echo == 0;
            std::remove(pubs[idx].stats_file.c_str());
            pubs.erase(pubs.begin() + static_cast<std::ptrdiff_t>(idx));
            ++ev_del_pub;
            std::cout << "  [t=" << std::fixed << std::setprecision(1) << elapsed_s
                      << "s] - DEL_PUB(norm) (active pubs=" << pubs.size()
                      << ", subs=" << subs.size() << ")\n" << std::flush;
        } else if (action == 3 && pubs.size() > 2) {
            const size_t idx = rng() % pubs.size();
            kill_child_hard(pubs[idx]);
            std::remove(pubs[idx].stats_file.c_str());
            pubs.erase(pubs.begin() + static_cast<std::ptrdiff_t>(idx));
            ++ev_kill_pub;
            std::cout << "  [t=" << std::fixed << std::setprecision(1) << elapsed_s
                      << "s] ! KILL_PUB(hard)(active pubs=" << pubs.size()
                      << ", subs=" << subs.size() << ") -> RobustMutex recovery\n" << std::flush;
        } else if (action == 4 && subs.size() > 3) {
            const size_t idx = rng() % subs.size();
            stop_child_graceful(subs[idx], 2000);
            children_ok = children_ok && subs[idx].exit_code == 0;
            completed_sub_files.push_back(subs[idx].stats_file);
            subs.erase(subs.begin() + static_cast<std::ptrdiff_t>(idx));
            ++ev_del_sub;
            std::cout << "  [t=" << std::fixed << std::setprecision(1) << elapsed_s
                      << "s] - DEL_SUB(norm) (active pubs=" << pubs.size()
                      << ", subs=" << subs.size() << ")\n" << std::flush;
        } else if (action == 5 && subs.size() > 3) {
            const size_t idx = rng() % subs.size();
            kill_child_hard(subs[idx]);
            std::remove(subs[idx].stats_file.c_str());
            subs.erase(subs.begin() + static_cast<std::ptrdiff_t>(idx));
            ++ev_kill_sub;
            std::cout << "  [t=" << std::fixed << std::setprecision(1) << elapsed_s
                      << "s] ! KILL_SUB(hard)(active pubs=" << pubs.size()
                      << ", subs=" << subs.size() << ") -> Zombie slot & dead-port throttle\n" << std::flush;
        }
    }

    // 마지막 동적 추가 앱들도 데이터를 충분히 받을 수 있도록 짧은 안정화 구간
    std::this_thread::sleep_for(std::chrono::milliseconds(600));

    // 3) 생존 프로세스 전원 정상 종료 및 검증
    uint64_t total_pub_msgs = 0, total_pub_db = 0;
    for (auto& p : pubs) {
        stop_child_graceful(p, 3000);
        ParsedStats st = load_stats_file(p.stats_file);
        children_ok = children_ok && p.exit_code == 0 && st.pid != 0 &&
            st.pub > 0 && st.corrupt == 0 && st.self_echo == 0;
        total_pub_msgs += st.pub;
        total_pub_db   += st.doorbell;
        std::remove(p.stats_file.c_str());
    }

    std::vector<std::string> all_surviving_sub_files;
    for (auto& s : subs) {
        stop_child_graceful(s, 3000);
        children_ok = children_ok && s.exit_code == 0;
        all_surviving_sub_files.push_back(s.stats_file);
    }
    stop_child_graceful(agent, 3000);

    ParsedStats agent_st = load_stats_file(agent_sf);
    std::remove(agent_sf.c_str());

    uint64_t sum_sub_recv = 0, sum_corrupt = agent_st.corrupt, sum_self_echo = agent_st.self_echo;
    int surviving_subs_ok = 0;
    int dynamic_subs_ok   = 0, dynamic_subs_checked = 0;
    std::set<std::string> dyn_set(dynamic_sub_files.begin(), dynamic_sub_files.end());

    auto inspect_sub = [&](const std::string& sf, bool is_surviving) {
        ParsedStats st = load_stats_file(sf);
        std::remove(sf.c_str());
        if (st.pid == 0) { children_ok = false; return; }
        sum_sub_recv  += st.recv;
        sum_corrupt   += st.corrupt;
        sum_self_echo += st.self_echo;
        if (is_surviving && st.recv > 0 && st.corrupt == 0 && st.self_echo == 0) {
            ++surviving_subs_ok;
        }
        if (dyn_set.count(sf)) {
            ++dynamic_subs_checked;
            if (st.recv > 0 && st.corrupt == 0) ++dynamic_subs_ok;
        }
    };

    for (const auto& sf : all_surviving_sub_files) inspect_sub(sf, true);
    for (const auto& sf : completed_sub_files)     inspect_sub(sf, false);

    const bool pass = children_ok && agent.exit_code == 0 &&
                      (sum_corrupt == 0) &&
                      (sum_self_echo == 0) &&
                      (agent_st.pid != 0 && agent_st.recv > 0 && agent_st.pubs_seen >= 2) &&
                      (surviving_subs_ok == static_cast<int>(all_surviving_sub_files.size())) &&
                      (dynamic_subs_ok == dynamic_subs_checked);

    std::cout << std::string(85, '-') << "\n"
              << "Chaos Events   : +PUB=" << ev_add_pub << " +SUB=" << ev_add_sub
              << " | -PUB=" << ev_del_pub << " !KILL_PUB=" << ev_kill_pub
              << " | -SUB=" << ev_del_sub << " !KILL_SUB=" << ev_kill_sub << "\n"
              << "Surviving Pubs : " << pubs.size()
              << " (published=" << total_pub_msgs << ", doorbells=" << total_pub_db << ")\n"
              << "Surviving Subs : " << surviving_subs_ok << "/" << all_surviving_sub_files.size()
              << " healthy (total_recv=" << sum_sub_recv << ")\n"
              << "Dynamic +Subs  : " << dynamic_subs_ok << "/" << dynamic_subs_checked
              << " received live traffic after mid-run join\n"
              << "Host Recv     : " << agent_st.recv << " msgs (from "
              << agent_st.pubs_seen << " distinct pubs)\n"
              << "Integrity      : corrupt=" << sum_corrupt
              << ", self_echo=" << sum_self_echo
              << " -> " << (pass ? "[PASS]" : "[FAIL]") << "\n\n";

    ShmMapping::unlink_posix_if_needed(cfg.domain_id);
    PeerRegistry::unlink_posix(cfg.domain_id);
    return pass ? 0 : 1;
}

} // namespace

int main(int argc, char* argv[]) {
    NetGuard net;
#ifdef _WIN32
    StopEventGuard stop_event;
    if (!stop_event.handle) {
        std::cerr << "Cannot create stop event\n";
        return 1;
    }
    g_stop_event = stop_event.handle;
#endif
    std::signal(SIGINT, signal_handler);
    std::signal(SIGTERM, signal_handler);

    Config cfg = parse_args(argc, argv);
    if (cfg.role == "agent")  return run_agent(cfg);
    if (cfg.role == "sub")    return run_sub(cfg);
    if (cfg.role == "pub")    return run_pub(cfg, /*also_sub_continuous=*/false);
    if (cfg.role == "pubsub") return run_pub(cfg, /*also_sub_continuous=*/true);
    if (cfg.role == "bench")  return run_bench_suite(cfg);
    if (cfg.role == "chaos")  return run_chaos_suite(cfg);

    print_usage(argv[0]);
    return 1;
}
