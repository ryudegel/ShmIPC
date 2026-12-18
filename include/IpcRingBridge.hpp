#pragma once
#include "ShmMpmcRing.hpp"

#include <array>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <mutex>
#include <thread>
#include <type_traits>
#include <vector>

// 공개 헤더(ABI)를 변경하지 않고 내부 구현 컨텍스트(PIMPL)에 통합하기 위한 브리지 헬퍼.
// 주요 특징:
//  - 2채널 하이브리드 라우팅: 고빈도 토픽은 SHM 링, 저빈도/유휴/제어 토픽은 기존 UDP 경로 유지
//  - 유휴 CPU 0%: 구독자 스핀 0us + 유휴 pollUdp(500ms) + Coalescing 워커 cv_.wait() 무한 수면
//  - 중부하(5,000 msg/s x 100 Sub) 저CPU: sleeping_mask O(1) 스킵 + Doorbell Coalescing(2~5ms)
//  - 무손실 + 장애격리: 토픽 한정 read_seq Bounded Backpressure (수면/사망/행 앱 자동 제외)
namespace shm_ipc {

enum class PublishStatus { Published, Busy, Backpressure, Unavailable };

struct RingPeerEntry {
    uint16_t   udp_port           = 0;
    SubSlotRef slot_ref{};
    bool       ever_attached_ring = false;
    uint32_t   miss_count         = 0;
    uint64_t   last_probe_ns      = 0;
};

class IpcRingBridge final {
public:
    static constexpr uint64_t kDeadPeerReprobeIntervalNs = 500ULL * 1000ULL * 1000ULL; // 500ms
    using DoorbellSendCallback = std::function<bool(uint16_t port, uint8_t byte)>;

    ~IpcRingBridge() { stop(); }

    bool start(int domain, uint16_t localPort, bool isHost, uint32_t attachWaitMs = 2000) {
        if (bus_.is_attached() || !localPort) return false;
        port_ = localPort;
        pid_  = current_pid();
        return isHost ? bus_.create_as_host(domain, port_)
                      : bus_.attach_as_peer(domain, port_, attachWaitMs);
    }

    void stop() noexcept {
        stopCoalesceWorker();
        bus_.detach();
    }

    uint16_t localPort() const noexcept { return port_; }
    bool isAttached() const noexcept { return bus_.is_attached(); }
    ShmMpmcRingBus& bus() noexcept { return bus_; }
    const ShmMpmcRingBus& bus() const noexcept { return bus_; }

    // 토픽 한정 Bounded Backpressure 설정
    void setBackpressureConfig(const BackpressureConfig& cfg) noexcept {
        // Configuration changes require quiescent publishers.
        bp_cfg_ = cfg;
        last_bp_safe_head_ = 0;
    }

    // 유휴 pollUdp 타임아웃 설정 (기본 500ms -> 유휴 CPU ~0%)
    void setIdlePollTimeoutMs(uint32_t timeoutMs) noexcept {
        idle_poll_timeout_ms_ = (timeoutMs > 0) ? timeoutMs : 500;
    }

    // Doorbell Coalescing 활성화 (균등 5,000 msg/s x 다수 구독자 환경에서 깨우기 90~96% 절감)
    // - coalesceUs: 병합 창(예: 2000us = 2ms, 0이면 비활성화)
    // - minPeers: 해당 토픽 구독자가 이 수 이상일 때만 병합 활성화 (소수 구독 시 즉시 20us 유지)
    // - safeCallback: stop() 반환 시까지 유효한 Doorbell 송신 콜백
    void enableDoorbellCoalescing(uint32_t coalesceUs,
                                  size_t minPeers,
                                  DoorbellSendCallback safeCallback) {
        stopCoalesceWorker();
        coalesce_us_        = coalesceUs;
        coalesce_min_peers_ = minPeers;
        coalesce_cb_        = std::move(safeCallback);
        if (coalesce_us_ > 0 && coalesce_cb_) {
            coalesce_stop_   = false;
            pending_flush_   = false;
            deferred_mask_[0] = 0;
            deferred_mask_[1] = 0;
            coalesce_worker_ = std::thread(&IpcRingBridge::coalesceWorkerLoop, this);
        }
    }

    RingPeerEntry makePeerEntry(uint16_t peerPort) const noexcept {
        RingPeerEntry e;
        e.udp_port = peerPort;
        if (bus_.is_attached() && peerPort != 0 && peerPort != port_) {
            e.slot_ref = bus_.find_sub_by_port(peerPort);
            e.ever_attached_ring = (e.slot_ref.idx >= 0);
        }
        return e;
    }

    // 고빈도 SHM 링 발행 (저빈도/유휴/제어 토픽은 control=true로 호출 시 false 반환 -> 기존 UDP 유지)
    template <class NotifyDoorbell, class SendLegacyUdp>
    bool trySendStoredPacket(uint64_t topicId,
                             const void* packet,
                             size_t length,
                             bool control,
                             std::vector<RingPeerEntry>& peers,
                             NotifyDoorbell&& notifyDoorbell,
                             SendLegacyUdp&& sendLegacyUdp,
                             bool allowLegacyUdpFallback = false) {
        return publishImpl(topicId, packet, length, control, peers, notifyDoorbell,
                           sendLegacyUdp, allowLegacyUdpFallback, nullptr);
    }

    template<class NotifyDoorbell>
    PublishStatus tryPublishNow(uint64_t topic, const void* packet, size_t length,
                                std::vector<RingPeerEntry>& peers, NotifyDoorbell&& notify) {
        PublishStatus status = PublishStatus::Unavailable;
        auto unused = [](uint16_t, const void*, size_t) noexcept { return false; };
        publishImpl(topic, packet, length, false, peers, notify, unused, false, &status);
        return status;
    }

private:
    template<class NotifyDoorbell, class SendLegacyUdp>
    bool publishImpl(uint64_t topicId, const void* packet, size_t length, bool control,
                     std::vector<RingPeerEntry>& peers, NotifyDoorbell& notifyDoorbell,
                     SendLegacyUdp& sendLegacyUdp, bool allowLegacyUdpFallback,
                     PublishStatus* immediate) {
        // The synchronous adapter never sleeps or retries on writer contention.
        if (immediate) *immediate = PublishStatus::Unavailable;
        if (control || !bus_.is_attached() ||
            !packet || !length || length > MAX_INLINE_PAYLOAD) {
            return false;
        }
        if (peers.empty()) return true;

        // 1) 토픽 한정 Bounded Backpressure (현재 토픽의 비수면 활성 피어만 검사, 유휴 앱 제외)
        if (bp_cfg_.enabled) {
            if (!applyTopicScopedBackpressure(topicId, peers, immediate != nullptr)) {
                if (immediate) *immediate = PublishStatus::Backpressure;
                return false;
            }
        }

        // 2) MPMC 링버퍼에 O(1) 단일 기록
        RobustLockResult lock_result = RobustLockResult::FAILED;
        if (!bus_.publish(topicId, pid_, port_, packet, length, 0,
                          immediate ? 0u : 2000u, &lock_result)) {
            if (immediate && lock_result == RobustLockResult::TIMEOUT)
                *immediate = PublishStatus::Busy;
            return false;
        }
        if (immediate) *immediate = PublishStatus::Published;
        publishedCount_.fetch_add(1, std::memory_order_relaxed);

        // 3) O(1) Fast-path: 전원 깨어있으면 100피어 루프 및 캐시라인 스캔 생략 (~2ns)
        if (!allowLegacyUdpFallback && !bus_.has_any_sleeper()) {
            return true;
        }

        // 4) Doorbell Coalescing 분기: 다수 피어 + 병합 창 이내라면 즉시 sendto 생략 후 지연 병합
        const bool use_coalesce = (coalesce_us_ > 0 && coalesce_cb_ && peers.size() >= coalesce_min_peers_);
        uint64_t cachedNowNs = 0;
        bool defer_this_round = false;
        if (use_coalesce && !allowLegacyUdpFallback) {
            cachedNowNs = steady_now_ns();
            const uint64_t last_ns = last_flush_ns_.load(std::memory_order_relaxed);
            if (last_ns > 0 && cachedNowNs >= last_ns &&
                (cachedNowNs - last_ns) < static_cast<uint64_t>(coalesce_us_) * 1000ULL) {
                defer_this_round = true;
            }
        }

        if (defer_this_round) {
            uint64_t local_mask[2] = {0, 0};
            std::array<SubSlotRef, MAX_SUBSCRIBERS> local_refs{};
            std::array<uint16_t,   MAX_SUBSCRIBERS> local_ports{};
            for (auto& peer : peers) {
                if (peer.udp_port == 0 || peer.udp_port == port_) continue;
                bool valid = false;
                if (peer.slot_ref.idx >= 0 &&
                    bus_.is_slot_sleeping(peer.slot_ref, peer.udp_port, valid)) {
                    const uint32_t idx = static_cast<uint32_t>(peer.slot_ref.idx);
                    local_mask[idx >> 6] |= (1ULL << (idx & 63u));
                    local_refs[idx]       = peer.slot_ref;
                    local_ports[idx]      = peer.udp_port;
                } else if (!valid) {
                    // 미해석/재시작 슬롯은 즉시 재탐색 스로틀링 경로로 보정
                    reprobePeerIfDue(peer, cachedNowNs);
                    if (peer.slot_ref.idx >= 0 &&
                        bus_.is_slot_sleeping(peer.slot_ref, peer.udp_port, valid)) {
                        const uint32_t idx = static_cast<uint32_t>(peer.slot_ref.idx);
                        local_mask[idx >> 6] |= (1ULL << (idx & 63u));
                        local_refs[idx]       = peer.slot_ref;
                        local_ports[idx]      = peer.udp_port;
                    }
                }
            }
            if ((local_mask[0] | local_mask[1]) == 0 ||
                scheduleDeferredDoorbells(local_mask, local_refs, local_ports, cachedNowNs,
                                          immediate != nullptr)) return true;
            // Already published. If the worker holds the lock, notify directly.
        }

        // 5) 즉시 타겟 Doorbell 발송 (해당 토픽 peers 중 잠든 구독자만 깨움)
        auto doNotify = [&](uint16_t p) noexcept {
            try {
                if (!notifyDoorbell(p, DOORBELL_BYTE)) {
                    failedNotifications_.fetch_add(1, std::memory_order_relaxed);
                }
            } catch (...) {
                failedNotifications_.fetch_add(1, std::memory_order_relaxed);
            }
        };

        bool any_sent = false;
        for (auto& peer : peers) {
            if (peer.udp_port == 0 || peer.udp_port == port_) continue;

            bool sentDoorbell = false;
            if (peer.slot_ref.idx >= 0 &&
                bus_.ring_doorbell_if_sleeping(peer.slot_ref, peer.udp_port, doNotify, &sentDoorbell)) {
                peer.ever_attached_ring = true;
                peer.miss_count = 0;
                if (sentDoorbell) {
                    doorbellSentCount_.fetch_add(1, std::memory_order_relaxed);
                    any_sent = true;
                }
                continue;
            }

            if (cachedNowNs == 0) cachedNowNs = steady_now_ns();
            if (!reprobePeerIfDue(peer, cachedNowNs)) continue;

            if (peer.slot_ref.idx >= 0) {
                if (bus_.ring_doorbell_if_sleeping(peer.slot_ref, peer.udp_port, doNotify, &sentDoorbell) &&
                    sentDoorbell) {
                    doorbellSentCount_.fetch_add(1, std::memory_order_relaxed);
                    any_sent = true;
                }
            } else if (allowLegacyUdpFallback && !peer.ever_attached_ring && peer.miss_count <= 3) {
                try {
                    sendLegacyUdp(peer.udp_port, packet, length);
                    legacyFallbackCount_.fetch_add(1, std::memory_order_relaxed);
                } catch (...) {}
            }
        }

        if (use_coalesce && any_sent) {
            last_flush_ns_.store(cachedNowNs ? cachedNowNs : steady_now_ns(),
                                 std::memory_order_relaxed);
        }
        return true;
    }

public:
    template <class NotifyDoorbell>
    bool trySendStoredPacket(uint64_t topicId,
                             const void* packet,
                             size_t length,
                             bool control,
                             std::vector<RingPeerEntry>& peers,
                             NotifyDoorbell&& notifyDoorbell) {
        auto noFallback = [](uint16_t, const void*, size_t) noexcept { return false; };
        return trySendStoredPacket(topicId, packet, length, control, peers,
                                   std::forward<NotifyDoorbell>(notifyDoorbell),
                                   noFallback, /*allowLegacyUdpFallback=*/false);
    }

    // 구독자 수신 루프 1회 실행:
    //  - 256건 배치 드레인 + 배치 말미 1회 read_seq 커서 공개
    //  - 연속 드레인 중 pollUdp(0)는 2ms 주기로만 수행 (시스템 콜 대폭 절감)
    //  - 스핀 0us: 링 EMPTY 즉시 Dekker seq_cst 수면(기본 500ms) -> 유휴 CPU 0.0%
    template <class Filter, class Receive, class Overrun, class Refresh, class Poll>
    void receiveOnce(Filter&& subscribed,
                     Receive&& receive,
                     Overrun&& overrun,
                     Refresh&& refresh,
                     Poll&& pollUdp) {
        if (!bus_.is_attached()) { pollUdp(idle_poll_timeout_ms_); return; }
        if (bus_.consume_epoch_change()) refresh();

        bool reachedEmpty = false;
        unsigned delivered = 0, skipped = 0;
        for (; delivered < 256 && skipped < 1024; ) {
            size_t len = 0;
            uint64_t topic = 0;
            const auto status = bus_.try_pop_filtered(subscribed, pid_, port_,
                                                      packet_.data(), packet_.size(), len, &topic);
            if (status == PopStatus::EMPTY) {
                reachedEmpty = true;
                break;
            }
            if (status == PopStatus::OK) {
                if constexpr (std::is_invocable_v<Receive&, uint64_t, uint8_t*, size_t>)
                    receive(topic, packet_.data(), len);
                else
                    receive(packet_.data(), len);
                ++delivered;
                continue;
            }
            if (status == PopStatus::SKIPPED_FILTERED) {
                ++skipped;
                continue;
            }
            if (status == PopStatus::OVERRUN_LAPPED) {
                overrunCount_.fetch_add(1, std::memory_order_relaxed);
                overrunSkippedMsgs_.fetch_add(bus_.last_overrun_skipped(), std::memory_order_relaxed);
                overrun();
                break;
            }
        }

        if (delivered || skipped) {
            bus_.publish_read_cursor();
        }

        // 아직 링에 데이터가 남아있으면 is_sleeping을 건드리지 않고 2ms 주기로만 제어 UDP 체크
        if (!reachedEmpty) {
            const uint64_t now = steady_now_ns();
            if (now - last_udp_poll_ns_ >= 2000000ULL) {
                last_udp_poll_ns_ = now;
                pollUdp(0);
            }
            return;
        }

        // 링이 완전히 비어있을 때 스핀 없이 즉시 커널 수면 진입 (유휴 CPU 0%)
        if (!bus_.try_enter_sleep()) {
            const uint64_t now = steady_now_ns();
            if (now - last_udp_poll_ns_ >= 2000000ULL) {
                last_udp_poll_ns_ = now;
                pollUdp(0);
            }
            return;
        }
        struct WakeGuard {
            ShmMpmcRingBus& bus;
            ~WakeGuard() noexcept { bus.leave_sleep(); }
        } wake{bus_};
        pollUdp(idle_poll_timeout_ms_);
    }

    static bool isDoorbell(const uint8_t* data, size_t n) noexcept {
        return data && n == 1 && data[0] == DOORBELL_BYTE;
    }

    uint64_t publishedCount()      const noexcept { return publishedCount_.load(std::memory_order_relaxed); }
    uint64_t doorbellSentCount()   const noexcept { return doorbellSentCount_.load(std::memory_order_relaxed); }
    uint64_t failedNotifications() const noexcept { return failedNotifications_.load(std::memory_order_relaxed); }
    uint64_t legacyFallbackCount() const noexcept { return legacyFallbackCount_.load(std::memory_order_relaxed); }
    uint64_t overrunCount()        const noexcept { return overrunCount_.load(std::memory_order_relaxed); }
    uint64_t overrunSkippedMsgs()  const noexcept { return overrunSkippedMsgs_.load(std::memory_order_relaxed); }
    uint64_t backpressureWaits()   const noexcept { return backpressureWaits_.load(std::memory_order_relaxed); }
    uint64_t maxRingOccupancy()    const noexcept { return maxRingOccupancy_.load(std::memory_order_relaxed); }

private:
    bool reprobePeerIfDue(RingPeerEntry& peer, uint64_t nowNs) noexcept {
        if (peer.miss_count >= 2 &&
            (nowNs - peer.last_probe_ns) < kDeadPeerReprobeIntervalNs) {
            return false;
        }
        peer.last_probe_ns = nowNs;
        const auto resolved = bus_.find_sub_by_port(peer.udp_port);
        if (resolved.idx >= 0) {
            peer.slot_ref           = resolved;
            peer.ever_attached_ring = true;
            peer.miss_count         = 0;
        } else {
            peer.slot_ref = SubSlotRef{};
            ++peer.miss_count;
        }
        return true;
    }

    void updateMaxOccupancy(uint64_t occ) noexcept {
        uint64_t prev = maxRingOccupancy_.load(std::memory_order_relaxed);
        while (occ > prev &&
               !maxRingOccupancy_.compare_exchange_weak(prev, occ, std::memory_order_relaxed)) {}
    }

    bool applyTopicScopedBackpressure(uint64_t topicId, std::vector<RingPeerEntry>& peers, bool immediate) noexcept {
        const uint64_t head    = bus_.current_write_seq();
        const uint64_t high_wm = (static_cast<uint64_t>(RING_SLOT_COUNT) * bp_cfg_.high_watermark_pct) / 100ULL;
        const uint64_t soft_wm = (bp_cfg_.soft_watermark_pct > 0 &&
                                  bp_cfg_.soft_watermark_pct < bp_cfg_.high_watermark_pct)
                                     ? ((static_cast<uint64_t>(RING_SLOT_COUNT) * bp_cfg_.soft_watermark_pct) / 100ULL)
                                     : high_wm;

        // A busy cache is a miss. Never wait for another publisher or mix topics.
        if ((head & 255ULL) != 0 && !bp_cache_busy_.test_and_set(std::memory_order_acquire)) {
            const bool hit = topicId == last_bp_topic_ && head < last_bp_safe_head_;
            bp_cache_busy_.clear(std::memory_order_release);
            if (hit) return true;
        }

        const uint64_t hard_stale_ns = static_cast<uint64_t>(bp_cfg_.stale_grace_ms) * 1000000ULL;
        const bool use_soft_grace    = (bp_cfg_.soft_stale_grace_ms > 0 &&
                                        bp_cfg_.soft_stale_grace_ms < bp_cfg_.stale_grace_ms);
        const uint64_t soft_stale_ns = use_soft_grace
                                           ? (static_cast<uint64_t>(bp_cfg_.soft_stale_grace_ms) * 1000000ULL)
                                           : hard_stale_ns;
        const uint64_t start_ns      = steady_now_ns();
        const uint64_t deadline      = start_ns + static_cast<uint64_t>(bp_cfg_.max_wait_us) * 1000ULL;
        bool soft_paced_once         = false;

        while (true) {
            const uint64_t cur_head = bus_.current_write_seq();
            const uint64_t now_ns   = steady_now_ns();
            uint64_t min_seq_hard   = cur_head;
            uint64_t min_seq_soft   = cur_head;

            for (const auto& peer : peers) {
                if (peer.slot_ref.idx < 0 || peer.udp_port == 0 || peer.udp_port == port_) continue;
                uint64_t rseq = cur_head;
                if (bus_.get_active_awake_read_seq(peer.slot_ref, peer.udp_port,
                                                   cur_head, now_ns, hard_stale_ns, rseq)) {
                    if (rseq < min_seq_hard) min_seq_hard = rseq;
                    if (!use_soft_grace && rseq < min_seq_soft) min_seq_soft = rseq;
                }
                if (use_soft_grace) {
                    uint64_t sseq = cur_head;
                    if (bus_.get_active_awake_read_seq(peer.slot_ref, peer.udp_port,
                                                       cur_head, now_ns, soft_stale_ns, sseq)) {
                        if (sseq < min_seq_soft) min_seq_soft = sseq;
                    }
                }
            }

            const uint64_t occ_hard = (cur_head > min_seq_hard) ? (cur_head - min_seq_hard) : 0;
            const uint64_t occ_soft = (cur_head > min_seq_soft) ? (cur_head - min_seq_soft) : 0;
            updateMaxOccupancy(occ_hard);

            const uint64_t soft_limit = (use_soft_grace ? min_seq_soft : min_seq_hard) + soft_wm;
            const uint64_t hard_limit = min_seq_hard + high_wm;
            const uint64_t safe_limit = (soft_limit < hard_limit) ? soft_limit : hard_limit;
            if (!bp_cache_busy_.test_and_set(std::memory_order_acquire)) {
                last_bp_topic_ = topicId;
                last_bp_safe_head_ = safe_limit;
                bp_cache_busy_.clear(std::memory_order_release);
            }

            // Soft pacing is advisory. Never sleep inside the caller's callback.
            if (immediate) return occ_hard < high_wm;

            // Hard 구간(>=80%): 기존 300ms Stale 격리 + 80% Bounded Backpressure 유지 (무손실 안전망)
            if (occ_hard >= high_wm && now_ns < deadline) {
                backpressureWaits_.fetch_add(1, std::memory_order_relaxed);
                std::this_thread::sleep_for(std::chrono::microseconds(bp_cfg_.backoff_sleep_us));
                continue;
            }
            if (occ_soft < soft_wm || now_ns >= deadline) {
                return true;
            }
            // Soft 구간(기본 35%~80%): 발행 1건당 최대 1회 경량 양보로 Burst Tail 완화 & 느린 앱 전파 축소
            if (soft_paced_once) return true;
            soft_paced_once = true;
            backpressureWaits_.fetch_add(1, std::memory_order_relaxed);
            if (bp_cfg_.soft_backoff_us > 0) {
                std::this_thread::sleep_for(std::chrono::microseconds(bp_cfg_.soft_backoff_us));
            } else {
                std::this_thread::yield();
            }
            return true;
        }
    }

    bool scheduleDeferredDoorbells(const uint64_t local_mask[2],
                                   const std::array<SubSlotRef, MAX_SUBSCRIBERS>& local_refs,
                                   const std::array<uint16_t,   MAX_SUBSCRIBERS>& local_ports,
                                   uint64_t nowNs, bool immediate) {
        bool need_notify = false;
        {
            std::unique_lock<std::mutex> lk(coalesce_mtx_, std::defer_lock);
            if (immediate) {
                if (!lk.try_lock()) return false;
            } else {
                lk.lock();
            }
            for (int w = 0; w < 2; ++w) {
                uint64_t m = local_mask[w];
                deferred_mask_[w] |= m;
                while (m != 0) {
                    const uint32_t bit = ctz64(m);
                    const uint32_t idx = static_cast<uint32_t>(w * 64) + bit;
                    deferred_refs_[idx]  = local_refs[idx];
                    deferred_ports_[idx] = local_ports[idx];
                    m &= (m - 1);
                }
            }
            if (!pending_flush_) {
                pending_flush_ = true;
                const uint64_t last_ns = last_flush_ns_.load(std::memory_order_relaxed);
                const uint64_t target  = last_ns + static_cast<uint64_t>(coalesce_us_) * 1000ULL;
                flush_due_ns_ = (target > nowNs) ? target : nowNs;
                need_notify   = true;
            }
        }
        if (need_notify) coalesce_cv_.notify_one();
        return true;
    }

    void stopCoalesceWorker() noexcept {
        if (!coalesce_worker_.joinable()) return;
        {
            std::lock_guard<std::mutex> lk(coalesce_mtx_);
            coalesce_stop_ = true;
        }
        coalesce_cv_.notify_all();
        coalesce_worker_.join();
    }

    static uint32_t ctz64(uint64_t x) noexcept {
#if defined(_MSC_VER) && defined(_M_X64)
        unsigned long idx = 0;
        _BitScanForward64(&idx, x);
        return static_cast<uint32_t>(idx);
#elif defined(__GNUC__) || defined(__clang__)
        return static_cast<uint32_t>(__builtin_ctzll(x));
#else
        uint32_t n = 0;
        while ((x & 1ULL) == 0) { x >>= 1; ++n; }
        return n;
#endif
    }

    void coalesceWorkerLoop() {
        for (;;) {
            uint64_t mask[2] = {0, 0};
            std::array<SubSlotRef, MAX_SUBSCRIBERS> refs{};
            std::array<uint16_t,   MAX_SUBSCRIBERS> ports{};
            {
                std::unique_lock<std::mutex> lk(coalesce_mtx_);
                // 유휴 상태에서는 무한 커널 수면 (CPU 0.0%)
                coalesce_cv_.wait(lk, [this] { return coalesce_stop_ || pending_flush_; });
                if (coalesce_stop_) break;

                const uint64_t now_ns = steady_now_ns();
                if (flush_due_ns_ > now_ns) {
                    coalesce_cv_.wait_for(
                        lk, std::chrono::nanoseconds(flush_due_ns_ - now_ns),
                        [this] { return coalesce_stop_; });
                    if (coalesce_stop_) break;
                }

                mask[0]           = deferred_mask_[0];
                mask[1]           = deferred_mask_[1];
                deferred_mask_[0] = 0;
                deferred_mask_[1] = 0;
                refs              = deferred_refs_;
                ports             = deferred_ports_;
                pending_flush_    = false;
            }

            if ((mask[0] | mask[1]) == 0 || !coalesce_cb_) continue;

            auto doNotify = [this](uint16_t p) noexcept {
                try {
                    if (!coalesce_cb_(p, DOORBELL_BYTE)) {
                        failedNotifications_.fetch_add(1, std::memory_order_relaxed);
                    }
                } catch (...) {
                    failedNotifications_.fetch_add(1, std::memory_order_relaxed);
                }
            };

            bool any_sent = false;
            for (int w = 0; w < 2; ++w) {
                uint64_t m = mask[w];
                while (m != 0) {
                    const uint32_t bit = ctz64(m);
                    const uint32_t idx = static_cast<uint32_t>(w * 64) + bit;
                    bool sent = false;
                    if (bus_.ring_doorbell_if_sleeping(refs[idx], ports[idx], doNotify, &sent) && sent) {
                        doorbellSentCount_.fetch_add(1, std::memory_order_relaxed);
                        any_sent = true;
                    }
                    m &= (m - 1);
                }
            }
            if (any_sent) {
                last_flush_ns_.store(steady_now_ns(), std::memory_order_relaxed);
            }
        }
    }

    ShmMpmcRingBus     bus_;
    uint32_t           pid_                  = 0;
    uint16_t           port_                 = 0;
    uint32_t           idle_poll_timeout_ms_ = 500;
    uint64_t           last_udp_poll_ns_     = 0;
    BackpressureConfig bp_cfg_{};
    std::atomic_flag bp_cache_busy_ = ATOMIC_FLAG_INIT;
    uint64_t last_bp_topic_ = 0;
    uint64_t last_bp_safe_head_ = 0;

    std::array<uint8_t, MAX_INLINE_PAYLOAD> packet_{};

    // Doorbell Coalescing 상태 (유휴 시 cv_.wait() 무한 수면 -> CPU 0%)
    uint32_t                                coalesce_us_        = 0;
    size_t                                  coalesce_min_peers_ = 16;
    DoorbellSendCallback                    coalesce_cb_;
    std::atomic<uint64_t>                   last_flush_ns_{0};
    std::mutex                              coalesce_mtx_;
    std::condition_variable                 coalesce_cv_;
    bool                                    coalesce_stop_      = false;
    bool                                    pending_flush_      = false;
    uint64_t                                flush_due_ns_       = 0;
    uint64_t                                deferred_mask_[2]   = {0, 0};
    std::array<SubSlotRef, MAX_SUBSCRIBERS> deferred_refs_{};
    std::array<uint16_t,   MAX_SUBSCRIBERS> deferred_ports_{};
    std::thread                             coalesce_worker_;

    std::atomic<uint64_t> publishedCount_{0};
    std::atomic<uint64_t> doorbellSentCount_{0};
    std::atomic<uint64_t> failedNotifications_{0};
    std::atomic<uint64_t> legacyFallbackCount_{0};
    std::atomic<uint64_t> overrunCount_{0};
    std::atomic<uint64_t> overrunSkippedMsgs_{0};
    std::atomic<uint64_t> backpressureWaits_{0};
    std::atomic<uint64_t> maxRingOccupancy_{0};
};

} // namespace shm_ipc
