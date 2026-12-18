#pragma once
#include "ShmMpmcRing.hpp"

#include <array>
#include <atomic>
#include <chrono>
#include <cmath>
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
//  - 중부하/다중 토픽 저CPU: sleeping_mask 1회 스냅샷 + 64슬롯 토픽별 등록버전 BP 캐시 + Lock-Free Doorbell Coalescing
//  - 안전성 보강: Writer 락 내부 HWM 재검증, 세대 단조 증가 CAS 메타 보호, Doorbell 송신 실패 자동 복구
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
    static constexpr size_t   kBpCacheSize               = 64; // 2의 거듭제곱 (다중 토픽 BP 캐시)
    static constexpr uint32_t kDefaultSyncWriterWaitUs   = 250u; // 동기 콜백 지연 상한 기본값(250us)
    static constexpr uint8_t  kMaxDoorbellRetries        = 8u;
    using DoorbellSendCallback = std::function<bool(uint16_t port, uint8_t byte)>;

    IpcRingBridge() noexcept {
        deferred_mask_[0].store(0, std::memory_order_relaxed);
        deferred_mask_[1].store(0, std::memory_order_relaxed);
        for (auto& m : deferred_meta_) m.store(0, std::memory_order_relaxed);
        for (auto& t : deferred_enq_ns_) t.store(0, std::memory_order_relaxed);
        resetDoorbellDelayStats();
    }

    ~IpcRingBridge() { stop(); }

    bool start(int domain, uint16_t localPort, bool isHost, uint32_t attachWaitMs = 2000) {
        if (bus_.is_attached() || !localPort) return false;
        port_ = localPort;
        pid_  = current_pid();
        resetCaches();
        return isHost ? bus_.create_as_host(domain, port_)
                      : bus_.attach_as_peer(domain, port_, attachWaitMs);
    }

    void stop() noexcept {
        stopCoalesceWorker();
        bus_.detach();
        resetCaches();
    }

    uint16_t localPort() const noexcept { return port_; }
    bool isAttached() const noexcept { return bus_.is_attached(); }
    ShmMpmcRingBus& bus() noexcept { return bus_; }
    const ShmMpmcRingBus& bus() const noexcept { return bus_; }

    // 토픽 한정 Bounded Backpressure 설정
    void setBackpressureConfig(const BackpressureConfig& cfg) noexcept {
        // Configuration changes require quiescent publishers.
        bp_cfg_ = cfg;
        resetBpCache();
    }

    // 동적 피어 등록/해제 또는 재접속 시 해당 토픽의 BP 캐시 즉시 무효화
    void invalidateBpCache(uint64_t topicId) noexcept {
        auto& entry = bp_cache_[bpCacheIndex(topicId)];
        if (entry.busy.exchange(1, std::memory_order_acquire) == 0) {
            if (entry.topic == topicId) {
                entry.topic        = 0;
                entry.safe_head    = 0;
                entry.hard_head    = 0;
                entry.checked_head = 0;
                entry.peer_count   = 0;
                entry.reg_version  = 0;
            }
            entry.busy.store(0, std::memory_order_release);
        }
    }

    void invalidateAllBpCache() noexcept {
        for (auto& e : bp_cache_) {
            if (e.busy.exchange(1, std::memory_order_acquire) == 0) {
                e.topic        = 0;
                e.safe_head    = 0;
                e.hard_head    = 0;
                e.checked_head = 0;
                e.peer_count   = 0;
                e.reg_version  = 0;
                e.busy.store(0, std::memory_order_release);
            }
        }
    }

    // 유휴 pollUdp 타임아웃 설정 (기본 500ms -> 유휴 CPU ~0%)
    void setIdlePollTimeoutMs(uint32_t timeoutMs) noexcept {
        idle_poll_timeout_ms_ = (timeoutMs > 0) ? timeoutMs : 500;
    }

    // Doorbell Coalescing 활성화 (균등 5,000~25,000 msg/s x 다수 구독자/다중 토픽 환경에서 깨우기 대폭 절감)
    void enableDoorbellCoalescing(uint32_t coalesceUs,
                                  size_t minPeers,
                                  DoorbellSendCallback safeCallback) {
        stopCoalesceWorker();
        coalesce_us_        = coalesceUs;
        coalesce_min_peers_ = minPeers;
        coalesce_cb_        = std::move(safeCallback);
        if (coalesce_us_ > 0 && coalesce_cb_) {
            coalesce_stop_.store(false, std::memory_order_relaxed);
            coalesce_waiting_.store(false, std::memory_order_relaxed);
            last_flush_ns_.store(0, std::memory_order_relaxed);
            deferred_mask_[0].store(0, std::memory_order_relaxed);
            deferred_mask_[1].store(0, std::memory_order_relaxed);
            for (auto& m : deferred_meta_) m.store(0, std::memory_order_relaxed);
            for (auto& t : deferred_enq_ns_) t.store(0, std::memory_order_relaxed);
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
                           sendLegacyUdp, allowLegacyUdpFallback, nullptr, 0u, 0ULL);
    }

    // 동기 경로(SyncTopicRoute) 발행:
    // - Backpressure는 수면 없이 즉시 PublishStatus::Backpressure 반환 + Writer 락 내부 HWM 재검증
    // - Writer 락 경합은 writerLockWaitUs(기본 250us, 0=단일 trylock) 상한으로 제한
    // - peerListVersion으로 토픽별 등록/해제 버전을 검증하여 BP 캐시 무효화 누락 차단
    template<class NotifyDoorbell>
    PublishStatus tryPublishNow(uint64_t topic, const void* packet, size_t length,
                                std::vector<RingPeerEntry>& peers, NotifyDoorbell&& notify,
                                uint32_t writerLockWaitUs = kDefaultSyncWriterWaitUs,
                                uint64_t peerListVersion = 0ULL) {
        PublishStatus status = PublishStatus::Unavailable;
        auto unused = [](uint16_t, const void*, size_t) noexcept { return false; };
        publishImpl(topic, packet, length, false, peers, notify, unused, false,
                    &status, writerLockWaitUs, peerListVersion);
        return status;
    }

private:
    struct BpCacheEntry {
        BpCacheEntry() noexcept
            : busy(0), topic(0), safe_head(0), hard_head(0),
              checked_head(0), peer_count(0), reg_version(0) {}
        std::atomic<uint32_t> busy;
        uint64_t              topic;
        uint64_t              safe_head;
        uint64_t              hard_head;
        uint64_t              checked_head;
        size_t                peer_count;
        uint64_t              reg_version;
    };

    static size_t bpCacheIndex(uint64_t topicId) noexcept {
        return static_cast<size_t>((topicId ^ (topicId >> 16) ^ (topicId >> 32)) &
                                   (kBpCacheSize - 1));
    }

    static uint64_t packDeferredMeta(uint32_t gen, uint16_t port) noexcept {
        return (static_cast<uint64_t>(gen) << 16) | static_cast<uint64_t>(port);
    }

    // 세대 단조 증가 CAS로 슬롯 재사용 시 구 세대 메타가 신 세대 메타를 덮어쓰는 레이스 차단
    void updateDeferredMeta(uint32_t uidx, uint32_t gen, uint16_t port) noexcept {
        const uint64_t next = packDeferredMeta(gen, port);
        uint64_t cur = deferred_meta_[uidx].load(std::memory_order_acquire);
        for (;;) {
            if (cur == next) return;
            if (cur != 0) {
                const uint32_t cur_gen = static_cast<uint32_t>(cur >> 16);
                if (static_cast<int32_t>(gen - cur_gen) < 0) return;
            }
            if (deferred_meta_[uidx].compare_exchange_weak(
                    cur, next, std::memory_order_acq_rel, std::memory_order_acquire)) {
                return;
            }
        }
    }

    void stampDeferredEnqueueTime(uint32_t uidx, uint64_t nowNs) noexcept {
        uint64_t expected = 0;
        deferred_enq_ns_[uidx].compare_exchange_strong(
            expected, nowNs ? nowNs : 1ULL,
            std::memory_order_release, std::memory_order_relaxed);
    }

    static constexpr size_t kDbDelayBuckets = 256;
    static size_t dbDelayNsToBucket(uint64_t ns) noexcept {
        const uint64_t us = ns / 1000ULL;
        if (us < 100ULL)    return static_cast<size_t>(us / 10ULL);
        if (us < 2000ULL)   return 10u + static_cast<size_t>((us - 100ULL) / 20ULL);
        if (us < 20000ULL)  return 105u + static_cast<size_t>((us - 2000ULL) / 200ULL);
        if (us < 140000ULL) return 195u + static_cast<size_t>((us - 20000ULL) / 2000ULL);
        return kDbDelayBuckets - 1;
    }
    static double dbDelayBucketUpperUs(size_t idx) noexcept {
        if (idx < 10u)  return static_cast<double>((idx + 1) * 10u);
        if (idx < 105u) return 100.0 + static_cast<double>((idx - 10u + 1) * 20u);
        if (idx < 195u) return 2000.0 + static_cast<double>((idx - 105u + 1) * 200u);
        if (idx < 255u) return 20000.0 + static_cast<double>((idx - 195u + 1) * 2000u);
        return 140000.0;
    }

    void recordDoorbellDelayNs(uint64_t delayNs) noexcept {
        db_delay_count_.fetch_add(1, std::memory_order_relaxed);
        db_delay_sum_ns_.fetch_add(delayNs, std::memory_order_relaxed);
        uint64_t prev = db_delay_max_ns_.load(std::memory_order_relaxed);
        while (delayNs > prev &&
               !db_delay_max_ns_.compare_exchange_weak(prev, delayNs, std::memory_order_relaxed)) {}
        db_delay_buckets_[dbDelayNsToBucket(delayNs)].fetch_add(1, std::memory_order_relaxed);
    }

    void resetDoorbellDelayStats() noexcept {
        db_delay_count_.store(0, std::memory_order_relaxed);
        db_delay_sum_ns_.store(0, std::memory_order_relaxed);
        db_delay_max_ns_.store(0, std::memory_order_relaxed);
        for (auto& b : db_delay_buckets_) b.store(0, std::memory_order_relaxed);
    }

    void resetBpCache() noexcept {
        for (auto& e : bp_cache_) {
            e.busy.store(0, std::memory_order_relaxed);
            e.topic        = 0;
            e.safe_head    = 0;
            e.hard_head    = 0;
            e.checked_head = 0;
            e.peer_count   = 0;
            e.reg_version  = 0;
        }
    }

    void resetCaches() noexcept {
        resetBpCache();
        cached_domain_peers_init_.store(false, std::memory_order_relaxed);
        cached_domain_peers_.store(0, std::memory_order_relaxed);
        last_domain_count_ns_.store(0, std::memory_order_relaxed);
        domain_count_busy_.store(0, std::memory_order_relaxed);
        last_slot_validate_ns_.store(0, std::memory_order_relaxed);
    }

    size_t cachedDomainPeerCount(uint64_t pubSeq) noexcept {
        if (cached_domain_peers_init_.load(std::memory_order_acquire) && (pubSeq & 63ULL) != 0) {
            return cached_domain_peers_.load(std::memory_order_relaxed);
        }
        if (domain_count_busy_.exchange(1, std::memory_order_acquire) == 0) {
            const uint64_t now  = steady_now_ns();
            const uint64_t prev = last_domain_count_ns_.load(std::memory_order_relaxed);
            if (prev == 0 || (now > prev && (now - prev) >= 200000000ULL)) {
                const uint32_t cnt = bus_.count_other_active_subscribers();
                cached_domain_peers_.store(cnt, std::memory_order_relaxed);
                last_domain_count_ns_.store(now, std::memory_order_relaxed);
                cached_domain_peers_init_.store(true, std::memory_order_release);
            }
            domain_count_busy_.store(0, std::memory_order_release);
        }
        return cached_domain_peers_.load(std::memory_order_relaxed);
    }

    template<class NotifyDoorbell, class SendLegacyUdp>
    bool publishImpl(uint64_t topicId, const void* packet, size_t length, bool control,
                     std::vector<RingPeerEntry>& peers, NotifyDoorbell& notifyDoorbell,
                     SendLegacyUdp& sendLegacyUdp, bool allowLegacyUdpFallback,
                     PublishStatus* immediate, uint32_t writerLockWaitUs,
                     uint64_t peerListVersion) {
        if (immediate) *immediate = PublishStatus::Unavailable;
        if (control || !bus_.is_attached() ||
            !packet || !length || length > MAX_INLINE_PAYLOAD) {
            return false;
        }
        if (peers.empty()) return true;

        // 1) 토픽 한정 Bounded Backpressure (현재 토픽의 비수면 활성 피어만 검사, 64슬롯 등록버전 캐시)
        uint64_t hard_limit = 0;
        if (bp_cfg_.enabled) {
            if (!applyTopicScopedBackpressure(topicId, peers, immediate != nullptr,
                                              peerListVersion, &hard_limit, /*forceLive=*/false)) {
                if (immediate) *immediate = PublishStatus::Backpressure;
                return false;
            }
        }

        // 2) MPMC 링버퍼에 O(1) 단일 기록 + Writer 락 획득 후 HWM 상한 재검증
        RobustLockResult lock_result = RobustLockResult::FAILED;
        bool bp_rejected_in_lock = false;
        bool ok = false;
        if (immediate) {
            const uint64_t enforced_limit = bp_cfg_.enabled ? hard_limit : 0ULL;
            ok = bus_.publish_us(topicId, pid_, port_, packet, length, 0,
                                 writerLockWaitUs, &lock_result,
                                 enforced_limit, &bp_rejected_in_lock);
            if (!ok && bp_rejected_in_lock) {
                // 캐시된 hard_limit 만료 여부 확인을 위해 1회 실시간 재스캔 후 재검증
                invalidateBpCache(topicId);
                uint64_t fresh_limit = 0;
                if (!applyTopicScopedBackpressure(topicId, peers, true, peerListVersion,
                                                  &fresh_limit, /*forceLive=*/true)) {
                    *immediate = PublishStatus::Backpressure;
                    return false;
                }
                ok = bus_.publish_us(topicId, pid_, port_, packet, length, 0,
                                     writerLockWaitUs, &lock_result,
                                     fresh_limit, &bp_rejected_in_lock);
            }
            if (!ok) {
                if (bp_rejected_in_lock) {
                    *immediate = PublishStatus::Backpressure;
                } else if (lock_result == RobustLockResult::TIMEOUT) {
                    *immediate = PublishStatus::Busy;
                }
                return false;
            }
            *immediate = PublishStatus::Published;
        } else {
            ok = bus_.publish(topicId, pid_, port_, packet, length, 0, 2000u, &lock_result);
            if (!ok) return false;
        }
        const uint64_t pubSeq = publishedCount_.fetch_add(1, std::memory_order_relaxed) + 1;

        // 3) O(1) Fast-path: 128비트 수면 마스크 1회 스냅샷 -> 전원 깨어있으면 100피어 루프 생략 (~2ns)
        uint64_t sleep_mask[2] = {0, 0};
        const bool any_sleeper = bus_.load_sleeping_mask(sleep_mask);
        if (!allowLegacyUdpFallback && !any_sleeper) {
            return true;
        }

        // 4) Doorbell Coalescing 분기:
        //    토픽 피어 수 또는 도메인 활성 구독자 수가 minPeers 이상이면 항상 Lock-Free 워커로 위임.
        const bool use_coalesce = (coalesce_us_ > 0 && coalesce_cb_) &&
            (peers.size() >= coalesce_min_peers_ || cachedDomainPeerCount(pubSeq) >= coalesce_min_peers_);

        if (use_coalesce && !allowLegacyUdpFallback) {
            uint64_t local_mask[2] = {0, 0};
            uint64_t cachedNowNs = 0;
            bool periodic_validate = ((pubSeq & 63ULL) == 0);
            if (!periodic_validate) {
                const uint64_t prev_v = last_slot_validate_ns_.load(std::memory_order_relaxed);
                if (prev_v == 0) {
                    periodic_validate = true;
                }
            }
            if (periodic_validate) {
                cachedNowNs = steady_now_ns();
                last_slot_validate_ns_.store(cachedNowNs, std::memory_order_relaxed);
            }

            for (auto& peer : peers) {
                if (peer.udp_port == 0 || peer.udp_port == port_) continue;
                const int32_t sidx = peer.slot_ref.idx;
                if (sidx >= 0) {
                    const uint32_t uidx = static_cast<uint32_t>(sidx);
                    const bool bit_set  = (sleep_mask[uidx >> 6] & (1ULL << (uidx & 63u))) != 0;
                    if (!bit_set && !periodic_validate) {
                        continue; // 깨어 있는 피어의 공유 캐시라인 접근 생략
                    }
                    if (bus_.validate_sub_slot(peer.slot_ref, peer.udp_port)) {
                        peer.ever_attached_ring = true;
                        peer.miss_count = 0;
                        if (bit_set) {
                            if (cachedNowNs == 0) cachedNowNs = steady_now_ns();
                            updateDeferredMeta(uidx, peer.slot_ref.gen, peer.udp_port);
                            stampDeferredEnqueueTime(uidx, cachedNowNs);
                            local_mask[uidx >> 6] |= (1ULL << (uidx & 63u));
                        }
                        continue;
                    }
                }

                // 미해석/재시작 슬롯은 스로틀링 재탐색 후 수면 여부 즉시 반영
                if (cachedNowNs == 0) cachedNowNs = steady_now_ns();
                const SubSlotRef prevRef = peer.slot_ref;
                if (reprobePeerIfDue(peer, cachedNowNs)) {
                    if (peer.slot_ref.idx != prevRef.idx || peer.slot_ref.gen != prevRef.gen) {
                        invalidateBpCache(topicId);
                    }
                }
                if (peer.slot_ref.idx >= 0) {
                    bool valid = false;
                    if (bus_.is_slot_sleeping(peer.slot_ref, peer.udp_port, valid)) {
                        const uint32_t uidx = static_cast<uint32_t>(peer.slot_ref.idx);
                        updateDeferredMeta(uidx, peer.slot_ref.gen, peer.udp_port);
                        stampDeferredEnqueueTime(uidx, cachedNowNs);
                        local_mask[uidx >> 6] |= (1ULL << (uidx & 63u));
                    }
                }
            }

            if ((local_mask[0] | local_mask[1]) != 0) {
                enqueueDeferredDoorbells(local_mask);
            }
            return true;
        }

        // 5) 소수 피어(저지연) 또는 레거시 폴백 경로: 즉시 타겟 Doorbell 발송 (+ 실패 시 안전 복구)
        auto doNotify = [&](uint16_t p) noexcept -> bool {
            try {
                if (notifyDoorbell(p, DOORBELL_BYTE)) return true;
                failedNotifications_.fetch_add(1, std::memory_order_relaxed);
                return false;
            } catch (...) {
                failedNotifications_.fetch_add(1, std::memory_order_relaxed);
                return false;
            }
        };

        uint64_t cachedNowNs = 0;
        uint64_t failed_retry_mask[2] = {0, 0};
        for (auto& peer : peers) {
            if (peer.udp_port == 0 || peer.udp_port == port_) continue;

            bool sentDoorbell = false;
            bool notifyFailed = false;
            if (peer.slot_ref.idx >= 0 &&
                bus_.ring_doorbell_if_sleeping(peer.slot_ref, peer.udp_port, doNotify,
                                               &sentDoorbell, &notifyFailed)) {
                peer.ever_attached_ring = true;
                peer.miss_count = 0;
                if (sentDoorbell) {
                    doorbellSentCount_.fetch_add(1, std::memory_order_relaxed);
                    recordDoorbellDelayNs(0);
                } else if (notifyFailed) {
                    if (coalesce_us_ > 0 && coalesce_cb_) {
                        if (cachedNowNs == 0) cachedNowNs = steady_now_ns();
                        const uint32_t uidx = static_cast<uint32_t>(peer.slot_ref.idx);
                        updateDeferredMeta(uidx, peer.slot_ref.gen, peer.udp_port);
                        stampDeferredEnqueueTime(uidx, cachedNowNs);
                        failed_retry_mask[uidx >> 6] |= (1ULL << (uidx & 63u));
                    } else {
                        // Coalescing 미사용 시 1회 즉각 재시도 (sleeping_mask는 이미 복원됨)
                        bool sent2 = false;
                        if (bus_.ring_doorbell_if_sleeping(peer.slot_ref, peer.udp_port, doNotify, &sent2) && sent2) {
                            doorbellSentCount_.fetch_add(1, std::memory_order_relaxed);
                            recoveredNotifications_.fetch_add(1, std::memory_order_relaxed);
                            recordDoorbellDelayNs(0);
                        }
                    }
                }
                continue;
            }

            if (cachedNowNs == 0) cachedNowNs = steady_now_ns();
            const SubSlotRef prevRef = peer.slot_ref;
            if (!reprobePeerIfDue(peer, cachedNowNs)) continue;
            if (peer.slot_ref.idx != prevRef.idx || peer.slot_ref.gen != prevRef.gen) {
                invalidateBpCache(topicId);
            }

            if (peer.slot_ref.idx >= 0) {
                sentDoorbell = false;
                notifyFailed = false;
                if (bus_.ring_doorbell_if_sleeping(peer.slot_ref, peer.udp_port, doNotify,
                                                   &sentDoorbell, &notifyFailed)) {
                    if (sentDoorbell) {
                        doorbellSentCount_.fetch_add(1, std::memory_order_relaxed);
                        recordDoorbellDelayNs(0);
                    } else if (notifyFailed && coalesce_us_ > 0 && coalesce_cb_) {
                        const uint32_t uidx = static_cast<uint32_t>(peer.slot_ref.idx);
                        updateDeferredMeta(uidx, peer.slot_ref.gen, peer.udp_port);
                        stampDeferredEnqueueTime(uidx, cachedNowNs);
                        failed_retry_mask[uidx >> 6] |= (1ULL << (uidx & 63u));
                    }
                }
            } else if (allowLegacyUdpFallback && !peer.ever_attached_ring && peer.miss_count <= 3) {
                try {
                    sendLegacyUdp(peer.udp_port, packet, length);
                    legacyFallbackCount_.fetch_add(1, std::memory_order_relaxed);
                } catch (...) {}
            }
        }
        if ((failed_retry_mask[0] | failed_retry_mask[1]) != 0) {
            enqueueDeferredDoorbells(failed_retry_mask);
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

        if (!reachedEmpty) {
            const uint64_t now = steady_now_ns();
            if (now - last_udp_poll_ns_ >= 2000000ULL) {
                last_udp_poll_ns_ = now;
                pollUdp(0);
            }
            return;
        }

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

    uint64_t publishedCount()         const noexcept { return publishedCount_.load(std::memory_order_relaxed); }
    uint64_t doorbellSentCount()      const noexcept { return doorbellSentCount_.load(std::memory_order_relaxed); }
    uint64_t failedNotifications()    const noexcept { return failedNotifications_.load(std::memory_order_relaxed); }
    uint64_t recoveredNotifications() const noexcept { return recoveredNotifications_.load(std::memory_order_relaxed); }
    uint64_t legacyFallbackCount()    const noexcept { return legacyFallbackCount_.load(std::memory_order_relaxed); }
    uint64_t overrunCount()           const noexcept { return overrunCount_.load(std::memory_order_relaxed); }
    uint64_t overrunSkippedMsgs()     const noexcept { return overrunSkippedMsgs_.load(std::memory_order_relaxed); }
    uint64_t backpressureWaits()      const noexcept { return backpressureWaits_.load(std::memory_order_relaxed); }
    uint64_t maxRingOccupancy()       const noexcept { return maxRingOccupancy_.load(std::memory_order_relaxed); }

    uint64_t doorbellDelayCount() const noexcept { return db_delay_count_.load(std::memory_order_relaxed); }
    double   doorbellDelayAvgUs() const noexcept {
        const uint64_t cnt = db_delay_count_.load(std::memory_order_relaxed);
        return cnt ? (static_cast<double>(db_delay_sum_ns_.load(std::memory_order_relaxed)) /
                      (1000.0 * static_cast<double>(cnt))) : 0.0;
    }
    double   doorbellDelayMaxUs() const noexcept {
        return static_cast<double>(db_delay_max_ns_.load(std::memory_order_relaxed)) / 1000.0;
    }
    double   doorbellDelayP99Us() const noexcept {
        const uint64_t cnt = db_delay_count_.load(std::memory_order_relaxed);
        if (cnt == 0) return 0.0;
        const uint64_t target = std::max<uint64_t>(
            1, static_cast<uint64_t>(std::ceil(0.99 * static_cast<double>(cnt))));
        uint64_t acc = 0;
        const double mx = doorbellDelayMaxUs();
        for (size_t i = 0; i < kDbDelayBuckets; ++i) {
            acc += db_delay_buckets_[i].load(std::memory_order_relaxed);
            if (acc >= target) {
                const double u = dbDelayBucketUpperUs(i);
                return (u > mx) ? mx : u;
            }
        }
        return mx;
    }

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

    bool applyTopicScopedBackpressure(uint64_t topicId,
                                      std::vector<RingPeerEntry>& peers,
                                      bool immediate,
                                      uint64_t peerListVersion,
                                      uint64_t* out_hard_limit,
                                      bool forceLive) noexcept {
        const uint64_t head    = bus_.current_write_seq();
        const uint64_t high_wm = (static_cast<uint64_t>(RING_SLOT_COUNT) * bp_cfg_.high_watermark_pct) / 100ULL;
        const uint64_t soft_wm = (bp_cfg_.soft_watermark_pct > 0 &&
                                  bp_cfg_.soft_watermark_pct < bp_cfg_.high_watermark_pct)
                                     ? ((static_cast<uint64_t>(RING_SLOT_COUNT) * bp_cfg_.soft_watermark_pct) / 100ULL)
                                     : high_wm;

        // 64슬롯 토픽별 BP 캐시 조회 (토픽 ID + 피어 수 + 등록 버전 3중 일치 시에만 hit)
        auto& entry = bp_cache_[bpCacheIndex(topicId)];
        if (!forceLive && entry.busy.exchange(1, std::memory_order_acquire) == 0) {
            const bool hit = (entry.topic == topicId) &&
                             (entry.peer_count == peers.size()) &&
                             (entry.reg_version == peerListVersion) &&
                             (head >= entry.checked_head) &&
                             ((head - entry.checked_head) < 256ULL) &&
                             (head < entry.safe_head);
            const uint64_t cached_hard = entry.hard_head;
            entry.busy.store(0, std::memory_order_release);
            if (hit) {
                if (out_hard_limit) *out_hard_limit = cached_hard;
                return true;
            }
        }

        const uint64_t hard_stale_ns = static_cast<uint64_t>(bp_cfg_.stale_grace_ms) * 1000000ULL;
        const bool use_soft_grace    = (bp_cfg_.soft_stale_grace_ms > 0 &&
                                        bp_cfg_.soft_stale_grace_ms < bp_cfg_.stale_grace_ms);
        const uint64_t soft_stale_ns = use_soft_grace
                                           ? (static_cast<uint64_t>(bp_cfg_.soft_stale_grace_ms) * 1000000ULL)
                                           : hard_stale_ns;
        uint64_t now_ns              = steady_now_ns();
        const uint64_t deadline      = immediate
                                           ? 0ULL
                                           : (now_ns + static_cast<uint64_t>(bp_cfg_.max_wait_us) * 1000ULL);
        bool soft_paced_once         = false;
        bool first_iter              = true;

        while (true) {
            const uint64_t cur_head = first_iter ? head : bus_.current_write_seq();
            if (!first_iter) now_ns = steady_now_ns();
            first_iter = false;

            uint64_t min_seq_hard = cur_head;
            uint64_t min_seq_soft = cur_head;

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
            if (out_hard_limit) *out_hard_limit = hard_limit;

            if (entry.busy.exchange(1, std::memory_order_acquire) == 0) {
                entry.topic        = topicId;
                entry.safe_head    = safe_limit;
                entry.hard_head    = hard_limit;
                entry.checked_head = cur_head;
                entry.peer_count   = peers.size();
                entry.reg_version  = peerListVersion;
                entry.busy.store(0, std::memory_order_release);
            }

            // 동기 경로(immediate=true): 80% 초과 시 즉시 Backpressure 반환(+ 락 내부 재검증 병행).
            // 일반 경로(immediate=false): max_wait_us(5ms) 상한 후 통과시켜 행(Hang) 앱 영구 데드락 방지.
            if (immediate) return occ_hard < high_wm;

            if (occ_hard >= high_wm && now_ns < deadline) {
                backpressureWaits_.fetch_add(1, std::memory_order_relaxed);
                std::this_thread::sleep_for(std::chrono::microseconds(bp_cfg_.backoff_sleep_us));
                continue;
            }
            if (occ_soft < soft_wm || now_ns >= deadline) {
                return true;
            }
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

    void enqueueDeferredDoorbells(const uint64_t local_mask[2]) noexcept {
        if (local_mask[0] != 0) deferred_mask_[0].fetch_or(local_mask[0], std::memory_order_release);
        if (local_mask[1] != 0) deferred_mask_[1].fetch_or(local_mask[1], std::memory_order_release);
        std::atomic_thread_fence(std::memory_order_seq_cst);
        if (coalesce_waiting_.load(std::memory_order_relaxed)) {
            {
                std::lock_guard<std::mutex> lk(coalesce_mtx_);
            }
            coalesce_cv_.notify_one();
        }
    }

    void stopCoalesceWorker() noexcept {
        if (!coalesce_worker_.joinable()) return;
        {
            std::lock_guard<std::mutex> lk(coalesce_mtx_);
            coalesce_stop_.store(true, std::memory_order_release);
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
        auto doNotify = [this](uint16_t p) noexcept -> bool {
            try {
                if (coalesce_cb_(p, DOORBELL_BYTE)) return true;
                failedNotifications_.fetch_add(1, std::memory_order_relaxed);
                return false;
            } catch (...) {
                failedNotifications_.fetch_add(1, std::memory_order_relaxed);
                return false;
            }
        };

        std::array<uint8_t, MAX_SUBSCRIBERS> retry_counts{};
        uint64_t retry_pending[2] = {0, 0};

        for (;;) {
            uint64_t m0 = deferred_mask_[0].load(std::memory_order_acquire) | retry_pending[0];
            uint64_t m1 = deferred_mask_[1].load(std::memory_order_acquire) | retry_pending[1];
            if ((m0 | m1) == 0) {
                if (coalesce_stop_.load(std::memory_order_acquire)) break;
                std::unique_lock<std::mutex> lk(coalesce_mtx_);
                coalesce_waiting_.store(true, std::memory_order_seq_cst);
                coalesce_cv_.wait(lk, [this] {
                    return coalesce_stop_.load(std::memory_order_acquire) ||
                           (deferred_mask_[0].load(std::memory_order_acquire) |
                            deferred_mask_[1].load(std::memory_order_acquire)) != 0;
                });
                coalesce_waiting_.store(false, std::memory_order_relaxed);
                if (coalesce_stop_.load(std::memory_order_acquire)) break;
            }

            const bool has_retry     = (retry_pending[0] | retry_pending[1]) != 0;
            const uint64_t window_ns = has_retry
                ? std::min<uint64_t>(static_cast<uint64_t>(coalesce_us_) * 1000ULL, 1000000ULL)
                : (static_cast<uint64_t>(coalesce_us_) * 1000ULL);
            const uint64_t last_ns   = last_flush_ns_.load(std::memory_order_relaxed);
            const uint64_t now_ns    = steady_now_ns();
            if (last_ns > 0 && now_ns >= last_ns && (now_ns - last_ns) < window_ns) {
                const uint64_t wait_ns = window_ns - (now_ns - last_ns);
                std::unique_lock<std::mutex> lk(coalesce_mtx_);
                coalesce_cv_.wait_for(lk, std::chrono::nanoseconds(wait_ns), [this] {
                    return coalesce_stop_.load(std::memory_order_acquire);
                });
                if (coalesce_stop_.load(std::memory_order_acquire)) break;
            }

            m0 = deferred_mask_[0].exchange(0, std::memory_order_acq_rel) | retry_pending[0];
            m1 = deferred_mask_[1].exchange(0, std::memory_order_acq_rel) | retry_pending[1];
            retry_pending[0] = 0;
            retry_pending[1] = 0;
            if ((m0 | m1) == 0 || !coalesce_cb_) continue;

            const uint64_t flush_start_ns = steady_now_ns();
            last_flush_ns_.store(flush_start_ns, std::memory_order_relaxed);

            const uint64_t masks[2] = {m0, m1};
            bool any_sent = false;
            bool any_retry = false;
            for (int w = 0; w < 2; ++w) {
                uint64_t m = masks[w];
                while (m != 0) {
                    const uint32_t bit  = ctz64(m);
                    const uint32_t idx  = static_cast<uint32_t>(w * 64) + bit;
                    const uint64_t meta = deferred_meta_[idx].load(std::memory_order_acquire);
                    const SubSlotRef ref{static_cast<int32_t>(idx), static_cast<uint32_t>(meta >> 16)};
                    const uint16_t port = static_cast<uint16_t>(meta & 0xFFFFu);
                    bool sent = false;
                    bool notify_failed = false;
                    if (port != 0 &&
                        bus_.ring_doorbell_if_sleeping(ref, port, doNotify, &sent, &notify_failed)) {
                        if (sent) {
                            doorbellSentCount_.fetch_add(1, std::memory_order_relaxed);
                            if (retry_counts[idx] > 0) {
                                recoveredNotifications_.fetch_add(1, std::memory_order_relaxed);
                                retry_counts[idx] = 0;
                            }
                            const uint64_t enq_ns = deferred_enq_ns_[idx].exchange(0, std::memory_order_acq_rel);
                            if (enq_ns > 0) {
                                const uint64_t done_ns = steady_now_ns();
                                recordDoorbellDelayNs((done_ns >= enq_ns) ? (done_ns - enq_ns) : 0ULL);
                            }
                            any_sent = true;
                        } else if (notify_failed) {
                            if (retry_counts[idx] < kMaxDoorbellRetries) {
                                ++retry_counts[idx];
                                retry_pending[w] |= (1ULL << bit);
                                any_retry = true;
                            } else {
                                retry_counts[idx] = 0;
                                deferred_enq_ns_[idx].store(0, std::memory_order_relaxed);
                            }
                        } else {
                            retry_counts[idx] = 0;
                            deferred_enq_ns_[idx].store(0, std::memory_order_relaxed);
                        }
                    } else {
                        retry_counts[idx] = 0;
                        deferred_enq_ns_[idx].store(0, std::memory_order_relaxed);
                    }
                    m &= (m - 1);
                }
            }
            if (any_sent || any_retry) {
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
    std::array<BpCacheEntry, kBpCacheSize> bp_cache_;

    std::atomic<bool>     cached_domain_peers_init_{false};
    std::atomic<uint32_t> cached_domain_peers_{0};
    std::atomic<uint64_t> last_domain_count_ns_{0};
    std::atomic<uint32_t> domain_count_busy_{0};
    std::atomic<uint64_t> last_slot_validate_ns_{0};

    std::array<uint8_t, MAX_INLINE_PAYLOAD> packet_{};

    // Lock-Free Doorbell Coalescing 상태 (유휴 시 cv_.wait() 무한 수면 -> CPU 0%)
    uint32_t                                           coalesce_us_        = 0;
    size_t                                             coalesce_min_peers_ = 16;
    DoorbellSendCallback                               coalesce_cb_;
    std::atomic<uint64_t>                              last_flush_ns_{0};
    std::mutex                                         coalesce_mtx_;
    std::condition_variable                            coalesce_cv_;
    std::atomic<bool>                                  coalesce_stop_{false};
    std::atomic<bool>                                  coalesce_waiting_{false};
    std::array<std::atomic<uint64_t>, 2>               deferred_mask_;
    std::array<std::atomic<uint64_t>, MAX_SUBSCRIBERS> deferred_meta_;
    std::array<std::atomic<uint64_t>, MAX_SUBSCRIBERS> deferred_enq_ns_;
    std::thread                                        coalesce_worker_;

    // Doorbell 지연 계측 (Lock-Free 256-버킷 히스토그램)
    std::atomic<uint64_t>                              db_delay_count_{0};
    std::atomic<uint64_t>                              db_delay_sum_ns_{0};
    std::atomic<uint64_t>                              db_delay_max_ns_{0};
    std::array<std::atomic<uint64_t>, kDbDelayBuckets> db_delay_buckets_;

    std::atomic<uint64_t> publishedCount_{0};
    std::atomic<uint64_t> doorbellSentCount_{0};
    std::atomic<uint64_t> failedNotifications_{0};
    std::atomic<uint64_t> recoveredNotifications_{0};
    std::atomic<uint64_t> legacyFallbackCount_{0};
    std::atomic<uint64_t> overrunCount_{0};
    std::atomic<uint64_t> overrunSkippedMsgs_{0};
    std::atomic<uint64_t> backpressureWaits_{0};
    std::atomic<uint64_t> maxRingOccupancy_{0};
};

} // namespace shm_ipc
