#pragma once
#include "ShmMpmcRing.hpp"
#include <array>
#include <atomic>
#include <cstdint>
#include <vector>

// 공개 헤더(ABI)를 변경하지 않고 내부 구현 컨텍스트(PIMPL)에 통합하기 위한 브리지 헬퍼.
// 기존 UDP 소켓을 열고 configure_udp_socket_for_doorbell() 적용 후 start() 호출.
// 모든 송수신 스레드 종료 후 파괴한다.
namespace shm_ipc {

// 기존 로컬 map(토픽, 피어포트 리스트)의 원소에 링 슬롯 캐시 상태만 보관
struct RingPeerEntry {
    uint16_t   udp_port           = 0;
    SubSlotRef slot_ref{};
    bool       ever_attached_ring = false; // 한 번이라도 링에 붙었던 피어는 종료 시 UDP 폴백 금지
    uint32_t   miss_count         = 0;
    uint64_t   last_probe_ns      = 0;     // 죽은 포트 재탐색 스로틀링 타임스탬프
};

class IpcRingBridge final {
public:
    static constexpr uint64_t kDeadPeerReprobeIntervalNs = 500ULL * 1000ULL * 1000ULL; // 500ms

    bool start(int domain, uint16_t localPort, bool isHost, uint32_t attachWaitMs = 2000) {
        if (bus_.is_attached() || !localPort) return false;
        port_ = localPort;
        pid_  = current_pid();
        return isHost ? bus_.create_as_host(domain, port_)
                     : bus_.attach_as_peer(domain, port_, attachWaitMs);
    }

    void stop() noexcept {
        bus_.detach();
    }

    bool isAttached() const noexcept { return bus_.is_attached(); }

    // 기존 피어 목록을 처음 로드하거나 새 피어를 추가할 때 슬롯 참조를 미리 해석
    RingPeerEntry makePeerEntry(uint16_t peerPort) const noexcept {
        RingPeerEntry e;
        e.udp_port = peerPort;
        if (bus_.is_attached() && peerPort != 0 && peerPort != port_) {
            e.slot_ref = bus_.find_sub_by_port(peerPort);
            e.ever_attached_ring = (e.slot_ref.idx >= 0);
        }
        return e;
    }

    // 다중 피어 환경 안전성 및 타겟팅 알림:
    // - 앱 1개가 죽어도 나머지 79개 앱이 UDP 루프로 추락하지 않도록 일괄 폴백(allRingPeers) 제거.
    // - 128슬롯 전체 스캔 대신 해당 토픽의 peers 목록만 순회하며 잠든 구독자만 타겟팅 깨우기.
    // - notifyDoorbell(port, byte) -> bool: 기존 소켓으로 1B Doorbell 전송.
    // - sendLegacyUdp(port, packet, length) -> bool: 링 미지원 피어 혼합 배포 시에만 개별 폴백.
    template <class NotifyDoorbell, class SendLegacyUdp>
    bool trySendStoredPacket(uint64_t topicId,
                             const void* packet,
                             size_t length,
                             bool control,
                             std::vector<RingPeerEntry>& peers,
                             NotifyDoorbell&& notifyDoorbell,
                             SendLegacyUdp&& sendLegacyUdp,
                             bool allowLegacyUdpFallback = false) {
        if (control || !bus_.is_attached() ||
            !packet || !length || length > MAX_INLINE_PAYLOAD) {
            return false;
        }
        if (peers.empty()) return true;

        // 1) MPMC 링버퍼에 O(1) 단일 기록 (구독자 1명이든 80명이든 1회 기록)
        if (!bus_.publish(topicId, pid_, port_, packet, length)) return false;
        publishedCount_.fetch_add(1, std::memory_order_relaxed);

        // 2) 해당 토픽 구독자(peers)만 순회하며 잠든 구독자에게만 1B Doorbell 발송
        uint64_t cachedNowNs = 0;
        for (auto& peer : peers) {
            if (peer.udp_port == 0 || peer.udp_port == port_) continue;

            bool sentDoorbell = false;
            auto doNotify = [&](uint16_t p) noexcept {
                try {
                    if (!notifyDoorbell(p, DOORBELL_BYTE)) {
                        failedNotifications_.fetch_add(1, std::memory_order_relaxed);
                    }
                } catch (...) {
                    failedNotifications_.fetch_add(1, std::memory_order_relaxed);
                }
            };

            if (peer.slot_ref.idx >= 0 &&
                bus_.ring_doorbell_if_sleeping(peer.slot_ref, peer.udp_port, doNotify, &sentDoorbell)) {
                peer.ever_attached_ring = true;
                peer.miss_count = 0;
                if (sentDoorbell) doorbellSentCount_.fetch_add(1, std::memory_order_relaxed);
                continue;
            }

            // 슬롯 미스(신규 앱 attach 직후, 재시작, 또는 강제 종료): 스로틀링 재탐색
            if (cachedNowNs == 0) cachedNowNs = steady_now_ns();
            if (peer.miss_count >= 2 &&
                (cachedNowNs - peer.last_probe_ns) < kDeadPeerReprobeIntervalNs) {
                // 죽은 포트로 판별된 상태 -> 매 패킷마다 128슬롯 스캔 및 UDP 폴백 차단!
                continue;
            }

            peer.last_probe_ns = cachedNowNs;
            const auto resolved = bus_.find_sub_by_port(peer.udp_port);
            if (resolved.idx >= 0) {
                peer.slot_ref           = resolved;
                peer.ever_attached_ring = true;
                peer.miss_count         = 0;
                if (bus_.ring_doorbell_if_sleeping(resolved, peer.udp_port, doNotify, &sentDoorbell) &&
                    sentDoorbell) {
                    doorbellSentCount_.fetch_add(1, std::memory_order_relaxed);
                }
            } else {
                peer.slot_ref = SubSlotRef{};
                ++peer.miss_count;
                // 링 미지원 피어 혼합 배포 시에만 해당 피어 1개에 한정하여 UDP 폴백
                if (allowLegacyUdpFallback && !peer.ever_attached_ring && peer.miss_count <= 3) {
                    try {
                        sendLegacyUdp(peer.udp_port, packet, length);
                        legacyFallbackCount_.fetch_add(1, std::memory_order_relaxed);
                    } catch (...) {}
                }
            }
        }
        return true;
    }

    // 단순 호출용 오버로드 (전원 링 지원 배포 시, UDP 폴백 비활성화)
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

    // 빈 링 확인 기반 수면 진입 및 필터 예산 분리:
    // - 링이 실제로 EMPTY가 되었을 때만 try_enter_sleep()을 호출 (64건 배치 상한 시 가짜 Doorbell 차단).
    // - OK(64건)와 SKIPPED(512건) 예산을 분리해 타 토픽 스킵 지연을 최소화.
    template <class Filter, class Receive, class Overrun, class Refresh, class Poll>
    void receiveOnce(Filter&& subscribed,
                     Receive&& receive,
                     Overrun&& overrun,
                     Refresh&& refresh,
                     Poll&& pollUdp) {
        if (!bus_.is_attached()) { pollUdp(50); return; }
        if (bus_.consume_epoch_change()) refresh();

        bool reachedEmpty = false;
        unsigned delivered = 0;
        for (unsigned skipped = 0; delivered < 64 && skipped < 512; ) {
            size_t len = 0;
            const auto status = bus_.try_pop_filtered(subscribed, pid_, port_,
                                                      packet_.data(), packet_.size(), len);
            if (status == PopStatus::EMPTY) {
                reachedEmpty = true;
                break;
            }
            if (status == PopStatus::OK) {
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
                overrun();
                break;
            }
        }

        // 데이터가 아직 남아있거나 오버런 직후라면 is_sleeping을 건드리지 않고 즉시 논블로킹 UDP 체크
        if (!reachedEmpty) {
            pollUdp(0);
            return;
        }

        // 링이 완전히 비어 있을 때만 Dekker seq_cst 수면 진입 시도
        if (!bus_.try_enter_sleep()) {
            pollUdp(0);
            return;
        }
        struct WakeGuard {
            ShmMpmcRingBus& bus;
            ~WakeGuard() noexcept { bus.leave_sleep(); }
        } wake{bus_};
        pollUdp(50);
    }

    static bool isDoorbell(const uint8_t* data, size_t n) noexcept {
        return data && n == 1 && data[0] == DOORBELL_BYTE;
    }

    uint64_t publishedCount()      const noexcept { return publishedCount_.load(std::memory_order_relaxed); }
    uint64_t doorbellSentCount()   const noexcept { return doorbellSentCount_.load(std::memory_order_relaxed); }
    uint64_t failedNotifications() const noexcept { return failedNotifications_.load(std::memory_order_relaxed); }
    uint64_t legacyFallbackCount() const noexcept { return legacyFallbackCount_.load(std::memory_order_relaxed); }
    uint64_t overrunCount()        const noexcept { return overrunCount_.load(std::memory_order_relaxed); }

private:
    ShmMpmcRingBus bus_;
    uint32_t       pid_  = 0;
    uint16_t       port_ = 0;
    std::array<uint8_t, MAX_INLINE_PAYLOAD> packet_{};
    std::atomic<uint64_t> publishedCount_{0};
    std::atomic<uint64_t> doorbellSentCount_{0};
    std::atomic<uint64_t> failedNotifications_{0};
    std::atomic<uint64_t> legacyFallbackCount_{0};
    std::atomic<uint64_t> overrunCount_{0};
};

} // namespace shm_ipc
