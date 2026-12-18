#pragma once
#include "IpcRingBridge.hpp"
#include <algorithm>
#include <atomic>

namespace shm_ipc {

// One entry in the application's existing topic map. Choose the transport
// once at registration, consistently on both ends. Unknown peers use UDP.
enum class TopicTransport { Udp, Ring };
enum class SendStatus {
    Complete, NoPeers, InvalidPacket, RouteBusy, WriterBusy,
    Backpressure, RingUnavailable, UdpFailure
};

struct SyncSendPolicy {
    // Max time to wait on the SHM writer mutex before returning WriterBusy.
    // 0 = strict single-shot trylock; default 250us bounds callback stall while
    // absorbing brief multi-publisher lock overlaps.
    uint32_t writer_lock_wait_us = IpcRingBridge::kDefaultSyncWriterWaitUs;
};

struct SendResult {
    SendStatus status;
    bool ring_published = false;
    size_t udp_sent = 0;
    size_t udp_failed = 0;
    bool complete() const noexcept {
        return status == SendStatus::Complete || status == SendStatus::NoPeers;
    }
    // A UDP failure may follow a committed ring write or successful unicasts.
    // Never replay a partially delivered packet to the entire topic.
    bool retryable() const noexcept {
        return status == SendStatus::WriterBusy || status == SendStatus::RouteBusy ||
               status == SendStatus::Backpressure;
    }
};

class SyncTopicRoute final {
public:
    SyncTopicRoute(uint64_t topic, TopicTransport transport, SyncSendPolicy policy = {})
        : topic_(topic),
          transport_(transport),
          writer_lock_wait_us_(policy.writer_lock_wait_us) {}

    bool acceptsRing(uint64_t topic) const noexcept {
        return topic == topic_ && transport_ == TopicTransport::Ring;
    }

    void setWriterLockWaitUs(uint32_t waitUs) noexcept {
        writer_lock_wait_us_.store(waitUs, std::memory_order_relaxed);
    }

    uint32_t writerLockWaitUs() const noexcept {
        return writer_lock_wait_us_.load(std::memory_order_relaxed);
    }

    uint64_t registrationVersion() const noexcept {
        return reg_version_.load(std::memory_order_acquire);
    }

    // Registration path only. Pass the negotiated capability for this topic,
    // not merely whether a port happens to be attached on another topic.
    void registerPeer(IpcRingBridge& bridge, uint16_t port, bool ringCapable = false) {
        if (!port || port == bridge.localPort()) return;
        {
            std::lock_guard<std::mutex> guard(mutex_);
            auto r = findRing(port);
            auto u = std::find(udp_.begin(), udp_.end(), port);
            if (transport_ == TopicTransport::Ring && ringCapable) {
                const auto entry = bridge.makePeerEntry(port);
                if (r == ring_.end()) ring_.push_back(entry);
                else *r = entry;
                if (u != udp_.end()) udp_.erase(u);
            } else {
                if (u == udp_.end()) udp_.push_back(port);
                if (r != ring_.end()) ring_.erase(r);
            }
            reg_version_.fetch_add(1, std::memory_order_release);
        }
        bridge.invalidateBpCache(topic_);
    }

    void unregisterPeer(uint16_t port) {
        std::lock_guard<std::mutex> guard(mutex_);
        auto r = findRing(port);
        if (r != ring_.end()) ring_.erase(r);
        auto u = std::find(udp_.begin(), udp_.end(), port);
        if (u != udp_.end()) udp_.erase(u);
        reg_version_.fetch_add(1, std::memory_order_release);
    }

    void unregisterPeer(IpcRingBridge& bridge, uint16_t port) {
        unregisterPeer(port);
        bridge.invalidateBpCache(topic_);
    }

    size_t size() const {
        std::lock_guard<std::mutex> guard(mutex_);
        return ring_.size() + udp_.size();
    }

    // Pass the existing serialized packet or key AFTER storage. No allocation
    // or backpressure sleeping here; writer lock contention is bounded by the
    // configured writerLockWaitUs (pass 0 for strict single-shot trylock).
    // sendUdp must be nonblocking and non-reentrant. Control packets always go
    // by UDP. A failed ring admission sends nothing.
    template<class SendUdp>
    SendResult trySendStoredPacket(IpcRingBridge& bridge, const void* packet,
                                   size_t length, bool control, SendUdp&& sendUdp) {
        return trySendStoredPacket(bridge, packet, length, control,
                                   std::forward<SendUdp>(sendUdp),
                                   writer_lock_wait_us_.load(std::memory_order_relaxed));
    }

    template<class SendUdp>
    SendResult trySendStoredPacket(IpcRingBridge& bridge, const void* packet,
                                   size_t length, bool control, SendUdp&& sendUdp,
                                   uint32_t writerLockWaitUs) {
        if (!packet || !length || length > MAX_INLINE_PAYLOAD)
            return {SendStatus::InvalidPacket};
        std::unique_lock<std::mutex> guard(mutex_, std::try_to_lock);
        if (!guard) return {SendStatus::RouteBusy};
        if (ring_.empty() && udp_.empty()) return {SendStatus::NoPeers};

        SendResult result{SendStatus::Complete};
        auto unicast = [&](uint16_t port) {
            try {
                if (sendUdp(port, packet, length)) {
                    ++result.udp_sent;
                    return;
                }
            } catch (...) {}
            ++result.udp_failed;
            result.status = SendStatus::UdpFailure;
        };
        if (control) {
            for (const auto& peer : ring_) unicast(peer.udp_port);
        } else if (!ring_.empty()) {
            auto notify = [&](uint16_t port, uint8_t byte) {
                return sendUdp(port, &byte, sizeof(byte));
            };
            const uint64_t regVer = reg_version_.load(std::memory_order_relaxed);
            const auto status = bridge.tryPublishNow(topic_, packet, length, ring_, notify,
                                                     writerLockWaitUs, regVer);
            if (status == PublishStatus::Busy) return {SendStatus::WriterBusy};
            if (status == PublishStatus::Backpressure) return {SendStatus::Backpressure};
            if (status != PublishStatus::Published) return {SendStatus::RingUnavailable};
            result.ring_published = true;
        }
        for (uint16_t port : udp_) unicast(port);
        return result;
    }

private:
    std::vector<RingPeerEntry>::iterator findRing(uint16_t port) {
        return std::find_if(ring_.begin(), ring_.end(),
                            [port](const RingPeerEntry& e) { return e.udp_port == port; });
    }
    const uint64_t        topic_;
    const TopicTransport  transport_;
    std::atomic<uint32_t> writer_lock_wait_us_;
    std::atomic<uint64_t> reg_version_{1};
    mutable std::mutex    mutex_;
    std::vector<RingPeerEntry> ring_;
    std::vector<uint16_t>      udp_;
};

} // namespace shm_ipc
