#pragma once

#include "DoorbellV4.hpp"
#include "PeerRegistryV4.hpp"
#include "ShmRingV4.hpp"
#include <algorithm>
#include <atomic>
#include <cctype>
#include <cstdint>
#include <cstdlib>
#include <functional>
#include <memory>
#include <string>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <vector>

namespace shm_ipc_v4 {

constexpr size_t MAX_STATIC_RINGS_V4 = 64u;

enum class TransportKindV4 : uint32_t {
    UDP = 0u,
    SHM = 1u
};

struct StaticChannelConfigV4 {
    uint32_t        port            = 0u;
    TransportKindV4 transport       = TransportKindV4::UDP;
    uint32_t        slot_count      = 4096u;
    uint32_t        idle_timeout_ms = 100u;
    uint32_t        hard_wm_pct     = 80u;
    uint32_t        stale_grace_ms  = 300u;
    BpScopeV4       bp_scope        = BpScopeV4::RING_WIDE;
};

struct MultiRingXmlConfigV4 {
    int                                    domain_id            = 0;
    bool                                   use_global_namespace = false;
    std::vector<StaticChannelConfigV4>     channels;
    std::unordered_map<uint64_t, uint32_t> topic_to_port;
    uint64_t                               fingerprint          = 0ULL;
};

// Canonical 64-bit FNV-1a fingerprint over sorted channel definitions (H7-1)
inline uint64_t compute_xml_config_fingerprint_v4(const MultiRingXmlConfigV4& cfg) {
    std::vector<StaticChannelConfigV4> sorted = cfg.channels;
    std::sort(sorted.begin(), sorted.end(), [](const StaticChannelConfigV4& a, const StaticChannelConfigV4& b) {
        return a.port < b.port;
    });
    std::string canon = "v5|domain=" + std::to_string(cfg.domain_id) + "|";
    for (const auto& ch : sorted) {
        canon += "p=" + std::to_string(ch.port);
        canon += ",t=";
        canon += (ch.transport == TransportKindV4::SHM) ? "shm" : "udp";
        if (ch.transport == TransportKindV4::SHM) {
            canon += ",s=" + std::to_string(ch.slot_count);
            canon += ",bp=";
            canon += (ch.bp_scope == BpScopeV4::RING_WIDE) ? "ring" : "topic";
            canon += ",to=" + std::to_string(ch.idle_timeout_ms);
        }
        canon += ";";
    }
    return fnv1a_64_v4(canon);
}

namespace detail_xml {

inline bool extract_attr(const std::string& tag, const std::string& key, std::string& out_val) {
    const std::string pat = key + "=\"";
    const size_t pos = tag.find(pat);
    if (pos == std::string::npos) return false;
    const size_t vstart = pos + pat.size();
    const size_t vend = tag.find('"', vstart);
    if (vend == std::string::npos) return false;
    out_val = tag.substr(vstart, vend - vstart);
    return true;
}

inline bool parse_u32(const std::string& s, uint32_t& out) noexcept {
    if (s.empty()) return false;
    char* end = nullptr;
    const unsigned long v = std::strtoul(s.c_str(), &end, 10);
    if (!end || *end != '\0' || v > 0xFFFFFFFFUL) return false;
    out = static_cast<uint32_t>(v);
    return true;
}

inline bool parse_u64(const std::string& s, uint64_t& out) noexcept {
    if (s.empty()) return false;
    char* end = nullptr;
    const unsigned long long v = std::strtoull(s.c_str(), &end, 10);
    if (!end || *end != '\0') return false;
    out = static_cast<uint64_t>(v);
    return true;
}

} // namespace detail_xml

// Lightweight zero-dependency XML parser for static channel/topic configuration:
//   <channel port="25511" transport="shm" slots="4096" idle_timeout_ms="100" />
//   <channel port="25501" transport="udp" />
//   <topic hash="1001" port="25511" />  (or <topic name="TopicA" port="25511" />)
inline bool parse_multi_ring_xml_v4(const std::string& xml_text,
                                    int domain_id,
                                    MultiRingXmlConfigV4& out_cfg) {
    MultiRingXmlConfigV4 cfg {};
    cfg.domain_id = domain_id;

    std::unordered_set<uint32_t> seen_ports;
    size_t shm_count = 0u;
    size_t pos = 0u;

    while (pos < xml_text.size()) {
        const size_t lt = xml_text.find('<', pos);
        if (lt == std::string::npos) break;
        const size_t gt = xml_text.find('>', lt + 1u);
        if (gt == std::string::npos) return false;

        const std::string tag = xml_text.substr(lt + 1u, gt - lt - 1u);
        pos = gt + 1u;

        if (tag.rfind("channel", 0u) == 0u && (tag.size() == 7u || std::isspace(static_cast<unsigned char>(tag[7])))) {
            StaticChannelConfigV4 ch {};
            std::string val;
            if (!detail_xml::extract_attr(tag, "port", val) || !detail_xml::parse_u32(val, ch.port) || ch.port == 0u) {
                return false;
            }
            if (!seen_ports.insert(ch.port).second) {
                return false; // Reject duplicate port
            }
            if (detail_xml::extract_attr(tag, "transport", val)) {
                if (val == "shm") ch.transport = TransportKindV4::SHM;
                else if (val == "udp") ch.transport = TransportKindV4::UDP;
                else return false;
            }
            if (ch.transport == TransportKindV4::SHM) {
                if (detail_xml::extract_attr(tag, "slots", val)) {
                    if (!detail_xml::parse_u32(val, ch.slot_count)) return false;
                }
                if (!is_power_of_two_v4(ch.slot_count)) return false;
                if (detail_xml::extract_attr(tag, "idle_timeout_ms", val)) {
                    if (!detail_xml::parse_u32(val, ch.idle_timeout_ms) || ch.idle_timeout_ms == 0u) return false;
                }
                if (detail_xml::extract_attr(tag, "hard_wm_pct", val)) {
                    if (!detail_xml::parse_u32(val, ch.hard_wm_pct) || ch.hard_wm_pct == 0u || ch.hard_wm_pct > 95u) return false;
                }
                ++shm_count;
                if (shm_count > MAX_STATIC_RINGS_V4) return false;
            }
            cfg.channels.push_back(ch);
        } else if (tag.rfind("topic", 0u) == 0u && (tag.size() == 5u || std::isspace(static_cast<unsigned char>(tag[5])))) {
            std::string port_s, hash_s, name_s;
            uint32_t port = 0u;
            if (!detail_xml::extract_attr(tag, "port", port_s) || !detail_xml::parse_u32(port_s, port) || port == 0u) {
                return false;
            }
            uint64_t thash = 0ULL;
            if (detail_xml::extract_attr(tag, "hash", hash_s)) {
                if (!detail_xml::parse_u64(hash_s, thash)) return false;
            } else if (detail_xml::extract_attr(tag, "name", name_s) && !name_s.empty()) {
                thash = fnv1a_64_v4(name_s);
            } else {
                return false;
            }
            cfg.topic_to_port[thash] = port;
        }
    }

    if (cfg.channels.empty()) return false;
    cfg.fingerprint = compute_xml_config_fingerprint_v4(cfg);
    out_cfg = std::move(cfg);
    return true;
}

// ============================================================================
// MultiRingManagerV4: Static XML Multi-Ring + 40B Loopback Doorbell + Legacy UDP
//
// Lifecycle contract (P0-3):
//   - Callers owning external consumer/publisher threads must invoke:
//       1) request_stop()   -- blocks new entries, stops Doorbell rx thread, wakes all wait_ring()
//       2) join external consumer/publisher threads
//       3) shutdown()       -- drains any remaining waiters, retires rings, releases resources
//   - Calling shutdown() directly also invokes request_stop() and drains in-flight wait_ring()
//     calls before clearing waiters_ and retiring rings_.
// ============================================================================

struct TopicRouteDecisionV4 {
    TransportKindV4 transport = TransportKindV4::UDP;
    uint32_t        port      = 0u;
};

class MultiRingManagerV4 final {
public:
    using LegacyUdpSendFn = std::function<bool(uint64_t topic_hash, const void* data, size_t len)>;

    MultiRingManagerV4() noexcept = default;
    ~MultiRingManagerV4() { shutdown(); }

    MultiRingManagerV4(const MultiRingManagerV4&) = delete;
    MultiRingManagerV4& operator=(const MultiRingManagerV4&) = delete;

    // ------------------------------------------------------------------------
    // Host (Agent) Initialization: Static XML rings + Central PeerRegistry
    // ------------------------------------------------------------------------
    bool init_as_host(const MultiRingXmlConfigV4& xml_cfg, uint64_t host_epoch) {
        shutdown();
        if (host_epoch == 0ULL || xml_cfg.channels.empty()) return false;

        xml_cfg_ = xml_cfg;
        if (xml_cfg_.fingerprint == 0ULL) {
            xml_cfg_.fingerprint = compute_xml_config_fingerprint_v4(xml_cfg_);
        }
        host_epoch_ = host_epoch;
        is_host_    = true;
        stopping_.store(false, std::memory_order_release);

        for (const auto& ch : xml_cfg_.channels) {
            xml_channels_by_port_[ch.port] = ch;
        }

        if (!doorbell_sock_.open(0u)) {
            shutdown();
            return false;
        }
        if (!registry_.create_as_host(xml_cfg_.domain_id, host_epoch_, xml_cfg_.use_global_namespace)) {
            shutdown();
            return false;
        }
        cleanup_mgr_ = std::make_unique<HostWatchdogV4>(registry_);

        for (const auto& ch : xml_cfg_.channels) {
            if (ch.transport != TransportKindV4::SHM) continue;
            RingConfigV4 rcfg = make_ring_cfg(ch);
            auto bus = std::make_shared<ShmRingV4Bus>();
            if (!bus->create_as_host(rcfg, host_epoch_, 0ULL, 0u, 0u)) {
                shutdown();
                return false;
            }
            if (!cleanup_mgr_->track_ring(bus)) {
                shutdown();
                return false;
            }
            rings_[ch.port]     = std::move(bus);
            waiters_[ch.port]   = std::make_unique<RingWakeWaiterV4>();
            ring_cfgs_[ch.port] = ch;
        }

        initialized_ = true;
        return true;
    }

    // ------------------------------------------------------------------------
    // Peer (Application SW) Initialization (P0-1):
    //   - subscribed_ports: mapped with register_subscriber = true (consumes slot + waiter)
    //   - publish_only_ports: mapped with register_subscriber = false (no slot, no BP impact)
    //   - If both lists are empty, attaches to all XML SHM rings as subscriber.
    // ------------------------------------------------------------------------
    bool init_as_peer(const MultiRingXmlConfigV4& xml_cfg,
                      uint64_t host_epoch,
                      uint64_t my_instance_id,
                      uint16_t my_data_port,
                      const std::vector<uint32_t>& subscribed_ports,
                      bool start_doorbell_thread = true,
                      const std::vector<uint32_t>& publish_only_ports = {}) {
        shutdown();
        if (host_epoch == 0ULL || my_instance_id == 0ULL || xml_cfg.channels.empty()) return false;

        xml_cfg_ = xml_cfg;
        if (xml_cfg_.fingerprint == 0ULL) {
            xml_cfg_.fingerprint = compute_xml_config_fingerprint_v4(xml_cfg_);
        }
        host_epoch_     = host_epoch;
        my_instance_id_ = my_instance_id;
        is_host_        = false;
        stopping_.store(false, std::memory_order_release);

        for (const auto& ch : xml_cfg_.channels) {
            xml_channels_by_port_[ch.port] = ch;
        }

        if (!doorbell_sock_.open(0u)) {
            shutdown();
            return false;
        }

        const bool subscribe_all = subscribed_ports.empty() && publish_only_ports.empty();
        std::unordered_set<uint32_t> sub_set(subscribed_ports.begin(), subscribed_ports.end());
        std::unordered_set<uint32_t> pub_set(publish_only_ports.begin(), publish_only_ports.end());

        for (const auto& ch : xml_cfg_.channels) {
            if (ch.transport != TransportKindV4::SHM) continue;
            const bool want_sub = subscribe_all || (sub_set.find(ch.port) != sub_set.end());
            const bool want_pub = !want_sub && (pub_set.find(ch.port) != pub_set.end());
            if (!want_sub && !want_pub) continue;

            RingConfigV4 rcfg = make_ring_cfg(ch);
            auto bus = std::make_shared<ShmRingV4Bus>();
            if (!bus->attach_as_peer(rcfg, my_instance_id_, my_data_port,
                                     doorbell_sock_.local_port(),
                                     /*register_subscriber=*/want_sub, host_epoch_)) {
                shutdown();
                return false;
            }
            rings_[ch.port]     = std::move(bus);
            ring_cfgs_[ch.port] = ch;
            if (want_sub) {
                waiters_[ch.port] = std::make_unique<RingWakeWaiterV4>();
            }
        }

        initialized_ = true;
        if (start_doorbell_thread) {
            start_doorbell_receiver();
        }
        return true;
    }

    // P0-3: Step 1 of orderly shutdown -- block new operations, stop rx thread, wake all wait_ring()
    void request_stop() noexcept {
        stopping_.store(true, std::memory_order_release);
        stop_doorbell_receiver();
        for (auto& kv : waiters_) {
            if (kv.second) kv.second->request_stop();
        }
    }

    bool is_stopping() const noexcept {
        return stopping_.load(std::memory_order_acquire);
    }

    // P0-3: Step 2 of orderly shutdown -- drain any in-flight waiters before clearing containers
    void shutdown() noexcept {
        request_stop();
        for (auto& kv : waiters_) {
            if (kv.second) kv.second->wait_until_idle();
        }
        cleanup_mgr_.reset();
        for (auto& kv : rings_) {
            if (kv.second) (void)kv.second->retire_and_detach();
        }
        rings_.clear();
        waiters_.clear();
        ring_cfgs_.clear();
        xml_channels_by_port_.clear();
        registry_.close();
        doorbell_sock_.close();
        initialized_    = false;
        is_host_        = false;
        host_epoch_     = 0ULL;
        my_instance_id_ = 0ULL;
    }

    // ------------------------------------------------------------------------
    // Existing Agent Minimal Integration Interface (No Watchdog Thread!)
    // ------------------------------------------------------------------------
    uint64_t register_app(uint32_t pid, uint16_t data_port, uint16_t doorbell_port) {
        if (!is_host_ || !cleanup_mgr_ || is_stopping()) return 0ULL;
        return cleanup_mgr_->register_peer(pid, data_port, doorbell_port, {});
    }

    bool on_app_exit(uint64_t instance_id, uint32_t reg_lock_timeout_ms = 50u) {
        if (!is_host_ || !cleanup_mgr_ || is_stopping()) return false;
        return cleanup_mgr_->notify_confirmed_exit(instance_id, reg_lock_timeout_ms);
    }

    WatchdogStatsV4 tick_cleanup(uint32_t ring_lock_timeout_ms = 5u,
                                 uint32_t max_budget_ms = 10u,
                                 size_t max_peers_per_call = 64u) {
        if (!is_host_ || !cleanup_mgr_ || is_stopping()) return WatchdogStatsV4 {};
        return cleanup_mgr_->retry_pending_only(ring_lock_timeout_ms, max_budget_ms, max_peers_per_call);
    }

    // ------------------------------------------------------------------------
    // P0-1: Routing strictly follows XML transport (never local mapping presence)
    // ------------------------------------------------------------------------
    TopicRouteDecisionV4 resolve_route(uint64_t topic_hash) const noexcept {
        TopicRouteDecisionV4 dec {};
        auto it = xml_cfg_.topic_to_port.find(topic_hash);
        if (it == xml_cfg_.topic_to_port.end()) {
            dec.transport = TransportKindV4::UDP;
            return dec;
        }
        dec.port = it->second;
        auto cit = xml_channels_by_port_.find(dec.port);
        if (cit != xml_channels_by_port_.end()) {
            dec.transport = cit->second.transport;
        } else {
            dec.transport = TransportKindV4::UDP;
        }
        return dec;
    }

    // Publish topic:
    //   - XML UDP / unlisted topic -> legacy_udp_send callback
    //   - XML SHM topic -> mapped ring + 40B Doorbell; if unmapped locally, returns NOT_ATTACHED
    //     (NEVER silently falls back to legacy_udp_send!)
    PublishResultV4 publish_topic(uint64_t topic_hash,
                                  uint64_t sender_instance_id,
                                  uint64_t source_event_seq,
                                  const void* data,
                                  size_t len,
                                  const LegacyUdpSendFn& legacy_udp_send = nullptr,
                                  uint32_t flags = SLOT_FLAG_DATA,
                                  uint64_t data_version = 0ULL,
                                  uint64_t pk_generation = 0ULL,
                                  uint32_t lock_timeout_us = 250u,
                                  bool suppress_doorbell_for_test = false) {
        if (is_stopping()) return PublishResultV4::RETIRING;

        const auto route = resolve_route(topic_hash);
        if (route.transport == TransportKindV4::UDP) {
            if (!legacy_udp_send) return PublishResultV4::FAILED_OTHER;
            return legacy_udp_send(topic_hash, data, len)
                ? PublishResultV4::COMPLETE
                : PublishResultV4::FAILED_OTHER;
        }

        auto rit = rings_.find(route.port);
        if (rit == rings_.end() || !rit->second) {
            return PublishResultV4::NOT_ATTACHED; // P0-1: Explicit failure, no silent UDP fallback
        }

        std::vector<WakeClaimV4> claims;
        const auto pr = rit->second->publish_sync(topic_hash, sender_instance_id, source_event_seq,
                                                  data, len, flags, data_version, pk_generation,
                                                  lock_timeout_us, nullptr, &claims);
        if (pr != PublishResultV4::COMPLETE) return pr;

        // Send 40B Doorbell frames strictly AFTER mutation_mtx unlock
        for (const auto& c : claims) {
            bool sent = false;
            if (!suppress_doorbell_for_test && c.doorbell_port != 0u) {
                DoorbellFrameV4 frame {};
                frame.ring_id            = route.port;
                frame.host_epoch         = host_epoch_;
                frame.target_instance_id = c.instance_id;
                frame.slot_gen           = c.slot_gen;
                frame.sleep_ticket       = c.sleep_ticket;
                sent = doorbell_sock_.send_wake(c.doorbell_port, frame);
            }
            if (!sent) {
                (void)rit->second->restore_sleep_on_retry_exhausted(c.slot_idx, c.sleep_ticket);
            }
        }
        return PublishResultV4::COMPLETE;
    }

    // Consumer helper: wait on per-ring CV with idle_timeout_ms backstop (P0-3)
    void wait_ring(uint32_t port) noexcept {
        if (is_stopping()) return;
        auto rit = rings_.find(port);
        auto wit = waiters_.find(port);
        auto cit = ring_cfgs_.find(port);
        if (rit == rings_.end() || wit == waiters_.end() || cit == ring_cfgs_.end()) return;
        wit->second->wait_for_data(*rit->second, cit->second.idle_timeout_ms);
    }

    // P1-1: Process one incoming Doorbell datagram with strict epoch, instance_id,
    //       registered subscriber slot_gen, AND exact sleep_ticket matching.
    bool poll_and_dispatch_doorbell(uint32_t timeout_ms = 0u) noexcept {
        DoorbellFrameV4 frame {};
        if (!doorbell_sock_.recv_wake(frame, timeout_ms)) return false;
        if (is_stopping()) return false;

        // Unregistered/Host manager (my_instance_id_ == 0) never accepts peer wakes
        if (my_instance_id_ == 0ULL || frame.host_epoch != host_epoch_ ||
            frame.target_instance_id != my_instance_id_) {
            doorbell_rejected_stale_.fetch_add(1ULL, std::memory_order_relaxed);
            return false;
        }

        auto rit = rings_.find(frame.ring_id);
        auto wit = waiters_.find(frame.ring_id);
        if (rit == rings_.end() || wit == waiters_.end() || !rit->second || !wit->second) {
            doorbell_rejected_unknown_ring_.fetch_add(1ULL, std::memory_order_relaxed);
            return false;
        }

        const uint32_t local_gen = rit->second->my_slot_gen();
        if (local_gen == 0u || frame.slot_gen != local_gen) {
            doorbell_rejected_stale_.fetch_add(1ULL, std::memory_order_relaxed);
            return false;
        }

        // P1-1: Verify sleep_ticket matches the consumer's active sleep cycle (zero spurious wakes)
        if (!wit->second->notify_wake_if_ticket_matches(frame.sleep_ticket)) {
            doorbell_rejected_stale_.fetch_add(1ULL, std::memory_order_relaxed);
            return false;
        }

        doorbell_dispatched_.fetch_add(1ULL, std::memory_order_relaxed);
        return true;
    }

    void start_doorbell_receiver() {
        if (rx_running_.exchange(true, std::memory_order_acq_rel)) return;
        rx_thread_ = std::thread([this]() {
            while (rx_running_.load(std::memory_order_acquire)) {
                (void)poll_and_dispatch_doorbell(20u);
            }
        });
    }

    void stop_doorbell_receiver() noexcept {
        if (!rx_running_.exchange(false, std::memory_order_acq_rel)) return;
        if (rx_thread_.joinable()) rx_thread_.join();
    }

    // Accessors
    std::shared_ptr<ShmRingV4Bus> get_ring(uint32_t port) const noexcept {
        auto it = rings_.find(port);
        return (it != rings_.end()) ? it->second : nullptr;
    }
    size_t   ring_count() const noexcept { return rings_.size(); }
    uint16_t doorbell_port() const noexcept { return doorbell_sock_.local_port(); }
    uint64_t config_fingerprint() const noexcept { return xml_cfg_.fingerprint; }
    PeerRegistryV4& registry() noexcept { return registry_; }
    LoopbackDoorbellSocketV4& doorbell_socket() noexcept { return doorbell_sock_; }
    uint64_t doorbell_dispatched() const noexcept { return doorbell_dispatched_.load(std::memory_order_relaxed); }
    uint64_t doorbell_rejected_stale() const noexcept { return doorbell_rejected_stale_.load(std::memory_order_relaxed); }
    uint64_t doorbell_rejected_unknown_ring() const noexcept { return doorbell_rejected_unknown_ring_.load(std::memory_order_relaxed); }

private:
    RingConfigV4 make_ring_cfg(const StaticChannelConfigV4& ch) const noexcept {
        RingConfigV4 rcfg {};
        rcfg.domain_id              = xml_cfg_.domain_id;
        rcfg.ring_id                = ch.port;
        rcfg.slot_count             = ch.slot_count;
        rcfg.hard_watermark_pct     = ch.hard_wm_pct;
        rcfg.stale_grace_ms         = ch.stale_grace_ms;
        rcfg.idle_timeout_ms        = ch.idle_timeout_ms;
        rcfg.bp_scope               = ch.bp_scope;
        rcfg.xml_config_fingerprint = xml_cfg_.fingerprint;
        rcfg.use_global_namespace   = xml_cfg_.use_global_namespace;
        return rcfg;
    }

    MultiRingXmlConfigV4                                            xml_cfg_ {};
    std::unordered_map<uint32_t, StaticChannelConfigV4>             xml_channels_by_port_;
    uint64_t                                                        host_epoch_     = 0ULL;
    uint64_t                                                        my_instance_id_ = 0ULL;
    bool                                                            initialized_    = false;
    bool                                                            is_host_        = false;
    std::atomic<bool>                                               stopping_       {false};

    PeerRegistryV4                                                  registry_;
    std::unique_ptr<HostWatchdogV4>                                 cleanup_mgr_;
    LoopbackDoorbellSocketV4                                        doorbell_sock_;
    std::unordered_map<uint32_t, std::shared_ptr<ShmRingV4Bus>>     rings_;
    std::unordered_map<uint32_t, std::unique_ptr<RingWakeWaiterV4>> waiters_;
    std::unordered_map<uint32_t, StaticChannelConfigV4>             ring_cfgs_;

    std::atomic<bool>                                               rx_running_ {false};
    std::thread                                                     rx_thread_;
    std::atomic<uint64_t>                                           doorbell_dispatched_ {0ULL};
    std::atomic<uint64_t>                                           doorbell_rejected_stale_ {0ULL};
    std::atomic<uint64_t>                                           doorbell_rejected_unknown_ring_ {0ULL};
};

} // namespace shm_ipc_v4
