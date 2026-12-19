#include "MultiRingManagerV4.hpp"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cmath>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <iostream>
#include <memory>
#include <mutex>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#ifdef _WIN32
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#include <windows.h>
#else
#include <sys/resource.h>
#include <time.h>
#endif

using namespace shm_ipc_v4;

// ============================================================================
// Portable CPU Time & Precise Pacing Helpers
// ============================================================================

static double process_cpu_seconds() noexcept {
#ifdef _WIN32
    FILETIME ct {}, et {}, kt {}, ut {};
    if (!::GetProcessTimes(::GetCurrentProcess(), &ct, &et, &kt, &ut)) return 0.0;
    const uint64_t k = (static_cast<uint64_t>(kt.dwHighDateTime) << 32) | kt.dwLowDateTime;
    const uint64_t u = (static_cast<uint64_t>(ut.dwHighDateTime) << 32) | ut.dwLowDateTime;
    return static_cast<double>(k + u) * 1e-7;
#else
    struct rusage ru {};
    if (::getrusage(RUSAGE_SELF, &ru) != 0) return 0.0;
    const double u = static_cast<double>(ru.ru_utime.tv_sec) + static_cast<double>(ru.ru_utime.tv_usec) * 1e-6;
    const double s = static_cast<double>(ru.ru_stime.tv_sec) + static_cast<double>(ru.ru_stime.tv_usec) * 1e-6;
    return u + s;
#endif
}

static void pace_until_ns(uint64_t target_ns) noexcept {
    while (true) {
        const uint64_t now = steady_now_ns_v4();
        if (now >= target_ns) return;
        const uint64_t rem = target_ns - now;
        if (rem > 2000000ULL) {
            std::this_thread::sleep_for(std::chrono::microseconds(500));
        } else if (rem > 250000ULL) {
            std::this_thread::sleep_for(std::chrono::microseconds(100));
        } else {
            cpu_relax_v4();
        }
    }
}

struct LatencySummary {
    double avg_us  = 0.0;
    double p50_us  = 0.0;
    double p99_us  = 0.0;
    double p999_us = 0.0;
    double max_us  = 0.0;
};

static LatencySummary summarize_ns(std::vector<uint64_t>& samples) {
    LatencySummary s {};
    if (samples.empty()) return s;
    std::sort(samples.begin(), samples.end());
    double sum = 0.0;
    for (uint64_t v : samples) sum += static_cast<double>(v);
    const size_t n = samples.size();
    s.avg_us  = (sum / static_cast<double>(n)) / 1000.0;
    s.p50_us  = static_cast<double>(samples[(n * 50u) / 100u]) / 1000.0;
    s.p99_us  = static_cast<double>(samples[std::min(n - 1u, (n * 99u) / 100u)]) / 1000.0;
    s.p999_us = static_cast<double>(samples[std::min(n - 1u, (n * 999u) / 1000u)]) / 1000.0;
    s.max_us  = static_cast<double>(samples.back()) / 1000.0;
    return s;
}

static void cleanup_xml_shm(const MultiRingXmlConfigV4& cfg) noexcept {
    for (const auto& ch : cfg.channels) {
        if (ch.transport == TransportKindV4::SHM) {
            ShmMappingV4::admin_unlink_stale(cfg.domain_id, ch.port);
        }
    }
    PeerRegistryV4::admin_unlink_stale(cfg.domain_id);
}

struct BenchResult {
    std::string    scenario;
    uint32_t       rings          = 0u;
    uint32_t       subs_per_ring  = 0u;
    uint32_t       payload_bytes  = 0u;
    double         duration_s     = 0.0;
    uint64_t       target_msgs    = 0ULL;
    uint64_t       published      = 0ULL;
    uint64_t       bp_rejected    = 0ULL;
    uint64_t       busy_rejected  = 0ULL;
    uint64_t       expected_recv  = 0ULL;
    uint64_t       received       = 0ULL;
    uint64_t       overruns       = 0ULL;
    uint64_t       doorbells_sent = 0ULL;
    double         actual_rate    = 0.0;
    double         cpu_pct        = 0.0;
    LatencySummary api_lat {};
    LatencySummary e2e_lat {};
    bool           pass           = false;
};

static void print_result(const BenchResult& r) {
    const uint64_t loss = (r.expected_recv > r.received) ? (r.expected_recv - r.received) : 0ULL;
    const double db_pct = (r.published > 0ULL)
        ? (100.0 * static_cast<double>(r.doorbells_sent) / static_cast<double>(r.published))
        : 0.0;
    std::printf(
        "\n[%s] rings=%u subs/ring=%u payload=%uB dur=%.2fs\n"
        "  Throughput : pub=%llu/%llu (%.0f msg/s) | bp_rej=%llu busy_rej=%llu\n"
        "  Delivery   : recv=%llu/%llu loss=%llu overruns=%llu\n"
        "  Pub API us : avg=%.1f p50=%.1f p99=%.1f p99.9=%.1f max=%.1f\n"
        "  E2E lat us : avg=%.1f p50=%.1f p99=%.1f p99.9=%.1f max=%.1f\n"
        "  Doorbell   : sent=%llu (%.1f%% of pub) | ProcessCPU=%.1f%% | %s\n",
        r.scenario.c_str(), r.rings, r.subs_per_ring, r.payload_bytes, r.duration_s,
        static_cast<unsigned long long>(r.published), static_cast<unsigned long long>(r.target_msgs),
        r.actual_rate,
        static_cast<unsigned long long>(r.bp_rejected), static_cast<unsigned long long>(r.busy_rejected),
        static_cast<unsigned long long>(r.received), static_cast<unsigned long long>(r.expected_recv),
        static_cast<unsigned long long>(loss), static_cast<unsigned long long>(r.overruns),
        r.api_lat.avg_us, r.api_lat.p50_us, r.api_lat.p99_us, r.api_lat.p999_us, r.api_lat.max_us,
        r.e2e_lat.avg_us, r.e2e_lat.p50_us, r.e2e_lat.p99_us, r.e2e_lat.p999_us, r.e2e_lat.max_us,
        static_cast<unsigned long long>(r.doorbells_sent), db_pct, r.cpu_pct,
        r.pass ? "PASS" : "FAIL");

    std::printf(
        "SHM4_BENCH_JSON {\"scenario\":\"%s\",\"rings\":%u,\"subs_per_ring\":%u,\"payload_bytes\":%u,"
        "\"duration_s\":%.3f,\"target_msgs\":%llu,\"published\":%llu,\"actual_rate\":%.1f,"
        "\"bp_rejected\":%llu,\"busy_rejected\":%llu,\"expected_recv\":%llu,\"received\":%llu,"
        "\"loss\":%llu,\"overruns\":%llu,\"api_avg_us\":%.2f,\"api_p99_us\":%.2f,\"api_max_us\":%.2f,"
        "\"e2e_avg_us\":%.2f,\"e2e_p99_us\":%.2f,\"e2e_p999_us\":%.2f,\"e2e_max_us\":%.2f,"
        "\"doorbells_sent\":%llu,\"doorbell_pct\":%.2f,\"cpu_pct\":%.2f,\"pass\":%s}\n",
        r.scenario.c_str(), r.rings, r.subs_per_ring, r.payload_bytes,
        r.duration_s,
        static_cast<unsigned long long>(r.target_msgs), static_cast<unsigned long long>(r.published), r.actual_rate,
        static_cast<unsigned long long>(r.bp_rejected), static_cast<unsigned long long>(r.busy_rejected),
        static_cast<unsigned long long>(r.expected_recv), static_cast<unsigned long long>(r.received),
        static_cast<unsigned long long>(loss), static_cast<unsigned long long>(r.overruns),
        r.api_lat.avg_us, r.api_lat.p99_us, r.api_lat.max_us,
        r.e2e_lat.avg_us, r.e2e_lat.p99_us, r.e2e_lat.p999_us, r.e2e_lat.max_us,
        static_cast<unsigned long long>(r.doorbells_sent), db_pct, r.cpu_pct,
        r.pass ? "true" : "false");
    std::fflush(stdout);
}

struct ChannelSpec {
    uint32_t port            = 0u;
    uint32_t slots           = 4096u;
    uint64_t topic_hash      = 0ULL;
    uint32_t rate_per_sec    = 1000u;
    uint32_t idle_timeout_ms = 50u;
    bool     burst_mode      = false;
    uint32_t burst_count     = 0u;
};

static BenchResult run_multiring_bench(const std::string& scenario_name,
                                       int domain_id,
                                       const std::vector<ChannelSpec>& specs,
                                       uint32_t subs_per_ring,
                                       uint32_t payload_bytes,
                                       uint32_t duration_sec,
                                       uint32_t lock_timeout_us) {
    BenchResult res {};
    res.scenario      = scenario_name;
    res.rings         = static_cast<uint32_t>(specs.size());
    res.subs_per_ring = subs_per_ring;
    res.payload_bytes = payload_bytes;

    std::ostringstream oss;
    oss << "<channels>\n";
    for (const auto& sp : specs) {
        oss << "  <channel port=\"" << sp.port << "\" transport=\"shm\" slots=\"" << sp.slots
            << "\" idle_timeout_ms=\"" << sp.idle_timeout_ms << "\" />\n";
        oss << "  <topic hash=\"" << sp.topic_hash << "\" port=\"" << sp.port << "\" />\n";
    }
    oss << "</channels>\n";

    MultiRingXmlConfigV4 cfg {};
    if (!parse_multi_ring_xml_v4(oss.str(), domain_id, cfg)) {
        std::cerr << "[ERROR] XML parse failed in " << scenario_name << "\n";
        return res;
    }
    cleanup_xml_shm(cfg);

    MultiRingManagerV4 host;
    if (!host.init_as_host(cfg, 1ULL)) {
        std::cerr << "[ERROR] Host init failed in " << scenario_name << "\n";
        cleanup_xml_shm(cfg);
        return res;
    }

    std::vector<std::unique_ptr<MultiRingManagerV4>> peers;
    std::vector<uint32_t> all_ports;
    for (const auto& sp : specs) all_ports.push_back(sp.port);

    for (uint32_t s = 0u; s < subs_per_ring; ++s) {
        const uint64_t pid_inst = host.register_app(current_pid_v4(), static_cast<uint16_t>(47000 + s), 0u);
        if (pid_inst == 0ULL) {
            std::cerr << "[ERROR] register_app failed\n";
            host.shutdown();
            cleanup_xml_shm(cfg);
            return res;
        }
        auto p = std::make_unique<MultiRingManagerV4>();
        if (!p->init_as_peer(cfg, 1ULL, pid_inst, static_cast<uint16_t>(47000 + s), all_ports, true)) {
            std::cerr << "[ERROR] peer init failed at s=" << s << "\n";
            for (auto& prev : peers) prev->shutdown();
            host.shutdown();
            cleanup_xml_shm(cfg);
            return res;
        }
        peers.push_back(std::move(p));
    }

    std::atomic<bool> stop_consumers {false};
    std::atomic<uint64_t> total_recv {0ULL};
    std::atomic<uint64_t> total_overruns {0ULL};
    std::mutex lat_mtx;
    std::vector<uint64_t> all_e2e_ns;

    std::vector<std::thread> sub_threads;
    sub_threads.reserve(static_cast<size_t>(subs_per_ring) * specs.size());

    for (uint32_t s = 0u; s < subs_per_ring; ++s) {
        for (size_t r = 0u; r < specs.size(); ++r) {
            const uint32_t port = specs[r].port;
            const uint64_t thash = specs[r].topic_hash;
            MultiRingManagerV4* peer_ptr = peers[s].get();
            sub_threads.emplace_back([&, peer_ptr, port, thash]() {
                auto ring = peer_ptr->get_ring(port);
                uint8_t buf[MAX_INLINE_PAYLOAD_V4] {};
                size_t len = 0u;
                PopMetaV4 meta {};
                OverrunInfoV4 ov {};
                std::vector<uint64_t> local_e2e;
                local_e2e.reserve(4096u);
                uint64_t local_cnt = 0ULL;

                while (true) {
                    const auto ps = ring->try_pop_filtered(
                        [thash](uint64_t t) { return t == thash; },
                        buf, sizeof(buf), len, &meta, &ov);
                    if (ps == PopStatusV4::OK) {
                        ++local_cnt;
                        if ((local_cnt & 7ULL) == 0ULL && len >= 8u) {
                            uint64_t send_ns = 0ULL;
                            std::memcpy(&send_ns, buf, sizeof(send_ns));
                            const uint64_t now = steady_now_ns_v4();
                            if (now >= send_ns) local_e2e.push_back(now - send_ns);
                        }
                    } else if (ps == PopStatusV4::OVERRUN_LAPPED) {
                        total_overruns.fetch_add(1ULL, std::memory_order_relaxed);
                    } else if (ps == PopStatusV4::EMPTY) {
                        if (stop_consumers.load(std::memory_order_acquire)) {
                            if (ring->try_pop_filtered([thash](uint64_t t) { return t == thash; },
                                                       buf, sizeof(buf), len, &meta, &ov) == PopStatusV4::OK) {
                                ++local_cnt;
                                continue;
                            }
                            break;
                        }
                        peer_ptr->wait_ring(port);
                    } else {
                        break;
                    }
                }
                total_recv.fetch_add(local_cnt, std::memory_order_relaxed);
                if (!local_e2e.empty()) {
                    std::lock_guard<std::mutex> lk(lat_mtx);
                    all_e2e_ns.insert(all_e2e_ns.end(), local_e2e.begin(), local_e2e.end());
                }
            });
        }
    }

    std::this_thread::sleep_for(std::chrono::milliseconds(50));

    std::atomic<uint64_t> total_pub {0ULL};
    std::atomic<uint64_t> total_bp {0ULL};
    std::atomic<uint64_t> total_busy {0ULL};
    std::vector<uint64_t> all_api_ns;

    uint64_t target_total = 0ULL;
    for (const auto& sp : specs) {
        target_total += sp.burst_mode
            ? static_cast<uint64_t>(sp.burst_count)
            : (static_cast<uint64_t>(sp.rate_per_sec) * static_cast<uint64_t>(duration_sec));
    }

    const uint64_t wall_t0 = steady_now_ns_v4();
    const double cpu_t0 = process_cpu_seconds();

    std::vector<std::thread> pub_threads;
    pub_threads.reserve(specs.size());

    for (size_t r = 0u; r < specs.size(); ++r) {
        const ChannelSpec sp = specs[r];
        pub_threads.emplace_back([&, sp, r]() {
            const uint64_t count = sp.burst_mode
                ? static_cast<uint64_t>(sp.burst_count)
                : (static_cast<uint64_t>(sp.rate_per_sec) * static_cast<uint64_t>(duration_sec));
            if (count == 0ULL) return;
            const double interval_ns = sp.burst_mode ? 0.0 : (1e9 / static_cast<double>(sp.rate_per_sec));
            std::vector<uint8_t> payload(payload_bytes, static_cast<uint8_t>(0xA0u + (r & 0x1Fu)));
            std::vector<uint64_t> local_api;
            local_api.reserve(static_cast<size_t>(std::min<uint64_t>(count, 20000ULL)));

            uint64_t ok = 0ULL, bp = 0ULL, busy = 0ULL;
            const uint64_t start_ns = steady_now_ns_v4();
            for (uint64_t i = 0ULL; i < count; ++i) {
                if (!sp.burst_mode) {
                    const uint64_t target_ns = start_ns + static_cast<uint64_t>(static_cast<double>(i) * interval_ns);
                    pace_until_ns(target_ns);
                }
                const uint64_t t_call0 = steady_now_ns_v4();
                std::memcpy(payload.data(), &t_call0, sizeof(t_call0));

                const auto pr = host.publish_topic(sp.topic_hash, 9000ULL + r, i + 1ULL,
                                                   payload.data(), payload.size(),
                                                   nullptr, SLOT_FLAG_DATA, 0ULL, 0ULL, lock_timeout_us);
                const uint64_t t_call1 = steady_now_ns_v4();

                if (pr == PublishResultV4::COMPLETE) {
                    ++ok;
                    if ((ok & 3ULL) == 0ULL) local_api.push_back(t_call1 - t_call0);
                } else if (pr == PublishResultV4::REJECTED_BACKPRESSURE) {
                    ++bp;
                } else if (pr == PublishResultV4::REJECTED_BUSY) {
                    ++busy;
                }
            }

            total_pub.fetch_add(ok, std::memory_order_relaxed);
            total_bp.fetch_add(bp, std::memory_order_relaxed);
            total_busy.fetch_add(busy, std::memory_order_relaxed);
            if (!local_api.empty()) {
                std::lock_guard<std::mutex> lk(lat_mtx);
                all_api_ns.insert(all_api_ns.end(), local_api.begin(), local_api.end());
            }
        });
    }

    for (auto& pt : pub_threads) pt.join();
    if (target_total == 0ULL) {
        std::this_thread::sleep_for(std::chrono::seconds(duration_sec));
    }

    const uint64_t wall_t1 = steady_now_ns_v4();
    const double cpu_t1 = process_cpu_seconds();

    const uint64_t expected_total = total_pub.load(std::memory_order_acquire) * static_cast<uint64_t>(subs_per_ring);
    const uint64_t drain_deadline = steady_now_ns_v4() + 2000000000ULL;
    while (total_recv.load(std::memory_order_acquire) < expected_total &&
           steady_now_ns_v4() < drain_deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }

    stop_consumers.store(true, std::memory_order_release);
    for (auto& p : peers) p->request_stop();
    for (auto& st : sub_threads) st.join();
    for (auto& p : peers) p->shutdown();

    const auto db_stats = host.doorbell_socket().stats();
    host.shutdown();
    cleanup_xml_shm(cfg);

    res.duration_s     = static_cast<double>(wall_t1 - wall_t0) / 1e9;
    res.target_msgs    = target_total;
    res.published      = total_pub.load();
    res.bp_rejected    = total_bp.load();
    res.busy_rejected  = total_busy.load();
    res.expected_recv  = expected_total;
    res.received       = total_recv.load();
    res.overruns       = total_overruns.load();
    res.doorbells_sent = db_stats.sent_ok;
    res.actual_rate    = (res.duration_s > 0.0) ? (static_cast<double>(res.published) / res.duration_s) : 0.0;
    res.cpu_pct        = (res.duration_s > 0.0) ? (100.0 * (cpu_t1 - cpu_t0) / res.duration_s) : 0.0;
    res.api_lat        = summarize_ns(all_api_ns);
    res.e2e_lat        = summarize_ns(all_e2e_ns);
    res.pass           = (res.published == res.target_msgs) &&
                         (res.received == res.expected_recv) &&
                         (res.overruns == 0ULL) &&
                         (res.bp_rejected == 0ULL) &&
                         (res.busy_rejected == 0ULL);
    return res;
}

int main(int argc, char** argv) {
    std::string scenario   = "all";
    uint32_t rings         = 20u;
    uint32_t subs          = 10u;
    uint32_t rate          = 5000u;
    uint32_t payload_bytes = 1400u;
    uint32_t duration_sec  = 3u;
    uint32_t idle_to_ms    = 50u;
    uint32_t lock_to_us    = 2000u;
    bool     strict_exit   = false;

    for (int i = 1; i < argc; ++i) {
        if (std::strcmp(argv[i], "--scenario") == 0 && i + 1 < argc) {
            scenario = argv[++i];
        } else if (std::strcmp(argv[i], "--rings") == 0 && i + 1 < argc) {
            rings = static_cast<uint32_t>(std::strtoul(argv[++i], nullptr, 10));
        } else if (std::strcmp(argv[i], "--subs") == 0 && i + 1 < argc) {
            subs = static_cast<uint32_t>(std::strtoul(argv[++i], nullptr, 10));
        } else if (std::strcmp(argv[i], "--rate") == 0 && i + 1 < argc) {
            rate = static_cast<uint32_t>(std::strtoul(argv[++i], nullptr, 10));
        } else if (std::strcmp(argv[i], "--payload") == 0 && i + 1 < argc) {
            payload_bytes = static_cast<uint32_t>(std::strtoul(argv[++i], nullptr, 10));
        } else if (std::strcmp(argv[i], "--duration") == 0 && i + 1 < argc) {
            duration_sec = static_cast<uint32_t>(std::strtoul(argv[++i], nullptr, 10));
        } else if (std::strcmp(argv[i], "--idle-timeout-ms") == 0 && i + 1 < argc) {
            idle_to_ms = static_cast<uint32_t>(std::strtoul(argv[++i], nullptr, 10));
        } else if (std::strcmp(argv[i], "--lock-timeout-us") == 0 && i + 1 < argc) {
            lock_to_us = static_cast<uint32_t>(std::strtoul(argv[++i], nullptr, 10));
        } else if (std::strcmp(argv[i], "--strict") == 0) {
            strict_exit = true;
        }
    }

    if (payload_bytes < 16u) payload_bytes = 16u;
    if (payload_bytes > MAX_INLINE_PAYLOAD_V4) payload_bytes = MAX_INLINE_PAYLOAD_V4;
    if (rings == 0u) rings = 1u;
    if (rings > MAX_STATIC_RINGS_V4) rings = static_cast<uint32_t>(MAX_STATIC_RINGS_V4);
    if (subs == 0u) subs = 1u;
    if (duration_sec == 0u) duration_sec = 1u;

    bool all_ok = true;
    const bool run_all = (scenario == "all");

    if (run_all || scenario == "hot-ring") {
        std::vector<ChannelSpec> specs = {
            {25511u, 4096u, 1001ULL, rate, idle_to_ms, false, 0u}
        };
        auto r = run_multiring_bench("S1_HotRing", 6100, specs, subs, payload_bytes, duration_sec, lock_to_us);
        print_result(r);
        if (!r.pass) all_ok = false;
    }

    if (run_all || scenario == "20-rings") {
        std::vector<ChannelSpec> specs;
        for (uint32_t i = 0u; i < 5u; ++i)  specs.push_back({25511u + i, 4096u, 1000ULL + i, 5000u, idle_to_ms, false, 0u});
        for (uint32_t i = 0u; i < 10u; ++i) specs.push_back({25521u + i, 1024u, 2000ULL + i, 1000u, idle_to_ms, false, 0u});
        for (uint32_t i = 0u; i < 5u; ++i)  specs.push_back({25541u + i,  512u, 3000ULL + i,  500u, idle_to_ms, false, 0u});
        auto r = run_multiring_bench("S2_20Rings_37500mps", 6200, specs, subs, payload_bytes, duration_sec, lock_to_us);
        print_result(r);
        if (!r.pass) all_ok = false;
    }

    if (run_all || scenario == "burst") {
        // 1 ring burst (2000 msgs unpaced) + 4 rings steady 1000/s -> measure cross-ring isolation
        std::vector<ChannelSpec> specs;
        specs.push_back({25511u, 4096u, 1000ULL, 0u, idle_to_ms, true, 2000u});
        for (uint32_t i = 1u; i < 5u; ++i) {
            specs.push_back({25511u + i, 1024u, 1000ULL + i, 1000u, idle_to_ms, false, 0u});
        }
        auto r = run_multiring_bench("S3_BurstPlusSteady", 6250, specs, subs, payload_bytes, duration_sec, lock_to_us);
        print_result(r);
        if (!r.pass) all_ok = false;
    }

    if (run_all || scenario == "idle-sweep") {
        for (uint32_t to_ms : {50u, 200u}) {
            std::vector<ChannelSpec> specs;
            for (uint32_t i = 0u; i < 20u; ++i) {
                specs.push_back({25511u + i, 512u, 4000ULL + i, 0u, to_ms, false, 0u});
            }
            auto r = run_multiring_bench("S4_Idle_20Rings_to" + std::to_string(to_ms) + "ms",
                                         6300 + static_cast<int>(to_ms), specs, subs, 64u, 2u, lock_to_us);
            print_result(r);
            if (!r.pass) all_ok = false;
        }
    }

    if (scenario == "custom") {
        std::vector<ChannelSpec> specs;
        for (uint32_t i = 0u; i < rings; ++i) {
            specs.push_back({25511u + i, 4096u, 5000ULL + i, rate, idle_to_ms, false, 0u});
        }
        auto r = run_multiring_bench("Custom_" + std::to_string(rings) + "Rings",
                                     6400, specs, subs, payload_bytes, duration_sec, lock_to_us);
        print_result(r);
        if (!r.pass) all_ok = false;
    }

    std::printf("\n=== SHM4 Bench Summary: %s (strict=%s) ===\n",
                all_ok ? "ALL PASS" : "HAS FAILURES", strict_exit ? "true" : "false");
    return (strict_exit && !all_ok) ? 1 : 0;
}
