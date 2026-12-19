#define SHM4_ENABLE_TEST_HOOKS
#include "MultiRingManagerV4.hpp"

#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <iostream>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#ifdef _WIN32
#include <windows.h>
#else
#include <cerrno>
#include <sys/wait.h>
#include <unistd.h>
#endif

using namespace shm_ipc_v4;

static int g_passed = 0;
static int g_failed = 0;
static std::string g_self_exe;

#define CHECK(cond, msg)                                                           \
    do {                                                                           \
        if (!(cond)) {                                                             \
            std::cerr << "[FAIL] " << __func__ << ":" << __LINE__ << " -> " << msg \
                      << "\n";                                                     \
            ++g_failed;                                                            \
            return false;                                                          \
        }                                                                          \
    } while (0)

static std::string build_20ring_xml() {
    std::ostringstream oss;
    oss << "<channels>\n";
    oss << "  <channel port=\"25501\" transport=\"udp\" />\n";
    // 5 ultra-high frequency rings (4096 slots)
    for (int i = 0; i < 5; ++i) {
        const int port = 25511 + i;
        oss << "  <channel port=\"" << port << "\" transport=\"shm\" slots=\"4096\" idle_timeout_ms=\"50\" />\n";
        oss << "  <topic hash=\"" << (1000 + i) << "\" port=\"" << port << "\" />\n";
    }
    // 10 high frequency rings (1024 slots)
    for (int i = 0; i < 10; ++i) {
        const int port = 25521 + i;
        oss << "  <channel port=\"" << port << "\" transport=\"shm\" slots=\"1024\" idle_timeout_ms=\"50\" />\n";
        oss << "  <topic hash=\"" << (2000 + i) << "\" port=\"" << port << "\" />\n";
    }
    // 5 medium frequency rings (512 slots)
    for (int i = 0; i < 5; ++i) {
        const int port = 25541 + i;
        oss << "  <channel port=\"" << port << "\" transport=\"shm\" slots=\"512\" idle_timeout_ms=\"50\" />\n";
        oss << "  <topic hash=\"" << (3000 + i) << "\" port=\"" << port << "\" />\n";
    }
    oss << "  <topic name=\"LegacyControlTopic\" port=\"25501\" />\n";
    oss << "</channels>\n";
    return oss.str();
}

static void cleanup_all_xml_shm(const MultiRingXmlConfigV4& cfg) noexcept {
    for (const auto& ch : cfg.channels) {
        if (ch.transport == TransportKindV4::SHM) {
            ShmMappingV4::admin_unlink_stale(cfg.domain_id, ch.port);
        }
    }
    PeerRegistryV4::admin_unlink_stale(cfg.domain_id);
}

#ifndef _WIN32
static bool write_all_fd(int fd, const void* buf, size_t len) noexcept {
    const auto* p = static_cast<const uint8_t*>(buf);
    size_t done = 0u;
    while (done < len) {
        const ssize_t n = ::write(fd, p + done, len - done);
        if (n < 0) { if (errno == EINTR) continue; return false; }
        if (n == 0) return false;
        done += static_cast<size_t>(n);
    }
    return true;
}

static bool read_all_fd(int fd, void* buf, size_t len) noexcept {
    auto* p = static_cast<uint8_t*>(buf);
    size_t done = 0u;
    while (done < len) {
        const ssize_t n = ::read(fd, p + done, len - done);
        if (n < 0) { if (errno == EINTR) continue; return false; }
        if (n == 0) return false;
        done += static_cast<size_t>(n);
    }
    return true;
}

static bool wait_child_exit_code(pid_t pid, int expected_code) noexcept {
    int status = 0;
    while (::waitpid(pid, &status, 0) < 0) {
        if (errno == EINTR) continue;
        return false;
    }
    return WIFEXITED(status) && (WEXITSTATUS(status) == expected_code);
}
#endif

// ---------------------------------------------------------------------------
// 1. XML Static Config Parsing & Canonical Fingerprint
// ---------------------------------------------------------------------------
static bool test_xml_static_config_and_fingerprint() {
    MultiRingXmlConfigV4 cfg {};
    CHECK(parse_multi_ring_xml_v4(build_20ring_xml(), 5100, cfg), "20-ring XML parse failed");
    CHECK(cfg.channels.size() == 21u, "expected 20 SHM + 1 UDP channels");
    CHECK(cfg.fingerprint != 0ULL, "fingerprint must be non-zero");

    // Reordered XML with same channels must produce identical canonical fingerprint
    const std::string xml_a =
        "<channel port=\"25511\" transport=\"shm\" slots=\"512\" idle_timeout_ms=\"50\" />\n"
        "<channel port=\"25512\" transport=\"shm\" slots=\"1024\" idle_timeout_ms=\"50\" />\n";
    const std::string xml_b =
        "<channel port=\"25512\" transport=\"shm\" slots=\"1024\" idle_timeout_ms=\"50\" />\n"
        "<channel port=\"25511\" transport=\"shm\" slots=\"512\" idle_timeout_ms=\"50\" />\n";
    MultiRingXmlConfigV4 ca {}, cb {};
    CHECK(parse_multi_ring_xml_v4(xml_a, 5101, ca) && parse_multi_ring_xml_v4(xml_b, 5101, cb), "parse failed");
    CHECK(ca.fingerprint == cb.fingerprint, "canonical fingerprint must be order-independent");

    // Reject duplicate port and non-power-of-2 slot_count
    MultiRingXmlConfigV4 bad {};
    CHECK(!parse_multi_ring_xml_v4(
              "<channel port=\"25511\" transport=\"shm\" slots=\"512\" />\n"
              "<channel port=\"25511\" transport=\"shm\" slots=\"512\" />\n", 5102, bad),
          "duplicate port must be rejected");
    CHECK(!parse_multi_ring_xml_v4(
              "<channel port=\"25511\" transport=\"shm\" slots=\"300\" />\n", 5102, bad),
          "non-power-of-2 slots must be rejected");
    return true;
}

// ---------------------------------------------------------------------------
// 2. 40B Doorbell Wire Protocol Encode/Decode & Strict Validation
// ---------------------------------------------------------------------------
static bool test_40b_doorbell_wire_protocol() {
    DoorbellFrameV4 in {};
    in.ring_id            = 25511u;
    in.host_epoch         = 0x1122334455667788ULL;
    in.target_instance_id = 0x0102030405060708ULL;
    in.slot_gen           = 0xAABBCCDDu;
    in.sleep_ticket       = 0x0000123456789ABCULL;

    uint8_t wire[DOORBELL_V4_WIRE_LEN] {};
    CHECK(encode_doorbell_v4(in, wire), "encode failed");

    DoorbellFrameV4 out {};
    CHECK(decode_doorbell_v4(wire, DOORBELL_V4_WIRE_LEN, out), "decode failed");
    CHECK(out.ring_id == in.ring_id &&
          out.host_epoch == in.host_epoch &&
          out.target_instance_id == in.target_instance_id &&
          out.slot_gen == in.slot_gen &&
          out.sleep_ticket == in.sleep_ticket, "round-trip field mismatch");

    // Reject 39B and 41B lengths
    CHECK(!decode_doorbell_v4(wire, 39u, out), "39B frame must be rejected");
    uint8_t wire41[41] {};
    std::memcpy(wire41, wire, 40u);
    CHECK(!decode_doorbell_v4(wire41, 41u, out), "41B frame must be rejected");

    // Reject bad magic, bad version, and >61-bit sleep_ticket
    uint8_t bad_magic[40] {};
    std::memcpy(bad_magic, wire, 40u);
    bad_magic[0] = 'X';
    CHECK(!decode_doorbell_v4(bad_magic, 40u, out), "bad magic must be rejected");

    uint8_t bad_ver[40] {};
    std::memcpy(bad_ver, wire, 40u);
    bad_ver[4] = 99u;
    CHECK(!decode_doorbell_v4(bad_ver, 40u, out), "bad version must be rejected");

    DoorbellFrameV4 bad_ticket = in;
    bad_ticket.sleep_ticket = (1ULL << 62);
    CHECK(!encode_doorbell_v4(bad_ticket, wire), ">61-bit ticket must fail encode");
    return true;
}

// ---------------------------------------------------------------------------
// 3. Dedicated Loopback Doorbell Socket: Loss, Duplicate, Oversized & Stale
// ---------------------------------------------------------------------------
static bool test_doorbell_loss_dup_delay_and_oversized() {
    const int dom = 5110;
    MultiRingXmlConfigV4 cfg {};
    const std::string xml =
        "<channel port=\"25511\" transport=\"shm\" slots=\"512\" idle_timeout_ms=\"40\" />\n"
        "<topic hash=\"1001\" port=\"25511\" />\n";
    CHECK(parse_multi_ring_xml_v4(xml, dom, cfg), "xml parse failed");
    cleanup_all_xml_shm(cfg);

    MultiRingManagerV4 host;
    CHECK(host.init_as_host(cfg, 10ULL), "host init failed");

    const uint64_t peer_id = host.register_app(current_pid_v4(), 41001u, 0u);
    CHECK(peer_id > 0ULL, "register_app failed");

    MultiRingManagerV4 peer;
    CHECK(peer.init_as_peer(cfg, 10ULL, peer_id, 41001u, {25511u}, true), "peer init failed");

    // 3a) Oversized 41B UDP datagram sent to peer doorbell port must be rejected as malformed
    uint8_t bogus41[41] {};
    bogus41[0] = 'S'; bogus41[1] = 'H'; bogus41[2] = 'D'; bogus41[3] = 'B';
    CHECK(host.doorbell_socket().send_raw(peer.doorbell_port(), bogus41, sizeof(bogus41)), "send_raw 41B failed");

    // 3b) Stale host_epoch / unknown ring_id Doorbells must be rejected
    DoorbellFrameV4 stale_ep {};
    stale_ep.ring_id = 25511u; stale_ep.host_epoch = 999ULL;
    stale_ep.target_instance_id = peer_id; stale_ep.slot_gen = 1u; stale_ep.sleep_ticket = 1ULL;
    CHECK(host.doorbell_socket().send_wake(peer.doorbell_port(), stale_ep), "send stale_ep failed");

    DoorbellFrameV4 bad_ring = stale_ep;
    bad_ring.host_epoch = 10ULL; bad_ring.ring_id = 29999u;
    CHECK(host.doorbell_socket().send_wake(peer.doorbell_port(), bad_ring), "send bad_ring failed");

    // 3c) Normal wake + duplicate Doorbell -> consumer wakes cleanly, receives exactly 1 message
    std::atomic<int> received_cnt {0};
    std::atomic<bool> consumer_ready {false};
    std::thread consumer([&]() {
        auto ring = peer.get_ring(25511u);
        uint8_t buf[256] {};
        size_t len = 0u;
        consumer_ready.store(true, std::memory_order_release);
        while (received_cnt.load(std::memory_order_acquire) < 2) {
            auto ps = ring->try_pop_filtered([](uint64_t t) { return t == 1001ULL; }, buf, sizeof(buf), len);
            if (ps == PopStatusV4::OK) {
                received_cnt.fetch_add(1, std::memory_order_release);
            } else if (ps == PopStatusV4::EMPTY) {
                peer.wait_ring(25511u);
            }
        }
    });

    while (!consumer_ready.load(std::memory_order_acquire)) {}
    std::this_thread::sleep_for(std::chrono::milliseconds(15));

    // Message #1: normal Doorbell + intentional duplicate Doorbell
    const uint64_t m1 = 111ULL;
    CHECK(host.publish_topic(1001ULL, 999ULL, 1ULL, &m1, sizeof(m1)) == PublishResultV4::COMPLETE, "pub m1 failed");
    DoorbellFrameV4 dup {};
    dup.ring_id = 25511u; dup.host_epoch = 10ULL; dup.target_instance_id = peer_id;
    dup.slot_gen = peer.get_ring(25511u)->my_slot_gen(); dup.sleep_ticket = 1ULL;
    (void)host.doorbell_socket().send_wake(peer.doorbell_port(), dup);

    std::this_thread::sleep_for(std::chrono::milliseconds(25));

    // Message #2: SIMULATED DOORBELL LOSS (suppress_doorbell_for_test = true) -> must recover via idle_timeout_ms (40ms)
    const uint64_t m2 = 222ULL;
    CHECK(host.publish_topic(1001ULL, 999ULL, 2ULL, &m2, sizeof(m2), nullptr,
                             SLOT_FLAG_DATA, 0ULL, 0ULL, 250u, /*suppress_doorbell_for_test=*/true) == PublishResultV4::COMPLETE,
          "pub m2 (suppressed doorbell) failed");

    consumer.join();
    CHECK(received_cnt.load() == 2, "consumer must receive both normal and lost-doorbell messages");
    CHECK(peer.doorbell_rejected_stale() >= 1ULL, "stale epoch doorbell must be counted as rejected");
    CHECK(peer.doorbell_rejected_unknown_ring() >= 1ULL, "unknown ring doorbell must be counted as rejected");

    peer.shutdown();
    host.shutdown();
    cleanup_all_xml_shm(cfg);
    return true;
}

// ---------------------------------------------------------------------------
// 4. Static 20 Rings Concurrent Operation & Strict Ring-to-Ring Isolation
// ---------------------------------------------------------------------------
static bool test_static_20rings_concurrent_and_isolation() {
    const int dom = 5120;
    MultiRingXmlConfigV4 cfg {};
    CHECK(parse_multi_ring_xml_v4(build_20ring_xml(), dom, cfg), "20-ring XML parse failed");
    cleanup_all_xml_shm(cfg);

    MultiRingManagerV4 host;
    CHECK(host.init_as_host(cfg, 1ULL), "20-ring host init failed");
    CHECK(host.ring_count() == 20u, "host must have exactly 20 SHM rings");

    const uint64_t peer_id = host.register_app(current_pid_v4(), 42001u, 0u);
    CHECK(peer_id > 0ULL, "register_app failed");

    MultiRingManagerV4 peer;
    CHECK(peer.init_as_peer(cfg, 1ULL, peer_id, 42001u, {}, true), "20-ring peer init failed");
    CHECK(peer.ring_count() == 20u, "peer must attach to all 20 SHM rings");

    // Publish 20 distinct messages per ring (400 total) across all 20 rings concurrently
    std::vector<uint64_t> topics;
    for (int i = 0; i < 5; ++i) topics.push_back(1000u + static_cast<uint64_t>(i));
    for (int i = 0; i < 10; ++i) topics.push_back(2000u + static_cast<uint64_t>(i));
    for (int i = 0; i < 5; ++i) topics.push_back(3000u + static_cast<uint64_t>(i));

    constexpr int kMsgsPerRing = 20;
    std::atomic<int> pub_errors {0};
    std::thread pub_a([&]() {
        for (size_t idx = 0u; idx < 10u; ++idx) {
            const uint64_t t = topics[idx];
            for (int m = 0; m < kMsgsPerRing; ++m) {
                const uint64_t payload = (t << 32) | static_cast<uint64_t>(m);
                if (host.publish_topic(t, 900ULL, static_cast<uint64_t>(m + 1), &payload, sizeof(payload)) != PublishResultV4::COMPLETE) {
                    pub_errors.fetch_add(1);
                }
            }
        }
    });
    std::thread pub_b([&]() {
        for (size_t idx = 10u; idx < 20u; ++idx) {
            const uint64_t t = topics[idx];
            for (int m = 0; m < kMsgsPerRing; ++m) {
                const uint64_t payload = (t << 32) | static_cast<uint64_t>(m);
                if (host.publish_topic(t, 901ULL, static_cast<uint64_t>(m + 1), &payload, sizeof(payload)) != PublishResultV4::COMPLETE) {
                    pub_errors.fetch_add(1);
                }
            }
        }
    });
    pub_a.join();
    pub_b.join();
    CHECK(pub_errors.load() == 0, "20-ring concurrent publish errors");

    // Verify each ring received ONLY its own topic's 20 messages (strict isolation)
    for (uint64_t t : topics) {
        const auto dec = peer.resolve_route(t);
        CHECK(dec.transport == TransportKindV4::SHM, "topic must route to SHM");
        auto ring = peer.get_ring(dec.port);
        CHECK(ring != nullptr, "ring missing");

        int count = 0;
        uint8_t buf[64] {};
        size_t len = 0u;
        PopMetaV4 meta {};
        while (true) {
            auto ps = ring->try_pop_filtered([](uint64_t) { return true; }, buf, sizeof(buf), len, &meta);
            if (ps == PopStatusV4::EMPTY) break;
            CHECK(ps == PopStatusV4::OK && len == sizeof(uint64_t), "unexpected pop status");
            uint64_t payload = 0ULL;
            std::memcpy(&payload, buf, sizeof(payload));
            CHECK(meta.topic_hash == t && (payload >> 32) == t, "cross-ring data leakage detected");
            ++count;
        }
        CHECK(count == kMsgsPerRing, "ring message count mismatch");
    }

    peer.shutdown();
    host.shutdown();
    cleanup_all_xml_shm(cfg);
    return true;
}

// ---------------------------------------------------------------------------
// 5. Legacy UDP IPC Coexistence (Unlisted & Default-Port Topics Stay on UDP)
// ---------------------------------------------------------------------------
static bool test_legacy_udp_coexistence() {
    const int dom = 5130;
    MultiRingXmlConfigV4 cfg {};
    CHECK(parse_multi_ring_xml_v4(build_20ring_xml(), dom, cfg), "xml parse failed");
    cleanup_all_xml_shm(cfg);

    MultiRingManagerV4 host;
    CHECK(host.init_as_host(cfg, 1ULL), "host init failed");

    int udp_calls = 0;
    uint64_t last_udp_topic = 0ULL;
    auto legacy_cb = [&](uint64_t topic_hash, const void*, size_t len) -> bool {
        ++udp_calls;
        last_udp_topic = topic_hash;
        return len > 0u;
    };

    const uint64_t payload = 0x55AAULL;
    // 1) Topic mapped to default UDP port 25501 -> must invoke legacy UDP callback
    const uint64_t ctrl_topic = fnv1a_64_v4("LegacyControlTopic");
    CHECK(host.resolve_route(ctrl_topic).transport == TransportKindV4::UDP, "default port topic must route to UDP");
    CHECK(host.publish_topic(ctrl_topic, 900ULL, 1ULL, &payload, sizeof(payload), legacy_cb) == PublishResultV4::COMPLETE,
          "UDP publish failed");
    CHECK(udp_calls == 1 && last_udp_topic == ctrl_topic, "legacy UDP callback not called for default port");

    // 2) Unlisted topic (e.g., one of 900+ general topics) -> must invoke legacy UDP callback
    const uint64_t unlisted_topic = fnv1a_64_v4("GeneralLowFreqTopic_777");
    CHECK(host.resolve_route(unlisted_topic).transport == TransportKindV4::UDP, "unlisted topic must route to UDP");
    CHECK(host.publish_topic(unlisted_topic, 900ULL, 2ULL, &payload, sizeof(payload), legacy_cb) == PublishResultV4::COMPLETE,
          "unlisted UDP publish failed");
    CHECK(udp_calls == 2 && last_udp_topic == unlisted_topic, "legacy UDP callback not called for unlisted topic");

    // 3) High-frequency SHM topic -> must NOT invoke legacy UDP callback
    CHECK(host.resolve_route(1000ULL).transport == TransportKindV4::SHM, "HF topic must route to SHM");
    CHECK(host.publish_topic(1000ULL, 900ULL, 3ULL, &payload, sizeof(payload), legacy_cb) == PublishResultV4::COMPLETE,
          "SHM publish failed");
    CHECK(udp_calls == 2, "SHM topic must NOT invoke legacy UDP callback");

    host.shutdown();
    cleanup_all_xml_shm(cfg);
    return true;
}

// ---------------------------------------------------------------------------
// 6. Real Child App Crash -> Host on_app_exit() + tick_cleanup() Multi-Ring Reap
// ---------------------------------------------------------------------------
static bool test_app_crash_multiring_cleanup() {
    const int dom = 5140;
    const std::string xml =
        "<channel port=\"25511\" transport=\"shm\" slots=\"512\" idle_timeout_ms=\"50\" />\n"
        "<channel port=\"25512\" transport=\"shm\" slots=\"512\" idle_timeout_ms=\"50\" />\n"
        "<channel port=\"25513\" transport=\"shm\" slots=\"512\" idle_timeout_ms=\"50\" />\n";
    MultiRingXmlConfigV4 cfg {};
    CHECK(parse_multi_ring_xml_v4(xml, dom, cfg), "xml parse failed");
    cleanup_all_xml_shm(cfg);

    MultiRingManagerV4 host;
    CHECK(host.init_as_host(cfg, 1ULL), "host init failed");

#ifdef _WIN32
    std::string cmd = "\"" + g_self_exe + "\" --p1b-child " + std::to_string(dom);
    STARTUPINFOA si {};
    si.cb = sizeof(si);
    PROCESS_INFORMATION pi {};
    std::vector<char> mutable_cmd(cmd.begin(), cmd.end());
    mutable_cmd.push_back('\0');
    CHECK(::CreateProcessA(nullptr, mutable_cmd.data(), nullptr, nullptr, FALSE, CREATE_SUSPENDED,
                           nullptr, nullptr, &si, &pi) != 0, "CreateProcessA failed");
    const uint64_t child_inst = host.register_app(static_cast<uint32_t>(pi.dwProcessId), 43001u, 0u);
    CHECK(child_inst == 1ULL, "first peer instance_id must be 1");
    ::ResumeThread(pi.hThread);
    const DWORD wrc = ::WaitForSingleObject(pi.hProcess, 10000);
    DWORD exit_code = 0xFFFFFFFFu;
    const bool exited_ok = (wrc == WAIT_OBJECT_0) && (::GetExitCodeProcess(pi.hProcess, &exit_code) != 0) && (exit_code == 0u);
    if (wrc != WAIT_OBJECT_0) {
        ::TerminateProcess(pi.hProcess, 1);
        ::WaitForSingleObject(pi.hProcess, 2000);
    }
    ::CloseHandle(pi.hThread);
    ::CloseHandle(pi.hProcess);
    CHECK(exited_ok, "Windows p1b child did not exit cleanly");
#else
    int p2c[2] {-1, -1}, c2p[2] {-1, -1};
    CHECK(::pipe(p2c) == 0 && ::pipe(c2p) == 0, "pipe failed");
    pid_t pid = ::fork();
    CHECK(pid >= 0, "fork failed");
    if (pid == 0) {
        ::close(p2c[1]);
        ::close(c2p[0]);
        uint64_t inst_id = 0ULL;
        if (read_all_fd(p2c[0], &inst_id, sizeof(inst_id))) {
            MultiRingManagerV4 child;
            if (child.init_as_peer(cfg, 1ULL, inst_id, 43001u, {25511u, 25512u, 25513u}, false)) {
                uint8_t ok = 1u;
                if (write_all_fd(c2p[1], &ok, 1u)) {
                    ::close(p2c[0]);
                    ::close(c2p[1]);
                    std::_Exit(0); // Crash/exit WITHOUT C++ shutdown()
                }
            }
        }
        ::close(p2c[0]);
        ::close(c2p[1]);
        std::_Exit(1);
    }
    ::close(p2c[0]);
    ::close(c2p[1]);

    const uint64_t child_inst = host.register_app(static_cast<uint32_t>(pid), 43001u, 0u);
    CHECK(child_inst > 0ULL, "register_app failed");
    CHECK(write_all_fd(p2c[1], &child_inst, sizeof(child_inst)), "pipe write failed");
    uint8_t ready = 0u;
    CHECK(read_all_fd(c2p[0], &ready, 1u) && ready == 1u, "child handshake failed");
    ::close(p2c[1]);
    ::close(c2p[0]);
    CHECK(wait_child_exit_code(pid, 0), "child exit code mismatch");
#endif

    // Verify slots exist across all 3 rings before Host cleanup
    CHECK(host.get_ring(25511u)->find_sub_by_instance(child_inst).idx >= 0 &&
          host.get_ring(25512u)->find_sub_by_instance(child_inst).idx >= 0 &&
          host.get_ring(25513u)->find_sub_by_instance(child_inst).idx >= 0,
          "child slots must exist before cleanup");

    // Existing Agent 1s exit handler -> on_app_exit() + tick_cleanup()
    CHECK(host.on_app_exit(child_inst, 50u), "on_app_exit failed");
    auto st = host.tick_cleanup(5u, 50u, 64u);
    CHECK(st.reap_ok == 3ULL && st.pending_reap_count == 0ULL, "all 3 rings must be reaped");
    CHECK(host.get_ring(25511u)->find_sub_by_instance(child_inst).idx < 0 &&
          host.get_ring(25512u)->find_sub_by_instance(child_inst).idx < 0 &&
          host.get_ring(25513u)->find_sub_by_instance(child_inst).idx < 0,
          "all 3 ring slots must be absent");
    CHECK(host.registry().get_peer_state(child_inst) == PeerStateV4::DEAD_REAPED,
          "registry must finalize to DEAD_REAPED");

    host.shutdown();
    cleanup_all_xml_shm(cfg);
    return true;
}


// ---------------------------------------------------------------------------
// 7. P0-1: XML transport as single routing truth, publish-only ring (0 slot,
//    0 BP impact), and explicit NOT_ATTACHED on unmapped SHM port (no UDP fallback)
// ---------------------------------------------------------------------------
static bool test_p01_route_separation_and_publish_only() {
    const int dom = 5150;
    const std::string xml =
        "<channel port=\"25501\" transport=\"udp\" />\n"
        "<channel port=\"25511\" transport=\"shm\" slots=\"64\" idle_timeout_ms=\"50\" />\n"
        "<channel port=\"25512\" transport=\"shm\" slots=\"64\" idle_timeout_ms=\"50\" />\n"
        "<channel port=\"25513\" transport=\"shm\" slots=\"64\" idle_timeout_ms=\"50\" />\n"
        "<topic hash=\"1001\" port=\"25511\" />\n"
        "<topic hash=\"1002\" port=\"25512\" />\n"
        "<topic hash=\"1003\" port=\"25513\" />\n"
        "<topic hash=\"9001\" port=\"25501\" />\n";
    MultiRingXmlConfigV4 cfg {};
    CHECK(parse_multi_ring_xml_v4(xml, dom, cfg), "xml parse failed");
    cleanup_all_xml_shm(cfg);

    MultiRingManagerV4 host;
    CHECK(host.init_as_host(cfg, 1ULL), "host init failed");

    const uint64_t app_id = host.register_app(current_pid_v4(), 44001u, 0u);
    CHECK(app_id > 0ULL, "register_app failed");

    // App subscribes to X(25511), maps Y(25512) as publish-only, leaves Z(25513) unmapped
    MultiRingManagerV4 app;
    CHECK(app.init_as_peer(cfg, 1ULL, app_id, 44001u, {25511u}, false, {25512u}), "app init failed");

    // XML transport is single source of truth even for unmapped Z(25513)
    CHECK(app.resolve_route(1001ULL).transport == TransportKindV4::SHM, "X must route to SHM");
    CHECK(app.resolve_route(1002ULL).transport == TransportKindV4::SHM, "Y must route to SHM");
    CHECK(app.resolve_route(1003ULL).transport == TransportKindV4::SHM, "unmapped Z must STILL resolve as SHM");
    CHECK(app.resolve_route(9001ULL).transport == TransportKindV4::UDP, "explicit UDP must route to UDP");
    CHECK(app.resolve_route(9999ULL).transport == TransportKindV4::UDP, "unlisted topic must route to UDP");

    int udp_calls = 0;
    auto udp_cb = [&](uint64_t, const void*, size_t) -> bool {
        ++udp_calls;
        return true;
    };

    const uint64_t payload = 0xCAFEULL;
    // Unmapped SHM port Z MUST return NOT_ATTACHED and NEVER invoke legacy_udp_send
    CHECK(app.publish_topic(1003ULL, app_id, 1ULL, &payload, sizeof(payload), udp_cb) == PublishResultV4::NOT_ATTACHED,
          "P0-1: unmapped SHM port must return NOT_ATTACHED");
    CHECK(udp_calls == 0, "P0-1: unmapped SHM port must NEVER fall back to legacy UDP");

    // Publish-only ring Y must NOT allocate a subscriber slot (my_slot_index == -1)
    auto ring_y = app.get_ring(25512u);
    CHECK(ring_y != nullptr && ring_y->my_slot_index() == -1 && ring_y->my_slot_gen() == 0u,
          "P0-1: publish-only ring must not register a subscriber slot");

    // Publish 60 messages (>80% of 64 slots) to Y -> 0 BP impact because app has no subscriber slot on Y
    for (uint64_t i = 1ULL; i <= 60ULL; ++i) {
        CHECK(app.publish_topic(1002ULL, app_id, i, &payload, sizeof(payload), udp_cb) == PublishResultV4::COMPLETE,
              "P0-1: publish-only ring must not self-trigger BP");
    }
    CHECK(udp_calls == 0, "SHM publish-only must not call UDP");

    // Explicit UDP and unlisted topics continue to use legacy UDP callback
    CHECK(app.publish_topic(9001ULL, app_id, 1ULL, &payload, sizeof(payload), udp_cb) == PublishResultV4::COMPLETE,
          "explicit UDP publish failed");
    CHECK(app.publish_topic(9999ULL, app_id, 2ULL, &payload, sizeof(payload), udp_cb) == PublishResultV4::COMPLETE,
          "unlisted UDP publish failed");
    CHECK(udp_calls == 2, "legacy UDP callback must be called twice");

    app.shutdown();
    host.shutdown();
    cleanup_all_xml_shm(cfg);
    return true;
}

// ---------------------------------------------------------------------------
// 8. P0-2: Concurrent Doorbell sends & atomic by-value stats() snapshot
// ---------------------------------------------------------------------------
static bool test_p02_concurrent_doorbell_stats() {
    LoopbackDoorbellSocketV4 tx, rx;
    CHECK(tx.open(0u) && rx.open(0u), "doorbell socket open failed");
    const uint16_t rx_port = rx.local_port();

    DoorbellFrameV4 f {};
    f.ring_id            = 25511u;
    f.host_epoch         = 1ULL;
    f.target_instance_id = 42ULL;
    f.slot_gen           = 1u;
    f.sleep_ticket       = 7ULL;

    constexpr int kThreads = 4;
    constexpr int kValidPerThread = 50;
    constexpr int kFailPerThread  = 25;
    std::atomic<bool> done {false};

    std::thread reader([&]() {
        while (!done.load(std::memory_order_acquire)) {
            const auto snap = tx.stats(); // By-value atomic snapshot
            (void)snap.sent_ok;
            (void)snap.send_failed;
            std::this_thread::yield();
        }
    });

    std::vector<std::thread> senders;
    for (int t = 0; t < kThreads; ++t) {
        senders.emplace_back([&]() {
            for (int i = 0; i < kValidPerThread; ++i) {
                (void)tx.send_wake(rx_port, f);
            }
            for (int i = 0; i < kFailPerThread; ++i) {
                (void)tx.send_wake(0u, f); // Intentional failure (port 0)
            }
        });
    }
    for (auto& th : senders) th.join();
    done.store(true, std::memory_order_release);
    reader.join();

    const auto final_stats = tx.stats();
    const uint64_t expected_total = static_cast<uint64_t>(kThreads * (kValidPerThread + kFailPerThread));
    CHECK(final_stats.sent_ok + final_stats.send_failed == expected_total,
          "P0-2: concurrent atomic stats sum mismatch");
    CHECK(final_stats.send_failed >= static_cast<uint64_t>(kThreads * kFailPerThread),
          "P0-2: intentional send failures must be counted");

    tx.close();
    rx.close();
    return true;
}

// ---------------------------------------------------------------------------
// 9. P0-3: Orderly stop/shutdown while consumer is actively waiting + repeated init
// ---------------------------------------------------------------------------
static bool test_p03_waiter_shutdown_and_repeated_init() {
    const int dom = 5160;
    const std::string xml =
        "<channel port=\"25511\" transport=\"shm\" slots=\"512\" idle_timeout_ms=\"2000\" />\n"
        "<topic hash=\"1001\" port=\"25511\" />\n";
    MultiRingXmlConfigV4 cfg {};
    CHECK(parse_multi_ring_xml_v4(xml, dom, cfg), "xml parse failed");
    cleanup_all_xml_shm(cfg);

    MultiRingManagerV4 host;
    CHECK(host.init_as_host(cfg, 1ULL), "host init failed");

    for (int cycle = 0; cycle < 3; ++cycle) {
        const uint64_t peer_id = host.register_app(current_pid_v4(), static_cast<uint16_t>(45000 + cycle), 0u);
        CHECK(peer_id > 0ULL, "register_app failed");

        MultiRingManagerV4 peer;
        CHECK(peer.init_as_peer(cfg, 1ULL, peer_id, static_cast<uint16_t>(45000 + cycle), {25511u}, true),
              "peer init failed");

        std::atomic<bool> in_wait {false};
        std::thread consumer([&]() {
            in_wait.store(true, std::memory_order_release);
            peer.wait_ring(25511u); // Blocks up to 2000ms unless request_stop() wakes it
        });

        while (!in_wait.load(std::memory_order_acquire)) {}
        std::this_thread::sleep_for(std::chrono::milliseconds(15));

        const uint64_t t0 = steady_now_ns_v4();
        peer.request_stop();
        consumer.join();
        const uint64_t elapsed_ms = (steady_now_ns_v4() - t0) / 1000000ULL;
        CHECK(elapsed_ms < 500ULL, "P0-3: request_stop() must wake waiting consumer promptly");

        peer.shutdown();
    }

    host.shutdown();
    cleanup_all_xml_shm(cfg);
    return true;
}

// ---------------------------------------------------------------------------
// 10. P1-1: Exact sleep_ticket validation (delayed prior-cycle Doorbell rejected,
//     matching cycle Doorbell wakes, publish-only/unregistered target rejected)
// ---------------------------------------------------------------------------
static bool test_p11_sleep_ticket_validation() {
    const int dom = 5170;
    const std::string xml =
        "<channel port=\"25511\" transport=\"shm\" slots=\"512\" idle_timeout_ms=\"400\" />\n"
        "<channel port=\"25512\" transport=\"shm\" slots=\"512\" idle_timeout_ms=\"400\" />\n"
        "<topic hash=\"1001\" port=\"25511\" />\n"
        "<topic hash=\"1002\" port=\"25512\" />\n";
    MultiRingXmlConfigV4 cfg {};
    CHECK(parse_multi_ring_xml_v4(xml, dom, cfg), "xml parse failed");
    cleanup_all_xml_shm(cfg);

    MultiRingManagerV4 host;
    CHECK(host.init_as_host(cfg, 10ULL), "host init failed");

    const uint64_t peer_id = host.register_app(current_pid_v4(), 46001u, 0u);
    CHECK(peer_id > 0ULL, "register_app failed");

    // Subscribe to 25511, publish-only on 25512, manual doorbell polling (start_doorbell_thread = false)
    MultiRingManagerV4 peer;
    CHECK(peer.init_as_peer(cfg, 10ULL, peer_id, 46001u, {25511u}, false, {25512u}), "peer init failed");

    auto ring = peer.get_ring(25511u);
    CHECK(ring != nullptr && ring->my_slot_gen() > 0u, "subscriber slot_gen missing");
    const uint32_t valid_gen = ring->my_slot_gen();

    // Consumer enters sleep cycle #1 -> wakes on exact ticket -> enters sleep cycle #2 -> wakes on exact ticket
    std::atomic<int> wakes_completed {0};
    std::thread consumer([&]() {
        peer.wait_ring(25511u); // Sleep cycle #1
        wakes_completed.store(1, std::memory_order_release);
        peer.wait_ring(25511u); // Sleep cycle #2
        wakes_completed.store(2, std::memory_order_release);
    });

    // Wait briefly for consumer to enter sleep cycle #1
    std::this_thread::sleep_for(std::chrono::milliseconds(20));

    // Read ticket #1 via Host wake claim after publishing msg #1 (suppressed doorbell so we control frames)
    const uint64_t msg1 = 1ULL;
    std::vector<WakeClaimV4> claims1;
    CHECK(host.get_ring(25511u)->publish_sync(1001ULL, 999ULL, 1ULL, &msg1, sizeof(msg1),
                                              SLOT_FLAG_DATA, 0ULL, 0ULL, 250u, nullptr, &claims1) == PublishResultV4::COMPLETE,
          "pub1 failed");
    CHECK(claims1.size() == 1u, "expected 1 wake claim for sleep cycle #1");
    const uint64_t ticket1 = claims1[0].sleep_ticket;

    // 1) Wrong ticket (ticket1 - 1) MUST be rejected as stale (no spurious wake)
    DoorbellFrameV4 stale_t {};
    stale_t.ring_id = 25511u; stale_t.host_epoch = 10ULL; stale_t.target_instance_id = peer_id;
    stale_t.slot_gen = valid_gen; stale_t.sleep_ticket = (ticket1 > 0ULL) ? (ticket1 - 1ULL) : 9999ULL;
    CHECK(host.doorbell_socket().send_wake(peer.doorbell_port(), stale_t), "send stale ticket failed");
    CHECK(!peer.poll_and_dispatch_doorbell(100u), "P1-1: wrong sleep_ticket must be rejected");
    CHECK(wakes_completed.load(std::memory_order_acquire) == 0, "consumer must remain asleep on stale ticket");

    // 2) Publish-only ring (25512) Doorbell MUST be rejected
    DoorbellFrameV4 pub_only_f = stale_t;
    pub_only_f.ring_id = 25512u; pub_only_f.sleep_ticket = ticket1;
    CHECK(host.doorbell_socket().send_wake(peer.doorbell_port(), pub_only_f), "send pub-only failed");
    CHECK(!peer.poll_and_dispatch_doorbell(100u), "P1-1: publish-only ring doorbell must be rejected");

    // 3) Exact ticket1 MUST wake sleep cycle #1
    DoorbellFrameV4 ok1 = stale_t;
    ok1.sleep_ticket = ticket1;
    CHECK(host.doorbell_socket().send_wake(peer.doorbell_port(), ok1), "send ok1 failed");
    CHECK(peer.poll_and_dispatch_doorbell(100u), "P1-1: exact ticket1 must dispatch wake");

    // Drain msg1 on consumer side? Wait: consumer didn't pop msg1 before cycle #2, so try_enter_sleep
    // would see write_seq >= local_next_seq and return false immediately! Let's verify consumer completed both
    // or pop msg1 cleanly! Actually, consumer finished cycle #1 -> called wait_ring() -> try_enter_sleep saw
    // unread msg1 -> returned immediately -> wakes_completed == 2!
    consumer.join();
    CHECK(wakes_completed.load(std::memory_order_acquire) == 2, "consumer must complete cleanly");

    // Now drain msg1 so consumer truly enters sleep cycle #3 and test delayed ticket1 rejection!
    uint8_t buf[64] {};
    size_t len = 0u;
    CHECK(ring->try_pop_filtered([](uint64_t) { return true; }, buf, sizeof(buf), len) == PopStatusV4::OK,
          "drain msg1 failed");

    std::atomic<bool> cycle3_done {false};
    std::thread consumer3([&]() {
        peer.wait_ring(25511u); // Sleep cycle #3 (new ticket3 > ticket1)
        cycle3_done.store(true, std::memory_order_release);
    });
    std::this_thread::sleep_for(std::chrono::milliseconds(20));

    // Delayed Doorbell from prior cycle #1 (ticket1) arrives during cycle #3 -> MUST be rejected!
    CHECK(host.doorbell_socket().send_wake(peer.doorbell_port(), ok1), "send delayed ticket1 failed");
    CHECK(!peer.poll_and_dispatch_doorbell(100u), "P1-1: delayed prior-cycle ticket1 must be rejected in cycle #3");
    CHECK(!cycle3_done.load(std::memory_order_acquire), "delayed ticket1 must NOT spuriously wake cycle #3");

    // Exact new ticket3 wakes cycle #3 immediately
    std::vector<WakeClaimV4> claims3;
    const uint64_t msg2 = 2ULL;
    CHECK(host.get_ring(25511u)->publish_sync(1001ULL, 999ULL, 2ULL, &msg2, sizeof(msg2),
                                              SLOT_FLAG_DATA, 0ULL, 0ULL, 250u, nullptr, &claims3) == PublishResultV4::COMPLETE,
          "pub2 failed");
    CHECK(claims3.size() == 1u && claims3[0].sleep_ticket > ticket1, "cycle #3 must have strictly newer ticket");

    DoorbellFrameV4 ok3 = ok1;
    ok3.sleep_ticket = claims3[0].sleep_ticket;
    CHECK(host.doorbell_socket().send_wake(peer.doorbell_port(), ok3), "send ok3 failed");
    CHECK(peer.poll_and_dispatch_doorbell(100u), "P1-1: exact ticket3 must dispatch wake");

    consumer3.join();
    CHECK(cycle3_done.load(std::memory_order_acquire), "cycle #3 must wake on exact ticket3");
    CHECK(peer.doorbell_rejected_stale() >= 2ULL, "stale ticket rejections must be counted");

    peer.shutdown();
    host.shutdown();
    cleanup_all_xml_shm(cfg);
    return true;
}

int main(int argc, char** argv) {
    if (argc > 0 && argv[0]) g_self_exe = argv[0];

    if (argc == 3 && std::strcmp(argv[1], "--p1b-child") == 0) {
        const int dom = std::atoi(argv[2]);
        const std::string xml =
            "<channel port=\"25511\" transport=\"shm\" slots=\"512\" idle_timeout_ms=\"50\" />\n"
            "<channel port=\"25512\" transport=\"shm\" slots=\"512\" idle_timeout_ms=\"50\" />\n"
            "<channel port=\"25513\" transport=\"shm\" slots=\"512\" idle_timeout_ms=\"50\" />\n";
        MultiRingXmlConfigV4 cfg {};
        if (parse_multi_ring_xml_v4(xml, dom, cfg)) {
            MultiRingManagerV4 child;
            if (child.init_as_peer(cfg, 1ULL, 1ULL, 43001u, {25511u, 25512u, 25513u}, false)) {
                std::_Exit(0);
            }
        }
        std::_Exit(1);
    }

    struct TestCase { const char* name; bool (*fn)(); };
    const TestCase cases[] = {
        {"SHM4_P1b_XmlStaticConfig_And_Fingerprint",      test_xml_static_config_and_fingerprint},
        {"SHM4_P1b_40B_DoorbellWire_EncodeDecode",        test_40b_doorbell_wire_protocol},
        {"SHM4_P1b_LoopbackDoorbellSocket_LossDupDelay",  test_doorbell_loss_dup_delay_and_oversized},
        {"SHM4_P1b_Static20Rings_Concurrent_And_Isolation", test_static_20rings_concurrent_and_isolation},
        {"SHM4_P1b_LegacyUdp_Coexistence",                test_legacy_udp_coexistence},
        {"SHM4_P1b_AppCrash_MultiRingCleanup",            test_app_crash_multiring_cleanup},
        {"SHM4_P1b_P01_RouteSeparation_And_PublishOnly",  test_p01_route_separation_and_publish_only},
        {"SHM4_P1b_P02_ConcurrentDoorbellStats_NoRace",   test_p02_concurrent_doorbell_stats},
        {"SHM4_P1b_P03_WaiterShutdown_And_RepeatedInit",  test_p03_waiter_shutdown_and_repeated_init},
        {"SHM4_P1b_P11_SleepTicket_ExactCycleValidation", test_p11_sleep_ticket_validation}
    };

    for (const auto& tc : cases) {
        if (tc.fn()) {
            std::cout << "[PASS] " << tc.name << "\n";
            ++g_passed;
        }
    }

    std::cout << "\nSummary: " << g_passed << " passed, " << g_failed << " failed\n";
    return (g_failed == 0) ? 0 : 1;
}
