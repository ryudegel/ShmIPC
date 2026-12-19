#define SHM4_ENABLE_TEST_HOOKS
#include "ShmRingV4.hpp"
#include "PeerRegistryV4.hpp"

#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <iostream>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

#ifdef _WIN32
#include <windows.h>
#else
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

static RingConfigV4 make_cfg(int domain, uint32_t ring_id, uint32_t slots, uint64_t fp = 0x123456789ABCDEF0ULL) {
    RingConfigV4 cfg {};
    cfg.domain_id              = domain;
    cfg.ring_id                = ring_id;
    cfg.slot_count             = slots;
    cfg.hard_watermark_pct     = 80u;
    cfg.stale_grace_ms         = 120u;
    cfg.stale_backlog_min      = 16u;
    cfg.coalesce_us            = 500u;
    cfg.idle_timeout_ms        = 100u;
    cfg.bp_scope               = BpScopeV4::RING_WIDE;
    cfg.xml_config_fingerprint = fp;
    return cfg;
}

// ---------------------------------------------------------------------------
// 1. Variable-capacity SHM4 layout & basic pub/sub across 512/1024/2048/4096
// ---------------------------------------------------------------------------
static bool test_variable_capacity_and_basic_io() {
    const uint32_t sizes[] = {512u, 1024u, 2048u, 4096u};
    for (uint32_t idx = 0u; idx < 4u; ++idx) {
        const uint32_t slots = sizes[idx];
        const int dom = 4300 + static_cast<int>(idx);
        const uint32_t port = 25511u + idx;
        ShmMappingV4::admin_unlink_stale(dom, port);
        auto cfg = make_cfg(dom, port, slots);

        ShmRingV4Bus host;
        CHECK(host.create_as_host(cfg, 1ULL, 100ULL, 40001u, 41001u), "host create failed");

        ShmRingV4Bus sub;
        CHECK(sub.attach_as_peer(cfg, 200ULL, 40002u, 41002u, true, 1ULL), "sub attach failed");

        const char payload[] = "SHM4_V22_REAP_OK";
        uint64_t committed = 0ULL;
        auto pr = host.publish_sync(0xABCDULL, 100ULL, 1ULL, payload, sizeof(payload),
                                    SLOT_FLAG_DATA | SLOT_FLAG_FROM_AGENT_DDS, 42ULL, 77ULL, 250u, &committed);
        CHECK(pr == PublishResultV4::COMPLETE && committed == 1ULL, "publish failed");

        uint8_t buf[MAX_INLINE_PAYLOAD_V4] {};
        size_t len = 0u;
        PopMetaV4 meta {};
        // P0-6: topic_filter is invoked outside mutation_mtx (can safely call ring accessors)
        auto ps = sub.try_pop_filtered([&](uint64_t t) {
            return t == 0xABCDULL && sub.current_write_seq() == 1ULL;
        }, buf, sizeof(buf), len, &meta);
        CHECK(ps == PopStatusV4::OK, "pop failed");
        CHECK(len == sizeof(payload) && std::memcmp(buf, payload, len) == 0, "payload mismatch");
        CHECK(meta.sender_instance_id == 100ULL && meta.source_event_seq == 1ULL &&
              meta.data_version == 42ULL && meta.pk_generation == 77ULL, "meta mismatch");

        (void)sub.retire_and_detach();
        (void)host.retire_and_detach();
        ShmMappingV4::admin_unlink_stale(dom, port);
    }
    return true;
}

// ---------------------------------------------------------------------------
// 2. R14 & R27: Exclusive creation for both Ring & Central PeerRegistry
// ---------------------------------------------------------------------------
static bool test_r14_r27_init_and_registry_collision() {
    const int dom = 4310;
    const uint32_t port = 25521u;
    ShmMappingV4::admin_unlink_stale(dom, port);
    PeerRegistryV4::admin_unlink_stale(dom);
    auto cfg = make_cfg(dom, port, 1024u, fnv1a_64_v4("v5|domain=4310|p=25521,t=shm,s=1024"));

    // Central PeerRegistry duplicate create must fail without unlinking active registry
    PeerRegistryV4 reg_host;
    CHECK(reg_host.create_as_host(dom, 10ULL, false), "reg host create failed");
    PeerRegistryV4 reg_dup;
    CHECK(!reg_dup.create_as_host(dom, 11ULL, false), "duplicate reg create must fail");
    PeerRegistryV4 reg_bad_epoch;
    CHECK(!reg_bad_epoch.attach_as_peer(dom, false, 999ULL), "reg wrong host_epoch must fail");

    ShmRingV4Bus host;
    CHECK(host.create_as_host(cfg, 10ULL, 100ULL, 40010u, 41010u), "host create failed");
    ShmRingV4Bus host_dup;
    CHECK(!host_dup.create_as_host(cfg, 11ULL, 101ULL, 40011u, 41011u), "duplicate ring create must fail");

    ShmRingV4Bus sub_bad_epoch;
    CHECK(!sub_bad_epoch.attach_as_peer(cfg, 200ULL, 40012u, 41012u, true, 999ULL), "wrong host_epoch must fail");

    auto wrong_size = cfg;
    wrong_size.slot_count = 2048u;
    ShmRingV4Bus sub_bad_size;
    CHECK(!sub_bad_size.attach_as_peer(wrong_size, 201ULL, 40012u, 41012u, true, 10ULL), "wrong size must fail");

    auto wrong_fp = cfg;
    wrong_fp.xml_config_fingerprint = fnv1a_64_v4("DIFFERENT");
    ShmRingV4Bus sub_bad_fp;
    CHECK(!sub_bad_fp.attach_as_peer(wrong_fp, 202ULL, 40013u, 41013u, true, 10ULL), "wrong fp must fail");

    host.test_header()->init_state.store(static_cast<uint32_t>(InitStateV4::INITIALIZING), std::memory_order_release);
    ShmRingV4Bus sub_init;
    CHECK(!sub_init.attach_as_peer(cfg, 203ULL, 40014u, 41014u, true, 10ULL), "INITIALIZING attach must fail");
    host.test_header()->init_state.store(static_cast<uint32_t>(InitStateV4::READY), std::memory_order_release);

    (void)host.retire_and_detach();
    reg_host.close();
    ShmMappingV4::admin_unlink_stale(dom, port);
    PeerRegistryV4::admin_unlink_stale(dom);
    return true;
}

// ---------------------------------------------------------------------------
// 3. R01-b/c/d/e/f/h & R19-a: Verified DeadPeerProofV4, PID reuse, UNKNOWN->DEAD,
//    Multi-ring reap, RetryBusy retention, Live STALE never reaped
// ---------------------------------------------------------------------------
static bool test_r01_watchdog_reap_contracts() {
    const int dom = 4320;
    const uint32_t p1 = 25531u;
    const uint32_t p2 = 25532u;
    ShmMappingV4::admin_unlink_stale(dom, p1);
    ShmMappingV4::admin_unlink_stale(dom, p2);
    PeerRegistryV4::admin_unlink_stale(dom);

    auto cfg1 = make_cfg(dom, p1, 512u);
    auto cfg2 = make_cfg(dom, p2, 512u);

    PeerRegistryV4 reg;
    CHECK(reg.create_as_host(dom, 1ULL, false), "reg create failed");

    ShmRingV4Bus ring1, ring2;
    CHECK(ring1.create_as_host(cfg1, 1ULL, 0ULL, 0u, 0u), "ring1 create failed");
    CHECK(ring2.create_as_host(cfg2, 1ULL, 0ULL, 0u, 0u), "ring2 create failed");

    // Mock OS status map keyed by instance_id to deterministically test PID reuse & UNKNOWN->DEAD
    std::unordered_map<uint64_t, OsProcessStatusV4> mock_status;
    HostWatchdogV4 wd(reg, [&](const LocalOsProcessIdentityV4&, uint64_t iid) -> OsProcessStatusV4 {
        auto it = mock_status.find(iid);
        return (it != mock_status.end()) ? it->second : OsProcessStatusV4::ALIVE;
    });
    wd.track_ring(&ring1);
    wd.track_ring(&ring2);

    // R01-b: Unverified default DeadPeerProofV4 MUST be rejected
    DeadPeerProofV4 fake_proof;
    CHECK(ring1.reap_dead_instance(fake_proof) == ReapResultV4::StaleIdentity,
          "R01-b: unverified DeadPeerProofV4 must be rejected");

    // Register peer A (PID 1234, joined BOTH ring1 and ring2) and peer B (reused PID 1234, ring1)
    const uint64_t instA = wd.register_peer(1234u, 40021u, 41021u, {p1, p2});
    const uint64_t instB = wd.register_peer(1234u, 40022u, 41022u, {p1});
    CHECK(instA > 0ULL && instB > instA, "register_peer failed");

    ShmRingV4Bus subA1, subA2, subB1;
    CHECK(subA1.attach_as_peer(cfg1, instA, 40021u, 41021u, true, 1ULL), "subA1 attach failed");
    CHECK(subA2.attach_as_peer(cfg2, instA, 40021u, 41021u, true, 1ULL), "subA2 attach failed");
    CHECK(subB1.attach_as_peer(cfg1, instB, 40022u, 41022u, true, 1ULL), "subB1 attach failed");

    // R01-d: Peer A becomes UNKNOWN -> sweep must NOT reap, must keep tracking
    mock_status[instA] = OsProcessStatusV4::UNKNOWN;
    mock_status[instB] = OsProcessStatusV4::ALIVE;
    auto st1 = wd.sweep_once(50u);
    CHECK(st1.unknown_count == 1ULL && st1.reap_ok == 0ULL, "R01-d: UNKNOWN must not be reaped");
    CHECK(reg.get_peer_state(instA) == PeerStateV4::UNKNOWN, "peer A should be UNKNOWN");
    CHECK(ring1.find_sub_by_instance(instA).idx >= 0, "peer A slot must remain intact during UNKNOWN");

    // R01-f: Peer A becomes DEAD, but ring2 mutation_mtx is held -> RetryBusy retains DEAD_PENDING_REAP!
    mock_status[instA] = OsProcessStatusV4::DEAD;
    std::atomic<bool> lock_ready {false};
    std::thread blocker([&]() {
        lock_ready.store(true, std::memory_order_release);
        (void)ring2.test_hold_mutation_lock_for_ms(120u);
    });
    while (!lock_ready.load(std::memory_order_acquire)) {}
    std::this_thread::sleep_for(std::chrono::milliseconds(15));

    auto st2 = wd.sweep_once(10u); // Short timeout -> ring1 reaped, ring2 RetryBusy
    blocker.join();
    CHECK(st2.reap_retry_busy >= 1ULL && st2.pending_reap_count == 1ULL,
          "R01-f: RetryBusy must retain peer A in pending reap set");
    CHECK(reg.get_peer_state(instA) == PeerStateV4::DEAD_PENDING_REAP,
          "R01-f: peer A must remain DEAD_PENDING_REAP until all rings complete");

    // R01-e & R01-c: Next sweep completes ring2 reap & finalizes DEAD_REAPED; peer B (same PID 1234) untouched!
    auto st3 = wd.sweep_once(100u);
    CHECK(st3.pending_reap_count == 0ULL, "R01-e: all rings should now be reaped");
    CHECK(reg.get_peer_state(instA) == PeerStateV4::DEAD_REAPED, "R01-e: peer A finalized to DEAD_REAPED");
    CHECK(ring1.find_sub_by_instance(instA).idx < 0 && ring2.find_sub_by_instance(instA).idx < 0,
          "R01-e: peer A removed from both rings");
    CHECK(ring1.find_sub_by_instance(instB).idx >= 0 && reg.get_peer_state(instB) == PeerStateV4::ALIVE,
          "R01-c: live peer B sharing PID 1234 must NOT be reaped");

    // R19-a: Retry exhaustion t -> t+1 on live peer B
    CHECK(subB1.try_enter_sleep(), "subB1 sleep failed");
    std::vector<WakeClaimV4> claims;
    const uint64_t val = 777ULL;
    CHECK(ring1.publish_sync(1ULL, 999ULL, 1ULL, &val, sizeof(val),
                             SLOT_FLAG_DATA, 0ULL, 0ULL, 250u, nullptr, &claims) == PublishResultV4::COMPLETE,
          "publish failed");
    CHECK(claims.size() == 1u && claims[0].instance_id == instB, "expected wake claim for instB");
    const uint64_t t1 = claims[0].sleep_ticket;
    CHECK(ring1.restore_sleep_on_retry_exhausted(claims[0].slot_idx, t1), "restore failed");
    const auto claim2 = ring1.try_claim_wake(ring1.find_sub_by_instance(instB));
    CHECK(claim2.claimed && claim2.sleep_ticket == t1 + 1ULL, "claim2 must get t1+1");
    CHECK(!ring1.restore_sleep_on_retry_exhausted(claims[0].slot_idx, t1), "old t1 restore must fail");

    subB1.leave_sleep();
    (void)subB1.retire_and_detach();
    (void)subA1.retire_and_detach();
    (void)subA2.retire_and_detach();
    (void)ring1.retire_and_detach();
    (void)ring2.retire_and_detach();
    reg.close();
    ShmMappingV4::admin_unlink_stale(dom, p1);
    ShmMappingV4::admin_unlink_stale(dom, p2);
    PeerRegistryV4::admin_unlink_stale(dom);
    return true;
}

// ---------------------------------------------------------------------------
// 4. R23-a/b/c & R01-h: Linearized registration (0 overrun) + Live STALE
//    isolated from BP but NEVER physically reaped by watchdog
// ---------------------------------------------------------------------------
static bool test_r23_and_r01h_linearized_bp_and_stale() {
    const int dom = 4330;
    const uint32_t port = 25541u;
    ShmMappingV4::admin_unlink_stale(dom, port);
    PeerRegistryV4::admin_unlink_stale(dom);
    auto cfg = make_cfg(dom, port, 64u);
    cfg.stale_grace_ms = 80u;
    cfg.stale_backlog_min = 16u;

    PeerRegistryV4 reg;
    CHECK(reg.create_as_host(dom, 1ULL, false), "reg create failed");
    ShmRingV4Bus host;
    CHECK(host.create_as_host(cfg, 1ULL, 100ULL, 40030u, 41030u), "host create failed");

    HostWatchdogV4 wd(reg);
    wd.track_ring(&host);
    const uint64_t joiner_id = wd.register_peer(current_pid_v4(), 40031u, 41031u, {port});
    CHECK(joiner_id > 0ULL, "register_peer failed");

    std::thread pub_thr([&]() {
        uint64_t v = 0ULL;
        for (uint32_t i = 1u; i <= 80u; ++i) {
            v = i;
            (void)host.publish_sync(1ULL, 100ULL, i, &v, sizeof(v), SLOT_FLAG_DATA, 0ULL, 0ULL, 5000u);
        }
    });

    ShmRingV4Bus joiner;
    CHECK(joiner.attach_as_peer(cfg, joiner_id, 40031u, 41031u, true, 1ULL), "joiner attach failed");
    pub_thr.join();

    uint8_t buf[64] {};
    size_t len = 0u;
    OverrunInfoV4 ov {};
    while (true) {
        auto ps = joiner.try_pop_filtered([](uint64_t) { return true; }, buf, sizeof(buf), len, nullptr, &ov);
        CHECK(ps != PopStatusV4::OVERRUN_LAPPED, "R23-a: new joiner must not overrun");
        if (ps == PopStatusV4::EMPTY) break;
    }

    // Trigger BP then STALE isolation
    CHECK(joiner.try_enter_sleep(), "joiner sleep failed");
    uint64_t v = 1000ULL;
    bool hit_bp = false;
    for (uint32_t i = 0u; i < 64u; ++i) {
        ++v;
        if (host.publish_sync(1ULL, 100ULL, v, &v, sizeof(v)) == PublishResultV4::REJECTED_BACKPRESSURE) {
            hit_bp = true;
            break;
        }
    }
    CHECK(hit_bp, "sleeping peer with backlog must trigger BP");

    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    for (uint32_t i = 0u; i < 90u; ++i) {
        ++v;
        CHECK(host.publish_sync(1ULL, 100ULL, v, &v, sizeof(v)) == PublishResultV4::COMPLETE,
              "publish after STALE isolation must succeed");
    }

    // R01-h: Watchdog sweep MUST NOT reap live STALE peer
    auto wst = wd.sweep_once(50u);
    CHECK(wst.reap_ok == 0ULL && host.find_sub_by_instance(joiner_id).idx >= 0,
          "R01-h: live STALE peer must NEVER be physically reaped");

    joiner.leave_sleep();
    CHECK(joiner.try_pop_filtered([](uint64_t) { return true; }, buf, sizeof(buf), len, nullptr, &ov) == PopStatusV4::OVERRUN_LAPPED,
          "stale consumer must observe explicit OVERRUN_LAPPED");

    (void)joiner.retire_and_detach();
    (void)host.retire_and_detach();
    reg.close();
    ShmMappingV4::admin_unlink_stale(dom, port);
    PeerRegistryV4::admin_unlink_stale(dom);
    return true;
}

// ---------------------------------------------------------------------------
// 5. R01-a & R21-a/b/c/d/W: Real child process crash (Linux fork / Windows CreateProcess)
// ---------------------------------------------------------------------------
static bool spawn_crash_child(int domain, uint32_t port, const char* mode, int stage) {
#ifdef _WIN32
    std::string cmd = "\"" + g_self_exe + "\" --child-crash " + std::to_string(domain) + " " +
                      std::to_string(port) + " " + mode + " " + std::to_string(stage);
    STARTUPINFOA si {};
    si.cb = sizeof(si);
    PROCESS_INFORMATION pi {};
    std::vector<char> mutable_cmd(cmd.begin(), cmd.end());
    mutable_cmd.push_back('\0');
    if (!::CreateProcessA(nullptr, mutable_cmd.data(), nullptr, nullptr, FALSE, 0, nullptr, nullptr, &si, &pi)) {
        return false;
    }
    ::WaitForSingleObject(pi.hProcess, 10000);
    ::CloseHandle(pi.hThread);
    ::CloseHandle(pi.hProcess);
    return true;
#else
    (void)g_self_exe;
    auto cfg = make_cfg(domain, port, 512u);
    pid_t pid = ::fork();
    if (pid < 0) return false;
    if (pid == 0) {
        ShmRingV4Bus child;
        if (child.attach_as_peer(cfg, 0ULL, 0u, 0u, false, 1ULL)) {
            if (std::strcmp(mode, "writer") == 0) {
                const char data[64] = "REAL_OWNER_DEATH_DATA_0123456789";
                child.test_crash_holding_writer_tx(stage, 1ULL, 300ULL, data, sizeof(data));
            } else {
                child.test_crash_holding_registry_register(555ULL, stage);
            }
        }
        std::_Exit(1);
    }
    int status = 0;
    ::waitpid(pid, &status, 0);
    return true;
#endif
}

static bool test_r21_real_owner_death_cross_platform() {
    const int dom = 4340;
    const uint32_t port = 25551u;
    ShmMappingV4::admin_unlink_stale(dom, port);
    PeerRegistryV4::admin_unlink_stale(dom);
    auto cfg = make_cfg(dom, port, 512u);

    PeerRegistryV4 reg;
    CHECK(reg.create_as_host(dom, 1ULL, false), "reg create failed");
    ShmRingV4Bus host;
    CHECK(host.create_as_host(cfg, 1ULL, 100ULL, 40040u, 41040u), "host create failed");
    ShmRingV4Bus sub;
    CHECK(sub.attach_as_peer(cfg, 200ULL, 40041u, 41041u, true, 1ULL), "sub attach failed");

    const char data[64] = "REAL_OWNER_DEATH_DATA_0123456789";

    // Stages 1..4: pre-commit real process crash -> EOWNERDEAD (Linux) / WAIT_ABANDONED (Windows)
    for (int stage = 1; stage <= 4; ++stage) {
        const uint64_t before_seq = host.current_write_seq();
        const uint64_t before_od  = host.owner_dead_observed();
        CHECK(spawn_crash_child(dom, port, "writer", stage), "spawn crash child failed");

        uint64_t committed = 0ULL;
        auto pr = host.publish_sync(1ULL, 100ULL, static_cast<uint64_t>(stage), data, sizeof(data),
                                    SLOT_FLAG_DATA, 0ULL, 0ULL, 2000u, &committed);
        CHECK(pr == PublishResultV4::COMPLETE, "parent publish after owner-death failed");
        CHECK(host.owner_dead_observed() == before_od + 1ULL, "must observe real OS owner-death");
        CHECK(committed == before_seq + 1ULL, "uncommitted crashed seq must be overwritten");

        uint8_t buf[128] {};
        size_t len = 0u;
        CHECK(sub.try_pop_filtered([](uint64_t) { return true; }, buf, sizeof(buf), len) == PopStatusV4::OK,
              "consumer must read clean post-recovery record");
    }

    // Stage 5: post-commit crash -> committed record persists
    {
        const uint64_t before_seq = host.current_write_seq();
        CHECK(spawn_crash_child(dom, port, "writer", 5), "spawn stage 5 failed");
        uint8_t buf[128] {};
        size_t len = 0u;
        CHECK(sub.try_pop_filtered([](uint64_t) { return true; }, buf, sizeof(buf), len) == PopStatusV4::OK,
              "post-commit crashed record must remain readable");
        CHECK(host.current_write_seq() == before_seq + 1ULL, "committed seq must persist");
    }

    // R21-c: Registry REGISTER crash right after ACTIVE_AWAKE, before membership_epoch
    {
        const uint64_t ep_before = host.membership_epoch();
        CHECK(spawn_crash_child(dom, port, "registry", 2), "spawn registry crash failed");
        CHECK(host.publish_sync(1ULL, 100ULL, 99ULL, data, sizeof(data),
                                SLOT_FLAG_DATA, 0ULL, 0ULL, 2000u) == PublishResultV4::COMPLETE,
              "publish after registry owner-death failed");
        CHECK(host.membership_epoch() == ep_before + 1ULL, "idempotent registry recovery must complete target_epoch");
    }

    // Stage 6: Corrupted journal -> persistent RING_POISONED
    {
        CHECK(spawn_crash_child(dom, port, "writer", 6), "spawn stage 6 failed");
        CHECK(host.publish_sync(1ULL, 100ULL, 100ULL, data, sizeof(data),
                                SLOT_FLAG_DATA, 0ULL, 0ULL, 2000u) == PublishResultV4::RING_POISONED,
              "corrupted journal must poison ring");
        CHECK(host.is_poisoned(), "ring must remain persistently poisoned");
        CHECK(host.publish_sync(1ULL, 100ULL, 101ULL, data, sizeof(data),
                                SLOT_FLAG_DATA, 0ULL, 0ULL, 2000u) == PublishResultV4::RING_POISONED,
              "no commits allowed after RING_POISONED");
    }

    (void)sub.retire_and_detach();
    (void)host.retire_and_detach();
    reg.close();
    ShmMappingV4::admin_unlink_stale(dom, port);
    PeerRegistryV4::admin_unlink_stale(dom);
    return true;
}

// ---------------------------------------------------------------------------
// 6. R17-a / R26-a / R26-b: GatePin, double retire, self-callback DEFERRED
// ---------------------------------------------------------------------------
static bool test_r17a_r26_gate_and_retire() {
    const int dom = 4350;
    const uint32_t port = 25561u;
    ShmMappingV4::admin_unlink_stale(dom, port);
    auto cfg = make_cfg(dom, port, 512u);

    {
        ShmRingV4Bus host;
        CHECK(host.create_as_host(cfg, 1ULL, 100ULL, 40050u, 41050u), "host create failed");
        CHECK(host.test_self_callback_retire() == RetireStatusV4::DEFERRED, "self-callback must return DEFERRED");
        CHECK(host.retire_and_detach() == RetireStatusV4::ALREADY_RETIRED, "second retire must return ALREADY_RETIRED");
        host.complete_deferred_retire();
        CHECK(!host.is_attached(), "complete_deferred_retire must unmap");
        ShmMappingV4::admin_unlink_stale(dom, port);
    }

    {
        ShmRingV4Bus host;
        CHECK(host.create_as_host(cfg, 1ULL, 100ULL, 40050u, 41050u), "host create failed");
        std::atomic<bool> start {false};
        std::thread pub_thr([&]() {
            while (!start.load(std::memory_order_acquire)) {}
            uint64_t v = 1ULL;
            for (uint32_t i = 0u; i < 10000u; ++i) {
                auto r = host.publish_sync(1ULL, 100ULL, i + 1ULL, &v, sizeof(v));
                if (r == PublishResultV4::RETIRING || r == PublishResultV4::NOT_ATTACHED) break;
            }
        });
        std::atomic<int> completed_cnt {0};
        std::thread r1([&]() {
            while (!start.load(std::memory_order_acquire)) {}
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
            if (host.retire_and_detach() == RetireStatusV4::COMPLETED) completed_cnt.fetch_add(1);
        });
        std::thread r2([&]() {
            while (!start.load(std::memory_order_acquire)) {}
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
            if (host.retire_and_detach() == RetireStatusV4::COMPLETED) completed_cnt.fetch_add(1);
        });

        start.store(true, std::memory_order_release);
        pub_thr.join();
        r1.join();
        r2.join();
        CHECK(completed_cnt.load() == 1, "exactly one concurrent retire must claim ownership");
        ShmMappingV4::admin_unlink_stale(dom, port);
    }
    return true;
}

int main(int argc, char** argv) {
    if (argc > 0 && argv[0]) g_self_exe = argv[0];

    // Child crash worker mode (used by Windows CreateProcess for real WAIT_ABANDONED tests)
    if (argc == 6 && std::strcmp(argv[1], "--child-crash") == 0) {
        const int dom = std::atoi(argv[2]);
        const uint32_t port = static_cast<uint32_t>(std::strtoul(argv[3], nullptr, 10));
        const char* mode = argv[4];
        const int stage = std::atoi(argv[5]);
        auto cfg = make_cfg(dom, port, 512u);
        ShmRingV4Bus child;
        if (child.attach_as_peer(cfg, 0ULL, 0u, 0u, false, 1ULL)) {
            if (std::strcmp(mode, "writer") == 0) {
                const char data[64] = "REAL_OWNER_DEATH_DATA_0123456789";
                child.test_crash_holding_writer_tx(stage, 1ULL, 300ULL, data, sizeof(data));
            } else {
                child.test_crash_holding_registry_register(555ULL, stage);
            }
        }
        return 1;
    }

    struct TestCase { const char* name; bool (*fn)(); };
    const TestCase cases[] = {
        {"SHM4_VariableCapacity_BasicIO",            test_variable_capacity_and_basic_io},
        {"SHM4_R14_R27_InitAndRegistryCollision",    test_r14_r27_init_and_registry_collision},
        {"SHM4_R01_WatchdogReap_And_R19a",           test_r01_watchdog_reap_contracts},
        {"SHM4_R23_R01h_LinearizedBP_And_Stale",     test_r23_and_r01h_linearized_bp_and_stale},
        {"SHM4_R21_RealOwnerDeath_CrossPlatform",    test_r21_real_owner_death_cross_platform},
        {"SHM4_R17a_R26_GateAndRetire",              test_r17a_r26_gate_and_retire}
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
