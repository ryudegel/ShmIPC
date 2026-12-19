#define SHM4_ENABLE_TEST_HOOKS
#include "ShmRingV4.hpp"
#include "PeerRegistryV4.hpp"

#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstring>
#include <iostream>
#include <string>
#include <thread>
#include <vector>

#ifndef _WIN32
#include <sys/wait.h>
#include <unistd.h>
#endif

using namespace shm_ipc_v4;

static int g_passed = 0;
static int g_failed = 0;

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
        const int dom = 4200 + static_cast<int>(idx);
        const uint32_t port = 25511u + idx;
        ShmMappingV4::admin_unlink_stale(dom, port);
        auto cfg = make_cfg(dom, port, slots);

        ShmRingV4Bus host;
        CHECK(host.create_as_host(cfg, 1ULL, 100ULL, 40001u, 41001u), "host create failed");

        ShmRingV4Bus sub;
        CHECK(sub.attach_as_peer(cfg, 200ULL, 40002u, 41002u, true, 1ULL), "sub attach failed");

        const char payload[] = "SHM4_V22_PAYLOAD_OK";
        uint64_t committed = 0ULL;
        auto pr = host.publish_sync(0xABCDULL, 100ULL, 1ULL, payload, sizeof(payload),
                                    SLOT_FLAG_DATA | SLOT_FLAG_FROM_AGENT_DDS, 42ULL, 77ULL, 250u, &committed);
        CHECK(pr == PublishResultV4::COMPLETE && committed == 1ULL, "publish failed");

        uint8_t buf[MAX_INLINE_PAYLOAD_V4] {};
        size_t len = 0u;
        PopMetaV4 meta {};
        auto ps = sub.try_pop_filtered([](uint64_t t) { return t == 0xABCDULL; }, buf, sizeof(buf), len, &meta);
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
// 2. R14 & R27-a: Exclusive creation (no silent unlink), host_epoch, size,
//    XML fingerprint mismatch, and INITIALIZING rejection
// ---------------------------------------------------------------------------
static bool test_r14_r27a_init_and_validation() {
    const int dom = 4210;
    const uint32_t port = 25521u;
    ShmMappingV4::admin_unlink_stale(dom, port);
    auto cfg = make_cfg(dom, port, 1024u, fnv1a_64_v4("v5|domain=4210|p=25521,t=shm,s=1024"));

    ShmRingV4Bus host;
    CHECK(host.create_as_host(cfg, 10ULL, 100ULL, 40010u, 41010u), "host create failed");

    // R27-a: Duplicate create MUST fail without unlinking active mapping
    ShmRingV4Bus host_dup;
    CHECK(!host_dup.create_as_host(cfg, 11ULL, 101ULL, 40011u, 41011u),
          "duplicate exclusive create must fail");

    // Wrong host_epoch must be rejected
    ShmRingV4Bus sub_bad_epoch;
    CHECK(!sub_bad_epoch.attach_as_peer(cfg, 200ULL, 40012u, 41012u, true, 999ULL),
          "host_epoch mismatch attach must fail");

    // Size mismatch must fail
    auto wrong_size = cfg;
    wrong_size.slot_count = 2048u;
    ShmRingV4Bus sub_bad_size;
    CHECK(!sub_bad_size.attach_as_peer(wrong_size, 201ULL, 40012u, 41012u, true, 10ULL),
          "size mismatch attach must fail");

    // XML fingerprint mismatch must fail
    auto wrong_fp = cfg;
    wrong_fp.xml_config_fingerprint = fnv1a_64_v4("DIFFERENT");
    ShmRingV4Bus sub_bad_fp;
    CHECK(!sub_bad_fp.attach_as_peer(wrong_fp, 202ULL, 40013u, 41013u, true, 10ULL),
          "fingerprint mismatch attach must fail");

    // INITIALIZING incomplete state rejected
    host.header()->init_state.store(static_cast<uint32_t>(InitStateV4::INITIALIZING), std::memory_order_release);
    ShmRingV4Bus sub_init;
    CHECK(!sub_init.attach_as_peer(cfg, 203ULL, 40014u, 41014u, true, 10ULL),
          "attach during INITIALIZING must fail");
    host.header()->init_state.store(static_cast<uint32_t>(InitStateV4::READY), std::memory_order_release);

    (void)host.retire_and_detach();
    ShmMappingV4::admin_unlink_stale(dom, port);
    return true;
}

// ---------------------------------------------------------------------------
// 3. R01, R05, R19-a: Direct scan seq_cst wake claim, retry exhaustion t->t+1,
//    delayed old failure handler cannot corrupt new claim
// ---------------------------------------------------------------------------
static bool test_r01_r05_r19a_sleep_ticket_and_retry() {
    const int dom = 4220;
    const uint32_t port = 25531u;
    ShmMappingV4::admin_unlink_stale(dom, port);
    auto cfg = make_cfg(dom, port, 512u);

    ShmRingV4Bus host;
    CHECK(host.create_as_host(cfg, 1ULL, 100ULL, 40020u, 41020u), "host create failed");

    ShmRingV4Bus sub1;
    CHECK(sub1.attach_as_peer(cfg, 201ULL, 40021u, 41021u, true, 1ULL), "sub1 attach failed");
    CHECK(sub1.try_enter_sleep(), "sub1 sleep entry failed");
    const SubSlotRefV4 old_ref = host.find_sub_by_instance(201ULL);
    CHECK(old_ref.idx >= 0, "sub1 ref not found");

    // Reap without kernel proof must fail; reap with REG_PROOF_DEAD_KERNEL succeeds
    CHECK(!host.reap_dead_instance(201ULL, 0u), "reap without proof must fail");
    CHECK(host.reap_dead_instance(201ULL, REG_PROOF_DEAD_KERNEL), "reap with proof failed");

    // Slot reuse ABA: old_ref cannot claim wake on new instance
    ShmRingV4Bus sub2;
    CHECK(sub2.attach_as_peer(cfg, 202ULL, 40021u, 41021u, true, 1ULL), "sub2 attach failed");
    CHECK(sub2.try_enter_sleep(), "sub2 sleep entry failed");
    CHECK(!host.try_claim_wake(old_ref).claimed, "stale ref must not claim wake");

    // R19-a: Claim #1 (t1) -> retry exhausted -> restore_sleep advances ticket to t1+1 ->
    // Claim #2 gets t1+1 -> delayed old failure handler with t1 MUST FAIL
    const SubSlotRefV4 ref2 = host.find_sub_by_instance(202ULL);
    std::vector<WakeClaimV4> claims;
    const uint64_t val = 12345ULL;
    CHECK(host.publish_sync(1ULL, 100ULL, 1ULL, &val, sizeof(val),
                            SLOT_FLAG_DATA, 0ULL, 0ULL, 250u, nullptr, &claims) == PublishResultV4::COMPLETE,
          "publish with wake claims failed");
    CHECK(claims.size() == 1u && claims[0].instance_id == 202ULL, "expected 1 wake claim for sub2");
    const uint64_t t1 = claims[0].sleep_ticket;

    CHECK(host.restore_sleep_on_retry_exhausted(claims[0].slot_idx, t1), "retry exhaustion restore failed");
    const auto claim2 = host.try_claim_wake(ref2);
    CHECK(claim2.claimed && claim2.sleep_ticket == t1 + 1ULL, "claim2 must observe incremented ticket t1+1");

    // Delayed old handler with t1 must NOT touch claim2 (t1+1)
    CHECK(!host.restore_sleep_on_retry_exhausted(claims[0].slot_idx, t1),
          "delayed t1 restore must not corrupt claim2");

    sub2.leave_sleep();
    (void)sub2.retire_and_detach();
    (void)sub1.retire_and_detach();
    (void)host.retire_and_detach();
    ShmMappingV4::admin_unlink_stale(dom, port);
    return true;
}

// ---------------------------------------------------------------------------
// 4. R23-a & R23-c: Registration linearized with 80 concurrent publishes
//    (0 overrun on new joiner) + STALE isolation & conservative pop 0 race
// ---------------------------------------------------------------------------
static bool test_r23_linearized_registration_and_bp() {
    const int dom = 4230;
    const uint32_t port = 25541u;
    ShmMappingV4::admin_unlink_stale(dom, port);
    auto cfg = make_cfg(dom, port, 64u); // 80% = 51 slots
    cfg.stale_grace_ms = 80u;
    cfg.stale_backlog_min = 16u;

    ShmRingV4Bus host;
    CHECK(host.create_as_host(cfg, 1ULL, 100ULL, 40030u, 41030u), "host create failed");

    // R23-a: Concurrent publisher pushing 80 messages while new subscriber joins
    std::atomic<bool> stop_pub {false};
    std::atomic<uint64_t> published {0ULL};
    std::thread pub_thr([&]() {
        uint64_t v = 0ULL;
        for (uint32_t i = 1u; i <= 80u && !stop_pub.load(std::memory_order_relaxed); ++i) {
            v = i;
            auto r = host.publish_sync(1ULL, 100ULL, i, &v, sizeof(v), SLOT_FLAG_DATA, 0ULL, 0ULL, 5000u);
            if (r == PublishResultV4::COMPLETE) {
                published.fetch_add(1ULL, std::memory_order_release);
            }
        }
    });

    ShmRingV4Bus joiner;
    CHECK(joiner.attach_as_peer(cfg, 200ULL, 40031u, 41031u, true, 1ULL), "joiner attach failed");
    pub_thr.join();

    // Joiner MUST NOT experience overrun on messages published after its linearized join point
    uint8_t buf[64] {};
    size_t len = 0u;
    OverrunInfoV4 ov {};
    while (true) {
        auto ps = joiner.try_pop_filtered([](uint64_t) { return true; }, buf, sizeof(buf), len, nullptr, &ov);
        CHECK(ps != PopStatusV4::OVERRUN_LAPPED, "R23-a: new joiner must NOT suffer overrun after linearized registration");
        if (ps == PopStatusV4::EMPTY) break;
    }

    // R23-b/c: Sleeping peer protected by RingWide BP -> then STALE isolated -> explicit gap
    CHECK(joiner.try_enter_sleep(), "joiner sleep failed");
    uint64_t v = 1000ULL;
    uint32_t bp_rejected = 0u;
    for (uint32_t i = 0u; i < 64u; ++i) {
        ++v;
        auto r = host.publish_sync(1ULL, 100ULL, v, &v, sizeof(v));
        if (r == PublishResultV4::REJECTED_BACKPRESSURE) {
            ++bp_rejected;
            break;
        }
    }
    CHECK(bp_rejected > 0u, "sleeping peer with backlog must trigger RingWide BP");

    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    for (uint32_t i = 0u; i < 90u; ++i) {
        ++v;
        CHECK(host.publish_sync(1ULL, 100ULL, v, &v, sizeof(v)) == PublishResultV4::COMPLETE,
              "publish after stale isolation must succeed");
    }

    joiner.leave_sleep();
    auto ps_ov = joiner.try_pop_filtered([](uint64_t) { return true; }, buf, sizeof(buf), len, nullptr, &ov);
    CHECK(ps_ov == PopStatusV4::OVERRUN_LAPPED && ov.skipped_count > 0ULL,
          "stale consumer must observe explicit OVERRUN_LAPPED gap");

    (void)joiner.retire_and_detach();
    (void)host.retire_and_detach();
    ShmMappingV4::admin_unlink_stale(dom, port);
    return true;
}

// ---------------------------------------------------------------------------
// 5. R21-a/b/c/d: REAL fork() + _Exit(99) OS EOWNERDEAD / ENOTRECOVERABLE
//    recovery for Writer TX & Registry TX (Linux multi-process proof)
// ---------------------------------------------------------------------------
#ifndef _WIN32
static bool test_r21_real_owner_death_linux() {
    const int dom = 4240;
    const uint32_t port = 25551u;
    ShmMappingV4::admin_unlink_stale(dom, port);
    auto cfg = make_cfg(dom, port, 512u);

    ShmRingV4Bus host;
    CHECK(host.create_as_host(cfg, 1ULL, 100ULL, 40040u, 41040u), "host create failed");
    ShmRingV4Bus sub;
    CHECK(sub.attach_as_peer(cfg, 200ULL, 40041u, 41041u, true, 1ULL), "sub attach failed");

    const char data[64] = "REAL_OWNER_DEATH_DATA_0123456789";

    // R21-a: Real child process crashes holding mutation_mtx at stages 1..4 (pre-commit)
    for (int stage = 1; stage <= 4; ++stage) {
        const uint64_t before_seq = host.current_write_seq();
        const uint64_t before_od  = host.owner_dead_observed();
        pid_t pid = ::fork();
        CHECK(pid >= 0, "fork failed");
        if (pid == 0) {
            ShmRingV4Bus child;
            if (child.attach_as_peer(cfg, 0ULL, 0u, 0u, false, 1ULL)) {
                child.test_crash_holding_writer_tx(stage, 1ULL, 300ULL, data, sizeof(data));
            }
            std::_Exit(1);
        }
        int status = 0;
        ::waitpid(pid, &status, 0);

        // Parent acquires mutation_mtx -> MUST observe real OS EOWNERDEAD & recover cleanly
        uint64_t committed = 0ULL;
        auto pr = host.publish_sync(1ULL, 100ULL, static_cast<uint64_t>(stage), data, sizeof(data),
                                    SLOT_FLAG_DATA, 0ULL, 0ULL, 2000u, &committed);
        CHECK(pr == PublishResultV4::COMPLETE, "parent publish after EOWNERDEAD failed");
        CHECK(host.owner_dead_observed() == before_od + 1ULL, "must observe real EOWNERDEAD");
        CHECK(committed == before_seq + 1ULL, "uncommitted crashed seq must be cleanly overwritten");

        uint8_t buf[128] {};
        size_t len = 0u;
        CHECK(sub.try_pop_filtered([](uint64_t) { return true; }, buf, sizeof(buf), len) == PopStatusV4::OK,
              "consumer must read clean post-recovery record");
        CHECK(len == sizeof(data) && std::memcmp(buf, data, len) == 0, "payload mismatch");
    }

    // R21-a Stage 5: Child crashes AFTER write_seq commit, BEFORE journal clear -> record MUST persist
    {
        const uint64_t before_seq = host.current_write_seq();
        pid_t pid = ::fork();
        CHECK(pid >= 0, "fork failed");
        if (pid == 0) {
            ShmRingV4Bus child;
            if (child.attach_as_peer(cfg, 0ULL, 0u, 0u, false, 1ULL)) {
                child.test_crash_holding_writer_tx(5, 1ULL, 300ULL, data, sizeof(data));
            }
            std::_Exit(1);
        }
        int status = 0;
        ::waitpid(pid, &status, 0);

        uint8_t buf[128] {};
        size_t len = 0u;
        CHECK(sub.try_pop_filtered([](uint64_t) { return true; }, buf, sizeof(buf), len) == PopStatusV4::OK,
              "post-commit crashed record must remain readable after EOWNERDEAD recovery");
        CHECK(host.current_write_seq() == before_seq + 1ULL, "committed seq must persist");
    }

    // R21-c: Child crashes during REGISTER right after ACTIVE_AWAKE, BEFORE membership_epoch!
    {
        const uint64_t ep_before = host.membership_epoch();
        pid_t pid = ::fork();
        CHECK(pid >= 0, "fork failed");
        if (pid == 0) {
            ShmRingV4Bus child;
            if (child.attach_as_peer(cfg, 0ULL, 0u, 0u, false, 1ULL)) {
                child.test_crash_holding_registry_register(555ULL, 2);
            }
            std::_Exit(1);
        }
        int status = 0;
        ::waitpid(pid, &status, 0);

        // Next operation triggers EOWNERDEAD -> idempotent registry recovery completes target_epoch!
        CHECK(host.publish_sync(1ULL, 100ULL, 99ULL, data, sizeof(data),
                                SLOT_FLAG_DATA, 0ULL, 0ULL, 2000u) == PublishResultV4::COMPLETE,
              "publish after registry EOWNERDEAD failed");
        CHECK(host.membership_epoch() == ep_before + 1ULL,
              "R21-c: idempotent registry recovery must complete target_epoch");
        CHECK(host.reap_dead_instance(555ULL, REG_PROOF_DEAD_KERNEL),
              "R21-c: recovered slot must be cleanly reapable");
    }

    // R21-b/d: Unrecoverable corrupted journal -> REAL ENOTRECOVERABLE + persistent RING_POISONED
    {
        pid_t pid = ::fork();
        CHECK(pid >= 0, "fork failed");
        if (pid == 0) {
            ShmRingV4Bus child;
            if (child.attach_as_peer(cfg, 0ULL, 0u, 0u, false, 1ULL)) {
                child.test_crash_holding_writer_tx(6, 1ULL, 300ULL, data, sizeof(data));
            }
            std::_Exit(1);
        }
        int status = 0;
        ::waitpid(pid, &status, 0);

        CHECK(host.publish_sync(1ULL, 100ULL, 100ULL, data, sizeof(data),
                                SLOT_FLAG_DATA, 0ULL, 0ULL, 2000u) == PublishResultV4::RING_POISONED,
              "corrupted journal must poison ring");
        CHECK(host.is_poisoned(), "ring must remain persistently poisoned");
        // Subsequent publish MUST still return RING_POISONED (0 commits after poison)
        CHECK(host.publish_sync(1ULL, 100ULL, 101ULL, data, sizeof(data),
                                SLOT_FLAG_DATA, 0ULL, 0ULL, 2000u) == PublishResultV4::RING_POISONED,
              "R21-d: no commits allowed after RING_POISONED");
    }

    (void)sub.retire_and_detach();
    (void)host.retire_and_detach();
    ShmMappingV4::admin_unlink_stale(dom, port);
    return true;
}
#endif

// ---------------------------------------------------------------------------
// 6. R17-a / R26-a / R26-b: GatePin protection, concurrent double retire,
//    and self-callback deferred retire (no self-deadlock)
// ---------------------------------------------------------------------------
static bool test_r17a_r26_gate_and_retire() {
    const int dom = 4250;
    const uint32_t port = 25561u;
    ShmMappingV4::admin_unlink_stale(dom, port);
    auto cfg = make_cfg(dom, port, 512u);

    // R26-b: Self-callback retire while holding GatePin -> returns DEFERRED (no deadlock)
    {
        ShmRingV4Bus host;
        CHECK(host.create_as_host(cfg, 1ULL, 100ULL, 40050u, 41050u), "host create failed");
        auto st = host.test_self_callback_retire();
        CHECK(st == RetireStatusV4::DEFERRED, "self-callback retire must return DEFERRED");
        // Duplicate retire call must see ALREADY_RETIRED
        CHECK(host.retire_and_detach() == RetireStatusV4::ALREADY_RETIRED,
              "second retire must return ALREADY_RETIRED");
        host.complete_deferred_retire();
        CHECK(!host.is_attached(), "complete_deferred_retire must unmap");
        ShmMappingV4::admin_unlink_stale(dom, port);
    }

    // R17-a / R26-a: Concurrent publish + double retire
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

// ---------------------------------------------------------------------------
// 7. PeerRegistryV4 Watchdog
// ---------------------------------------------------------------------------
static bool test_peer_registry_v4() {
    const int dom = 4260;
    PeerRegistryV4 host_reg;
    CHECK(host_reg.create_as_host(dom, 7ULL, false, true), "host reg create failed");

    PeerRegistryV4 peer_reg;
    CHECK(peer_reg.attach_as_peer(dom, false), "peer reg attach failed");
    CHECK(peer_reg.host_epoch() == 7ULL, "host_epoch mismatch");

    const uint64_t id1 = peer_reg.register_peer(current_pid_v4(), 40060u, 41060u);
    const uint64_t id2 = peer_reg.register_peer(99999999u, 40061u, 41061u);
    CHECK(id1 > 0ULL && id2 > id1, "instance_id must be strictly monotonic");

    auto dead = host_reg.sweep_dead_peers();
    CHECK(dead.size() == 1u && dead[0] == id2, "watchdog must detect dead PID only");

    peer_reg.close();
    host_reg.close();
    PeerRegistryV4::unlink_if_needed(dom);
    return true;
}

int main() {
    struct TestCase { const char* name; bool (*fn)(); };
    const TestCase cases[] = {
        {"SHM4_VariableCapacity_BasicIO",           test_variable_capacity_and_basic_io},
        {"SHM4_R14_R27a_InitAndValidation",         test_r14_r27a_init_and_validation},
        {"SHM4_R01_R05_R19a_SleepTicketAndRetry",   test_r01_r05_r19a_sleep_ticket_and_retry},
        {"SHM4_R23_LinearizedRegistrationAndBP",    test_r23_linearized_registration_and_bp},
#ifndef _WIN32
        {"SHM4_R21_RealOwnerDeath_LinuxFork",       test_r21_real_owner_death_linux},
#endif
        {"SHM4_R17a_R26_GateAndRetire",             test_r17a_r26_gate_and_retire},
        {"SHM4_PeerRegistryV4_Watchdog",            test_peer_registry_v4}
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
