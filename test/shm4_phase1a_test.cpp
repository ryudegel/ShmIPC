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
        const int dom = 4100 + static_cast<int>(idx);
        const uint32_t port = 25511u + idx;
        auto cfg = make_cfg(dom, port, slots);

        ShmRingV4Bus host;
        CHECK(host.create_as_host(cfg, 1ULL, 100ULL, 40001u, 41001u, true), "host create failed");

        ShmRingV4Bus sub;
        CHECK(sub.attach_as_peer(cfg, 200ULL, 40002u, 41002u, true), "sub attach failed");

        const char payload[] = "SHM4_PHASE1A_PAYLOAD_OK";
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

        sub.retire_and_detach();
        host.retire_and_detach();
        ShmMappingV4::unlink_if_needed(dom, port);
    }
    return true;
}

// ---------------------------------------------------------------------------
// 2. R14 & R27: Exclusive creation collision, size mismatch, XML fingerprint
//    mismatch, and INITIALIZING incomplete state rejection
// ---------------------------------------------------------------------------
static bool test_r14_r27_init_and_validation() {
    const int dom = 4110;
    const uint32_t port = 25521u;
    auto cfg = make_cfg(dom, port, 1024u, fnv1a_64_v4("v4|domain=4110|p=25521,t=shm,s=1024"));

    ShmRingV4Bus host;
    CHECK(host.create_as_host(cfg, 1ULL, 100ULL, 40010u, 41010u, true), "host create failed");

    // R27a: Pre-existing name collision must fail exclusive create
    ShmRingV4Bus host_dup;
    CHECK(!host_dup.create_as_host(cfg, 2ULL, 101ULL, 40011u, 41011u, false),
          "duplicate exclusive create must fail");

    // R27b: Size mismatch (requesting 2048 slots against 1024-slot ring) must fail
    auto wrong_size = cfg;
    wrong_size.slot_count = 2048u;
    ShmRingV4Bus sub_bad_size;
    CHECK(!sub_bad_size.attach_as_peer(wrong_size, 201ULL, 40012u, 41012u, true),
          "size mismatch attach must fail");

    // R14: XML fingerprint mismatch must fail
    auto wrong_fp = cfg;
    wrong_fp.xml_config_fingerprint = fnv1a_64_v4("v4|domain=4110|p=25521,t=shm,s=1024,DIFFERENT");
    ShmRingV4Bus sub_bad_fp;
    CHECK(!sub_bad_fp.attach_as_peer(wrong_fp, 202ULL, 40013u, 41013u, true),
          "fingerprint mismatch attach must fail");

    // R27c: Incomplete INITIALIZING state must be rejected by peers
    host.header()->init_state.store(static_cast<uint32_t>(InitStateV4::INITIALIZING), std::memory_order_release);
    ShmRingV4Bus sub_init;
    CHECK(!sub_init.attach_as_peer(cfg, 203ULL, 40014u, 41014u, true),
          "attach during INITIALIZING must fail");
    host.header()->init_state.store(static_cast<uint32_t>(InitStateV4::READY), std::memory_order_release);

    host.retire_and_detach();
    ShmMappingV4::unlink_if_needed(dom, port);
    return true;
}

// ---------------------------------------------------------------------------
// 3. R01, R02, R05, R19: Sleep-word CAS, sleeping subscriber crash reap,
//    slot reuse ABA, and same-generation re-sleep ABA (61-bit sleep_ticket)
// ---------------------------------------------------------------------------
static bool test_r01_r02_r05_r19_sleep_and_aba() {
    const int dom = 4120;
    const uint32_t port = 25531u;
    auto cfg = make_cfg(dom, port, 512u);

    ShmRingV4Bus host;
    CHECK(host.create_as_host(cfg, 1ULL, 100ULL, 40020u, 41020u, true), "host create failed");

    ShmRingV4Bus sub1;
    CHECK(sub1.attach_as_peer(cfg, 201ULL, 40021u, 41021u, true), "sub1 attach failed");
    ShmRingV4Bus sub2;
    CHECK(sub2.attach_as_peer(cfg, 202ULL, 40022u, 41022u, true), "sub2 attach failed");

    // R01: sub1 enters sleep -> simulated crash -> Host reaps dead instance
    CHECK(sub1.try_enter_sleep(), "sub1 sleep entry failed");
    const SubSlotRefV4 old_ref = host.find_sub_by_instance(201ULL);
    CHECK(old_ref.idx >= 0, "sub1 ref not found");

    CHECK(host.reap_dead_instance(201ULL), "reap_dead_instance failed");

    // R05: New instance reuses slot -> old_ref cannot wake new instance
    ShmRingV4Bus sub3;
    CHECK(sub3.attach_as_peer(cfg, 203ULL, 40021u, 41021u, true), "sub3 attach failed");
    CHECK(sub3.try_enter_sleep(), "sub3 sleep entry failed");
    const auto stale_claim = host.try_claim_wake(old_ref);
    CHECK(!stale_claim.claimed, "stale ref must NOT claim wake on reused slot");

    // R19: Same-generation re-sleep ABA (sleep #1 -> WAKING -> timeout -> sleep #2)
    const SubSlotRefV4 ref3 = host.find_sub_by_instance(203ULL);
    CHECK(ref3.idx >= 0, "sub3 ref not found");
    const auto claim1 = host.try_claim_wake(ref3);
    CHECK(claim1.claimed, "claim1 failed");
    const uint64_t t1 = claim1.sleep_ticket;

    // Consumer wakes on timeout and immediately enters sleep #2 (same slot_gen, higher sleep_ticket)
    sub3.leave_sleep();
    CHECK(sub3.try_enter_sleep(), "sub3 sleep #2 failed");
    CHECK(sub3.my_sleep_ticket() > t1, "sleep_ticket must advance");

    // Delayed failure handler from claim #1 tries to restore sleep for t1 -> MUST FAIL
    CHECK(!host.restore_sleep_on_retry_exhausted(claim1.slot_idx, t1),
          "delayed t1 restore must NOT corrupt sleep #2");

    // R02: Remaining live subscriber (sub2) receives with 0 loss
    const uint64_t v = 0xDEADBEEFULL;
    CHECK(host.publish_sync(1ULL, 100ULL, 1ULL, &v, sizeof(v)) == PublishResultV4::COMPLETE, "pub failed");
    uint8_t buf[64] {};
    size_t len = 0u;
    CHECK(sub2.try_pop_filtered([](uint64_t) { return true; }, buf, sizeof(buf), len) == PopStatusV4::OK,
          "sub2 pop failed");

    sub3.leave_sleep();
    sub3.retire_and_detach();
    sub2.retire_and_detach();
    // sub1 was already reaped; close cleanly
    sub1.retire_and_detach();
    host.retire_and_detach();
    ShmMappingV4::unlink_if_needed(dom, port);
    return true;
}

// ---------------------------------------------------------------------------
// 4. R03, R04, R21: Deterministic Writer crash fault injection at every
//    TX point + unrecoverable corruption -> persistent RING_POISONED
// ---------------------------------------------------------------------------
static bool test_r03_r04_r21_writer_crash_and_poison() {
    const int dom = 4130;
    const uint32_t port = 25541u;
    auto cfg = make_cfg(dom, port, 512u);

    ShmRingV4Bus host;
    CHECK(host.create_as_host(cfg, 1ULL, 100ULL, 40030u, 41030u, true), "host create failed");
    ShmRingV4Bus sub;
    CHECK(sub.attach_as_peer(cfg, 200ULL, 40031u, 41031u, true), "sub attach failed");

    const char data[64] = "RELIABLE_RECORD_DATA_0123456789";

    // Fault points before write_seq commit: must abort uncommitted record without corrupting consumer
    const ShmRingV4Bus::FaultPoint pre_commit_faults[] = {
        ShmRingV4Bus::FaultPoint::AFTER_TX_OPEN,
        ShmRingV4Bus::FaultPoint::AFTER_ODD_TAG,
        ShmRingV4Bus::FaultPoint::MID_PAYLOAD,
        ShmRingV4Bus::FaultPoint::AFTER_EVEN_TAG
    };
    for (auto fp : pre_commit_faults) {
        const uint64_t before_seq = host.current_write_seq();
        const uint64_t before_aborts = host.recovery_uncommitted_aborts();
        auto r = host.publish_sync(1ULL, 100ULL, 1ULL, data, sizeof(data),
                                   SLOT_FLAG_DATA, 0ULL, 0ULL, 250u, nullptr, fp);
        CHECK(r == PublishResultV4::FAILED_OTHER, "injected fault must fail publish");
        CHECK(host.run_writer_crash_repair_for_test(), "repair must succeed");
        CHECK(host.current_write_seq() == before_seq, "uncommitted seq must not advance");
        CHECK(host.recovery_uncommitted_aborts() == before_aborts + 1ULL, "abort counter must increment");

        // Consumer must see EMPTY (never partial/corrupt record)
        uint8_t buf[128] {};
        size_t len = 0u;
        CHECK(sub.try_pop_filtered([](uint64_t) { return true; }, buf, sizeof(buf), len) == PopStatusV4::EMPTY,
              "consumer must not observe uncommitted record");
    }

    // Fault point AFTER write_seq commit, before journal clear: record MUST remain committed
    {
        uint64_t committed = 0ULL;
        auto r = host.publish_sync(1ULL, 100ULL, 10ULL, data, sizeof(data),
                                   SLOT_FLAG_DATA, 0ULL, 0ULL, 250u, &committed,
                                   ShmRingV4Bus::FaultPoint::AFTER_WRITE_SEQ_COMMIT);
        CHECK(r == PublishResultV4::FAILED_OTHER && committed == 1ULL, "post-commit fault setup");
        CHECK(host.run_writer_crash_repair_for_test(), "post-commit repair must succeed");
        CHECK(host.current_write_seq() == 1ULL, "committed seq must persist");

        uint8_t buf[128] {};
        size_t len = 0u;
        CHECK(sub.try_pop_filtered([](uint64_t) { return true; }, buf, sizeof(buf), len) == PopStatusV4::OK,
              "committed record must be readable");
        CHECK(len == sizeof(data) && std::memcmp(buf, data, len) == 0, "committed payload mismatch");
    }

    // Unrecoverable journal corruption -> common persistent RING_POISONED
    host.header()->writer_journal.tx_seq.store(999999ULL, std::memory_order_relaxed);
    host.header()->writer_journal.tx_state.store(static_cast<uint64_t>(TxStateV4::TX_IN_PROGRESS),
                                                 std::memory_order_release);
    CHECK(!host.run_writer_crash_repair_for_test(), "corrupted journal must fail repair");
    CHECK(host.is_poisoned(), "ring must be persistently poisoned");
    CHECK(host.publish_sync(1ULL, 100ULL, 11ULL, data, sizeof(data)) == PublishResultV4::RING_POISONED,
          "subsequent publish must return RING_POISONED");

    uint8_t buf[128] {};
    size_t len = 0u;
    CHECK(sub.try_pop_filtered([](uint64_t) { return true; }, buf, sizeof(buf), len) == PopStatusV4::RING_POISONED,
          "subsequent pop must return RING_POISONED");

    sub.retire_and_detach();
    host.retire_and_detach();
    ShmMappingV4::unlink_if_needed(dom, port);
    return true;
}

// ---------------------------------------------------------------------------
// 5. R22 & H3: RingWide BP protects SLEEPING peers, membership_epoch
//    linearization, and STALE isolation with explicit overrun gap reporting
// ---------------------------------------------------------------------------
static bool test_r22_ringwide_bp_and_stale_gap() {
    const int dom = 4140;
    const uint32_t port = 25551u;
    auto cfg = make_cfg(dom, port, 64u); // 80% hard_wm = 51 slots
    cfg.stale_grace_ms = 80u;
    cfg.stale_backlog_min = 16u;

    ShmRingV4Bus host;
    CHECK(host.create_as_host(cfg, 1ULL, 100ULL, 40040u, 41040u, true), "host create failed");
    ShmRingV4Bus sub_sleep;
    CHECK(sub_sleep.attach_as_peer(cfg, 200ULL, 40041u, 41041u, true), "sub_sleep attach failed");

    // Put sub_sleep into ACTIVE_SLEEPING (simulating lost Doorbell)
    CHECK(sub_sleep.try_enter_sleep(), "sleep failed");

    // Fill up to 80% hard watermark (51 slots) -> 52nd publish MUST be rejected by RingWide BP
    uint64_t val = 0ULL;
    for (uint32_t i = 1u; i <= 51u; ++i) {
        val = i;
        auto r = host.publish_sync(1ULL, 100ULL, i, &val, sizeof(val));
        CHECK(r == PublishResultV4::COMPLETE, "publish within HWM failed");
    }
    val = 52u;
    auto rej = host.publish_sync(1ULL, 100ULL, 52u, &val, sizeof(val));
    CHECK(rej == PublishResultV4::REJECTED_BACKPRESSURE,
          "sleeping peer with backlog MUST be protected by RingWide BP");

    // After stale_grace_ms elapses, sub_sleep is isolated as STALE -> host can proceed
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    for (uint32_t i = 52u; i <= 140u; ++i) {
        val = i;
        auto r = host.publish_sync(1ULL, 100ULL, i, &val, sizeof(val));
        CHECK(r == PublishResultV4::COMPLETE, "publish after stale isolation failed");
    }

    // Stale consumer wakes up and MUST observe explicit OVERRUN_LAPPED with exact gap
    sub_sleep.leave_sleep();
    uint8_t buf[64] {};
    size_t len = 0u;
    OverrunInfoV4 ov {};
    auto ps = sub_sleep.try_pop_filtered([](uint64_t) { return true; }, buf, sizeof(buf), len, nullptr, &ov);
    CHECK(ps == PopStatusV4::OVERRUN_LAPPED, "stale consumer must report OVERRUN_LAPPED");
    CHECK(ov.gap_first_seq == 1ULL && ov.gap_last_seq == 140ULL && ov.skipped_count == 140ULL,
          "overrun gap accounting mismatch");

    sub_sleep.retire_and_detach();
    host.retire_and_detach();
    ShmMappingV4::unlink_if_needed(dom, port);
    return true;
}

// ---------------------------------------------------------------------------
// 6. R17: External publish raced with retire_and_detach() in_flight_gate
// ---------------------------------------------------------------------------
static bool test_r17_in_flight_gate_quiescence() {
    const int dom = 4150;
    const uint32_t port = 25561u;
    auto cfg = make_cfg(dom, port, 512u);

    ShmRingV4Bus host;
    CHECK(host.create_as_host(cfg, 1ULL, 100ULL, 40050u, 41050u, true), "host create failed");

    std::atomic<bool> start {false};
    std::atomic<uint64_t> ok_cnt {0ULL};
    std::atomic<uint64_t> retiring_cnt {0ULL};

    std::thread pub_thread([&]() {
        while (!start.load(std::memory_order_acquire)) {}
        uint64_t v = 1ULL;
        for (uint32_t i = 0u; i < 20000u; ++i) {
            auto r = host.publish_sync(1ULL, 100ULL, i + 1ULL, &v, sizeof(v));
            if (r == PublishResultV4::COMPLETE) ok_cnt.fetch_add(1ULL, std::memory_order_relaxed);
            else if (r == PublishResultV4::RETIRING || r == PublishResultV4::NOT_ATTACHED) {
                retiring_cnt.fetch_add(1ULL, std::memory_order_relaxed);
                break;
            }
        }
    });

    start.store(true, std::memory_order_release);
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
    host.retire_and_detach();
    pub_thread.join();

    CHECK(retiring_cnt.load() > 0ULL || ok_cnt.load() == 20000ULL, "gate did not cleanly quiesce");
    ShmMappingV4::unlink_if_needed(dom, port);
    return true;
}

// ---------------------------------------------------------------------------
// 7. PeerRegistryV4: unique instance_id issuance & OS watchdog sweep
// ---------------------------------------------------------------------------
static bool test_peer_registry_v4() {
    const int dom = 4160;
    PeerRegistryV4 host_reg;
    CHECK(host_reg.create_as_host(dom, 7ULL, false, true), "host reg create failed");

    PeerRegistryV4 peer_reg;
    CHECK(peer_reg.attach_as_peer(dom, false), "peer reg attach failed");
    CHECK(peer_reg.host_epoch() == 7ULL, "host_epoch mismatch");

    const uint64_t id1 = peer_reg.register_peer(current_pid_v4(), 40060u, 41060u);
    const uint64_t id2 = peer_reg.register_peer(99999999u, 40061u, 41061u); // Non-existent PID
    CHECK(id1 > 0ULL && id2 > id1, "instance_id must be strictly monotonic");

    auto dead = host_reg.sweep_dead_peers();
    CHECK(dead.size() == 1u && dead[0] == id2, "watchdog must detect dead PID and preserve live PID");

    peer_reg.close();
    host_reg.close();
    PeerRegistryV4::unlink_if_needed(dom);
    return true;
}

int main() {
    struct TestCase { const char* name; bool (*fn)(); };
    const TestCase cases[] = {
        {"SHM4_VariableCapacity_BasicIO",        test_variable_capacity_and_basic_io},
        {"SHM4_R14_R27_InitAndValidation",       test_r14_r27_init_and_validation},
        {"SHM4_R01_R02_R05_R19_SleepAndABA",     test_r01_r02_r05_r19_sleep_and_aba},
        {"SHM4_R03_R04_R21_WriterCrashAndPoison",test_r03_r04_r21_writer_crash_and_poison},
        {"SHM4_R22_RingWideBP_And_StaleGap",     test_r22_ringwide_bp_and_stale_gap},
        {"SHM4_R17_InFlightGate_Quiescence",     test_r17_in_flight_gate_quiescence},
        {"SHM4_PeerRegistryV4_Watchdog",         test_peer_registry_v4}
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
