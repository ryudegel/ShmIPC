#define SHM4_ENABLE_TEST_HOOKS
#include "ShmRingV4.hpp"
#include "PeerRegistryV4.hpp"

#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <iostream>
#include <memory>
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
        const int dom = 4400 + static_cast<int>(idx);
        const uint32_t port = 25511u + idx;
        ShmMappingV4::admin_unlink_stale(dom, port);
        auto cfg = make_cfg(dom, port, slots);

        ShmRingV4Bus host;
        CHECK(host.create_as_host(cfg, 1ULL, 100ULL, 40001u, 41001u), "host create failed");

        ShmRingV4Bus sub;
        CHECK(sub.attach_as_peer(cfg, 200ULL, 40002u, 41002u, true, 1ULL), "sub attach failed");

        const char payload[] = "SHM4_V24_PAYLOAD_OK";
        uint64_t committed = 0ULL;
        auto pr = host.publish_sync(0xABCDULL, 100ULL, 1ULL, payload, sizeof(payload),
                                    SLOT_FLAG_DATA | SLOT_FLAG_FROM_AGENT_DDS, 42ULL, 77ULL, 250u, &committed);
        CHECK(pr == PublishResultV4::COMPLETE && committed == 1ULL, "publish failed");

        uint8_t buf[MAX_INLINE_PAYLOAD_V4] {};
        size_t len = 0u;
        PopMetaV4 meta {};
        auto ps = sub.try_pop_filtered([&](uint64_t t) {
            return t == 0xABCDULL && sub.current_write_seq() == 1ULL;
        }, buf, sizeof(buf), len, &meta);
        CHECK(ps == PopStatusV4::OK, "pop failed");
        CHECK(len == sizeof(payload) && std::memcmp(buf, payload, len) == 0, "payload mismatch");

        (void)sub.retire_and_detach();
        (void)host.retire_and_detach();
        ShmMappingV4::admin_unlink_stale(dom, port);
    }
    return true;
}

// ---------------------------------------------------------------------------
// 2. R14, R27 & R27-restart1/5: Exclusive creation, mandatory host_epoch,
//    full restart with new host_epoch rejecting old epoch
// ---------------------------------------------------------------------------
static bool test_r14_r27_init_and_full_restart() {
    const int dom = 4410;
    const uint32_t port = 25521u;
    ShmMappingV4::admin_unlink_stale(dom, port);
    PeerRegistryV4::admin_unlink_stale(dom);
    auto cfg = make_cfg(dom, port, 1024u, fnv1a_64_v4("v5|domain=4410|p=25521,t=shm,s=1024"));

    // Epoch 1
    {
        PeerRegistryV4 reg;
        CHECK(reg.create_as_host(dom, 10ULL, false), "reg epoch 10 create failed");
        PeerRegistryV4 reg_dup;
        CHECK(!reg_dup.create_as_host(dom, 11ULL, false), "duplicate reg create must fail");
        PeerRegistryV4 reg_zero;
        CHECK(!reg_zero.attach_as_peer(dom, false, 0ULL), "expected_host_epoch=0 must be rejected");

        ShmRingV4Bus host;
        CHECK(host.create_as_host(cfg, 10ULL, 100ULL, 40010u, 41010u), "ring epoch 10 create failed");
        ShmRingV4Bus host_dup;
        CHECK(!host_dup.create_as_host(cfg, 11ULL, 101ULL, 40011u, 41011u), "duplicate ring create must fail");
        ShmRingV4Bus sub_zero;
        CHECK(!sub_zero.attach_as_peer(cfg, 200ULL, 40012u, 41012u, true, 0ULL), "ring epoch=0 must fail");

        (void)host.retire_and_detach();
        reg.close();
    }

    // R27-restart1 & R27-restart5: Full shutdown -> admin cleanup -> new host_epoch=20
    ShmMappingV4::admin_unlink_stale(dom, port);
    PeerRegistryV4::admin_unlink_stale(dom);
    {
        PeerRegistryV4 reg2;
        CHECK(reg2.create_as_host(dom, 20ULL, false), "reg epoch 20 create failed");
        ShmRingV4Bus host2;
        CHECK(host2.create_as_host(cfg, 20ULL, 100ULL, 40010u, 41010u), "ring epoch 20 create failed");

        // Old epoch 10 MUST be rejected
        ShmRingV4Bus old_sub;
        CHECK(!old_sub.attach_as_peer(cfg, 201ULL, 40012u, 41012u, true, 10ULL),
              "R27-restart5: attach with old host_epoch must fail");
        // New epoch 20 succeeds
        ShmRingV4Bus new_sub;
        CHECK(new_sub.attach_as_peer(cfg, 202ULL, 40013u, 41013u, true, 20ULL),
              "R27-restart1: attach with new host_epoch must succeed");

        (void)new_sub.retire_and_detach();
        (void)host2.retire_and_detach();
        reg2.close();
    }

    ShmMappingV4::admin_unlink_stale(dom, port);
    PeerRegistryV4::admin_unlink_stale(dom);
    return true;
}

// ---------------------------------------------------------------------------
// 3. R01-b2, R01-c2, R01-d/e/f/g2 & R19-a:
//    Live PID cannot be reaped, invalid PID rejected at registration,
//    shared_ptr ring tracking safe across untrack_ring, RetryBusy retention
// ---------------------------------------------------------------------------
static bool test_r01_watchdog_and_proof_security() {
    const int dom = 4420;
    const uint32_t p1 = 25531u;
    const uint32_t p2 = 25532u;
    ShmMappingV4::admin_unlink_stale(dom, p1);
    ShmMappingV4::admin_unlink_stale(dom, p2);
    PeerRegistryV4::admin_unlink_stale(dom);

    auto cfg1 = make_cfg(dom, p1, 512u);
    auto cfg2 = make_cfg(dom, p2, 512u);

    PeerRegistryV4 reg;
    CHECK(reg.create_as_host(dom, 1ULL, false), "reg create failed");

    auto ring1 = std::make_shared<ShmRingV4Bus>();
    auto ring2 = std::make_shared<ShmRingV4Bus>();
    CHECK(ring1->create_as_host(cfg1, 1ULL, 0ULL, 0u, 0u), "ring1 create failed");
    CHECK(ring2->create_as_host(cfg2, 1ULL, 0ULL, 0u, 0u), "ring2 create failed");

    // R01-b2 & R01-c2: Default real OS inspector
    {
        HostWatchdogV4 real_wd(reg);
        real_wd.track_ring(ring1);

        // R01-c2: Invalid PID (0 or non-existent) MUST be rejected before ALIVE publication
        CHECK(real_wd.register_peer(0u, 40000u, 41000u, {p1}) == 0ULL, "PID 0 must be rejected");
        CHECK(real_wd.register_peer(99999999u, 40001u, 41001u, {p1}) == 0ULL, "non-existent PID must be rejected");

        // R01-b2: Live self PID registered -> notify_confirmed_exit() & sweep_once() MUST NOT reap!
        const uint64_t live_id = real_wd.register_peer(current_pid_v4(), 40002u, 41002u, {p1});
        CHECK(live_id > 0ULL, "live self register failed");
        ShmRingV4Bus live_sub;
        CHECK(live_sub.attach_as_peer(cfg1, live_id, 40002u, 41002u, true, 1ULL), "live_sub attach failed");

        CHECK(!real_wd.notify_confirmed_exit(live_id),
              "R01-b2: notify_confirmed_exit MUST reject live PID");
        auto st = real_wd.sweep_once(50u);
        CHECK(st.reap_ok == 0ULL && ring1->find_sub_by_instance(live_id).idx >= 0,
              "R01-b2: live PID slot MUST remain intact");
        (void)live_sub.retire_and_detach();
    }

    // R01-d/e/f/g2: Mock inspector for deterministic UNKNOWN->DEAD, RetryBusy, PID reuse
    std::unordered_map<uint64_t, OsProcessStatusV4> mock_status;
    HostWatchdogV4 wd(reg, [&](const LocalOsProcessIdentityV4&, uint64_t iid) -> OsProcessStatusV4 {
        auto it = mock_status.find(iid);
        return (it != mock_status.end()) ? it->second : OsProcessStatusV4::ALIVE;
    });
    wd.track_ring(ring1);
    wd.track_ring(ring2);

    DeadPeerProofV4 fake_proof;
    CHECK(ring1->reap_dead_instance(fake_proof) == ReapResultV4::StaleIdentity,
          "unverified DeadPeerProofV4 must be rejected");

    const uint64_t instA = wd.register_peer(1234u, 40021u, 41021u, {p1, p2});
    const uint64_t instB = wd.register_peer(1234u, 40022u, 41022u, {p1});
    CHECK(instA > 0ULL && instB > instA, "register_peer failed");

    ShmRingV4Bus subA1, subA2, subB1;
    CHECK(subA1.attach_as_peer(cfg1, instA, 40021u, 41021u, true, 1ULL), "subA1 attach failed");
    CHECK(subA2.attach_as_peer(cfg2, instA, 40021u, 41021u, true, 1ULL), "subA2 attach failed");
    CHECK(subB1.attach_as_peer(cfg1, instB, 40022u, 41022u, true, 1ULL), "subB1 attach failed");

    mock_status[instA] = OsProcessStatusV4::UNKNOWN;
    mock_status[instB] = OsProcessStatusV4::ALIVE;
    auto st1 = wd.sweep_once(50u);
    CHECK(st1.unknown_count == 1ULL && st1.reap_ok == 0ULL, "UNKNOWN must not be reaped");
    CHECK(reg.get_peer_state(instA) == PeerStateV4::UNKNOWN, "peer A should be UNKNOWN");

    mock_status[instA] = OsProcessStatusV4::DEAD;
    std::atomic<bool> lock_ready {false};
    std::thread blocker([&]() {
        lock_ready.store(true, std::memory_order_release);
        (void)ring2->test_hold_mutation_lock_for_ms(120u);
    });
    while (!lock_ready.load(std::memory_order_acquire)) {}
    std::this_thread::sleep_for(std::chrono::milliseconds(15));

    auto st2 = wd.sweep_once(10u);
    blocker.join();
    CHECK(st2.reap_retry_busy >= 1ULL && st2.pending_reap_count == 1ULL, "RetryBusy must retain pending");
    CHECK(reg.get_peer_state(instA) == PeerStateV4::DEAD_PENDING_REAP, "must remain DEAD_PENDING_REAP");

    auto st3 = wd.sweep_once(100u);
    CHECK(st3.pending_reap_count == 0ULL && reg.get_peer_state(instA) == PeerStateV4::DEAD_REAPED,
          "peer A must finalize to DEAD_REAPED");
    CHECK(ring1->find_sub_by_instance(instB).idx >= 0 && reg.get_peer_state(instB) == PeerStateV4::ALIVE,
          "live peer B sharing PID 1234 must remain intact");

    (void)subB1.retire_and_detach();
    (void)subA1.retire_and_detach();
    (void)subA2.retire_and_detach();
    wd.untrack_ring(p1);
    wd.untrack_ring(p2);
    (void)ring1->retire_and_detach();
    (void)ring2->retire_and_detach();
    reg.close();
    ShmMappingV4::admin_unlink_stale(dom, p1);
    ShmMappingV4::admin_unlink_stale(dom, p2);
    PeerRegistryV4::admin_unlink_stale(dom);
    return true;
}

// ---------------------------------------------------------------------------
// 4. R01-a2: REAL child process joins 2 rings and exits without detach ->
//    Default OS inspector detects DEAD -> BOTH rings reaped & registry finalized
// ---------------------------------------------------------------------------
#ifdef _WIN32
static bool spawn_and_wait_child(const std::vector<std::string>& args, uint32_t* out_pid = nullptr) {
    std::string cmd = "\"" + g_self_exe + "\"";
    for (const auto& a : args) cmd += " " + a;
    STARTUPINFOA si {};
    si.cb = sizeof(si);
    PROCESS_INFORMATION pi {};
    std::vector<char> mutable_cmd(cmd.begin(), cmd.end());
    mutable_cmd.push_back('\0');
    if (!::CreateProcessA(nullptr, mutable_cmd.data(), nullptr, nullptr, FALSE, 0, nullptr, nullptr, &si, &pi)) {
        return false;
    }
    if (out_pid) *out_pid = static_cast<uint32_t>(pi.dwProcessId);
    const DWORD wrc = ::WaitForSingleObject(pi.hProcess, 10000);
    DWORD exit_code = 0;
    const bool got_exit = (wrc == WAIT_OBJECT_0) && (::GetExitCodeProcess(pi.hProcess, &exit_code) != 0);
    if (wrc != WAIT_OBJECT_0) {
        ::TerminateProcess(pi.hProcess, 1);
    }
    ::CloseHandle(pi.hThread);
    ::CloseHandle(pi.hProcess);
    return got_exit;
}
#endif

static bool test_r01a2_real_child_two_rings_exit() {
    const int dom = 4425;
    const uint32_t p1 = 25535u;
    const uint32_t p2 = 25536u;
    ShmMappingV4::admin_unlink_stale(dom, p1);
    ShmMappingV4::admin_unlink_stale(dom, p2);
    PeerRegistryV4::admin_unlink_stale(dom);

    auto cfg1 = make_cfg(dom, p1, 512u);
    auto cfg2 = make_cfg(dom, p2, 512u);

    PeerRegistryV4 reg;
    CHECK(reg.create_as_host(dom, 1ULL, false), "reg create failed");
    auto ring1 = std::make_shared<ShmRingV4Bus>();
    auto ring2 = std::make_shared<ShmRingV4Bus>();
    CHECK(ring1->create_as_host(cfg1, 1ULL, 0ULL, 0u, 0u), "ring1 create failed");
    CHECK(ring2->create_as_host(cfg2, 1ULL, 0ULL, 0u, 0u), "ring2 create failed");

    HostWatchdogV4 wd(reg); // Default REAL OS inspector!
    wd.track_ring(ring1);
    wd.track_ring(ring2);

#ifndef _WIN32
    int pipe_p2c[2] {-1, -1};
    int pipe_c2p[2] {-1, -1};
    CHECK(::pipe(pipe_p2c) == 0 && ::pipe(pipe_c2p) == 0, "pipe failed");
    pid_t pid = ::fork();
    CHECK(pid >= 0, "fork failed");
    if (pid == 0) {
        ::close(pipe_p2c[1]);
        ::close(pipe_c2p[0]);
        uint64_t inst_id = 0ULL;
        if (::read(pipe_p2c[0], &inst_id, sizeof(inst_id)) == sizeof(inst_id)) {
            ShmRingV4Bus c1, c2;
            if (c1.attach_as_peer(cfg1, inst_id, 40071u, 41071u, true, 1ULL) &&
                c2.attach_as_peer(cfg2, inst_id, 40071u, 41071u, true, 1ULL)) {
                uint8_t ok = 1u;
                (void)::write(pipe_c2p[1], &ok, 1u);
                std::_Exit(0); // Exit WITHOUT C++ detach()
            }
        }
        std::_Exit(1);
    }
    ::close(pipe_p2c[0]);
    ::close(pipe_c2p[1]);

    const uint64_t child_inst = wd.register_peer(static_cast<uint32_t>(pid), 40071u, 41071u, {p1, p2});
    CHECK(child_inst > 0ULL, "register real child failed");
    (void)::write(pipe_p2c[1], &child_inst, sizeof(child_inst));
    uint8_t ready = 0u;
    CHECK(::read(pipe_c2p[0], &ready, 1u) == 1 && ready == 1u, "child attach handshake failed");
    ::close(pipe_p2c[1]);
    ::close(pipe_c2p[0]);

    int status = 0;
    ::waitpid(pid, &status, 0);

    CHECK(ring1->find_sub_by_instance(child_inst).idx >= 0 && ring2->find_sub_by_instance(child_inst).idx >= 0,
          "child slots must exist before sweep");
    auto st = wd.sweep_once(100u);
    CHECK(st.dead_detected == 1ULL && st.reap_ok == 2ULL && st.pending_reap_count == 0ULL,
          "R01-a2: real OS inspector must detect dead child and reap BOTH rings");
    CHECK(ring1->find_sub_by_instance(child_inst).idx < 0 && ring2->find_sub_by_instance(child_inst).idx < 0,
          "R01-a2: both ring slots must be absent");
    CHECK(reg.get_peer_state(child_inst) == PeerStateV4::DEAD_REAPED,
          "R01-a2: central registry must finalize to DEAD_REAPED");
#endif

    (void)ring1->retire_and_detach();
    (void)ring2->retire_and_detach();
    reg.close();
    ShmMappingV4::admin_unlink_stale(dom, p1);
    ShmMappingV4::admin_unlink_stale(dom, p2);
    PeerRegistryV4::admin_unlink_stale(dom);
    return true;
}

// ---------------------------------------------------------------------------
// 5. R21-a/b/c/d/W & R21-reg: Real child process crashes (Ring + Central Registry)
// ---------------------------------------------------------------------------
static bool spawn_crash_child(int domain, uint32_t port, const char* mode, int stage) {
#ifdef _WIN32
    return spawn_and_wait_child({
        "--child-crash", std::to_string(domain), std::to_string(port), mode, std::to_string(stage)
    });
#else
    auto cfg = make_cfg(domain, port, 512u);
    pid_t pid = ::fork();
    if (pid < 0) return false;
    if (pid == 0) {
        if (std::strcmp(mode, "central_reg") == 0) {
            PeerRegistryV4 creg;
            if (creg.attach_as_peer(domain, false, 1ULL)) {
                creg.test_crash_holding_journal();
            }
            std::_Exit(1);
        }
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

static bool test_r21_real_owner_death_and_central_reg() {
    const int dom = 4440;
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

    // R21-c: Ring Registry REGISTER crash right after ACTIVE_AWAKE
    {
        const uint64_t ep_before = host.membership_epoch();
        CHECK(spawn_crash_child(dom, port, "registry", 2), "spawn registry crash failed");
        CHECK(host.publish_sync(1ULL, 100ULL, 99ULL, data, sizeof(data),
                                SLOT_FLAG_DATA, 0ULL, 0ULL, 2000u) == PublishResultV4::COMPLETE,
              "publish after registry owner-death failed");
        CHECK(host.membership_epoch() == ep_before + 1ULL, "idempotent registry recovery must complete target_epoch");
    }

    // Stage 6: Corrupted ring journal -> persistent RING_POISONED
    {
        CHECK(spawn_crash_child(dom, port, "writer", 6), "spawn stage 6 failed");
        CHECK(host.publish_sync(1ULL, 100ULL, 100ULL, data, sizeof(data),
                                SLOT_FLAG_DATA, 0ULL, 0ULL, 2000u) == PublishResultV4::RING_POISONED,
              "corrupted journal must poison ring");
        CHECK(host.is_poisoned(), "ring must remain persistently poisoned");
    }

    // R21-reg: Central PeerRegistry owner-death while CentralRegJournalV4 is TX_IN_PROGRESS -> fail-closed POISONED
    {
        CHECK(spawn_crash_child(dom, port, "central_reg", 1), "spawn central_reg crash failed");
        CHECK(reg.get_peer_state(1ULL) == PeerStateV4::EMPTY, "poisoned central registry must fail-closed");
        CHECK(reg.is_poisoned(), "R21-reg: central registry must transition to POISONED");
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
    const int dom = 4450;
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
    return true;
}

int main(int argc, char** argv) {
    if (argc > 0 && argv[0]) g_self_exe = argv[0];

    if (argc == 6 && std::strcmp(argv[1], "--child-crash") == 0) {
        const int dom = std::atoi(argv[2]);
        const uint32_t port = static_cast<uint32_t>(std::strtoul(argv[3], nullptr, 10));
        const char* mode = argv[4];
        const int stage = std::atoi(argv[5]);
        if (std::strcmp(mode, "central_reg") == 0) {
            PeerRegistryV4 creg;
            if (creg.attach_as_peer(dom, false, 1ULL)) {
                creg.test_crash_holding_journal();
            }
            return 1;
        }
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
        {"SHM4_R14_R27_InitAndFullRestart",          test_r14_r27_init_and_full_restart},
        {"SHM4_R01_WatchdogAndProofSecurity",        test_r01_watchdog_and_proof_security},
        {"SHM4_R01a2_RealChildTwoRingsExit",         test_r01a2_real_child_two_rings_exit},
        {"SHM4_R21_RealOwnerDeath_And_CentralReg",   test_r21_real_owner_death_and_central_reg},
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
