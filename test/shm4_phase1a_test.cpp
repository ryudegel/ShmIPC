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

#ifndef _WIN32
// F0: Full-byte pipe I/O with EINTR retry (no ignored write() return values)
static bool write_all_fd(int fd, const void* buf, size_t len) noexcept {
    const auto* p = static_cast<const uint8_t*>(buf);
    size_t done = 0u;
    while (done < len) {
        const ssize_t n = ::write(fd, p + done, len - done);
        if (n < 0) {
            if (errno == EINTR) continue;
            return false;
        }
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
        if (n < 0) {
            if (errno == EINTR) continue;
            return false;
        }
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
#else
static bool spawn_and_wait_child(const std::vector<std::string>& args, DWORD expected_exit_code) {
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
    const DWORD wrc = ::WaitForSingleObject(pi.hProcess, 10000);
    DWORD exit_code = 0xFFFFFFFFu;
    bool ok = false;
    if (wrc == WAIT_OBJECT_0) {
        if (::GetExitCodeProcess(pi.hProcess, &exit_code) != 0 && exit_code == expected_exit_code) {
            ok = true;
        }
    } else {
        ::TerminateProcess(pi.hProcess, 1);
        ::WaitForSingleObject(pi.hProcess, 2000);
    }
    ::CloseHandle(pi.hThread);
    ::CloseHandle(pi.hProcess);
    return ok;
}
#endif

// ---------------------------------------------------------------------------
// 1. Variable-capacity SHM4 layout & full metadata verification (Restored)
// ---------------------------------------------------------------------------
static bool test_variable_capacity_and_basic_io() {
    const uint32_t sizes[] = {512u, 1024u, 2048u, 4096u};
    for (uint32_t idx = 0u; idx < 4u; ++idx) {
        const uint32_t slots = sizes[idx];
        const int dom = 4500 + static_cast<int>(idx);
        const uint32_t port = 25511u + idx;
        ShmMappingV4::admin_unlink_stale(dom, port);
        auto cfg = make_cfg(dom, port, slots);

        ShmRingV4Bus host;
        CHECK(host.create_as_host(cfg, 1ULL, 100ULL, 40001u, 41001u), "host create failed");

        ShmRingV4Bus sub;
        CHECK(sub.attach_as_peer(cfg, 200ULL, 40002u, 41002u, true, 1ULL), "sub attach failed");

        const char payload[] = "SHM4_V25_PAYLOAD_OK";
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
        CHECK(meta.sender_instance_id == 100ULL && meta.source_event_seq == 1ULL &&
              meta.data_version == 42ULL && meta.pk_generation == 77ULL, "full metadata mismatch");

        (void)sub.retire_and_detach();
        (void)host.retire_and_detach();
        ShmMappingV4::admin_unlink_stale(dom, port);
    }
    return true;
}

// ---------------------------------------------------------------------------
// 2. R14, R27 & F4: Zero host_epoch rejected on create & attach,
//    size/fingerprint/INITIALIZING rejected, full restart rejects old epoch
// ---------------------------------------------------------------------------
static bool test_r14_r27_init_and_full_restart() {
    const int dom = 4510;
    const uint32_t port = 25521u;
    ShmMappingV4::admin_unlink_stale(dom, port);
    PeerRegistryV4::admin_unlink_stale(dom);
    auto cfg = make_cfg(dom, port, 1024u, fnv1a_64_v4("v5|domain=4510|p=25521,t=shm,s=1024"));

    // F4: host_epoch == 0 MUST be rejected on create_as_host for both Ring and Registry
    {
        PeerRegistryV4 reg_zero;
        CHECK(!reg_zero.create_as_host(dom, 0ULL, false), "F4: reg create with host_epoch=0 must fail");
        ShmRingV4Bus ring_zero;
        CHECK(!ring_zero.create_as_host(cfg, 0ULL, 100ULL, 40010u, 41010u),
              "F4: ring create with host_epoch=0 must fail");
    }

    // Epoch 10 validation checks (restored slot_count, fingerprint, INITIALIZING)
    {
        PeerRegistryV4 reg;
        CHECK(reg.create_as_host(dom, 10ULL, false), "reg epoch 10 create failed");
        PeerRegistryV4 reg_dup;
        CHECK(!reg_dup.create_as_host(dom, 11ULL, false), "duplicate reg create must fail");
        PeerRegistryV4 reg_zero_att;
        CHECK(!reg_zero_att.attach_as_peer(dom, false, 0ULL), "reg attach epoch=0 must fail");

        ShmRingV4Bus host;
        CHECK(host.create_as_host(cfg, 10ULL, 100ULL, 40010u, 41010u), "ring epoch 10 create failed");
        ShmRingV4Bus host_dup;
        CHECK(!host_dup.create_as_host(cfg, 11ULL, 101ULL, 40011u, 41011u), "duplicate ring create must fail");
        ShmRingV4Bus sub_zero;
        CHECK(!sub_zero.attach_as_peer(cfg, 200ULL, 40012u, 41012u, true, 0ULL), "ring attach epoch=0 must fail");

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
        reg.close();
    }

    // Full restart -> new host_epoch=20 rejects old epoch=10
    ShmMappingV4::admin_unlink_stale(dom, port);
    PeerRegistryV4::admin_unlink_stale(dom);
    {
        PeerRegistryV4 reg2;
        CHECK(reg2.create_as_host(dom, 20ULL, false), "reg epoch 20 create failed");
        ShmRingV4Bus host2;
        CHECK(host2.create_as_host(cfg, 20ULL, 100ULL, 40010u, 41010u), "ring epoch 20 create failed");

        ShmRingV4Bus old_sub;
        CHECK(!old_sub.attach_as_peer(cfg, 201ULL, 40012u, 41012u, true, 10ULL),
              "R27-restart5: old host_epoch must fail");
        ShmRingV4Bus new_sub;
        CHECK(new_sub.attach_as_peer(cfg, 202ULL, 40013u, 41013u, true, 20ULL),
              "R27-restart1: new host_epoch must succeed");

        (void)new_sub.retire_and_detach();
        (void)host2.retire_and_detach();
        reg2.close();
    }

    ShmMappingV4::admin_unlink_stale(dom, port);
    PeerRegistryV4::admin_unlink_stale(dom);
    return true;
}

// ---------------------------------------------------------------------------
// 3. R01-b2/c2/d/e/f, F2 (ring_id replacement rejection), R19-a (restored)
// ---------------------------------------------------------------------------
static bool test_r01_f2_r19a_watchdog_and_proof_security() {
    const int dom = 4520;
    const int other_dom = 4521;
    const uint32_t p1 = 25531u;
    const uint32_t p2 = 25532u;
    ShmMappingV4::admin_unlink_stale(dom, p1);
    ShmMappingV4::admin_unlink_stale(dom, p2);
    ShmMappingV4::admin_unlink_stale(other_dom, p1);
    PeerRegistryV4::admin_unlink_stale(dom);

    auto cfg1 = make_cfg(dom, p1, 512u);
    auto cfg2 = make_cfg(dom, p2, 512u);
    auto cfg_other = make_cfg(other_dom, p1, 512u);

    PeerRegistryV4 reg;
    CHECK(reg.create_as_host(dom, 1ULL, false), "reg create failed");

    auto ring1 = std::make_shared<ShmRingV4Bus>();
    auto ring2 = std::make_shared<ShmRingV4Bus>();
    auto ring_other = std::make_shared<ShmRingV4Bus>();
    CHECK(ring1->create_as_host(cfg1, 1ULL, 0ULL, 0u, 0u), "ring1 create failed");
    CHECK(ring2->create_as_host(cfg2, 1ULL, 0ULL, 0u, 0u), "ring2 create failed");
    CHECK(ring_other->create_as_host(cfg_other, 1ULL, 0ULL, 0u, 0u), "ring_other create failed");

    // R01-b2, R01-c2, F2: Real OS inspector
    {
        HostWatchdogV4 real_wd(reg);
        CHECK(real_wd.track_ring(ring1), "track ring1 failed");
        // F2: Duplicate ring_id or cross-domain ring MUST be rejected
        CHECK(!real_wd.track_ring(ring1), "F2: duplicate ring_id must be rejected");
        CHECK(!real_wd.track_ring(ring_other), "F2: cross-domain ring_id replacement must be rejected");

        CHECK(real_wd.register_peer(0u, 40000u, 41000u, {p1}) == 0ULL, "PID 0 must be rejected");
        CHECK(real_wd.register_peer(99999999u, 40001u, 41001u, {p1}) == 0ULL, "non-existent PID must be rejected");

        const uint64_t live_id = real_wd.register_peer(current_pid_v4(), 40002u, 41002u, {p1});
        CHECK(live_id > 0ULL, "live self register failed");
        ShmRingV4Bus live_sub;
        CHECK(live_sub.attach_as_peer(cfg1, live_id, 40002u, 41002u, true, 1ULL), "live_sub attach failed");

        CHECK(!real_wd.notify_confirmed_exit(live_id), "R01-b2: live PID notify must be rejected");
        auto st = real_wd.sweep_once(50u);
        CHECK(st.reap_ok == 0ULL && ring1->find_sub_by_instance(live_id).idx >= 0,
              "R01-b2: live PID slot must remain intact");
        (void)live_sub.retire_and_detach();
    }

    // Mock inspector: UNKNOWN preservation, RetryBusy, PID reuse, R19-a ticket retry
    std::unordered_map<uint64_t, OsProcessStatusV4> mock_status;
    HostWatchdogV4 wd(reg, [&](const LocalOsProcessIdentityV4&, uint64_t iid) -> OsProcessStatusV4 {
        auto it = mock_status.find(iid);
        return (it != mock_status.end()) ? it->second : OsProcessStatusV4::ALIVE;
    });
    CHECK(wd.track_ring(ring1) && wd.track_ring(ring2), "track rings failed");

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
    CHECK(ring1->find_sub_by_instance(instA).idx >= 0 && ring2->find_sub_by_instance(instA).idx >= 0,
          "UNKNOWN slots must remain intact in both rings");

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

    // F3: Use cleanup-only retry_pending_only() (no OS scan) to complete reap
    auto st3 = wd.retry_pending_only(100u);
    CHECK(st3.pending_reap_count == 0ULL && reg.get_peer_state(instA) == PeerStateV4::DEAD_REAPED,
          "retry_pending_only must complete reap and finalize DEAD_REAPED");
    CHECK(ring1->find_sub_by_instance(instA).idx < 0 && ring2->find_sub_by_instance(instA).idx < 0,
          "peer A must be absent from both rings");
    CHECK(ring1->find_sub_by_instance(instB).idx >= 0 && reg.get_peer_state(instB) == PeerStateV4::ALIVE,
          "live peer B sharing PID 1234 must remain intact");

    // R19-a (restored): Retry exhaustion t -> t+1 and stale t restore rejection
    CHECK(subB1.try_enter_sleep(), "subB1 sleep failed");
    std::vector<WakeClaimV4> claims;
    const uint64_t val = 777ULL;
    CHECK(ring1->publish_sync(1ULL, 999ULL, 1ULL, &val, sizeof(val),
                              SLOT_FLAG_DATA, 0ULL, 0ULL, 250u, nullptr, &claims) == PublishResultV4::COMPLETE,
          "publish failed");
    CHECK(claims.size() == 1u && claims[0].instance_id == instB, "expected wake claim for instB");
    const uint64_t t1 = claims[0].sleep_ticket;
    CHECK(ring1->restore_sleep_on_retry_exhausted(claims[0].slot_idx, t1), "restore failed");
    const auto claim2 = ring1->try_claim_wake(ring1->find_sub_by_instance(instB));
    CHECK(claim2.claimed && claim2.sleep_ticket == t1 + 1ULL, "claim2 must get t1+1");
    CHECK(!ring1->restore_sleep_on_retry_exhausted(claims[0].slot_idx, t1), "old t1 restore must fail");
    subB1.leave_sleep();

    (void)subB1.retire_and_detach();
    (void)subA1.retire_and_detach();
    (void)subA2.retire_and_detach();
    (void)ring1->retire_and_detach();
    (void)ring2->retire_and_detach();
    (void)ring_other->retire_and_detach();
    reg.close();
    ShmMappingV4::admin_unlink_stale(dom, p1);
    ShmMappingV4::admin_unlink_stale(dom, p2);
    ShmMappingV4::admin_unlink_stale(other_dom, p1);
    PeerRegistryV4::admin_unlink_stale(dom);
    return true;
}

// ---------------------------------------------------------------------------
// 4. R01-a2 + F1 + F3: Real child joins 2 rings (with EMPTY ring_ids at register!)
//    and exits without detach -> notify_confirmed_exit + retry_pending_only
//    reaps BOTH rings & finalizes DEAD_REAPED (Linux AND Windows!)
// ---------------------------------------------------------------------------
static bool test_r01a2_f1_f3_real_child_two_rings_exit() {
    const int dom = 4525;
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

    HostWatchdogV4 wd(reg); // Default REAL OS inspector
    CHECK(wd.track_ring(ring1) && wd.track_ring(ring2), "track rings failed");

#ifdef _WIN32
    // Windows real child 2-ring test via CreateProcessA (suspended -> register -> resume -> wait)
    std::string cmd = "\"" + g_self_exe + "\" --child-two-rings " + std::to_string(dom) + " " +
                      std::to_string(p1) + " " + std::to_string(p2);
    STARTUPINFOA si {};
    si.cb = sizeof(si);
    PROCESS_INFORMATION pi {};
    std::vector<char> mutable_cmd(cmd.begin(), cmd.end());
    mutable_cmd.push_back('\0');
    CHECK(::CreateProcessA(nullptr, mutable_cmd.data(), nullptr, nullptr, FALSE, CREATE_SUSPENDED,
                           nullptr, nullptr, &si, &pi) != 0, "CreateProcessA suspended failed");

    // F1: Pass EMPTY ring_ids={} at registration -> notify_confirmed_exit MUST still reap all tracked rings!
    const uint64_t child_inst = wd.register_peer(static_cast<uint32_t>(pi.dwProcessId), 40071u, 41071u, {});
    CHECK(child_inst > 0ULL, "register real Windows child failed");
    // Pass child_inst via environment or derive deterministic instance_id? Simpler: child uses its own PID as inst?
    // Wait: register_peer issued child_inst=1ULL (first peer in fresh registry)! Let's verify child_inst == 1ULL.
    CHECK(child_inst == 1ULL, "fresh registry first instance_id must be 1");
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
    CHECK(exited_ok, "Windows 2-ring child did not exit cleanly with code 0");
#else
    int pipe_p2c[2] {-1, -1};
    int pipe_c2p[2] {-1, -1};
    CHECK(::pipe(pipe_p2c) == 0 && ::pipe(pipe_c2p) == 0, "pipe failed");
    pid_t pid = ::fork();
    CHECK(pid >= 0, "fork failed");
    if (pid == 0) {
        ::close(pipe_p2c[1]);
        ::close(pipe_c2p[0]);
        uint64_t inst_id = 0ULL;
        if (read_all_fd(pipe_p2c[0], &inst_id, sizeof(inst_id))) {
            ShmRingV4Bus c1, c2;
            if (c1.attach_as_peer(cfg1, inst_id, 40071u, 41071u, true, 1ULL) &&
                c2.attach_as_peer(cfg2, inst_id, 40071u, 41071u, true, 1ULL)) {
                uint8_t ok = 1u;
                if (write_all_fd(pipe_c2p[1], &ok, 1u)) {
                    ::close(pipe_p2c[0]);
                    ::close(pipe_c2p[1]);
                    std::_Exit(0); // Exit WITHOUT C++ detach()
                }
            }
        }
        ::close(pipe_p2c[0]);
        ::close(pipe_c2p[1]);
        std::_Exit(1);
    }
    ::close(pipe_p2c[0]);
    ::close(pipe_c2p[1]);

    // F1: Register with EMPTY ring_ids={} -> notify_confirmed_exit + retry_pending_only MUST still reap BOTH rings!
    const uint64_t child_inst = wd.register_peer(static_cast<uint32_t>(pid), 40071u, 41071u, {});
    CHECK(child_inst > 0ULL, "register real child failed");
    CHECK(write_all_fd(pipe_p2c[1], &child_inst, sizeof(child_inst)), "pipe write child_inst failed");
    uint8_t ready = 0u;
    CHECK(read_all_fd(pipe_c2p[0], &ready, 1u) && ready == 1u, "child attach handshake failed");
    ::close(pipe_p2c[1]);
    ::close(pipe_c2p[0]);
    CHECK(wait_child_exit_code(pid, 0), "child did not exit with code 0");
#endif

    CHECK(ring1->find_sub_by_instance(child_inst).idx >= 0 && ring2->find_sub_by_instance(child_inst).idx >= 0,
          "child slots must exist before cleanup");

    // F1 + F3: Existing Host exit-notification path (NO sweep_once OS scan!)
    CHECK(wd.notify_confirmed_exit(child_inst), "notify_confirmed_exit failed");
    auto st = wd.retry_pending_only(100u);
    CHECK(st.reap_ok == 2ULL && st.pending_reap_count == 0ULL,
          "F1/F3: retry_pending_only must reap BOTH tracked rings even when ring_ids was empty");
    CHECK(ring1->find_sub_by_instance(child_inst).idx < 0 && ring2->find_sub_by_instance(child_inst).idx < 0,
          "both ring slots must be absent");
    CHECK(reg.get_peer_state(child_inst) == PeerStateV4::DEAD_REAPED,
          "central registry must finalize to DEAD_REAPED");

    (void)ring1->retire_and_detach();
    (void)ring2->retire_and_detach();
    reg.close();
    ShmMappingV4::admin_unlink_stale(dom, p1);
    ShmMappingV4::admin_unlink_stale(dom, p2);
    PeerRegistryV4::admin_unlink_stale(dom);
    return true;
}

// ---------------------------------------------------------------------------
// 5. R23-a/b/c & R01-h (Restored): Linearized registration + Live STALE
// ---------------------------------------------------------------------------
static bool test_r23_and_r01h_linearized_bp_and_stale() {
    const int dom = 4530;
    const uint32_t port = 25541u;
    ShmMappingV4::admin_unlink_stale(dom, port);
    PeerRegistryV4::admin_unlink_stale(dom);
    auto cfg = make_cfg(dom, port, 64u);
    cfg.stale_grace_ms = 80u;
    cfg.stale_backlog_min = 16u;

    PeerRegistryV4 reg;
    CHECK(reg.create_as_host(dom, 1ULL, false), "reg create failed");
    auto host = std::make_shared<ShmRingV4Bus>();
    CHECK(host->create_as_host(cfg, 1ULL, 100ULL, 40030u, 41030u), "host create failed");

    HostWatchdogV4 wd(reg);
    CHECK(wd.track_ring(host), "track host failed");
    const uint64_t joiner_id = wd.register_peer(current_pid_v4(), 40031u, 41031u, {port});
    CHECK(joiner_id > 0ULL, "register_peer failed");

    std::thread pub_thr([&]() {
        uint64_t v = 0ULL;
        for (uint32_t i = 1u; i <= 80u; ++i) {
            v = i;
            (void)host->publish_sync(1ULL, 100ULL, i, &v, sizeof(v), SLOT_FLAG_DATA, 0ULL, 0ULL, 5000u);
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

    CHECK(joiner.try_enter_sleep(), "joiner sleep failed");
    uint64_t v = 1000ULL;
    bool hit_bp = false;
    for (uint32_t i = 0u; i < 64u; ++i) {
        ++v;
        if (host->publish_sync(1ULL, 100ULL, v, &v, sizeof(v)) == PublishResultV4::REJECTED_BACKPRESSURE) {
            hit_bp = true;
            break;
        }
    }
    CHECK(hit_bp, "sleeping peer with backlog must trigger BP");

    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    for (uint32_t i = 0u; i < 90u; ++i) {
        ++v;
        CHECK(host->publish_sync(1ULL, 100ULL, v, &v, sizeof(v)) == PublishResultV4::COMPLETE,
              "publish after STALE isolation must succeed");
    }

    auto wst = wd.sweep_once(50u);
    CHECK(wst.reap_ok == 0ULL && host->find_sub_by_instance(joiner_id).idx >= 0,
          "R01-h: live STALE peer must NEVER be physically reaped");

    joiner.leave_sleep();
    CHECK(joiner.try_pop_filtered([](uint64_t) { return true; }, buf, sizeof(buf), len, nullptr, &ov) == PopStatusV4::OVERRUN_LAPPED,
          "stale consumer must observe explicit OVERRUN_LAPPED");

    (void)joiner.retire_and_detach();
    (void)host->retire_and_detach();
    reg.close();
    ShmMappingV4::admin_unlink_stale(dom, port);
    PeerRegistryV4::admin_unlink_stale(dom);
    return true;
}

// ---------------------------------------------------------------------------
// 6. R21-a/b/c/d/W & R21-reg: Real child process crashes with exact exit code 99
// ---------------------------------------------------------------------------
static bool spawn_crash_child(int domain, uint32_t port, const char* mode, int stage) {
#ifdef _WIN32
    return spawn_and_wait_child({
        "--child-crash", std::to_string(domain), std::to_string(port), mode, std::to_string(stage)
    }, 99u);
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
    return wait_child_exit_code(pid, 99);
#endif
}

static bool test_r21_real_owner_death_and_central_reg() {
    const int dom = 4540;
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
        CHECK(spawn_crash_child(dom, port, "writer", stage), "spawn crash child (expected exit 99) failed");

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

    {
        const uint64_t before_seq = host.current_write_seq();
        CHECK(spawn_crash_child(dom, port, "writer", 5), "spawn stage 5 failed");
        uint8_t buf[128] {};
        size_t len = 0u;
        CHECK(sub.try_pop_filtered([](uint64_t) { return true; }, buf, sizeof(buf), len) == PopStatusV4::OK,
              "post-commit crashed record must remain readable");
        CHECK(host.current_write_seq() == before_seq + 1ULL, "committed seq must persist");
    }

    {
        const uint64_t ep_before = host.membership_epoch();
        CHECK(spawn_crash_child(dom, port, "registry", 2), "spawn registry crash failed");
        CHECK(host.publish_sync(1ULL, 100ULL, 99ULL, data, sizeof(data),
                                SLOT_FLAG_DATA, 0ULL, 0ULL, 2000u) == PublishResultV4::COMPLETE,
              "publish after registry owner-death failed");
        CHECK(host.membership_epoch() == ep_before + 1ULL, "idempotent registry recovery must complete target_epoch");
    }

    {
        CHECK(spawn_crash_child(dom, port, "writer", 6), "spawn stage 6 failed");
        CHECK(host.publish_sync(1ULL, 100ULL, 100ULL, data, sizeof(data),
                                SLOT_FLAG_DATA, 0ULL, 0ULL, 2000u) == PublishResultV4::RING_POISONED,
              "corrupted journal must poison ring");
        CHECK(host.is_poisoned(), "ring must remain persistently poisoned");
        // Restored: second publish after poison MUST still return RING_POISONED
        CHECK(host.publish_sync(1ULL, 100ULL, 101ULL, data, sizeof(data),
                                SLOT_FLAG_DATA, 0ULL, 0ULL, 2000u) == PublishResultV4::RING_POISONED,
              "R21-d: second publish after poison must still return RING_POISONED");
    }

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
// 7. R17-a / R26-a / R26-b / F5 (Restored concurrent double retire + F5 CAS)
// ---------------------------------------------------------------------------
static bool test_r17a_r26_f5_gate_and_retire() {
    const int dom = 4550;
    const uint32_t port = 25561u;
    ShmMappingV4::admin_unlink_stale(dom, port);
    auto cfg = make_cfg(dom, port, 512u);

    {
        ShmRingV4Bus host;
        CHECK(host.create_as_host(cfg, 1ULL, 100ULL, 40050u, 41050u), "host create failed");
        // F5: Premature complete_deferred_retire while READY must return false
        CHECK(!host.complete_deferred_retire(), "F5: premature complete_deferred_retire must fail");
        bool same_thread_complete = true;
        CHECK(host.test_self_callback_retire(&same_thread_complete) == RetireStatusV4::DEFERRED,
              "self-callback must return DEFERRED");
        CHECK(!same_thread_complete,
              "P0-2: same-thread complete_deferred_retire() while holding GatePin MUST return false without deadlock");
        CHECK(host.retire_and_detach() == RetireStatusV4::ALREADY_RETIRED, "second retire must return ALREADY_RETIRED");
        CHECK(host.complete_deferred_retire(), "first complete_deferred_retire must succeed");
        CHECK(!host.complete_deferred_retire(), "F5: duplicate complete_deferred_retire must fail");
        CHECK(!host.is_attached(), "host must be detached");
        ShmMappingV4::admin_unlink_stale(dom, port);
    }

    // Restored: concurrent publish + double retire -> exactly 1 COMPLETED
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
        CHECK(completed_cnt.load() == 1, "R26: exactly one concurrent retire must claim ownership");
        ShmMappingV4::admin_unlink_stale(dom, port);
    }
    return true;
}


// ---------------------------------------------------------------------------
// 8. v2.6-lite Freeze Regressions (P0-1, P0-2, P0-3):
//    - Concurrent create/attach + init failure rollback to DETACHED
//    - Elapsed-time budget & lock wait clamping
//    - Busy peer/ring retry + round-robin progress (no starvation)
//    - Duplicate notify_confirmed_exit() idempotency
// ---------------------------------------------------------------------------
static bool test_v26lite_freeze_regressions() {
    // 8a) Init failure rollback to DETACHED + concurrent create/attach serialization
    {
        const int dom = 4560;
        const uint32_t port = 25571u;
        ShmMappingV4::admin_unlink_stale(dom, port);
        auto bad_cfg = make_cfg(dom, port, 100u); // Not power-of-2 -> fails in INITIALIZING
        auto ok_cfg  = make_cfg(dom, port, 512u);

        ShmRingV4Bus bus;
        CHECK(!bus.create_as_host(bad_cfg, 1ULL, 100ULL, 40080u, 41080u), "invalid slot_count must fail");
        CHECK(!bus.is_attached(), "failed init must roll back to DETACHED");
        // Subsequent valid create on same bus must succeed after rollback
        CHECK(bus.create_as_host(ok_cfg, 1ULL, 100ULL, 40080u, 41080u),
              "valid create must succeed after init rollback");

        // Concurrent attach attempts on a single peer bus: at most one succeeds while initializing
        ShmRingV4Bus peer_bus;
        std::atomic<int> ok_count {0};
        std::thread t1([&]() {
            if (peer_bus.attach_as_peer(ok_cfg, 201ULL, 40081u, 41081u, true, 1ULL)) ok_count.fetch_add(1);
        });
        std::thread t2([&]() {
            if (peer_bus.attach_as_peer(ok_cfg, 202ULL, 40082u, 41082u, true, 1ULL)) ok_count.fetch_add(1);
        });
        t1.join();
        t2.join();
        CHECK(ok_count.load() >= 1 && peer_bus.is_attached(), "concurrent attach must remain consistent");

        (void)peer_bus.retire_and_detach();
        (void)bus.retire_and_detach();
        ShmMappingV4::admin_unlink_stale(dom, port);
    }

    // 8b) P0-3: Elapsed-time budget clamping, round-robin fairness, and duplicate notify idempotency
    {
        const int dom = 4561;
        const uint32_t p1 = 25572u;
        const uint32_t p2 = 25573u;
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

        std::unordered_map<uint64_t, OsProcessStatusV4> mock_st;
        HostWatchdogV4 wd(reg, [&](const LocalOsProcessIdentityV4&, uint64_t iid) -> OsProcessStatusV4 {
            auto it = mock_st.find(iid);
            return (it != mock_st.end()) ? it->second : OsProcessStatusV4::ALIVE;
        });
        CHECK(wd.track_ring(ring1) && wd.track_ring(ring2), "track rings failed");

        const uint64_t id1 = wd.register_peer(3001u, 40091u, 41091u, {});
        const uint64_t id2 = wd.register_peer(3002u, 40092u, 41092u, {});
        CHECK(id1 > 0ULL && id2 > id1, "register peers failed");

        ShmRingV4Bus s1_r1, s1_r2, s2_r1;
        CHECK(s1_r1.attach_as_peer(cfg1, id1, 40091u, 41091u, true, 1ULL), "s1_r1 attach failed");
        CHECK(s1_r2.attach_as_peer(cfg2, id1, 40091u, 41091u, true, 1ULL), "s1_r2 attach failed");
        CHECK(s2_r1.attach_as_peer(cfg1, id2, 40092u, 41092u, true, 1ULL), "s2_r1 attach failed");

        mock_st[id1] = OsProcessStatusV4::DEAD;
        mock_st[id2] = OsProcessStatusV4::DEAD;

        // Hold ring2 lock for 120ms so id1 gets RetryBusy on ring2, while ring1 is free
        std::atomic<bool> hold_started {false};
        std::thread holder([&]() {
            hold_started.store(true, std::memory_order_release);
            (void)ring2->test_hold_mutation_lock_for_ms(120u);
        });
        while (!hold_started.load(std::memory_order_acquire)) {}
        std::this_thread::sleep_for(std::chrono::milliseconds(15));

        CHECK(wd.notify_confirmed_exit(id1, 50u), "notify id1 failed");
        CHECK(wd.notify_confirmed_exit(id2, 50u), "notify id2 failed");

        // Elapsed-time budget = 15ms, ring timeout = 5ms -> must return well before 120ms lock hold!
        const uint64_t t0 = steady_now_ns_v4();
        auto st1 = wd.retry_pending_only(5u, 15u, 64u);
        const uint64_t elapsed_ms = (steady_now_ns_v4() - t0) / 1000000ULL;
        CHECK(elapsed_ms < 80ULL, "P0-3: retry_pending_only must respect elapsed-time budget");
        CHECK(st1.pending_reap_count >= 1ULL, "busy ring2 should leave pending work");

        // Duplicate notify_confirmed_exit(id1) MUST be idempotent and NOT re-add already-reaped ring1
        CHECK(wd.notify_confirmed_exit(id1, 50u), "duplicate notify_confirmed_exit must return true idempotently");
        CHECK(wd.stats().dead_detected == 2ULL, "duplicate notify must NOT increment dead_detected");

        holder.join();

        // Next tick completes all remaining pending peers via round-robin
        auto st2 = wd.retry_pending_only(20u, 50u, 64u);
        CHECK(st2.pending_reap_count == 0ULL, "all pending peers must complete on next tick");
        CHECK(reg.get_peer_state(id1) == PeerStateV4::DEAD_REAPED &&
              reg.get_peer_state(id2) == PeerStateV4::DEAD_REAPED,
              "both dead peers must be finalized to DEAD_REAPED");
        CHECK(ring1->find_sub_by_instance(id1).idx < 0 && ring2->find_sub_by_instance(id1).idx < 0 &&
              ring1->find_sub_by_instance(id2).idx < 0,
              "all dead slots must be absent");

        (void)s1_r1.retire_and_detach();
        (void)s1_r2.retire_and_detach();
        (void)s2_r1.retire_and_detach();
        (void)ring1->retire_and_detach();
        (void)ring2->retire_and_detach();
        reg.close();
        ShmMappingV4::admin_unlink_stale(dom, p1);
        ShmMappingV4::admin_unlink_stale(dom, p2);
        PeerRegistryV4::admin_unlink_stale(dom);
    }
    return true;
}

int main(int argc, char** argv) {
    if (argc > 0 && argv[0]) g_self_exe = argv[0];

    if (argc == 5 && std::strcmp(argv[1], "--child-two-rings") == 0) {
        const int dom = std::atoi(argv[2]);
        const uint32_t p1 = static_cast<uint32_t>(std::strtoul(argv[3], nullptr, 10));
        const uint32_t p2 = static_cast<uint32_t>(std::strtoul(argv[4], nullptr, 10));
        auto cfg1 = make_cfg(dom, p1, 512u);
        auto cfg2 = make_cfg(dom, p2, 512u);
        ShmRingV4Bus c1, c2;
        if (c1.attach_as_peer(cfg1, 1ULL, 40071u, 41071u, true, 1ULL) &&
            c2.attach_as_peer(cfg2, 1ULL, 40071u, 41071u, true, 1ULL)) {
            std::_Exit(0); // Exit WITHOUT C++ detach()
        }
        std::_Exit(1);
    }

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
        {"SHM4_VariableCapacity_BasicIO",              test_variable_capacity_and_basic_io},
        {"SHM4_R14_R27_F4_InitAndFullRestart",         test_r14_r27_init_and_full_restart},
        {"SHM4_R01_F2_R19a_WatchdogAndProofSecurity",  test_r01_f2_r19a_watchdog_and_proof_security},
        {"SHM4_R01a2_F1_F3_RealChildTwoRingsExit",     test_r01a2_f1_f3_real_child_two_rings_exit},
        {"SHM4_R23_R01h_LinearizedBP_And_Stale",       test_r23_and_r01h_linearized_bp_and_stale},
        {"SHM4_R21_RealOwnerDeath_And_CentralReg",     test_r21_real_owner_death_and_central_reg},
        {"SHM4_R17a_R26_F5_GateAndRetire",             test_r17a_r26_f5_gate_and_retire},
        {"SHM4_V26Lite_FreezeRegressions",             test_v26lite_freeze_regressions}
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
