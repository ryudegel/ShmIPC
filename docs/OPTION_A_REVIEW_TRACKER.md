# ShmIPC Option A+ Architecture Review Tracker

- **Updated:** 2026-12-19
- **Current Gate Status:** **Gate 0a Specification Finalized (`CONDITIONAL GO` -> Ready for Phase 1a Prototype)** | **Production Deployment: NO-GO until Phase 4 & Integration Gate PASS**

---

## 1. Architecture Decision Record (ADR)

| Decision | Selected Approach | Alternatives Evaluated | Rationale |
| --- | --- | --- | --- |
| **Multi-Ring Topology** | **Option A+:** Static XML port-mapped dedicated rings (~20 HF channels) + optional shared `ch0` + legacy UDP for ~900+ control/LF topics | Option B (2–3 frequency-tier rings), Option C (single shared ring) | 1:1 alignment with existing per-port network & consumer queue threads; eliminates cross-channel Windows `CreateMutex` writer contention; Option B retained as benchmark comparator in Phase 4 |
| **SHM Layout** | **`SHM4` Variable-Capacity Offsets** (`slots_offset = 16,896 B`, `slot_stride = 2,112 B`, `SubscriberSlot = 128 B`) | Uniform 4,096 slots (`165.3 MiB`) | Cuts 20-ring shared memory by ~59% (`67.35 MiB`, or `71.49–75.62 MiB` with `ch0`), avoids two layout migrations, supports lazy per-channel mapping |
| **Doorbell Transport** | **40-byte explicit wire frame over dedicated local (`127.0.0.1`) Doorbell UDP socket** | 1B/4B shared legacy UDP socket | Eliminates legacy packet framing collision risk and unifies 32-bit `slot_gen` + 64-bit `sleep_ticket` across SHM and wire |
| **Crash Recovery** | **Separate `writer_mtx` & `registry_mtx` with independent journals + deferred `mark_consistent()` + common `RING_POISONED`** | Immediate `pthread_mutex_consistent()` on `EOWNERDEAD` | Prevents exposing partially written records or silent corruption on Linux & Windows |

---

## 2. Review Blocker Resolution Matrix (H1–H7)

| Blocker | 2nd Review Finding | v2.1 Spec Resolution (`docs/OPTION_A_PLUS_DESIGN_SPEC.md`) | Verification Tests | Implementation Status |
| :---: | --- | --- | --- | :---: |
| **H1** | `sleeping_mask` false-negative race; same-generation re-sleep ABA; cursor ownership | 61-bit monotonic `sleep_ticket` + 3-bit `SlotState` single CAS; Phase 1 direct scan -> Phase 2 Publisher-Never-Clears hint protocol; CL1 isolated single-consumer cursor + kernel-confirmed `DEAD` reclamation | `R01, R05, R09, R16, R18, R19, R20` | Spec Complete / Pending Phase 1a–2 |
| **H2** | `pthread_mutex_consistent()` called before repair; undefined commit point & batch ambiguity; Windows poison gap | `RECOVERED_DIRTY` + `repair_after_writer_crash()` before `mark_consistent()`; single `write_seq` commit point; single-record journaled batch; common `RING_POISONED` flag | `R03, R04, R21, R22` | Spec Complete / Pending Phase 1a |
| **H3** | Sleeping peer excluded from BP; cached BP vs membership race | Include all active non-stale peers (`AWAKE/SLEEPING/WAKING`) in `RingWide` BP; 10% threshold triggers async re-wake only; in-lock `membership_epoch` + `hard_limit` revalidation | `R15, R23` | Spec Complete / Pending Phase 1a–1b |
| **H4** | 48-bit vs 32-bit `slot_gen` mismatch; blanket 250ms timeout regression; worker lost-pending race | 40B explicit wire (`32-bit slot_gen` + `64-bit sleep_ticket`); dedicated loopback socket; per-channel `idle_timeout_ms` A/B (`50/100/200/250ms`); 64-ring clear-before-swap `DoorbellDispatcher` | `R08, R24, R25, R28` | Spec Complete / Pending Phase 1b–3 |
| **H5** | `shared_ptr` alone does not prevent `detach()` during in-flight publish; self-callback delete semantics | `in_flight_gate` (RETIRING bit + active counter + quiescence wait) + per-ring cancel/drain + `DeferredRetireManager` | `R13, R17, R26` | Spec Complete / Pending Phase 1b–2 |
| **H6** | Unverified external store/middleware contracts (order, versionless snapshot, PK lifetime, failure contract, loopback) | Strict Gate 0b allowlist; forbid payload replay on versionless stores; remove 1s PK retention assumption; no full-UDP replay after partial delivery | `R10, R11, R12, R29, R30` | Pending Gate 0b External Verification |
| **H7** | `SHM3`/`SHM4` naming overlap; creation races; unverified `sizeof` & 32/64-bit ABI | `shm_mpmc_v4_*` isolated names; `EMPTY->INITIALIZING->READY` state machine; `O_EXCL`/`ERROR_ALREADY_EXISTS` + size/overflow checks; exact 512B/128B/2112B byte layout | `R14, R27` | Spec Complete / Pending Phase 1a |

---

## 3. Gate 0b External Integration Checklist (Before Production Topic Allowlisting)

Before connecting any production topic to `SHM4`, confirm and record:
- [ ] **P0-01:** Do `DATA`, `DELETE/DISPOSE`, and `PK_REF` travel through the same `Host::sendMsg()` channel?
- [ ] **P0-02:** Does the external shared store provide a consistent snapshot and monotonic `data_version`?
- [ ] **P0-03:** How does the external shared store protect `>2KB` PK records against mid-read overwrite?
- [ ] **P0-06:** What is the callback latency budget and failure/retry contract of `Host::sendMsg()`?
- [ ] **P0-10:** Are app-to-app updates sent directly or relayed via the Host, and how is upstream loopback deduplicated?
- [ ] **P1-06 / P1-07:** Are any 32-bit legacy applications or Windows Session 0 service boundaries present?
---

## 4. v2.2 Safety-Fix Patch Verification Status

| Item | Code Fix Applied | Linux Verified (`shm4_phase1a_test`) | Remaining / Next |
| --- | --- | :---: | --- |
| **H1 (Ticket / `seq_cst` / Retry `t->t+1`)** | `ShmRingV4.hpp` (`seq_cst` direct scan, saturation guard, metadata under `mutation_mtx`) | **PASS** (`R01, R05, R19-a`) | Phase 2 Hint optimization |
| **H2 (Option A `mutation_mtx` + 128B Idempotent Journal)** | `ShmRingV4.hpp` (ABI v5, `recover_both_journals_unlocked`, `RING_POISONED`) | **PASS** (`R21-a/b/c/d` via real `fork()`/`_Exit(99)` `EOWNERDEAD` & `ENOTRECOVERABLE`) | Add Windows child-process `WAIT_ABANDONED` test |
| **H3 (Linearized Registration + Conservative Pop)** | `ShmRingV4.hpp` (`register_slot` & `try_pop_filtered` under `mutation_mtx`) | **PASS** (`R23-a/b/c`) | Phase 4 perf comparison vs lock-free reader |
| **H4 (40B Wire + `dispatcher_mutex`)** | Spec v2.2 updated; disabled in Phase 1a | N/A (Phase 1b/2) | Implement in Phase 1b/2 |
| **H5 (All-Path `GatePin` + Single Retire Owner)** | `ShmRingV4.hpp` (`GatePin` on all ops, `retire_claimed_` CAS, `DEFERRED`) | **PASS** (`R17-a, R26-a/b`) | Integrate with `DeferredRetireManager` in Phase 1b |
| **H7 (No Silent Unlink + `host_epoch` Check)** | `ShmRingV4.hpp` (`admin_unlink_stale` separated, `expected_host_epoch`) | **PASS** (`R14, R27-a`) | Verify on Windows CI Gate |
| **CI & MSVC `/W4 /WX`** | `ShmRingV4.hpp`, `PeerRegistryV4.hpp`, `.github/workflows/shmipc-ci.yml` | **PASS** (`-Wall -Wextra -Werror`) | Verify green Windows CI run on `safety-fix` branch |
---

## 5. v2.3 Agent/Host 1-Second Watchdog & P0-1..P0-7 Patch Status

| Item | Code Fix Applied | Linux Verified (`shm4_phase1a_test`) | Windows CI Status |
| --- | --- | :---: | :---: |
| **P0-1 (1s Watchdog + OS identity)** | `PeerRegistryV4.hpp` (`HostWatchdogV4`, `capture_os_process_identity_v4`) | **PASS** (`R01-c/d/e/f/h`) | Pending CI run |
| **P0-2 (`DEAD_PENDING_REAP` + retry)** | `PeerRegistryV4.hpp` (`mark_dead_pending_reap`, `finalize_reaped`) | **PASS** (`R01-e/f`) | Pending CI run |
| **P0-3 (Verified `DeadPeerProofV4`)** | `ShmRingV4.hpp` (removed default flag, private friend ctor) | **PASS** (`R01-b`) | Pending CI run |
| **P0-4 (`UNKNOWN` re-check + multi-ring)** | `PeerRegistryV4.hpp` (`sweep_once`) | **PASS** (`R01-d/e`) | Pending CI run |
| **P0-5 (Central Registry fail-closed)** | `PeerRegistryV4.hpp` (`CentralRegJournalV4`, `RegStateV4::POISONED`, `admin_unlink_stale`) | **PASS** (`R27`) | Pending CI run |
| **P0-6 (`GatePin` + `topic_filter` outside lock)** | `ShmRingV4.hpp` (`try_pop_filtered`, all accessors pinned) | **PASS** (`BasicIO`, `R17-a/R26`) | Pending CI run |
| **P0-7 (Cross-platform real crash tests)** | `test/shm4_phase1a_test.cpp` (`fork()` + Windows `--child-crash` `CreateProcessA`) | **PASS** (`6/6` groups) | Pending CI run |
---

## 6. v2.4 Hardening Verification Status (P0-1..P0-6)

| Item | Code Fix Applied | Linux Verified (`shm4_phase1a_test`) | Windows CI Status |
| --- | --- | :---: | :---: |
| **P0-1 (Private proof issuance, no mock in prod)** | `PeerRegistryV4.hpp` (`mark_dead_pending_reap_internal` private, `SHM4_ENABLE_TEST_HOOKS` guard) | **PASS** (`R01-b2`) | Pending CI run |
| **P0-2 (Capture OS identity before ALIVE)** | `PeerRegistryV4.hpp` (`register_peer` pre-check + `sweep_mtx_` serialization) | **PASS** (`R01-c2`) | Pending CI run |
| **P0-3 (`shared_ptr` ring tracking + safe `stats()`)** | `PeerRegistryV4.hpp` (`tracked_rings_` `shared_ptr`, lock-copied `stats()`) | **PASS** (`R01-d/e/f/g2`) | Pending CI run |
| **P0-4 (Mandatory `expected_host_epoch` + full restart)** | `ShmRingV4.hpp`, `PeerRegistryV4.hpp` (reject `epoch == 0`) | **PASS** (`R27-restart1/5`) | Pending CI run |
| **P0-5 (Central Registry real crash + 2-ring real child exit)** | `test/shm4_phase1a_test.cpp` (`R01-a2`, `R21-reg`, Windows exit-code check) | **PASS** (`6/6` groups) | Pending CI run |
| **P0-6 (`mapped_ready_` in `is_attached()` + v2.4 docs)** | `ShmRingV4.hpp`, `docs/` | **PASS** (`R17-a/R26`) | Pending CI run |
---

## 7. v2.5 Blocker Resolution Status (F0–F5)

| Blocker | Code Fix Applied | Local Linux (`-D_FORTIFY_SOURCE=2 -Werror`) | Windows CI Status |
| --- | --- | :---: | :---: |
| **F0 (GCC `unused-result`)** | `test/shm4_phase1a_test.cpp` (`write_all_fd` / `read_all_fd` with `EINTR`) | **PASS** | Pending CI run |
| **F1 (Empty `ring_ids` false `DEAD_REAPED`)** | `PeerRegistryV4.hpp` (snapshot all tracked domain rings on exit) | **PASS** (`R01a2_F1_F3`) | Pending CI run |
| **F2 (`ring_id` replacement false `AlreadyAbsent`)** | `PeerRegistryV4.hpp` (`track_ring` rejects cross-domain/wrong-epoch/duplicate) | **PASS** (`R01_F2_R19a`) | Pending CI run |
| **F3 (Cleanup-only API without OS scan)** | `PeerRegistryV4.hpp` (`retry_pending_only(timeout, budget)`) | **PASS** (`R01a2_F1_F3`) | Pending CI run |
| **F4 (`host_epoch=0` create & ALIVE check)** | `ShmRingV4.hpp`, `PeerRegistryV4.hpp` | **PASS** (`R14_R27_F4`) | Pending CI run |
| **F5 (`LifecycleStateV4` + per-bus TLS depth)** | `ShmRingV4.hpp` (`DETACHED/READY/RETIRING/DEFERRED/FINALIZING`) | **PASS** (`R17a_R26_F5`) | Pending CI run |
| **Test Restoration + Windows `R01-a2`** | `test/shm4_phase1a_test.cpp` (7/7 groups restored + `--child-two-rings`) | **PASS** (`7/7`) | Pending CI run |
---

## 8. v2.6-lite Phase 1a Freeze Verification Status

| Item | Code Fix Applied | Local Linux (`-D_FORTIFY_SOURCE=2 -Werror`) | Windows CI Status |
| --- | --- | :---: | :---: |
| **P0-1 (Static ring contract, `untrack_ring` test-only)** | `PeerRegistryV4.hpp` (`#ifdef SHM4_ENABLE_TEST_HOOKS`) | **PASS** | Pending CI run |
| **P0-2 (`INITIALIZING` CAS, default closed gate, self-pin guard, atomic epoch, TLS overflow reject)** | `ShmRingV4.hpp` | **PASS** (`R17a_R26_F5`, `V26Lite`) | Pending CI run |
| **P0-3 (Elapsed budget, clamped lock wait, round-robin deque, idempotent `notify_confirmed_exit`)** | `PeerRegistryV4.hpp` | **PASS** (`V26Lite`) | Pending CI run |
| **Docs & Comments (`retry_pending_only`, remove `HostCleanupManagerV4`)** | `docs/OPTION_A_PLUS_DESIGN_SPEC.md`, `PeerRegistryV4.hpp` | **PASS** (`8/8` groups) | Pending CI run |
