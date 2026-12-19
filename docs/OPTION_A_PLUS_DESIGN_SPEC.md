# ShmIPC Option A+ Multi-Ring Architecture Specification (Gate 0a)

- **Revision:** v2.6-lite (Phase 1a Freeze Edition — Bounded 1s Tick, Lifecycle Hardening & Static Ring Contract)
- **Date:** 2026-12-19
- **Baseline:** `ShmIPC` `main` (`f9610b170fc91560e8eeb20b6f16becbdd63c435`, IPC core v3.4)
- **Scope:** Gate 0a pure-IPC design specification (`SHM4` variable-capacity multi-ring, `PeerRegistry`, `sleep_word` CAS, independent crash journals, `DoorbellDispatcher`, `in_flight_gate` retirement, and 3-way verification plan).
- **Non-Goals / Constraints:** Linux and Windows cross-platform parity; minimal host/application ABI impact; upstream network callback and shared data store ingestion paths remain unchanged; upstream transport benchmarking excluded.

---

## 0. Evidence Classification & v3.4 Baseline Clarifications

Every claim in this specification is tagged by evidence type. Spec inclusion does **not** constitute implementation or test pass.

| Tag | Meaning |
| :---: | --- |
| **[Code-Verified]** | Confirmed directly against v3.4 source (`include/`, `test/`, `.github/`) |
| **[Design Spec]** | Target protocol / invariant to be implemented and verified in `SHM4` *(unimplemented)* |
| **[Calculated]** | Byte-level layout or arithmetic projection *(pre-measurement)* |
| **[Cited Run]** | Referenced from v3.4 CI Run `50284952909` *(raw JSONL not re-aggregated in this doc revision)* |
| **[External Contract]** | Host middleware / external data-store contract to be verified in Gate 0b before production topic allowlisting |

### 0.1 v3.4 CI Baseline Corrections
1. **CI Workflow Job Count:** Run `50284952909` consists of **8 executed jobs** (4 build/gate + 2 scale/soak + 2 13-stage/duplex regression; 5 PASS, 3 FAIL) plus **1 optional Full Matrix job** (SKIPPED) = **9 total workflow jobs** **[Cited Run]**. All 9 workflow jobs and existing v3.4 regression tests are preserved without deletion.
2. **Windows Regression Failure Accounting:** Earlier draft prose ambiguously phrased the 7 Windows regression failures (`1 + 1 + 1 + 4 = 7`). At Phase 1a baseline verification, all failed case IDs from Run `50284952909` raw artifacts will be extracted and tabulated verbatim.
3. **Strict vs. Exploratory Separation:** Deliberate A/B control failures (e.g., `w=0us`) are always recorded as FAIL; exploratory stages (`>25k msg/s`, `strict_gate=false`) are never conflated with strict release gates. Every protocol invariant below is closed only when its corresponding deterministic fault-injection test (`R01–R30`) passes on both Linux and Windows.

### 0.2 Target Host Synchronous Dispatch Pipeline
The host's upstream receive-to-local-IPC dispatch runs synchronously on the network receive callback thread:
```text
ExternalReceiver::onReceive() -> Host::receiveMsg() -> SharedStore::upsert() -> Host::sendMsg() -> IpcTransport::send(peer_list)
```
* Because `IpcTransport::send()` executes synchronously inside the upstream receive thread, SHM publishing must use **non-blocking (`immediate`) admission** with a bounded writer-lock wait so upstream network threads are never stalled.
* **Why Option A+ (Per-Port Dedicated Rings, ~20 High-Frequency Channels):**
  1. Matches the host's existing static XML channel-port separation (1:1 alignment between upstream receive threads, SHM rings, and consumer queue threads).
  2. Eliminates cross-channel Windows `CreateMutex` writer contention observed in v3.4 single-ring 40-publisher tests **[Cited Run]**.
  3. Keeps shared RAM compact via per-channel variable slot sizing (**67.35 MiB** across 20 rings, shared once across all 100 processes **[Calculated]**).
  4. Enables direct SHM-ring consumption by existing per-port consumer queue threads, removing redundant heap queue copies and preventing unbounded queue growth.
  5. Retains the legacy UDP path for ~900+ low-frequency / control topics (0 extra SHM bytes, full burst isolation).

---

## 1. Blocker Resolutions (H1–H7) **[Design Spec]**

### H1 [P0] Slot Lifecycle, `sleep_ticket`, Hint Bitmap & Cursor Ownership

#### H1-1. Single Authoritative Atomic State Word (`sleep_word`)
* **`slot_gen` (`uint32_t`):** Monotonically incremented on each `FREE -> REGISTERING` allocation. **32-bit width unified across SHM, `PeerRef`, and 40-byte Doorbell wire frames** (resolves H4-1 width mismatch).
* **`sleep_word` (`std::atomic<uint64_t>`):** Single authoritative state word per subscriber slot:
  * **`[63:3]` (61-bit `sleep_ticket`):** Monotonically incremented on registration, sleep entry, wake completion, and revocation; **never reset to 0 on slot reuse** ($2^{61}$ transitions ≈ 7,300 years at 10M transitions/s **[Calculated]**).
  * **`[2:0]` (3-bit `SlotState`):** `0=FREE`, `1=REGISTERING`, `2=ACTIVE_AWAKE`, `3=ACTIVE_SLEEPING`, `4=WAKING`, `5=REVOKING`.
* **`instance_id` (`uint64_t`):** Unique per-process execution ID issued by the Host on registration (written during `REGISTERING`, published via `ACTIVE_AWAKE` release transition, immutable while `ACTIVE`).

* **State Transitions & Same-Generation Re-Sleep ABA Prevention:**
  1. **Consumer `try_enter_sleep()`:** Captures current local `my_ticket` and executes `sleep_word.compare_exchange_strong((my_ticket<<3)|ACTIVE_AWAKE, ((my_ticket+1)<<3)|ACTIVE_SLEEPING, seq_cst)`. On success, updates `my_ticket = my_ticket + 1`. Any `REVOKING` transition causes CAS failure and immediate abort.
  2. **Publisher `try_claim_wake()`:**
     * Loads `w = sleep_word.load(acquire)`; checks `(w & 7) == ACTIVE_SLEEPING`.
     * Reads `instance_id` and `slot_gen` **after** `load(acquire)` and verifies `instance_id == ref.instance_id && slot_gen == ref.slot_gen`.
     * Extracts `t = w >> 3` and executes `sleep_word.compare_exchange_strong((t<<3)|ACTIVE_SLEEPING, (t<<3)|WAKING, acq_rel)`.
     * *Ordering safety:* Any revocation/re-registration between `load(acquire)` and CAS increments `sleep_ticket`, guaranteeing `w >> 3 != t` so the CAS fails deterministically.
  3. **Consumer `leave_sleep()`:** Runs a CAS loop reading the **current** `w` (never assuming `my_ticket` remained unchanged during sleep); if `(w & 7)` is `ACTIVE_SLEEPING` or `WAKING`, transitions to `(((w>>3)+1)<<3)|ACTIVE_AWAKE` (`seq_cst`) and updates `my_ticket = (w>>3) + 1`.
  4. **Doorbell Send-Failure Recovery:** Does **not** blindly revert `ACTIVE_AWAKE -> ACTIVE_SLEEPING`. Failed sends enqueue `(ring_id, slot_idx, instance_id, slot_gen, sleep_ticket=t1)` into `DoorbellDispatcher`'s bounded retry queue. Retries proceed only while `sleep_word.load(acquire) == ((t1<<3)|WAKING)`. If retries exhaust, only `CAS((t1<<3)|WAKING, ((t1+1)<<3)|ACTIVE_SLEEPING, acq_rel)` restores sleep for the exact cycle `t1` while invalidating stale `t1` entries; if the consumer already woke and re-slept (`t3`), the CAS fails without disturbing `sleep #2`.

#### H1-2. Hint Bitmap (`sleeping_mask`) False-Negative Prevention
* **Phase 1a/1b Conservative Baseline:** `sleeping_mask` skip is **disabled**; publishers scan `sleep_word` directly across active slots (typically 20–50 peers) to establish a proven baseline and measure actual scan cost.
* **Phase 2 Optional Hint Optimization (Publisher-Never-Clears Protocol):**
  * **Invariant:** Publishers **never** clear bits in `sleeping_mask`.
  * `bit = 1` (`fetch_or`, `seq_cst`): written solely by the slot's single consumer thread in `try_enter_sleep()`.
  * `bit = 0` (`fetch_and`, `release`): cleared solely by (a) the same single consumer thread in `leave_sleep()`, or (b) `reap_dead_instance()` under `registry_mtx` after process death or thread join is confirmed.
  * **Happens-Before Proof Outline:**
    1. Consumer (under `cv_mtx`): `(C0) publish_read_cursor()` -> `(C1) sleep_word = (t+1, ACTIVE_SLEEPING) [seq_cst]` -> `(C2) sleeping_mask |= bit [seq_cst]` -> `(C3) head = write_seq.load(seq_cst)`. If `head >= local_next_seq`, immediately runs `leave_sleep()` and aborts sleep.
    2. Publisher: `(P1) write_seq.store(next_seq, seq_cst)` -> `(P2) m = sleeping_mask.load(seq_cst)`.
    3. Because no other thread can clear `bit` between `(C2)` and consumer wakeup, `seq_cst` total order guarantees either `(C3)` observes `(P1)` or `(P2)` observes `(C2)`. Only benign false-positives occur between `try_claim_wake()` and `leave_sleep()`, which are filtered by `sleep_word` state check (zero duplicate Doorbells).

#### H1-3. Cursor Ownership & Safe Reclamation
* `read_seq` and `last_progress_ns` are isolated on a dedicated 64-byte cache line (CL1 of `SubscriberSlot`) and written solely by the slot's single consumer thread.
* **Normal detach:** transitions `ACTIVE_* -> REVOKING -> FREE` under `registry_mtx` only after H5 `in_flight_gate` quiescence and consumer thread join (or `DeferredRetireManager` thread exit confirmation).
* **Crash reclamation (`reap_dead_instance`):** executed by the Host only after OS kernel exit confirmation (**Windows:** `WaitForSingleObject(hProc, 0) == WAIT_OBJECT_0`; **Linux:** `pidfd` `POLLIN`, or `/proc/<pid>/stat` start-time match + confirmed death on older kernels). Permission failures remain `UNKNOWN` and are never reaped.
* **Slow live peers (`STALE`):** marked logically via `peer_flags |= STALE_BP_ISOLATED`; slots are never revoked or reused while the process is alive.

---

### H2 [P0] Independent Writer/Registry Crash Journals, Commit Point & Persistent Poison

#### H2-1. Single Per-Ring `mutation_mtx` (Superseded from v2.1 Two-Lock Split in v2.2/v2.3, ABI v5)
* A single per-ring robust `mutation_mtx` serializes Writer Commit, Registration/Reap/Detach, STALE protection set transitions, Poison transitions, and Phase 1a conservative slot payload copy in `try_pop_filtered()`.
* `WriterJournalV4` (64B) and `RegistryJournalV4` (128B) remain independent fields in the 512B header, with at most one transaction `TX_IN_PROGRESS` at any time.

#### H2-2. Single Authoritative Commit Point & Single-Record Journal
* **`header->write_seq`** (`seq_cst`, initialized to `0`; first message `seq = 1`) is the sole commit point. Consumers never read past `write_seq`.
* **Single `publish()` sequence (under `writer_mtx`):**
  1. Check `header->ring_state == RING_READY` (else return `UNRECOVERABLE_POISONED`).
  2. Compute `next_seq = write_seq + 1`.
  3. **In-lock Hard Admission check (H3):** verify `header->membership_epoch == snap_epoch && next_seq <= hard_limit` (prevents overwriting protected unread slots).
  4. **Journal open:** store `tx_seq = next_seq`, `tx_prev_slot_seq = (slot.seq_tag >> 1)`, `tx_writer_pid`, then `tx_state.store(TX_IN_PROGRESS, release)`.
  5. **Slot write:** `slot.seq_tag = (next_seq << 1) - 1` (`release`) -> metadata & 64-bit bulk payload copy -> `slot.seq_tag = (next_seq << 1)` (`release`).
  6. **Commit:** `write_seq.store(next_seq, seq_cst)`.
  7. **Journal clear:** `tx_state.store(TX_IDLE, release)`.
* **`publish_batch()` policy:** API and existing regression tests remain intact; Phase 1a/1b implements batching as repeated single-record journaled commits to eliminate partial-batch commit ambiguity until a multi-range journal is justified by benchmarks.

#### H2-3. Deferred `mark_consistent()` & Common Cross-Platform Persistent Poison
* **[Code-Verified]** v3.4 calls `pthread_mutex_consistent()` immediately on `EOWNERDEAD` prior to state validation.
* **[Design Spec]** `ShmRobustMutex::lock*()` returns `RobustLockResult::RECOVERED_DIRTY` on `EOWNERDEAD`/`WAIT_ABANDONED` **without** marking consistent; `mark_consistent()` is called only after `repair_after_writer_crash()` succeeds.

| State Observed on `RECOVERED_DIRTY` | Crash Point | Recovery Action | Outcome |
| --- | --- | --- | --- |
| `tx_state == TX_IDLE` | Before Step 4 or after Step 7 | Verify header invariants | `mark_consistent()` -> proceed |
| `tx_state == TX_IN_PROGRESS && write_seq == tx_seq` | After Step 6, before Step 7 | Already committed; clear `tx_state = TX_IDLE` | `mark_consistent()` -> proceed |
| `tx_state == TX_IN_PROGRESS && write_seq + 1 == tx_seq` | Step 4 to before Step 6 (uncommitted) | Protected slots untouched (Step 3). Keep `slot.seq_tag = odd_tag` (exceeds prior `expected_even`, guaranteeing stale readers report `OVERRUN_LAPPED`), increment `recovery_uncommitted_aborts`, clear `tx_state = TX_IDLE` | `mark_consistent()` -> next publish writes `tx_seq` cleanly |
| Any invariant mismatch / corrupted header / secondary crash corruption | Unrecoverable | Store `header->ring_state.store(RING_POISONED, seq_cst)`. Linux: unlock **without** `pthread_mutex_consistent()` (`ENOTRECOVERABLE`). Windows: unlock with `RING_POISONED` set | **Common Persistent Poison** on Linux & Windows; all subsequent ops return `UNRECOVERABLE_POISONED` |

* **`registry_mtx` independent recovery (`repair_after_registry_crash`):** rolls back partial `REGISTERING` or completes partial `REVOKING` (`sleeping_mask` clear, `sleep_ticket++`, `slot_gen++`, `SlotState = FREE`, `membership_epoch++`), or transitions to `RING_POISONED` on invariant failure.

---

### H3 [P0] `RingWide` Backpressure, Membership Linearization & Stale Isolation

1. **No Sleeping-Peer BP Blind Spot:** All non-stale `ACTIVE` subscribers (`ACTIVE_AWAKE`, `ACTIVE_SLEEPING`, `WAKING`) are included in `min_protected_read_seq`. Normal sleeping consumers published `read_seq == head` before sleep (0 backlog); sleeping consumers with delayed/lost Doorbells are automatically protected from overwrite. The `10%` backlog threshold is used strictly as an **asynchronous re-wake enqueue trigger**, never as a BP exclusion filter.
2. **`RingWide` Default & `membership_epoch` Linearization:** Both dedicated channels (20–50 peers) and shared `ch0` (100 peers) default to `BpScope::RingWide` (pure SHM memory scan, zero syscalls). `register_slot()` initializes `read_seq = cur_head`, transitions to `ACTIVE_AWAKE`, and increments `membership_epoch` (`seq_cst`). Publishers cache `(membership_epoch, checked_head, hard_head)` and revalidate `header->membership_epoch == snap_epoch && next_seq <= hard_limit` inside `writer_mtx`.
3. **Stale Policy:** Marked `STALE` only when `(head - read_seq >= stale_backlog_min)` **AND** `(now_ns - last_progress_ns > stale_grace_ns)`. Consumers flush `read_seq` and `last_progress_ns` every `K = 64` messages during continuous draining to prevent false stale isolation. On recovery, `OVERRUN_LAPPED` reports `(gap_first_seq, gap_last_seq, skipped_count)`.
4. **Explicit Failure Contract:** Bounded ring + non-blocking publish + lossless slow consumer cannot coexist simultaneously. `tryPublishSync()` returns `Complete | RejectedBusy | RejectedBackpressure | RingPoisoned`. Forbidden: legacy UDP full-topic replay after partial delivery; OS PID checks, UDP `sendto()`, or user callbacks inside BP paths.

---

### H4 [P0/P1] 40-Byte Wire Doorbell, Dedicated Socket, `DoorbellDispatcher` & Timeout

#### H4-1. 40-Byte Explicit Wire Framing & Dedicated Local Socket
* Width parity across SHM, `PeerRef`, and Wire: `slot_gen = uint32_t` (4B), `sleep_ticket = uint64_t` (8B).
* Explicit little-endian serialization (no raw struct `memcpy`); receivers enforce `recv_len == 40`:

| Offset | Field | Size | Validation |
| ---: | --- | ---: | --- |
| 0 | `magic` (`"SHDB"`) | 4 B | Drop & count mismatch |
| 4 | `version` (`4`) / `type` (`1=WAKE`) | 2 B | Drop unsupported |
| 6 | `wire_len` (`40`) | 2 B | Must equal `40` |
| 8 | `ring_id` (channel port) | 4 B | Must match locally registered ring *(never auto-create)* |
| 12 | `host_epoch` | 8 B | Must match active Host epoch |
| 20 | `target_instance_id` | 8 B | Must match local `instance_id` |
| 28 | `slot_gen` | 4 B | Must match local ring `slot_gen` |
| 32 | `sleep_ticket` | 8 B | Must match sleep cycle |

* **Socket Strategy:** Default to a **dedicated per-process loopback (`127.0.0.1`) Doorbell UDP socket** registered as `doorbell_udp_port` in `PeerRegistry` (zero collision with legacy UDP frames; Windows `SIO_UDP_CONNRESET = FALSE` with status and error logging). Sharing the legacy data UDP socket is permitted only if Gate 0b proves an official reserved packet type exists in the legacy protocol.

#### H4-2. Per-Channel `idle_timeout_ms` Policy
* Safety timeout is configurable per XML channel (no blanket 250ms default). Phase 3/4 will run **`50 / 100 / 200 / 250 ms` A/B benchmarks** measuring both idle CPU across 850 subscriptions and single-packet lost-Doorbell tail latency (`R24`). Safety timeout is a permanent-sleep backstop, not a sub-millisecond SLA mechanism.

#### H4-3. Process-Wide `DoorbellDispatcher` (Zero-Lost-Pending, 64-Ring Limit)
* Supports up to **64 rings** via `std::atomic<uint64_t> pending_ring_bitmap{0}` (rejects registration above 64).
* **Zero-Lost-Pending & Race-Free Metadata Handoff:**
  * Because `try_claim_wake()` transitions `(ring, slot)` from `ACTIVE_SLEEPING -> WAKING` **at most once per sleep cycle**, only the winning publisher writes the per-slot pending metadata `(instance_id, slot_gen, sleep_ticket, port)` **before** setting `slot_mask`.
  * **Enqueue:** `(E0)` write slot metadata -> `(E1) ring_pending[r].slot_mask[w].fetch_or(bit, release)` -> `(E2)` fixed batch deadline `first_enqueue_ns.compare_exchange_strong(0, now_ns)` (subsequent enqueues cannot extend deadline) -> `(E3) pending_ring_bitmap.fetch_or(1ULL<<r, seq_cst)` -> `(E4) worker_cv.notify_one()`.
  * **Drain:** `(W1)` select due ring `r` -> **`(W2) pending_ring_bitmap.fetch_and(~(1ULL<<r), seq_cst)` first** -> `(W3) mask = ring_pending[r].slot_mask[w].exchange(0, seq_cst)` & reset `first_enqueue_ns = 0` -> `(W4)` read metadata and perform non-blocking UDP send (round-robin fairness, bounded per-ring work/retries, `notification_deadline_miss` metric).
  * *Cross-race guarantee:* If `(E1) < (W3)`, the worker drains it; if `(W3) < (E1)`, then `(W2) < (W3) < (E1) < (E3)` so `(E3)` re-arms `pending_ring_bitmap`.
* **Coalescing Policy:** Explicit per-channel `coalesce_us` from XML takes precedence (`0us` sends immediately; note that `0us` on Windows does not imply a 50us E2E guarantee).

---

### H5 [P0] In-Flight Quiescence, Per-Ring Retirement & Callback Reentrancy

* **`shared_ptr<RingChannel>` + `in_flight_gate`:** Each channel carries `std::atomic<uint64_t> gate_state{0}` (`bit 63 = RETIRING`, `bits 0..62 = active_in_flight`). All external `publish`/`notify` callers enter via CAS loop `try_enter()` (increments only while `RETIRING == 0`), closing the check-then-enter race; the final `leave()` notifies `quiesce_cv`.
* **5-Step Per-Ring Retirement (Independent of Process Exit):**
  1. Remove channel from `RouteMap` and set `RETIRING` (`seq_cst`).
  2. Wait on `quiesce_cv` until `active_in_flight == 0`.
  3. Call `DoorbellDispatcher::cancel_and_drain(ring_index)` to purge pending items and worker references.
  4. Stop consumer queue thread: external callers set `stopping = true` under `cv_mtx`, notify, and `join()`; self-callback callers (`this_thread::get_id() == worker_tid`) set `stopping = true` and hand off to `DeferredRetireManager` to prevent self-join deadlock.
  5. Only after quiescence + worker drain + thread exit: `detach()` under `registry_mtx`; final `shared_ptr` destruction unmaps SHM.
* **Lock Hierarchy (minimize simultaneous holds; never invert):** `RouteMap` (snapshot & release) -> `PeerRegistry` -> (`registry_mtx` OR `writer_mtx`, never nested) -> `Local cv_mtx`. Zero OS process checks, UDP I/O, user callbacks, or `thread::join()` while holding any lock.

---

### H6 [P0] Gate 0b External Contracts & Topic Allowlist **[External Contract]**

No production topic is approved for SHM until Gate 0b verifies all 5 external host/store contracts (pure-IPC prototype uses mock storage):

| ID | External Contract to Verify in Gate 0b | Mandatory Eligibility Rule (Else Exclude Topic from SHM) |
| --- | --- | --- |
| **P0-01** | `DATA` / `DELETE` / `PK_REF` ordering & membership barrier | All data-bearing events share the same ring; control membership converges via authoritative `PeerRegistry` or ACK/retry |
| **P0-02** | Shared store consistent snapshot & monotonic `data_version` | With version: filter `< snapshot_ver` + resync on overrun. Without version: **forbid payload replay**; allow only if ring notifications trigger serialized latest-value store lookup |
| **P0-03** | `>2KB` PK overwrite protection *(no 1s retention assumption)* | Require reader pin/lock or pre/post `pk_generation` verification + resync; otherwise exclude `>2KB` topics |
| **P0-06** | `Host::sendMsg()` failure return, retry owner & callback budget | Explicit failure/retry contract, no full-UDP replay after partial delivery; exclude strict zero-loss event topics in Phase 1 |
| **P0-10** | App-to-app direct vs. Host-relayed routing & loopback semantics | Confirm topology and `(source_instance_id, source_event_seq)` deduplication before enabling bidirectional app-to-app rings |

---

### H7 [P0/P1] `SHM4` Naming, Init State Machine, ABI & Recalculated Byte Layout

#### H7-1. Isolated Naming & Host-Only Creation Protocol
* **Names (fully isolated from `SHM3`):**
  * Ring SHM: `shm_mpmc_v4_d{domain}_p{port}` *(Windows: `Local\\` default; `Global\\` + explicit ACL option for Session 0 service deployments)*
  * Writer / Registry Mutexes: `shm_mpmc_v4_wmtx_d{domain}_p{port}`, `shm_mpmc_v4_rmtx_d{domain}_p{port}`
  * Central PeerRegistry SHM: `shm_mpmc_v4_reg_d{domain}`
* **Creation State Machine:** `EMPTY(0) -> INITIALIZING(1) -> READY(2)` (or `FAILED(3)` / `POISONED(4)`).
  * **Linux:** Host cleans stale objects after confirmed full shutdown, then creates exclusively via `shm_open(O_CREAT | O_EXCL | O_RDWR)`; peers verify `fstat().st_size == expected_bytes`.
  * **Windows:** Host rejects `CreateFileMappingA()` if `GetLastError() == ERROR_ALREADY_EXISTS`; peers verify `VirtualQuery().RegionSize >= expected_bytes`.
  * **Common Attach Validation:** `init_state == READY`, `ring_state == RING_READY`, `magic == "SHM4"`, `version == 4`, `header_size`, `subs_offset`, 64B-aligned `slots_offset`, `slot_stride == 2112`, power-of-2 `slot_count`, checked overflow (`slots_offset + slot_count * slot_stride <= mapped_bytes`), canonical XML `xml_config_fingerprint` (64-bit FNV-1a mismatch check, not cryptographic auth), and `abi_flags`.

#### H7-2. Exact `SHM4` Byte Layout & Shared Memory Projection **[Calculated]**
* **`MpmcRingHeader` = `512 B` (8 cache lines):** CL0 metadata/offsets/ABI, CL1 `host_epoch`/fingerprint/`membership_epoch`, CL2 `write_seq`, CL3 `sleeping_mask[2]`, CL4 `writer_journal`, CL5 `registry_journal`, CL6 `posix_writer_mtx` (64B padded), CL7 `posix_registry_mtx` (64B padded).
* **`SubscriberSlot` = `128 B` (2 cache lines, false-sharing isolated):**
  * CL0 (64B, publisher/reaper read): `sleep_word`(8), `instance_id`(8), `pid`(4), `slot_gen`(4), `data_udp_port`(4), `doorbell_udp_port`(4), `peer_flags`(4), pad(28).
  * CL1 (64B, single-consumer write): `read_seq`(8), `last_progress_ns`(8), pad(48).
  * `128 * 128 B = 16,384 B` -> **`slots_offset = 16,896 B`** (64B aligned).
* **`RingSlot` = `2,112 B` (33 cache lines, identical stride to v3.4):**
  * Header (64B exact): `seq_tag`(8), `topic_hash`(8), `sender_instance_id`(8), `source_event_seq`(8), `data_version`(8), `pk_generation`(8), `payload_len`(4), `flags`(4), `sender_pid`(4), `reserved`(4).
  * Payload: `2,048 B`.
* **32/64-bit ABI Policy (`P1-06`):** All fields fixed-width with `static_assert(offsetof(...))` and `is_always_lock_free`. Linux rejects mixed x86/x64 via `abi_flags` (`pthread_mutex_t` size differs); Windows cross-arch compatibility (if 32-bit legacy apps exist in Gate 0b) must pass explicit x86-x64 CI tests or fall back to UDP. Lazy per-channel mapping prevents mapping unused rings into 32-bit virtual address space.

| Configuration (`SHM4`, `slots_offset = 16,896 B`, `slot_stride = 2,112 B`) | Total Shared SHM **[Calculated]** | Notes *(excludes external store & per-process Private/stack)* |
| --- | ---: | --- |
| Single ring: `512 / 1,024 / 2,048 / 4,096 / 8,192 / 16,384` slots | `1.047 / 2.079 / 4.141 / 8.266 / 16.516 / 33.016 MiB` | `128B` `SubscriberSlot` |
| **Option A+ Variable 20 rings** (`4096×5 + 1024×10 + 512×5`) | **67.35 MiB** | + `ch0` (`2048`/`4096`): **71.49 / 75.62 MiB** (+ `PeerRegistry` ~16.5 KiB) |
| **Option A+ Uniform 20 rings** (`4096 × 20`) | **165.32 MiB** | + `ch0` (`4096`): **173.59 MiB** |
| **Option B Baseline** (`16384 + 8192`, + `ch0 2048`) | **49.53 MiB** *(3 rings: **53.67 MiB**)* | Uses identical `SHM4` header |

---

## 2. Phased Implementation & Verification Roadmap

| Phase | Scope | Exit Criteria |
| :---: | --- | --- |
| **Gate 0a** | Pure-IPC invariants & `SHM4` wire/layout/lock/TX/BP/lifecycle spec (this doc) | H1–H7 design sign-off |
| **Gate 0b** | External host middleware & data store 5 contracts + SLA + 32/64-bit + Session 0 | Production topic allowlist & socket framing finalized |
| **Phase 1a** | `SHM4` variable-slot init + `PeerRegistry`/`sleep_word` + single-record Writer/Registry crash recovery + Persistent Poison + conservative `RingWide` BP (no hint skip) | Existing 9 CI jobs preserved (Run `50284952909` baseline logged) + `R01–R05, R14, R17, R21, R22, R27` Linux & Windows PASS |
| **Phase 1b** | Per-port 20 rings + dedicated 40B Doorbell + CV `wake_generation` + `in_flight_gate` per-ring retire | `R06–R09, R13, R15, R16, R19, R20, R23, R24, R26, R28` Linux & Windows PASS |
| **Phase 2** | Process-wide `DoorbellDispatcher` (Zero-Lost-Pending, Deadline, fairness) + optional Hint Bitmap A/B + `DeferredRetireManager` | `R01–R28` 100% PASS + Hint before/after A/B CPU & latency comparison |
| **Phase 3** | Optional shared `ch0` (`100 apps × 1 topic × 10/s`, uniform vs 100ms synchronized burst, 1 vs 2/4 rings) + `idle_timeout_ms` 50/100/200/250ms A/B | Windows synchronized-burst contention & idle CPU/tail latency verified |
| **Phase 4** | **3-Way Pure-IPC Benchmark (`Legacy UDP` vs `Option A+` vs `Option B`)** + 13-stage / Burst / 1h Soak | 3–5 repeated runs (median & worst) meet SLA on both Linux & Windows |
| **Integration Gate** | Allowlisted topics integrated with host per-port queue threads & store adapter (upstream network perf excluded) | `R10–R12, R29, R30` + 24h Soak PASS -> Production GO |

---

## 3. Reproducible Benchmark Matrix, Fault Injection (`R01–R30`) & `PERF_JSON`

### 3.1 Reproducible Topology Load Models
* **T01 (20 HF Sustained):** `5k/s × 5 (20 subs)` + `1k/s × 10 (20–50 subs)` + `500/s × 5 (50 subs)` = **37,500 msg/s** HF total.
* **T07 (Shared `ch0` — Disambiguated):** **100 apps each publish 1 unique topic at 10 msg/s (1,000 writes/s total) and subscribe to the other 99 topics (99,000 fan-out/s)** — run under both (a) uniform phase and (b) 100ms synchronized burst.
* **T08 (Full Mixed — Example Model Prior to Production Profiling):** T01 HF (37,500/s) + T07 `ch0` (1,000/s, reported separately) + **900 general UDP topics example model** *(50% active = 450 topics @ 2 msg/s, 2–5 random subscribers with fixed seed -> 900 writes/s, ~3,150 sendto/s, reported separately)*.
* **3-Way Comparison Controls:** `Legacy UDP` vs `Option A+` vs `Option B` executed on identical hardware, OS, process count, topic membership, payload, callback cost, warmup, duration, and RNG seed; report both equal-total-SHM and per-design-optimal configs across 3–5 repeats (median & worst). Hardware differences between Linux and Windows hosts are logged separately.

### 3.2 Deterministic Fault-Injection Tests (`R18–R30`, extending `R01–R17`)
* **R18:** Delayed old-sleep bitmap clear resumed after new sleep/generation set -> 0 silent wake misses.
* **R19:** `WAKING` send delayed across timeout + same-gen re-sleep -> old failure handler must not corrupt new sleep (`t3`).
* **R20:** `stop/reap/re-register` injected right before `publish_read_cursor` -> 0 cross-generation cursor corruption.
* **R21:** Process kill before/after TX journal open, odd tag, payload mid-write, even tag, `write_seq`, journal clear + secondary kill during repair -> exact commit/gap accounting, 0 corrupt, persistent `RING_POISONED` on unrecoverable fault.
* **R22:** Writer kill on wrap-around / BP boundary targeting prior slot -> 0 hidden gaps, 0 partial records delivered as valid.
* **R23:** Membership update raced with cached BP + concurrent 2-publisher admission -> 0 protected-subscriber overwrites.
* **R24:** Drop final single-event Doorbell with no subsequent traffic -> 0 permanent sleep, measure recovery tail latency.
* **R25:** Worker `pending_ring_bitmap` clear raced with concurrent enqueue + failing ring alongside healthy ring -> 0 lost pending, measure healthy-ring `notification_deadline_miss`.
* **R26:** External `publish()` raced with `Stop/detach` + self-callback `DeleteTopic + CreateTopic` -> 0 UAF/deadlock/self-join.
* **R27:** `SHM4` size mismatch, Host kill during `INITIALIZING`, pre-existing name collision -> 0 bad attaches, 0 live mapping corruption.
* **R28:** 32-bit `slot_gen` boundary & malformed `ring_id`/`host_epoch`/`wire_len` Doorbells -> 0 misroutes.
* **R29 / R30 (Integration Gate):** Versionless snapshot + stale event / mid-read PK overwrite; partial delivery retry + dropped control + loopback -> 0 state regressions/duplicates.

### 3.3 `PERF_JSON` Schema & Strict/Fault Gate Separation
```text
run_id, config_id, ring_id, topic_id, source_instance_id,
attempted_unique, publish_attempts, retries, committed_unique,
rejected_bp, rejected_busy, failed_other, partial_delivery,
expected_from_requests, expected_from_commits, received_unique,
loss_admission, loss_transport, duplicates, out_of_order, corrupt,
stale_excluded_at_seq, stale_recovered_at_seq, gap_first_seq, gap_last_seq,
wrong_slot_reap, notification_enqueued, notification_sent,
notification_retry, notification_drop, notification_deadline_miss,
writer_wait_p99_us, writer_wait_max_us, api_p99_us, api_max_us,
end_to_end_p99_us, end_to_end_p999_us, ring_occ_max,
pub_cpu_pct, sub_cpu_pct, idle_cpu_pct,
rss_kb, pss_kb, private_bytes_kb, working_set_kb, shared_commit_kb,
active_slots, fd_count, handle_count, thread_count
```
* **Normal Strict Gate:** `(source_instance_id, source_event_seq)` deduplicated `committed_unique == attempted_unique`, `rate_met == true`, membership-boundary active subscribers `loss_admission == 0`, `loss_transport == 0`, `duplicates == 0`, `out_of_order == 0`, `corrupt == 0`, `wrong_slot_reap == 0`. Never mask `failed_other` by shrinking `expected`.
* **Fault Gate (`R01–R30`):** Expected crash/isolation gaps (`gap_first_seq..gap_last_seq`) are declared upfront and verified against observed counters.
* **Memory Accounting:** Report Linux `PSS` and Windows `Private Bytes / Working Set / Shared Commit` separately without multiplying shared SHM by process count.
---

## 4. Revision v2.2 Safety-Fix Addendum (Gate 0a Final Review Resolutions)

This addendum records the mandatory v2.2 design updates addressing all `REMAINING` items from the Gate 0a Final Review (`ShmIPC_Gate0a_Final_Review_and_Fix_Plan.md`):

1. **H2/H3 — Option A Single Per-Ring `mutation_mtx` (ABI v5, `RING_V4_VERSION = 5`):**
   * Replaces the v2 two-lock split with a single per-ring robust `mutation_mtx` (`CL7` in `MpmcRingHeaderV4`, named `shm_mpmc_v4_mmtx_d{domain}_p{port}` on Windows) serializing Writer Commit, Registration/Reap/Detach, STALE protection set transitions, Poison transitions, and Phase 1a conservative slot payload copy in `try_pop_filtered()`.
   * Eliminates the H3 counterexample (`R23-a`: 80 commits during `REGISTERING`), eliminates STALE reader payload C++ data races (`R23-c`), and eliminates Poison-vs-Commit races (`R21-d`).
   * Header size remains **512 B** (`slots_offset = 16,896 B`, 20-ring variable RAM **67.35 MiB** unchanged **[Calculated]**) by reallocating the second mutex slot to expand `RegistryJournalV4` to **128 B** (`old_instance_id`, `target_instance_id`, `target_slot_gen`, `target_ticket`, `target_epoch`, `proof_flags`) for **idempotent target-value recovery** (no `++` during recovery).
2. **H1 — `seq_cst` Direct Scan, Ticket Saturation & Retry Exhaustion (`t -> t+1`):**
   * Phase 1a/1b direct scan uses `seq_cst` uniformly for sleep entry CAS, `write_seq` commit/recheck, publisher `sleep_word` observation, and claim CAS.
   * Wake claims and peer metadata snapshots (`instance_id`, `slot_gen`, `doorbell_port`) are collected inside `mutation_mtx`; non-blocking UDP sends execute strictly after unlock.
   * Retry exhaustion advances the ticket (`CAS(waking(t), sleeping(t+1), seq_cst)`). Explicit saturation guards (`MAX_SLEEP_TICKET_V4 = 2^60`, `MAX_SLOT_GEN_V4 = 0xFFFFFF00`) reject wrap before overflow. Hint bitmap (`sleeping_mask`) remains disabled until Phase 2.
3. **H4 — Phase 2 Process-Local `dispatcher_mutex`:**
   * `DoorbellDispatcher` remains disabled in Phase 1a. Phase 2 will protect `pending_ring_bitmap`, per-slot request metadata, `first_enqueue_ns`, and CV predicate under a single process-local `dispatcher_mutex` (with bounded enqueue wait and non-blocking UDP send outside the lock) to eliminate the W2/W3/E1/E2/E3 deadline-loss race.
4. **H5 — Full Mapping Access `GatePin` & Single Retire Ownership:**
   * Every external mapping access (`publish_sync`, `try_pop_filtered`, `try_enter_sleep`, `leave_sleep`, `try_claim_wake`, `publish_read_cursor`, `register_slot`, `reap_dead_instance`) acquires a `GatePin` before touching `shm_.raw()`.
   * `retire_and_detach()` claims single ownership via `retire_claimed_` CAS and returns `RetireStatusV4::DEFERRED` without self-deadlocking if called from a thread holding a `GatePin` (e.g., self-callback).
5. **H7 — Exclusive Creation (No Silent Unlink) & `host_epoch` Validation:**
   * Default `create_as_host()` never unlinks existing objects (Linux `O_CREAT|O_EXCL`, Windows `ERROR_ALREADY_EXISTS`); administrative cleanup is isolated to `ShmMappingV4::admin_unlink_stale()`.
   * `attach_as_peer()` enforces `expected_host_epoch` in addition to `init_state == READY`, `ring_state == RING_READY`, `version == 5`, `abi_flags`, `xml_config_fingerprint`, and mapped size bounds.
---

## 5. Revision v2.3 Addendum — Host 1-Second Watchdog & Verified Reclamation (P0-1 to P0-7)

1. **Dedicated 1-Second Host Watchdog (`HostWatchdogV4` in `include/PeerRegistryV4.hpp`):**
   * Runs OS process inspection **outside** all SHM and central registry locks on a 1,000 ms cadence (non-reentrant `sweep_once()`).
   * Captures OS process identity at registration time in Host-local memory (Windows `HANDLE` + `GetProcessTimes` creation time; Linux `pidfd_open` + `/proc/<pid>/stat` start time), defending against PID reuse (`R01-c`).
2. **Explicit `DEAD_PENDING_REAP` Lifecycle & Multi-Ring Retry (`PeerRegistryV4`):**
   * `PeerStateV4` transitions: `ALIVE / STALE / UNKNOWN -> DEAD_PENDING_REAP -> DEAD_REAPED`.
   * `UNKNOWN` peers are never reaped and are always re-inspected on subsequent sweeps (`R01-d`).
   * `DEAD_PENDING_REAP` blocks registry slot reuse until **all** participating rings return `ReapResultV4::Reaped` or `AlreadyAbsent`; `RetryBusy` retains the ring in the pending set for the next cycle (`R01-e`, `R01-f`).
   * Live `STALE` peers are isolated from Backpressure only and are never physically reaped (`R01-h`).
3. **Verified Death Proof (`DeadPeerProofV4`):**
   * Removed the default `REG_PROOF_DEAD_KERNEL` bypass argument from `ShmRingV4Bus::reap_dead_instance()`.
   * Only `PeerRegistryV4` / `HostWatchdogV4` can construct a verified `DeadPeerProofV4` after OS death confirmation; unverified proofs return `ReapResultV4::StaleIdentity` (`R01-b`).
4. **Fail-Closed Central Registry & Exclusive Creation:**
   * Removed silent `unlink_stale` from `PeerRegistryV4::create_as_host()` (isolated to `admin_unlink_stale()`), enforced `expected_host_epoch` on `attach_as_peer()`, and replaced blind `mark_consistent()` on `RECOVERED_DIRTY` with journal verification / fail-closed `RegStateV4::POISONED`.
5. **GatePin Coverage & Lock-Free `topic_filter`:**
   * Protected all SHM diagnostic accessors (`is_poisoned()`, `current_write_seq()`, `membership_epoch()`, `recovery_uncommitted_aborts()`, `owner_dead_observed()`) with `GatePin`, restricted raw `test_header()` to `SHM4_ENABLE_TEST_HOOKS`, and moved user `topic_filter(thash)` strictly outside `mutation_mtx_` in `try_pop_filtered()`.
6. **Cross-Platform Child-Process Owner-Death Tests (`R21-W`):**
   * `test/shm4_phase1a_test.cpp` supports `--child-crash` mode via `CreateProcessA` on Windows (and `fork()` on Linux) to exercise real OS `WAIT_ABANDONED` / `EOWNERDEAD` and persistent `RING_POISONED` recovery.
---

## 6. Revision v2.4 Addendum — Existing Host Exit-Detection Integration & Proof Hardening

1. **Private Proof Issuance & No Public Bypass (P0-1, `R01-b2`):**
   * `PeerRegistryV4::mark_dead_pending_reap_internal()`, `mark_unknown_internal()`, and `finalize_reaped_internal()` are strictly `private` (friend-restricted to `HostWatchdogV4` / `HostCleanupManagerV4`).
   * Custom mock process inspectors are compiled **only** under `#ifdef SHM4_ENABLE_TEST_HOOKS`; production builds exclusively verify OS kernel exit status before issuing `DeadPeerProofV4`.
   * Existing production Host 1-second exit detection invokes `notify_confirmed_exit()` + `retry_pending_only()` (no new watchdog thread or timer is added to the production Host).
2. **Pre-Publication OS Identity Capture (P0-2, `R01-c2`):**
   * `register_peer()` captures OS process identity (`pidfd`/`starttime` on Linux, `HANDLE`/`GetProcessTimes` on Windows) **before** publishing `ALIVE` in central SHM, rejecting `pid == 0` or invalid/dead PIDs immediately and serializing with cleanup sweeps.
3. **Strong-Reference Ring Lifetime & Thread-Safe Stats (P0-3, `R01-g2`):**
   * `tracked_rings_` stores `std::shared_ptr<ShmRingV4Bus>` so concurrent `untrack_ring()` cannot cause UAF during reclamation sweeps. `stats()` returns a lock-protected snapshot copy.
4. **Full-Restart Contract & Mandatory `expected_host_epoch` (P0-4, `R27-restart1/5`):**
   * Full Host restart follows: `stop all apps -> confirm all exited -> reset SHM -> start Host (new host_epoch) -> start apps`. Cross-restart `DEAD_PENDING_REAP` persistence / Hot Restart is explicitly out of scope.
   * `ShmRingV4Bus::attach_as_peer()` and `PeerRegistryV4::attach_as_peer()` require non-zero `expected_host_epoch` and reject mismatched epochs.
5. **Central Registry Owner-Death & `is_attached()` Hardening (P0-5, P0-6, `R21-reg`):**
   * Added real child-process `R21-reg` (`CentralRegJournalV4` `TX_IN_PROGRESS` crash -> fail-closed `RegStateV4::POISONED`), `R01-a2` (real child exiting while attached to 2 rings -> default OS inspector reaps both), Windows `WaitForSingleObject` / `GetExitCodeProcess` verification, and atomic `mapped_ready_` flag in `ShmRingV4Bus::is_attached()`.
---

## 7. Revision v2.5 Addendum — F0–F5 Blocker Fixes & Full Test Restoration

1. **F0 (Linux GCC `-Werror=unused-result` Fix):**
   * Replaced `(void)::write(...)` in `test/shm4_phase1a_test.cpp` with `write_all_fd()` / `read_all_fd()` handling `EINTR` and exact byte-count verification; verified under `-D_FORTIFY_SOURCE=2 -Wall -Wextra -Werror`.
2. **F1 & F2 (Domain-Wide Pending Ring Snapshot & Immutable `track_ring`):**
   * `HostWatchdogV4::track_ring()` returns `bool` and rejects cross-domain rings, wrong `host_epoch`, and duplicate/replacement `ring_id` registrations.
   * `notify_confirmed_exit()` and `sweep_once()` snapshot **all** tracked domain rings by exact `std::shared_ptr<ShmRingV4Bus>` into `pending_ring_ptrs` so empty or partial registration `ring_ids` can never cause false `DEAD_REAPED`.
3. **F3 (Dedicated Cleanup-Only API for Existing Host Exit Detector):**
   * Added `HostWatchdogV4::retry_pending_only(ring_lock_timeout_ms, max_peers_per_call)` to process only `DEAD_PENDING_REAP` peers without running any OS process scan. Removed unimplemented `HostCleanupManagerV4` friend declarations.
4. **F4 (`host_epoch == 0` Rejection & Pre-Publication ALIVE Check):**
   * `ShmRingV4Bus::create_as_host()` and `PeerRegistryV4::create_as_host()` both reject `host_epoch == 0`.
   * `HostWatchdogV4::register_peer()` verifies both valid OS identity capture AND `inspect_os_process_identity_v4() == ALIVE` before publishing `ALIVE`.
5. **F5 (`LifecycleStateV4` Atomic State Machine & Per-Bus TLS Gate Depth):**
   * Replaced `mapped_ready_` / `retire_claimed_` / raw pointer checks in `retire_and_detach()` and `complete_deferred_retire()` with a single atomic `LifecycleStateV4` (`DETACHED -> READY -> RETIRING -> DEFERRED|FINALIZING -> DETACHED`) and per-bus fixed TLS depth table (`16` entries, zero heap allocation).
6. **Full Test Suite Restoration & Cross-Platform `R01-a2`:**
   * Restored all 7 test groups including full BasicIO metadata, R14/R27 size/fingerprint/`INITIALIZING`, R01 `UNKNOWN` preservation & R19-a ticket retry, R23 linearized registration & R01-h live STALE, R21 post-poison publish & exact exit code (`99`) verification, R26 concurrent double retire, and Windows `CreateProcessA` `CREATE_SUSPENDED` 2-ring real child exit (`--child-two-rings`).
---

## 8. Revision v2.6-lite Addendum — Phase 1a Safety Freeze

1. **Static Ring Immutability Contract (P0-1):**
   * All static XML rings are created and registered via `track_ring()` during Host startup before applications attach, and remain immutable until full Host shutdown. `untrack_ring()` is restricted to `#ifdef SHM4_ENABLE_TEST_HOOKS`.
2. **Lifecycle & Gate Hardening (P0-2):**
   * Added `LifecycleStateV4::INITIALIZING` with `DETACHED -> INITIALIZING` CAS and rollback on failure; `gate_state_` defaults to closed (`kRetiringBit`) until `READY`.
   * `complete_deferred_retire()` rejects calls while the current thread holds a `GatePin` (`thread_gate_depth_get(this) > 0`), preventing self-deadlock without mutating state.
   * `cached_host_epoch_` is atomic; TLS pin-table saturation (16 buses) rolls back `leave_gate()` and fails `GatePin` acquisition safely.
   * Normal process exit relies on Host 1-second exit detection to reclaim any residual slot if `detach_slot_serialized()` times out; live-process IPC-only detach is out of operational scope.
3. **Bounded Host 1-Second Tick Cleanup (P0-3):**
   * `retry_pending_only(ring_lock_timeout_ms, max_budget_ms, max_peers_per_call)` enforces a configurable `steady_clock` elapsed-time budget, clamps individual ring and central registry lock waits to remaining budget, and schedules pending peers in fair round-robin order (`std::deque`).
   * `notify_confirmed_exit()` is idempotent on already-pending peers and uses a bounded central registry lock timeout (`50 ms` default).
