#!/usr/bin/env python3
"""Parse PERF_JSON lines from ShmIPC test logs and emit Markdown summary tables."""
import json
import sys
from pathlib import Path


def load_records(paths):
    records = []
    for p in paths:
        path = Path(p)
        if not path.exists():
            continue
        for raw in path.read_text(encoding="utf-8", errors="replace").splitlines():
            line = raw.strip()
            if line.startswith("PERF_JSON "):
                line = line[len("PERF_JSON "):]
            if not line.startswith("{"):
                continue
            try:
                records.append(json.loads(line))
            except json.JSONDecodeError:
                continue
    return records


def main():
    args = sys.argv[1:]
    title = "ShmIPC Performance & Verification Summary"
    files = []
    i = 0
    while i < len(args):
        if args[i] == "--title" and i + 1 < len(args):
            title = args[i + 1]
            i += 2
        else:
            files.append(args[i])
            i += 1

    recs = load_records(files)
    print(f"## {title}\n")
    if not recs:
        print("No `PERF_JSON` records found.")
        return 0

    bench = [r for r in recs if r.get("test") == "bench"]
    sust = [r for r in recs if r.get("test") == "sustained"]
    bcyc = [r for r in recs if r.get("test") == "burst_cycle"]
    brun = [r for r in recs if r.get("test") == "burst_run"]
    mixed = [r for r in recs if r.get("test") == "mixed"]
    chaos = [r for r in recs if r.get("test") == "chaos"]
    idle = [r for r in recs if r.get("test") == "idle"]

    if bench:
        print("### Bench / Coalescing / Burst / Isolation Results\n")
        print("| Pubs | Subs(Slow) | Rate | Async | Coal(us) | SoftBP%(Grace) | BPWaits | Recv/Expected | Loss | Ov(Sk) | Pub(ms) | AllSub(ms) | Avg(us) | P99(us) | P99.9(us) | DB% | Occ% | Pub/Sub/TotCPU% | PSS(KB) | Status |")
        print("|---:|---|---:|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---:|---|")
        for d in bench:
            st = "PASS" if d.get("pass") else "FAIL"
            subs_s = f"{d['subs']}({d.get('slow_subs', 0)})" if d.get("slow_subs", 0) else str(d["subs"])
            sg = d.get("soft_grace_ms", 0)
            sbp_s = f"{d.get('soft_bp_pct', 0)}%({sg}ms)" if sg else f"{d.get('soft_bp_pct', 0)}%"
            if "pub_cpu_pct" in d and "sub_cpu_pct" in d:
                cpu_s = f"{d['pub_cpu_pct']}/{d['sub_cpu_pct']}/{d['total_cpu_pct']}%"
            else:
                cpu_s = f"-/-/{d['total_cpu_pct']}%"
            print(
                f"| {d.get('pubs', 1)} | {subs_s} | {d['rate']} | {str(d['async']).lower()} | {d['coalesce_us']} "
                f"| {sbp_s} | {d.get('bp_waits', 0)} | {d['received']}/{d['expected']} "
                f"| {d['loss']} | {d['overrun_events']}({d['overrun_skipped']}) | {d['pub_ms']} | {d['all_sub_ms']} "
                f"| {d['avg_us']} | {d['p99_us']} | {d['p999_us']} | {d['doorbell_pct']}% | {d['max_ring_occ_pct']}% "
                f"| {cpu_s} | {d['avg_sub_pss_kb']} | {st} |"
            )
        print()

    if sust:
        print("### Sustained Rate Continuous Test\n")
        print("| Target(msg/s) | Achieved(msg/s) | RateMet | Subs | Stage(s) | Pub/Target | Recv/Expected | Loss | Ov(Sk) | BPWaits | AllSub(ms) | Avg(us) | P99(us) | P99.9(us) | 1sP99 Min/Max(us) | DB% | Occ% | Pub/Sub/TotCPU% | PSS(KB) | Gate | Status |")
        print("|---:|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---:|---:|---|---:|---|---|")
        for d in sust:
            gate = "HARD" if d.get("strict_gate") else "STRESS"
            st = "PASS" if d.get("pass") else "FAIL"
            rmet = ("YES" if d["rate_met"] else "NO") if "rate_met" in d else "N/A"
            pt = f"{d.get('published', '-')}/{d.get('target_count', '-')}"
            asub = d.get("all_sub_ms", "-")
            if "pub_cpu_pct" in d and "sub_cpu_pct" in d:
                cpu_s = f"{d['pub_cpu_pct']}/{d['sub_cpu_pct']}/{d['total_cpu_pct']}%"
            else:
                cpu_s = f"-/-/{d['total_cpu_pct']}%"
            print(
                f"| {d['target_rate']} | {d['achieved_rate']} | {rmet} | {d['subs']} | {d['stage_sec']} | {pt} "
                f"| {d['received']}/{d['expected']} | {d['loss']} | {d['overrun_events']}({d['overrun_skipped']}) "
                f"| {d['bp_waits']} | {asub} | {d['avg_us']} | {d['p99_us']} | {d['p999_us']} "
                f"| {d['p99_1s_min_us']}/{d['p99_1s_max_us']} | {d['doorbell_pct']}% | {d['max_ring_occ_pct']}% "
                f"| {cpu_s} | {d['avg_sub_pss_kb']} | {gate} | {st} |"
            )
        print()

    if bcyc:
        print("### Periodic Burst + Rest Cycle Test\n")
        print("| Burst | Cycles | Rest(ms) | Subs | Recv/Expected | Loss | Ov(Sk) | BPWaits | PubAvg(ms) | SubAvg(ms) | C1(ms) | SubP95(ms) | WakeP99(us) | P99(us) | P99.9(us) | Occ% | RestCPU%(proc) | PSS(KB) | Gate | Status |")
        print("|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---|")
        for d in bcyc:
            gate = "HARD" if d.get("strict_gate") else "STRESS"
            st = "PASS" if d.get("pass") else "FAIL"
            c1 = d.get("cycle_1_all_sub_ms", "-")
            print(
                f"| {d['burst_count']} | {d['cycles']} | {d['rest_ms']} | {d['subs']} "
                f"| {d['received']}/{d['expected']} | {d['loss']} | {d['overrun_events']}({d['overrun_skipped']}) "
                f"| {d['bp_waits']} | {d['cycle_pub_ms_avg']} | {d['cycle_all_sub_ms_avg']} | {c1} | {d['cycle_all_sub_ms_p95']} "
                f"| {d['cold_wake_p99_us']} | {d['p99_us']} | {d['p999_us']} | {d['max_ring_occ_pct']}% "
                f"| {d['rest_idle_cpu_per_proc_pct']}% | {d['avg_sub_pss_kb']} | {gate} | {st} |"
            )
        if brun:
            brun_fail = sum(1 for r in brun if not r.get("pass"))
            brun_loss = sum(r.get("loss", 0) for r in brun)
            print(f"\n_Raw per-cycle `burst_run` records logged: {len(brun)} (not double-counted above; failed={brun_fail}, loss={brun_loss})_")
        print()

    if mixed or chaos or idle:
        print("### Mixed / Chaos / Idle Verification\n")
        print("| Test | Details | CPU / Idle | Integrity | Status |")
        print("|---|---|---|---|---|")
        for d in mixed:
            st = "PASS" if d.get("pass") else "FAIL"
            det = f"HF:{d['hf_subs']}({d['hf_recv']}/{d['hf_expected']}), LF:{d['lf_subs']}({d['lf_recv']}/{d['lf_expected']}), Idle:{d['idle_subs']}({d['idle_recv']}/{d['idle_expected']}), dur={d.get('duration_s',0)}s"
            if "rate_met" in d:
                det += f", route={'sync' if d.get('sync_route') else 'legacy'}, Pub={d.get('hf_published')}/{d.get('hf_target')}, RateMet={d['rate_met']}"
                if d.get("sync_route"):
                    det += f", API Avg/P99/Max={d.get('hf_api_avg_us')}/{d.get('hf_api_p99_us')}/{d.get('hf_api_max_us')}us, SendFail={d.get('send_failures')}"
            cpu = f"Total {d['total_cpu_pct']}% / IdleGroup {d['idle_cpu_pct']}% / DB {d['doorbell_pct']}%"
            integ = f"HF_Ov={d['hf_ov']}, Idle_Ov={d['idle_ov']}, BP={d.get('bp_waits',0)}"
            print(f"| mixed | {det} | {cpu} | {integ} | {st} |")
        for d in chaos:
            st = "PASS" if d.get("pass") else "FAIL"
            det = f"SurvivingSubs {d['surviving_subs_ok']}/{d['surviving_subs']}, Dynamic+Subs {d['dynamic_subs_ok']}/{d['dynamic_subs']}, HostRecv={d['host_recv']}"
            integ = f"corrupt={d['corrupt']}, self_echo={d['self_echo']}"
            print(f"| chaos | {det} | - | {integ} | {st} |")
        for d in idle:
            st = "PASS" if d.get("pass") else "FAIL"
            det = f"{d['subs']} Subs + 1 Host, wall={d['wall_s']}s"
            if "rate_met" in d:
                det += f", route={'sync' if d.get('sync_route') else 'legacy'}, Pub={d.get('hf_published')}/{d.get('hf_target')}, RateMet={d['rate_met']}"
                if d.get("sync_route"):
                    det += f", API Avg/P99/Max={d.get('hf_api_avg_us')}/{d.get('hf_api_p99_us')}/{d.get('hf_api_max_us')}us, SendFail={d.get('send_failures')}"
            cpu = f"Total {d['total_cpu_pct']}% ({d['per_proc_cpu_pct']}%/proc)"
            print(f"| idle | {det} | {cpu} | 0 traffic | {st} |")
        print()

    rchecks = [r for r in recs if r.get("test") == "route_check"]
    if rchecks:
        print("### Route & Fault-Injection Contract Checks\n")
        print("| Basic | DynamicRestart | DoorbellFailRecovery (Fail/Rec) | BPSatPostLock (Pub/Rej/MaxOcc) | Status |")
        print("|---|---|---|---|---|")
        for d in rchecks:
            b_ok = d.get("basic", d.get("pass"))
            dyn  = d.get("dynamic_restart", "-")
            dbf  = f"{d.get('doorbell_fail_recovery', '-')} ({d.get('doorbell_failed', 0)}/{d.get('doorbell_recovered', 0)})" if "doorbell_fail_recovery" in d else "-"
            bps  = f"{d.get('bp_saturation_post_lock', '-')} ({d.get('bp_sat_published', 0)}/{d.get('bp_sat_rejected', 0)}/{d.get('bp_sat_max_occ', 0)})" if "bp_saturation_post_lock" in d else "-"
            print(f"| {b_ok} | {dyn} | {dbf} | {bps} | {'PASS' if d.get('pass') else 'FAIL'} |")
        print()

    topology = [r for r in recs if r.get("test") == "topology" and not r.get("duplex")]
    if topology:
        print("### Topology (applications, publishers, topic memberships)\n")
        print("| Apps | Pubs | Topics | Overlap | Coal min | WLock/RetLim | Rate | Published | Recv/Expected | SendFail (W/BP/RetOk/RetFl) | API P99/Max us | CPU us | PSS KB | Status |")
        print("|---:|---:|---:|---:|---:|---|---:|---:|---:|---:|---:|---:|---:|---|")
        for d in topology:
            pol = f"{d.get('writer_lock_wait_us', '-')}/{d.get('retry_limit', '-')}"
            txf = f"{d['send_failures']} ({d.get('writer_busy',0)}/{d.get('bp_rejected',0)}/{d.get('retry_success',0)}/{d.get('retry_fail',0)})"
            print(f"| {d['apps']} | {d['pubs']} | {d['topics']} | {d['overlap']} | {d['coalesce_min_peers']} | {pol} | {d['rate']} | {d['published']} | {d['received']}/{d['expected']} | {txf} | {d['api_p99_us']}/{d['api_max_us']} | {d['cpu_us']} | {d['total_pss_kb']} | {'PASS' if d['pass'] else 'FAIL'} |")
        print()
    duplex = [r for r in recs if r.get("test") == "topology" and r.get("duplex")]
    if duplex:
        print("### Duplex IPC (every application sends and receives)\n")
        print("| Apps (Tx/Rx) | HF pub/sub | HF/LF top | Layout | Mode | WLock/RetLim | HF/LF pub | LF@Rest | Total recv/exp | HF P99/99.9 us | LF P99/99.9 us | DBDel Avg/P99 us | TxFail (W/BP/RetOk/RetFl) | CPU us | PSS KB | Status |")
        print("|---:|---:|---:|---|---|---|---:|---:|---:|---:|---:|---:|---|---:|---:|---|")
        for d in duplex:
            bcyc = d.get("burst_cycles", 0)
            mode = f"Burst x{bcyc}" if bcyc else f"Rate {d['rate']}"
            pol  = f"{d.get('writer_lock_wait_us', '-')}/{d.get('retry_limit', '-')}"
            hfp  = f"{d['hf_p99_us']}/{d.get('hf_p999_us', '-')}"
            lfp  = f"{d['lf_p99_us']}/{d.get('lf_p999_us', '-')}"
            dbd  = f"{d.get('doorbell_delay_avg_us', '-')}/{d.get('doorbell_delay_p99_us', '-')}"
            txf  = f"{d['send_failures']} ({d.get('writer_busy',0)}/{d.get('bp_rejected',0)}/{d.get('retry_success',0)}/{d.get('retry_fail',0)})"
            lfr  = d.get("lf_during_hf_rest", 0)
            print(f"| {d['apps']} ({d['duplex_nodes']}) | {d['pubs']}/{d['hf_receivers']} | {d['topics']}/{d['lf_topics']} | {d['layout']} | {mode} | {pol} | {d['published']}/{d['lf_published']} | {lfr} | {d['received']}/{d['expected']} | {hfp} | {lfp} | {dbd} | {txf} | {d['cpu_us']} | {d['total_pss_kb']} | {'PASS' if d['pass'] else 'FAIL'} |")
        print()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
