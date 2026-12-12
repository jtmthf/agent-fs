#!/usr/bin/env python3
"""Render benchmark results (JSON lines + fio JSON) as markdown tables.

usage: benchmarks/report.py RESULTS_DIR [RESULTS_DIR...] > report.md
Every number printed comes from a results file; nothing is estimated.
"""
import glob
import json
import re
import os
import statistics
import sys
from collections import defaultdict

TARGET_ORDER = ["ext4", "zfs", "agentfs", "overlay", "nbd", "juicefs"]
TARGET_NAMES = {
    "ext4": "ext4 (local)",
    "zfs": "ZFS (local)",
    "agentfs": "agentfs FUSE",
    "overlay": "B: overlay",
    "nbd": "C: NBD+ext4",
    "juicefs": "JuiceFS",
}


def base(t):
    return t.split(" [")[0]


def name(t):
    return TARGET_NAMES.get(base(t), base(t)) + t[len(base(t)):]


def ordered(ts):
    """Known targets in TARGET_ORDER; labelled variants right after their base."""
    ts = {t for t in ts if base(t) in TARGET_ORDER}
    return sorted(ts, key=lambda t: (TARGET_ORDER.index(base(t)), t))


def load(dirs):
    rows, fio, bench = [], {}, []
    for d in dirs:
        dir_rows = []
        for f in glob.glob(os.path.join(d, "*.jsonl")):
            # Decode a stream of JSON values (one per line normally). Accounting
            # rows written by run.sh before 2026-12-12 07:20 spanned several
            # lines and could carry a trailing comma.
            text = re.sub(r",\s*}", "}", open(f).read())
            dec, i = json.JSONDecoder(), 0
            while True:
                while i < len(text) and text[i].isspace():
                    i += 1
                if i >= len(text):
                    break
                r, i = dec.raw_decode(text, i)
                (bench if "bench" in r else dir_rows).append(r)
        # A run with a non-default label (e.g. simulated latency) becomes its
        # own column instead of being merged with the default run.
        lab = next((r.get("label") for r in dir_rows if r.get("label") not in (None, "default")), None)
        suffix = f" [{lab}]" if lab else ""
        for r in dir_rows:
            r["target"] += suffix
        rows += dir_rows
        for f in glob.glob(os.path.join(d, "fio.*.json")):
            parts = os.path.basename(f).split(".")
            target, kind = parts[1], ".".join(parts[2:-1])  # kind: write, read, read.cold, randread
            target += suffix
            try:
                j = json.load(open(f))
            except json.JSONDecodeError:
                continue
            job = j["jobs"][0]
            io = job["read"] if job["read"]["io_bytes"] else job["write"]
            fio.setdefault((target, kind), []).append({
                "mib_s": io["bw_bytes"] / 2**20,
                "iops": io["iops"],
                "p50_us": io.get("clat_ns", {}).get("percentile", {}).get("50.000000", 0) / 1000,
                "p99_us": io.get("clat_ns", {}).get("percentile", {}).get("99.000000", 0) / 1000,
            })
    return rows, fio, bench


def fmt_s(x):
    if x is None:
        return "fail"
    if x < 1:
        return f"{x*1000:.0f} ms"
    return f"{x:.2f} s"


def human(n):
    n = float(n)
    for u in ["B", "KiB", "MiB", "GiB"]:
        if n < 1024:
            return f"{n:.0f} {u}" if u == "B" else f"{n:.1f} {u}"
        n /= 1024
    return f"{n:.1f} TiB"


def workload_table(rows, phase, workloads, title, note=""):
    by = defaultdict(list)
    targets = set()
    for r in rows:
        if r.get("phase") != phase or r["workload"] not in workloads:
            continue
        targets.add(r["target"])
        by[(r["workload"], r["target"])].append(r["seconds"])
    ts = ordered(targets)
    if not ts:
        return ""
    out = [f"### {title}\n"]
    if note:
        out.append(note + "\n")
    out.append("| workload | " + " | ".join(name(t) for t in ts) + " |")
    out.append("|---|" + "---:|" * len(ts))
    for w in workloads:
        cells = []
        base = None
        for t in ts:
            v = by.get((w, t))
            if not v:
                cells.append("–")
                continue
            if any(x is None for x in v):
                cells.append("fail")
                continue
            m = statistics.median(v)
            if t == "ext4":
                base = m
            cell = fmt_s(m)
            if base and t != "ext4" and base > 0:
                cell += f" ({m/base:.1f}×)"
            cells.append(cell)
        out.append(f"| {w} | " + " | ".join(cells) + " |")
    return "\n".join(out) + "\n"


def med(xs):
    xs = [x for x in xs if x is not None]
    return statistics.median(xs) if xs else None


def by_target(rows, workload):
    out = defaultdict(list)
    for r in rows:
        if r["workload"] == workload:
            out[r["target"]].append(r)
    return {t: out[t] for t in ordered(out)}


def transfer_table(rows):
    per = defaultdict(list)
    for r in rows:
        if r["target"] == "agentfs" and r["workload"].endswith("_transfer"):
            per[r["workload"][:-9]].append(r.get("transfer", {}))
    if not per:
        return ""
    out = [f"| {w} | {human(med([t.get('fetched_bytes') for t in ts]))} | {med([t.get('fetches') for t in ts]):.0f} | {len(ts)} |"
           for w, ts in per.items()]
    return ("### agentfs bytes fetched during cold runs (cumulative per fresh mount, median of runs)\n\n"
            "| cold workload | fetched from object storage | fetch RPCs | runs |\n|---|---:|---:|---:|\n" + "\n".join(out) + "\n")


def fio_table(fio, rows=()):
    if not fio:
        return ""
    ts = ordered(k[0] for k in fio)
    # Sequential read throughput comes from the timed rows (1 GiB / seconds):
    # runs before 2026-12-12 16:45 wrote the cold and warm fio JSON to the
    # same file, so only the warm one survived.
    def seq(t, phase):
        m = med([r["seconds"] for r in rows if r["target"] == t and r["workload"] == "fio_seq_read_1g" and r["phase"] == phase])
        return "–" if not m else f"{1024 / m:.0f}"
    extra = [f"| sequential read 1M, {ph} (MiB/s, from timing) | " + " | ".join(seq(t, ph) for t in ts) + " |" for ph in ("cold", "warm")]
    out = ["### fio (1 GiB file, median of runs)\n", "| test | " + " | ".join(name(t) for t in ts) + " |", "|---|" + "---:|" * len(ts)]
    for kind, label, key in [("write", "sequential write 1M (MiB/s)", "mib_s"), ("randread", "random read 4K, 15 s from a cold start (IOPS)", "iops")]:
        cells = []
        for t in ts:
            v = fio.get((t, kind))
            if not v:
                cells.append("–")
                continue
            c = f"{med([x[key] for x in v]):.0f}"
            if kind == "randread":
                c += f" (p99 {med([x['p99_us'] for x in v]):.0f} µs)"
            cells.append(c)
        out.append(f"| {label} | " + " | ".join(cells) + " |")
        if kind == "write":
            out += extra
    return "\n".join(out) + "\n"


def misc_table(rows):
    s = ""
    ds = by_target(rows, "dataset")
    if ds:
        s += "### Workspace size after the write phase\n\n| target | files | bytes | runs |\n|---|---:|---:|---:|\n"
        for t, rs in ds.items():
            s += f"| {name(t)} | {med([r.get('files') for r in rs]):.0f} | {human(med([r.get('bytes') for r in rs]))} | {len(rs)} |\n"
        s += "\n"
    out = []
    for k in ["unmount_checkpoint", "overlay_commit", "detach_checkpoint"]:
        for t, rs in by_target(rows, k).items():
            v = [r["seconds"] for r in rs if r["seconds"] is not None]
            # The largest publish in each run is the one carrying the 1 GiB fio file.
            runs = defaultdict(list)
            for r in rs:
                if r["seconds"] is not None:
                    runs[r["run"]].append(r["seconds"])
            big = med([max(x) for x in runs.values()])
            out.append(f"| {name(t)} | {k} | {len(v)} | {fmt_s(med(v))} | {fmt_s(big)} | {len(runs)} |")
    if out:
        s += ("### Publishing cost of the agentfs variants (each cold reset)\n\n"
              "Most publishes carry small changes; the largest in each run carries the 1 GiB fio file.\n\n"
              "| target | operation | publishes | median | largest (1 GiB file), median of runs | runs |\n|---|---|---:|---:|---:|---:|\n"
              + "\n".join(out) + "\n")
    return s


def accounting_table(rows):
    acc = by_target(rows, "accounting")
    if not acc:
        return ""
    s = ("### Resource accounting per target run (median of runs)\n\n"
         "| target | FS daemon CPU (s) | FS daemon max RSS | DB transactions | object requests | object bytes read | object bytes written | local cache | runs |\n"
         "|---|---:|---:|---:|---:|---:|---:|---:|---:|\n")
    def v(rs, k, f=lambda x: f"{x:.0f}"):
        # JuiceFS and the local filesystems don't go through afs-server.
        if base(rs[0]["target"]) in ("ext4", "zfs", "juicefs") and k in ("db_tx", "obj_requests", "obj_bytes_read", "obj_bytes_written"):
            return "–"
        m = med([r.get(k) for r in rs])
        return "–" if m is None else f(m)
    for t, rs in acc.items():
        s += (f"| {name(t)} | {v(rs, 'daemon_cpu_s', lambda x: f'{x:.1f}')} | {v(rs, 'daemon_rss_kb', lambda x: human(x * 1024))} | "
              f"{v(rs, 'db_tx')} | {v(rs, 'obj_requests')} | {v(rs, 'obj_bytes_read', human)} | {v(rs, 'obj_bytes_written', human)} | "
              f"{v(rs, 'cache_bytes', human)} | {len(rs)} |\n")
    s += ("\nDB transactions and object requests are counted by afs-server, so they cover only the agentfs targets. "
          "JuiceFS talks to PostgreSQL and S3 directly.\n")
    return s + "\n"


def bench_tables(bench):
    s = ""
    groups = defaultdict(list)
    for b in bench:
        groups[b["bench"]].append(b)
    if "chunking" in groups:
        s += ("### Chunking, packing and compression configurations\n\n"
              "Dataset: generated source tree plus one 128 MiB random file. v2 inserts 100 bytes in the middle of the big file and edits 1% of the small files. Cold read = fresh client, empty cache, read everything.\n\n"
              "| config | v1 commit | v1 objects / packs / PUTs | v1 stored | v2 new stored | v2 dedup hits | cold read | cold fetch RPCs | cold MiB/s |\n|---|---:|---:|---:|---:|---:|---:|---:|---:|\n")
        for b in groups["chunking"]:
            s += (f"| {b['config']} | {fmt_s(b['v1_commit_s'])} | {b['v1_objects']} / {b['v1_packs']} / {b['v1_puts']} | {human(b['v1_stored_bytes'])} | "
                  f"{human(b['v2_new_stored_bytes'])} | {b['v2_dedup_hits']} | {fmt_s(b['cold_read_s'])} | {b['cold_fetch_requests']} | {b['cold_read_mib_s']:.0f} |\n")
        s += f"\nLogical dataset size: {human(groups['chunking'][0]['logical_bytes'])}, {groups['chunking'][0]['files']} files.\n\n"
    if "branch_create" in groups:
        b = groups["branch_create"][0]
        s += (f"### Branch fan-out\n\n{b['branches']} branches created from one snapshot of a {b['tree_files']}-file tree: "
              f"total {fmt_s(b['total_s'])}, p50 {b['p50_ms']:.1f} ms, p99 {b['p99_ms']:.1f} ms per branch (SDK → RPC → PostgreSQL), "
              f"physical storage growth {human(b['physical_bytes_delta'])}.\n\n")
    if "concurrent_agents" in groups:
        s += "| concurrent agents (one branch each) | wall time | attach p50 / p99 | checkpoint p50 / p99 |\n|---:|---:|---:|---:|\n"
        for b in groups["concurrent_agents"]:
            s += f"| {b['agents']} | {fmt_s(b['wall_s'])} | {b['open_p50_ms']:.0f} / {b['open_p99_ms']:.0f} ms | {b['checkpoint_p50_ms']:.0f} / {b['checkpoint_p99_ms']:.0f} ms |\n"
        s += "\n"
    if "checkpoint_per_turn" in groups:
        b = groups["checkpoint_per_turn"][0]
        s += (f"### Checkpoint per agent turn\n\n{b['turns']} turns on a {b['tree_files']}-file tree, 1–5 files edited per turn: "
              f"checkpoint p50 {b['p50_ms']:.1f} ms, p95 {b['p95_ms']:.1f} ms, max {b['max_ms']:.1f} ms; "
              f"{b['objects_per_turn']:.1f} new objects and {human(b['stored_bytes_per_turn'])} stored per turn.\n\n")
    if "hydration" in groups:
        setup = groups.get("hydration_setup", [{}])[0]
        s += (f"### Partial hydration of a large snapshot\n\nSnapshot: {human(setup.get('logical_bytes', 0))} in {setup.get('files', '?')} files. Every row is a fresh client with an empty cache.\n\n"
              "| case | time | fetched | fetch RPCs | fraction of snapshot fetched | read amplification |\n|---|---:|---:|---:|---:|---:|\n")
        for b in groups["hydration"]:
            s += (f"| {b['case']} | {fmt_s(b['seconds'])} | {human(b['fetched_bytes'])} | {b['fetches']} | "
                  f"{100*b['fetched_bytes']/b['logical_bytes']:.3f}% | {b.get('amplification', 0) and f'{b['amplification']:.2f}×' or '–'} |\n")
        s += "\n"
    if "meta_scale" in groups:
        s += ("### Metadata scale\n\n| files | initial commit | edit 10 files: commit / dirs rewritten | diff (changes / dirs compared / skipped) | cold attach | snapshot |\n"
              "|---:|---:|---:|---:|---:|---:|\n")
        for b in groups["meta_scale"]:
            s += (f"| {b['files']} | {fmt_s(b['commit_s'])} | {fmt_s(b['edit10_commit_s'])} / {b['edit10_dirs_written']} | "
                  f"{fmt_s(b['diff_s'])} ({b['diff_changes']} / {b['diff_dirs_compared']} / {b['diff_dirs_skipped']}) | {fmt_s(b['attach_s'])} | {fmt_s(b['snapshot_s'])} |\n")
        s += "\n"
    return s


def versioning_table(rows):
    ops = ["snapshot", "snapshot_by_copy", "branch_create", "branch_by_copy", "branch_create_all", "diff_10_edits", "restore",
           "export_full_to_s3", "export_incremental_to_s3", "restore_on_new_machine"]
    vr = [r for r in rows if r["workload"] in ops]
    if not vr:
        return ""
    s = ("### Versioning operations (median of runs; range in brackets)\n\n"
         "| operation | target | time | runs | detail |\n|---|---|---:|---:|---|\n")
    for op in ops:
        for t, rs in by_target(vr, op).items():
            v = [r["seconds"] for r in rs if r["seconds"] is not None]
            if not v:
                continue
            rng = f" [{fmt_s(min(v))}–{fmt_s(max(v))}]" if len(v) > 1 else ""
            detail = []
            for k in ["n", "p99", "bytes", "bytes_transferred", "note"]:
                vals = [r[k] for r in rs if k in r]
                if not vals:
                    continue
                if k == "note":
                    detail.append(vals[0])
                elif k == "n":
                    detail.append(f"n={vals[0]} per run")
                elif k == "p99":
                    detail.append(f"p99 {fmt_s(med([float(x) for x in vals]))}")
                else:
                    detail.append(f"{k.replace('_', ' ')} {human(med(vals))}")
            label = "p50 " if rs[0]["phase"] == "p50" else ""
            s += f"| {op} | {name(t)} | {label}{fmt_s(med(v))}{rng} | {len(v)} | {'; '.join(detail)} |\n"
    return s + "\n"


def main():
    rows, fio, bench = load(sys.argv[1:])
    labels = sorted({r.get("label", "") for r in rows + bench})
    print(f"<!-- generated by benchmarks/report.py from {', '.join(sys.argv[1:])}; labels: {labels} -->\n")
    write = ["clone", "go_deps_copy", "go_build", "pnpm_install", "go_rebuild_incremental",
             "small_create_10k", "small_delete_10k", "git_checkout", "rename_10k", "large_file_partial_update"]
    warm = ["git_status", "git_diff", "find", "stat_all", "rg", "tsc", "small_stat_10k", "concurrent_rg_8"]
    cold = ["git_status", "find", "stat_all", "rg", "read_node_modules", "tsc", "go_build"]
    print(workload_table([r for r in rows if r["phase"] in ("write", "compile")] , "write", write, "Write-heavy developer workloads (median of runs; one sample per run)"))
    print(workload_table(rows, "compile", ["tsc"], "Type checking right after install (page cache warm)"))
    print(workload_table(rows, "warm", warm, "Warm caches (median of all repetitions across runs)"))
    print(workload_table(rows, "cold", cold, "Cold caches (each row starts from an empty client cache and dropped kernel caches)",
                         "For agentfs, cold means a fresh mount whose local cache was deleted: data comes from object storage through the server. "
                         "go_build here finds its Go build cache on the filesystem, so it measures a cached build (reads only)."))
    print(transfer_table(rows))
    print(fio_table(fio, rows))
    print(misc_table(rows))
    print(accounting_table(rows))
    print(versioning_table(rows))
    print(bench_tables(bench))


if __name__ == "__main__":
    main()
