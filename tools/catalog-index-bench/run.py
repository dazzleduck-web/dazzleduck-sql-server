#!/usr/bin/env python3
"""Benchmarks candidate indexes on a Postgres-backed DuckLake catalog. See README.md.

Steps: generate a skewed catalog into database `base` (cloned from `catalog`, which DuckLake created),
build the spec indexes, churn it with merge and ingest commits, then for each configuration in
configs/ clone `base`, add the configuration's indexes and measure reads (EXPLAIN ANALYZE) and
writes (pgbench). Results go to results/<timestamp>/.

Needs psql and pgbench on PATH and PG* environment variables pointing at the server.
"""
import argparse
import datetime
import json
import os
import pathlib
import re
import statistics
import subprocess
import sys

HERE = pathlib.Path(__file__).resolve().parent
MiB = 1024 * 1024
TIERS = {"minor": (0, 8 * MiB), "major": (8 * MiB, 64 * MiB), "mega": (64 * MiB, 256 * MiB)}


def psql(db, sql=None, file=None, variables=None, quiet=True):
    cmd = ["psql", "-X", "-At", "-v", "ON_ERROR_STOP=1", "-d", db]
    for k, v in (variables or {}).items():
        cmd += ["-v", f"{k}={v}"]
    cmd += ["-f", str(file)] if file else ["-c", sql]
    out = subprocess.run(cmd, capture_output=True, text=True)
    if out.returncode != 0:
        sys.exit(f"psql failed on {db}: {out.stderr.strip()}")
    return out.stdout.strip()


def log(msg):
    print(f"[{datetime.datetime.now():%H:%M:%S}] {msg}", flush=True)


def generate(args):
    psql("postgres", "DROP DATABASE IF EXISTS base")
    psql("postgres", "CREATE DATABASE base TEMPLATE catalog STRATEGY FILE_COPY")
    log(f"generating {args.files:,} files")
    psql("base", file=HERE / "02_generate.sql", variables={
        "files": args.files, "big_pct": args.big_pct, "small_tables": args.small_tables,
        "snapshots": args.snapshots, "retired_pct": args.retired_pct, "delete_pct": args.delete_pct})
    psql("base", file=HERE / "configs" / "base_spec.sql")
    log(f"churning: {args.churn_merges} merge and {args.churn_merges * 3} ingest commits")
    pgbench("base", args, transactions=args.churn_merges)
    psql("base", "VACUUM ANALYZE")
    psql("postgres", "CHECKPOINT")


def pgbench(db, args, seconds=None, transactions=None):
    cmd = ["pgbench", "-n", "-c", str(args.clients), "-j", str(args.clients), "-D", f"files={args.files}",
           "-f", f"{HERE / 'ingest_commit.sql'}@3", "-f", f"{HERE / 'merge_commit.sql'}@1"]
    if seconds:
        cmd += ["-T", str(seconds)]
    else:
        cmd += ["-t", str(max(1, transactions * 4 // args.clients))]
    out = subprocess.run(cmd + [db], capture_output=True, text=True)
    if out.returncode != 0:
        sys.exit(f"pgbench failed: {out.stderr.strip()}")
    return out.stdout


def parse_pgbench(text):
    res = {"tps": float(re.search(r"tps = ([\d.]+)", text).group(1))}
    for name in ("ingest_commit", "merge_commit"):
        block = text[text.index(name):]
        res[name + "_tps"] = float(re.search(r"tps = ([\d.]+)", block).group(1))
        res[name + "_ms"] = float(re.search(r"latency average = ([\d.]+) ms", block).group(1))
    return res


def read_cases(args):
    stmts = {}
    for line in (HERE / "reads.sql").read_text().splitlines():
        if line.strip() and not line.startswith("--"):
            name, sql = line.split("|", 1)
            stmts[name] = sql
    snap = args.snapshots
    small = 100 + args.small_tables // 2
    cases = []
    for tid, tname in ((1, "big"), (small, "small")):
        for tier in ("minor", "mega"):
            mn, mx = TIERS[tier]
            for name in ("merge.candidates", "merge.file_list"):
                cases.append((name, f"{tname}/{tier}", stmts[name], dict(tid=tid, mn=mn, mx=mx)))
        for name in ("merge.partition_values_by_table", "merge.delete_files", "merge.delete_file_list"):
            cases.append((name, tname, stmts[name], dict(tid=tid)))
        cases.append(("query.file_list", tname, stmts["query.file_list"], dict(tid=tid, snap=snap)))
    cases.append(("merge.partition_values_all", "all", stmts["merge.partition_values_all"], {}))
    for tier in TIERS:
        cases.append((f"discovery", tier, (HERE / f"discovery_{tier}.sql").read_text(), {}))
    return cases


def render(sql, params):
    for k, v in params.items():
        sql = sql.replace(f":{k}", str(v))
    return sql.rstrip().rstrip(";")


def plan_summary(node, out):
    rel = node.get("Relation Name")
    if rel in ("ducklake_data_file", "ducklake_file_partition_value", "ducklake_delete_file"):
        kind = node["Node Type"].replace(" Scan", "").replace("Index Only", "IdxOnly").replace("Bitmap Heap", "Bitmap")
        idx = node.get("Index Name")
        if not idx:
            child = (node.get("Plans") or [{}])[0]
            idx = child.get("Index Name")
        out.append(f"{rel.replace('ducklake_', '')}:{kind}" + (f"({idx})" if idx else ""))
    for child in node.get("Plans", []):
        plan_summary(child, out)
    return out


def measure_reads(db, cases, reps):
    rows = []
    for name, case, sql, params in cases:
        q = render(sql, params)
        times, plan = [], None
        for i in range(reps + 2):
            res = json.loads(psql(db, f"EXPLAIN (ANALYZE, BUFFERS, TIMING OFF, FORMAT JSON) {q}"))[0]
            if i >= 2:
                times.append(res["Execution Time"])
            plan = res
        top = plan["Plan"]
        buffers = top.get("Shared Hit Blocks", 0) + top.get("Shared Read Blocks", 0)
        scans = sorted(set(plan_summary(top, [])))
        rows.append(dict(statement=name, case=case, ms=round(statistics.median(times), 2),
                         buffers=buffers, rows=int(top.get("Actual Rows") or 0), plan="; ".join(scans)))
    return rows


def measure_config(cfg, args, cases):
    db = "cfg_" + cfg.stem.split("_")[0].lower()
    psql("postgres", f"DROP DATABASE IF EXISTS {db}")
    psql("postgres", f"CREATE DATABASE {db} TEMPLATE base STRATEGY FILE_COPY")
    psql(db, file=cfg)
    psql(db, "VACUUM ANALYZE")
    psql("postgres", "CHECKPOINT")
    log(f"{cfg.stem}: reads")
    reads = measure_reads(db, cases, args.reps)
    sizes = psql(db, """SELECT indexrelname || '=' || pg_relation_size(indexrelid)
                        FROM pg_stat_user_indexes
                        WHERE relname IN ('ducklake_data_file', 'ducklake_file_partition_value',
                                          'ducklake_delete_file', 'ducklake_file_column_stats')
                        ORDER BY 1""").splitlines()
    log(f"{cfg.stem}: writes ({args.write_seconds}s, {args.clients} clients)")
    psql("postgres", "CHECKPOINT")
    lsn0 = psql(db, "SELECT pg_current_wal_lsn()")
    text = pgbench(db, args, seconds=args.write_seconds)
    wal = int(psql(db, f"SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), '{lsn0}')"))
    writes = parse_pgbench(text)
    txns = int(re.search(r"number of transactions actually processed: (\d+)", text).group(1))
    writes["wal_bytes_per_txn"] = wal // max(txns, 1)
    psql("postgres", f"DROP DATABASE {db}")
    return dict(config=cfg.stem, comment=cfg.read_text().splitlines()[0].lstrip("- "),
                reads=reads, writes=writes, index_bytes=dict(s.split("=") for s in sizes))


def report(results, args, outdir):
    md = [f"# Catalog index benchmark — {args.files:,} files, {args.big_pct}% in one table, "
          f"{args.small_tables} small tables\n",
          f"Postgres: `{psql('postgres', 'SHOW server_version')}`. Reads: median of {args.reps} "
          f"`EXPLAIN (ANALYZE, BUFFERS, TIMING OFF)` runs, warm cache. Writes: pgbench, "
          f"{args.clients} clients, {args.write_seconds}s, 3 ingest : 1 merge commit.\n"]
    for r in results:
        md.append(f"- **{r['config']}** — {r['comment']}")
    md.append("\n## Reads (ms, median)\n")
    cfgs = [r["config"].split("_")[0] for r in results]
    md.append("| statement | case | rows | " + " | ".join(cfgs) + " |")
    md.append("|---|---|---|" + "---|" * len(cfgs))
    for i, row in enumerate(results[0]["reads"]):
        cells = [f"{r['reads'][i]['ms']}" for r in results]
        md.append(f"| `{row['statement']}` | {row['case']} | {row['rows']} | " + " | ".join(cells) + " |")
    md.append("\n## Plans (scans of the file tables)\n")
    md.append("| statement | case | " + " | ".join(cfgs) + " |")
    md.append("|---|---|" + "---|" * len(cfgs))
    for i, row in enumerate(results[0]["reads"]):
        cells = [r["reads"][i]["plan"] or "-" for r in results]
        md.append(f"| `{row['statement']}` | {row['case']} | " + " | ".join(cells) + " |")
    md.append("\n## Writes\n")
    md.append("| config | total tps | ingest ms | merge ms | WAL bytes/txn | extra index MB |")
    md.append("|---|---|---|---|---|---|")
    base = {k for k in results[0]["index_bytes"]}
    for r in results:
        w = r["writes"]
        extra = sum(int(v) for k, v in r["index_bytes"].items() if k not in base) / MiB
        md.append(f"| {r['config']} | {w['tps']:.0f} | {w['ingest_commit_ms']:.2f} | {w['merge_commit_ms']:.2f} "
                  f"| {w['wal_bytes_per_txn']:,} | {extra:.1f} |")
    md.append("\n## Index sizes (bytes)\n")
    for r in results:
        md.append(f"- {r['config']}: " + ", ".join(f"`{k}` {int(v) / MiB:.1f} MB" for k, v in r["index_bytes"].items()))
    (outdir / "results.md").write_text("\n".join(md) + "\n")
    (outdir / "results.json").write_text(json.dumps(results, indent=2))


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--files", type=int, default=1_000_000)
    p.add_argument("--big-pct", type=int, default=90)
    p.add_argument("--small-tables", type=int, default=20)
    p.add_argument("--snapshots", type=int, default=20_000)
    p.add_argument("--retired-pct", type=int, default=3)
    p.add_argument("--delete-pct", type=int, default=1)
    p.add_argument("--churn-merges", type=int, default=2000)
    p.add_argument("--clients", type=int, default=4)
    p.add_argument("--write-seconds", type=int, default=30)
    p.add_argument("--reps", type=int, default=5)
    p.add_argument("--skip-generate", action="store_true", help="reuse an existing `base` database")
    p.add_argument("--configs", default="", help="comma-separated config prefixes, e.g. A,C (default: all)")
    args = p.parse_args()

    outdir = HERE / "results" / datetime.datetime.now().strftime("%Y%m%d-%H%M%S")
    outdir.mkdir(parents=True)
    if not args.skip_generate:
        generate(args)
    wanted = {c.strip().upper() for c in args.configs.split(",") if c.strip()}
    configs = [c for c in sorted((HERE / "configs").glob("*.sql"))
               if c.stem != "base_spec" and (not wanted or c.stem.split("_")[0].upper() in wanted)]
    cases = read_cases(args)
    results = [measure_config(c, args, cases) for c in configs]
    report(results, args, outdir)
    log(f"done: {outdir / 'results.md'}")


if __name__ == "__main__":
    main()
