"""End-to-end benchmark on the running stacks: upload -> checks -> approval -> send to the stub -> reconciled.

    .venv/Scripts/python -m tests.bench.benchmark 1000 5000 100000 1000000 [--latency-ms 200] [--label tuned]

For each size: a synthetic CSV like the provided file (complete households, unique NINs; tests/stack.make_csv), the
NSIPA Registry stub answering after --latency-ms, then time per stage from Airflow's task instances, peak memory per
container (docker stats, sampled every second) and rows per second. Results are appended to
tests/data/generated/bench/results.jsonl and printed as a Markdown table (docs/performance.md).

Nothing here changes a setting except max_upload_mb / max_upload_rows when a file needs more (Platform Admin, audited).
"""

from __future__ import annotations

import argparse
import sys
import json
import math
import time
from datetime import datetime

from tests.stack import FINAL, GENERATED, Airflow, Api, MemorySampler, Stub, container, jobs, make_csv, scalar

CONTAINERS = {
    container("databridge-jobs", "airflow-worker"): "worker",
    container("databridge-jobs", "airflow-scheduler"): "scheduler",
    container("databridge-be", "backend"): "backend",
    container("databridge-be", "postgres"): "postgres",
    container("databridge-jobs", "nsipa-stub"): "stub",
}
INGEST_STAGES = ["land", "plan", "check", "finish", "cleanup"]
RSS_TASKS = {"land", "check", "finish", "pack", "send_nsipa_registry", "reconcile"}
LOAD_STAGES = ["verify", "pack", "parts_nsipa_registry", "send_nsipa_registry", "reconcile"]


def _ts(s: str | None) -> float | None:
    return datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp() if s else None


def stage_times(airflow: Airflow, dag_id: str, run_id: str, stages: list[str]) -> dict:
    """Per task: wall time from the first start to the last end (mapped tasks together), and mapped count."""
    out = {}
    for t in airflow.tasks(dag_id, run_id):
        s, e = _ts(t.get("start_date")), _ts(t.get("end_date"))
        if s is None or e is None:
            continue
        cur = out.setdefault(t["task_id"], {"start": s, "end": e, "n": 0, "busy": 0.0, "tries": 0})
        cur["start"], cur["end"] = min(cur["start"], s), max(cur["end"], e)
        cur["n"] += 1
        cur["busy"] += e - s
        cur["tries"] = max(cur["tries"], t.get("try_number") or 1)
        if t["task_id"] in RSS_TASKS:
            v = airflow.xcom(dag_id, run_id, t["task_id"], t.get("map_index", -1))
            if isinstance(v, dict) and v.get("peak_rss_mb"):
                cur["rss"] = max(cur.get("rss", 0.0), float(v["peak_rss_mb"]))
    run = airflow.run(dag_id, run_id) or {}
    rs, re_ = _ts(run.get("start_date")), _ts(run.get("end_date"))
    result = {"run_seconds": round(re_ - rs, 1) if rs and re_ else None}
    for name in stages:
        if name in out:
            v = out[name]
            result[name] = {"wall": round(max(0.0, v["end"] - v["start"]), 2), "busy": round(max(0.0, v["busy"]), 2), "tasks": v["n"], "tries": v["tries"],
                            "peak_rss_mb": v.get("rss")}
    # Scheduling overhead: run time not covered by any task.
    covered = sum(v["end"] - v["start"] for v in out.values())
    if result["run_seconds"]:
        result["between_tasks"] = round(max(0.0, result["run_seconds"] - covered), 1)
    return result


def run_one(api: Api, airflow: Airflow, stub: Stub, rows: int, latency_ms: int, label: str) -> dict:
    seed = int(time.time()) % 100000
    t_gen = time.time()
    path = make_csv(rows, seed)
    size_mb = path.stat().st_size / 1048576
    print(f"\n== {rows:,} rows ({size_mb:.0f} MB, generated in {time.time() - t_gen:.0f}s)", flush=True)
    need_mb = math.ceil(size_mb) + 1
    settings = {s["key"]: s["value"] for s in api.call("GET", "/settings/", "admin")[1]}
    if int(settings["max_upload_mb"]) < need_mb:
        api.set_setting("max_upload_mb", need_mb)
    if int(settings["max_upload_rows"]) < rows:
        api.set_setting("max_upload_rows", rows)
    stub.reset()
    stub.config(latency_ms=latency_ms, jitter_ms=0, error_rate=0, error_next=0, timeout_next=0, timeout_rate=0)
    marks = {}
    timeout = max(900, rows / 50)
    with MemorySampler(CONTAINERS) as mem:
        t0 = time.time()
        batch_id = api.upload(path)
        marks["uploaded"] = time.time() - t0
        b = api.wait_status(batch_id, {"PENDING_APPROVAL", "STOPPED"}, timeout,
                            on_change=lambda b: print(f"  {time.time() - t0:8.1f}s  {b['status']}", flush=True))
        marks["checked"] = time.time() - t0
        if b["status"] == "STOPPED":
            raise RuntimeError(f"batch stopped: {b['stop_reason']}")
        t1 = time.time()
        api.approve(batch_id)
        b = api.wait_status(batch_id, FINAL, timeout,
                            on_change=lambda b: print(f"  {time.time() - t0:8.1f}s  {b['status']}", flush=True))
        marks["reconciled"] = time.time() - t0
        marks["approval_to_end"] = time.time() - t1
    report = b["stage_counts"].get("reconcile") or {}
    ingest = stage_times(airflow, "cct_ingest", f"cct_ingest__{batch_id}", INGEST_STAGES)
    load = stage_times(airflow, "cct_load", f"cct_load__{batch_id}", LOAD_STAGES)
    stats = stub.stats()
    result = {
        "label": label, "rows": rows, "file_mb": round(size_mb, 1), "batch_id": batch_id, "status": b["status"],
        "latency_ms": latency_ms, "marks": {k: round(v, 1) for k, v in marks.items()},
        "ingest": ingest, "load": load, "peak_mb": {k: round(v) for k, v in mem.peaks.items()},
        "loaded": report.get("loaded"), "received": report.get("received"), "balanced": report.get("balanced"),
        "deliveries": report.get("deliveries"), "stub_requests": stats["requests"], "stub_duplicates": stats["duplicates"],
        "staging_rows": scalar(f"select count(*) from staging.member where batch_id='{batch_id}'"),
        "rows_per_second_end_to_end": round(rows / (marks["checked"] + marks["approval_to_end"]), 1),
        "rows_per_second_checks": round(rows / marks["checked"], 1),
        "rows_per_second_load": round(rows / marks["approval_to_end"], 1),
        "settings": {**{k: settings[k] for k in ("chunk_rows", "transform_parallelism")}, **airflow_tuning()},
        "at": datetime.now().isoformat(timespec="seconds"),
    }
    out = GENERATED / "bench"
    out.mkdir(parents=True, exist_ok=True)
    with open(out / "results.jsonl", "a", encoding="utf-8") as f:
        f.write(json.dumps(result) + "\n")
    print(json.dumps(result, indent=1), flush=True)
    return result


def peak_task(r: dict) -> float:
    stages = list(r["ingest"].values()) + list(r["load"].values())
    return max([s.get("peak_rss_mb") or 0 for s in stages if isinstance(s, dict)] or [0])


def table(results: list[dict]) -> str:
    def w(stage):
        return f"{stage['wall']:.1f}" if stage else "—"

    lines = ["| Rows | Upload s | land s | check s (tasks) | finish s | Checks total s | pack s | send s (tasks) | reconcile s | "
             "Approval → end s | End to end s | Rows/s | Peak task MB | Peak worker MB | Peak postgres MB | Loaded | Balanced |",
             "| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | :---: |"]
    for r in results:
        i, ld, m = r["ingest"], r["load"], r["marks"]
        chk = i.get("check")
        snd = ld.get("send_nsipa_registry")
        lines.append(
            f"| {r['rows']:,} | {m['uploaded']:.1f} | {w(i.get('land'))} | {w(chk)} ({chk['tasks'] if chk else 0}) | {w(i.get('finish'))} | "
            f"{m['checked']:.1f} | {w(ld.get('pack'))} | {w(snd)} ({snd['tasks'] if snd else 0}) | {w(ld.get('reconcile'))} | "
            f"{m['approval_to_end']:.1f} | {m['checked'] + m['approval_to_end']:.1f} | {r['rows_per_second_end_to_end']:,} | "
            f"{peak_task(r):,.0f} | {r['peak_mb'].get('worker', 0):,} | {r['peak_mb'].get('postgres', 0):,} | {r['loaded']:,} | {'yes' if r['balanced'] else 'NO'} |")
    return "\n".join(lines)


def airflow_cli(*args: str) -> str:
    """Airflow CLI in the scheduler container (Variables and pools are Airflow configuration, not code)."""
    return jobs("exec", "-T", "airflow-scheduler", "airflow", *args)


def airflow_tuning() -> dict:
    out = {}
    for key in ("databridge_send_max_parts", "databridge_pack_page_households"):
        try:
            out[key] = airflow_cli("variables", "get", key).strip().splitlines()[-1]
        except RuntimeError:
            out[key] = "default"
    try:
        pools = json.loads(airflow_cli("pools", "list", "-o", "json"))
        out["nsipa_registry_pool_slots"] = next(p["slots"] for p in pools if p["pool"] == "nsipa_registry")
    except (RuntimeError, ValueError, StopIteration):
        pass
    try:
        out["worker_concurrency"] = airflow_cli("config", "get-value", "celery", "worker_concurrency").strip().splitlines()[-1]
    except RuntimeError:
        pass
    return out


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("rows", nargs="+", type=int)
    ap.add_argument("--latency-ms", type=int, default=200)
    ap.add_argument("--label", default="")
    # Tuning, settings only (left as they are when not given):
    ap.add_argument("--chunk-rows", type=int, help="backend setting chunk_rows")
    ap.add_argument("--parallelism", type=int, help="backend setting transform_parallelism (mapped check tasks)")
    ap.add_argument("--send-parts", type=int, help="Airflow Variable databridge_send_max_parts (mapped send tasks)")
    ap.add_argument("--pack-page", type=int, help="Airflow Variable databridge_pack_page_households")
    ap.add_argument("--pool-slots", type=int, help="Airflow pool nsipa_registry slots (parallel sends)")
    args = ap.parse_args()
    sys.stdout.reconfigure(encoding="utf-8")
    api, airflow, stub = Api(), Airflow(), Stub()
    if args.chunk_rows:
        api.set_setting("chunk_rows", args.chunk_rows)
    if args.parallelism:
        api.set_setting("transform_parallelism", args.parallelism)
    if args.send_parts:
        airflow_cli("variables", "set", "databridge_send_max_parts", str(args.send_parts))
        if airflow_tuning().get("databridge_send_max_parts") != str(args.send_parts):
            print("note: AIRFLOW_VAR_DATABRIDGE_SEND_MAX_PARTS in databridge-jobs/.env wins over the Variable; "
                  "change it there and run docker compose up -d", flush=True)
    if args.pack_page:
        airflow_cli("variables", "set", "databridge_pack_page_households", str(args.pack_page))
    if args.pool_slots:
        airflow_cli("pools", "set", "nsipa_registry", str(args.pool_slots), "Parallel sends to the NSIPA Registry")
    results = [run_one(api, airflow, stub, n, args.latency_ms, args.label) for n in args.rows]
    print("\n" + table(results))


if __name__ == "__main__":
    main()
