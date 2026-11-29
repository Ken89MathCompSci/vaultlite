"""Fixed-rate load test for the vaultlite api.

Sends posting batches at a constant rate (default 120/s, the capacity target in docs/architecture.md) and reports
throughput, outcomes and latency percentiles. Latency is measured from each request's *scheduled* send time, so
if the api falls behind, the time requests spend waiting is counted rather than hidden.

Traffic mix: deposits (INTERNAL_SETTLEMENT -> customer) and transfers (customer -> customer) between
`--accounts` current accounts created for this run. Every deposit locks INTERNAL_SETTLEMENT, so comparing
deposit and transfer latency shows the cost of that hot account.

With --db, it also samples the outbox once a second (backlog, oldest unpublished event), waits for the backlog
to drain, measures the real event size, and projects Kafka volume from the measured numbers.

  python bench/loadtest.py                                   # 120/s for 60 s against localhost:8000
  python bench/loadtest.py --rate 300 --duration 120 --db postgresql://postgres:vault@localhost:5432/vault

Exit code 1 if the achieved rate is below 95% of --rate or p99 exceeds --p99-target-ms.
Note: the client is Python threads; past roughly 500-1000 req/s it may become the bottleneck itself.
"""
from __future__ import annotations

import argparse
import concurrent.futures as cf
import json
import random
import sys
import threading
import time
import urllib.error
import urllib.request
import uuid
from collections import Counter, defaultdict

KAFKA_REPLICAS = 3          # deploy/kafka/prod/topics.yaml
KAFKA_RETENTION_DAYS = 7
BROKER_DISK_GB = 107.4      # 100 GiB
KAFKA_OVERHEAD_B = 100      # per-record key + headers + batch overhead (approximate)


def call(api: str, method: str, path: str, body: dict | None = None, timeout: float = 10) -> int:
    """Return the HTTP status, or 0 for a transport error (timeout, refused, reset)."""
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(api + path, method=method, data=data,
                                 headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            r.read()
            return r.status
    except urllib.error.HTTPError as e:
        return e.code
    except OSError:
        return 0


def make_batch(run: str, i: int, accounts: list[str], rng: random.Random, transfer_ratio: float):
    amount = f"{rng.randint(1, 5000) / 100:.2f}"
    if rng.random() < transfer_ratio:
        src, dst = rng.sample(accounts, 2)
        kind = "transfer"
    else:
        src, dst = "INTERNAL_SETTLEMENT", rng.choice(accounts)
        kind = "deposit"
    return kind, {
        "client_batch_id": f"lt-{run}-{i}",
        "postings": [{"account_id": src, "amount": amount, "direction": "debit"},
                     {"account_id": dst, "amount": amount, "direction": "credit"}],
        "metadata": {"source": "loadtest", "run": run},
    }


def pct(sorted_vals: list[float], p: float) -> float:
    if not sorted_vals:
        return float("nan")
    k = max(0, min(len(sorted_vals) - 1, round(p / 100 * len(sorted_vals)) - 1))
    return sorted_vals[k]


def outbox_sampler(db_url: str, stop: threading.Event, samples: list[tuple[int, float]]) -> None:
    import psycopg

    with psycopg.connect(db_url, autocommit=True) as c:
        while not stop.is_set():
            n, age = c.execute(
                """SELECT count(*), COALESCE(EXTRACT(EPOCH FROM now() - min(created_at)), 0)
                   FROM outbox WHERE published_at IS NULL""").fetchone()
            samples.append((n, float(age)))
            stop.wait(1)


def measure_after(db_url: str, run: str, drain_timeout_s: float) -> dict:
    import psycopg

    out: dict = {}
    with psycopg.connect(db_url, autocommit=True) as c:
        t0 = time.perf_counter()
        while True:
            (n,) = c.execute("SELECT count(*) FROM outbox WHERE published_at IS NULL").fetchone()
            if n == 0 or time.perf_counter() - t0 > drain_timeout_s:
                out["drain_s"] = round(time.perf_counter() - t0, 1)
                out["undrained"] = n
                break
            time.sleep(0.5)
        cnt, avg_json, avg_stored = c.execute(
            """SELECT count(*), avg(octet_length(payload::text)), avg(pg_column_size(payload))
               FROM outbox WHERE payload->>'client_batch_id' LIKE %s""", (f"lt-{run}-%",)).fetchone()
        out["events"] = cnt
        out["avg_event_json_bytes"] = round(float(avg_json or 0), 1)
        out["avg_event_jsonb_bytes"] = round(float(avg_stored or 0), 1)
    return out


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--api", default="http://localhost:8000")
    ap.add_argument("--rate", type=float, default=120, help="target batches per second")
    ap.add_argument("--duration", type=float, default=60, help="seconds")
    ap.add_argument("--accounts", type=int, default=200)
    ap.add_argument("--transfer-ratio", type=float, default=0.3)
    ap.add_argument("--workers", type=int, default=64)
    ap.add_argument("--p99-target-ms", type=float, default=100)
    ap.add_argument("--db", help="Postgres URL; enables outbox lag and event-size measurement")
    ap.add_argument("--drain-timeout", type=float, default=120)
    ap.add_argument("--json", help="also write results to this file")
    ap.add_argument("--seed", type=int, default=1)
    args = ap.parse_args()

    run = uuid.uuid4().hex[:8]
    rng = random.Random(args.seed)
    accounts = [f"LT-{run}-{i}" for i in range(args.accounts)]
    print(f"run {run}: creating {len(accounts)} accounts ...", flush=True)
    for a in accounts:
        if call(args.api, "POST", "/accounts", {"id": a, "product_id": "current"}) != 201:
            print(f"could not create account {a}; is the api up at {args.api}?", file=sys.stderr)
            return 2

    stop, samples = threading.Event(), []
    sampler = None
    if args.db:
        sampler = threading.Thread(target=outbox_sampler, args=(args.db, stop, samples), daemon=True)
        sampler.start()

    results: list[tuple[str, int, float]] = []
    lock = threading.Lock()

    def fire(scheduled: float, kind: str, body: dict) -> None:
        status = call(args.api, "POST", "/postings", body)
        latency = time.perf_counter() - scheduled
        with lock:
            results.append((kind, status, latency))

    total = int(args.rate * args.duration)
    print(f"sending {total} batches at {args.rate:g}/s for {args.duration:g}s ...", flush=True)
    start = time.perf_counter() + 0.2
    with cf.ThreadPoolExecutor(args.workers) as ex:
        for i in range(total):
            scheduled = start + i / args.rate
            delay = scheduled - time.perf_counter()
            if delay > 0:
                time.sleep(delay)
            kind, body = make_batch(run, i, accounts, rng, args.transfer_ratio)
            ex.submit(fire, scheduled, kind, body)
    elapsed = time.perf_counter() - start
    stop.set()
    if sampler:
        sampler.join(timeout=5)

    # ---- report ----
    names = {200: "ok", 409: "rejected (409)", 422: "invalid (422)", 0: "transport error"}
    outcomes = Counter(names.get(s, f"http {s}") for _, s, _ in results)
    ok_lat = sorted(lat for _, s, lat in results if s == 200)
    by_kind: dict[str, list[float]] = defaultdict(list)
    for kind, s, lat in results:
        if s == 200:
            by_kind[kind].append(lat)
    achieved = outcomes["ok"] / elapsed if elapsed > 0 else 0.0
    ms = lambda v: round(v * 1000, 1)  # noqa: E731

    report: dict = {
        "run": run, "target_rate": args.rate, "duration_s": args.duration, "elapsed_s": round(elapsed, 1),
        "sent": total, "outcomes": dict(outcomes), "achieved_ok_rate": round(achieved, 1),
        "latency_ms": {"p50": ms(pct(ok_lat, 50)), "p95": ms(pct(ok_lat, 95)),
                       "p99": ms(pct(ok_lat, 99)), "max": ms(ok_lat[-1]) if ok_lat else None},
        "p99_ms_by_kind": {k: ms(pct(sorted(v), 99)) for k, v in sorted(by_kind.items())},
    }

    print("\n=== api ===")
    print(f"achieved   {achieved:.1f} ok batches/s (target {args.rate:g}) over {elapsed:.1f}s")
    print("outcomes   " + ", ".join(f"{k}={v}" for k, v in outcomes.most_common()))
    lm = report["latency_ms"]
    print(f"latency    p50={lm['p50']} ms  p95={lm['p95']} ms  p99={lm['p99']} ms  max={lm['max']} ms")
    print("p99 by kind " + "  ".join(f"{k}={v} ms" for k, v in report["p99_ms_by_kind"].items()))

    if args.db:
        after = measure_after(args.db, run, args.drain_timeout)
        report["outbox"] = {
            "max_backlog": max((n for n, _ in samples), default=0),
            "max_oldest_unpublished_s": round(max((a for _, a in samples), default=0.0), 1),
            **after,
        }
        ob = report["outbox"]
        print("\n=== outbox / relay ===")
        print(f"max backlog {ob['max_backlog']} rows, oldest unpublished {ob['max_oldest_unpublished_s']} s, "
              f"drained in {ob['drain_s']} s after load (undrained: {ob['undrained']})")
        print(f"event size  {ob['avg_event_json_bytes']} B JSON, {ob['avg_event_jsonb_bytes']} B stored "
              f"(over {ob['events']} events)")

        record_b = ob["avg_event_json_bytes"] + KAFKA_OVERHEAD_B
        per_day_gb = achieved * 86400 * record_b / 1e9
        per_broker_gb = per_day_gb * KAFKA_RETENTION_DAYS  # RF 3 on 3 brokers: each broker holds every partition
        report["kafka_projection_uncompressed"] = {
            "record_bytes": round(record_b), "gb_per_day": round(per_day_gb, 2),
            "gb_per_broker_at_retention": round(per_broker_gb, 1),
            "broker_disk_pct": round(100 * per_broker_gb / BROKER_DISK_GB, 1),
            "max_rate_at_70pct_disk": round(0.7 * BROKER_DISK_GB * 1e9 / (KAFKA_RETENTION_DAYS * 86400 * record_b)),
        }
        kp = report["kafka_projection_uncompressed"]
        print(f"\n=== Kafka projection at {achieved:.0f}/s (uncompressed, RF {KAFKA_REPLICAS}, "
              f"{KAFKA_RETENTION_DAYS}-day retention) ===")
        print(f"{kp['gb_per_day']} GB/day written; {kp['gb_per_broker_at_retention']} GB per broker "
              f"({kp['broker_disk_pct']}% of 100 GiB); 70% disk reached at ~{kp['max_rate_at_70pct_disk']}/s")

    passed = achieved >= 0.95 * args.rate and (lm["p99"] or float("inf")) <= args.p99_target_ms
    report["pass"] = passed
    print(f"\n{'PASS' if passed else 'FAIL'}: target {args.rate:g}/s at p99 <= {args.p99_target_ms:g} ms")
    if args.json:
        with open(args.json, "w") as f:
            json.dump(report, f, indent=2)
    return 0 if passed else 1


if __name__ == "__main__":
    sys.exit(main())
