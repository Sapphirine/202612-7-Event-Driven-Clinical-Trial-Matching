"""Response times of every API call the pages make (in-process, includes JSON encoding).

    .venv\\Scripts\\python scripts\\web_bench.py                     # schema web_dev
    .venv\\Scripts\\python scripts\\web_bench.py --schema stream --out data\\processed\\web\\bench_stream.json

Patients: the 15 suggested ones, the 10 with the most status changes, the 10 with the most
events, and 25 random ones. Trials: all. Dashboard: with and without the per-batch cache.
"""

from __future__ import annotations

import argparse
import json
import random
import statistics
import sys
import time
from pathlib import Path


def _q(xs, p):
    xs = sorted(xs)
    return xs[min(len(xs) - 1, int(round(p * (len(xs) - 1))))]


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--schema", default="web_dev")
    ap.add_argument("--events-schema", default="web_dev")
    ap.add_argument("--out", default=None)
    a = ap.parse_args(argv)

    from fastapi.testclient import TestClient

    from ctm.api.app import create_app
    from ctm.api.settings import Settings, load_env

    load_env()
    app = create_app(Settings(schema=a.schema, events_schema=a.events_schema))
    res: dict[str, list[float]] = {}
    sizes: dict[str, list[int]] = {}

    with TestClient(app) as c:
        store = app.state.store

        def hit(name, url, n=1):
            for _ in range(n):
                t0 = time.perf_counter()
                r = c.get(url)
                ms = (time.perf_counter() - t0) * 1000
                if r.status_code != 200:
                    raise SystemExit(f"{url}: {r.status_code} {r.text[:200]}")
                res.setdefault(name, []).append(ms)
                sizes.setdefault(name, []).append(len(r.content))

        R = a.schema
        with store.pool.connection() as conn:
            heavy = [r["patient_id"] for r in conn.execute(
                f"SELECT patient_id FROM {R}.status_changes GROUP BY 1 ORDER BY count(*) DESC LIMIT 10").fetchall()]
            many = []
            if store.has_events(conn):
                many = [r["patient_id"] for r in conn.execute(
                    f"SELECT patient_id FROM {a.events_schema}.events GROUP BY 1 ORDER BY count(*) DESC LIMIT 10").fetchall()]
            everyone = [r["patient_id"] for r in conn.execute(f"SELECT patient_id FROM {R}.patients").fetchall()]
        hit("warm-up", "/api/health")
        for _ in range(10):
            store._by_version.clear()
            hit("dashboard (new batch)", "/api/dashboard")
        hit("dashboard (cached)", "/api/dashboard", 20)
        store._by_version.clear()
        hit("patients (suggested)", "/api/patients")
        featured = [p["patient_id"] for p in c.get("/api/patients").json()["patients"]]
        hit("patients (suggested, cached)", "/api/patients", 5)
        for q in ("0", "1e", "a9e2", "ff"):
            hit("patients (search)", f"/api/patients?q={q}")
        pids = list(dict.fromkeys(featured + heavy + many + random.Random(6893).sample(everyone, min(25, len(everyone)))))
        for pid in pids:
            hit("patient detail", f"/api/patients/{pid}")
            hit("patient events (150)", f"/api/patients/{pid}/events?limit=150")
            hit("patient events (only changes)", f"/api/patients/{pid}/events?limit=150&only_changes=true")
            hit("patient event summary", f"/api/patients/{pid}/event_summary")
        store._by_version.clear()
        hit("trials", "/api/trials")
        hit("trials (cached)", "/api/trials", 5)
        for t in c.get("/api/trials").json()["trials"]:
            hit("trial detail", f"/api/trials/{t['nct_id']}")
        hit("registry", "/api/registry", 5)

    out = {"schema": a.schema, "events_schema": a.events_schema, "patients_tested": len(pids), "endpoints": {}}
    print(f"{'endpoint':34s} {'n':>4s} {'p50 ms':>8s} {'p95 ms':>8s} {'max ms':>8s} {'KB p50':>8s}")
    for k, v in res.items():
        if k == "warm-up":
            continue
        row = {"n": len(v), "p50_ms": round(statistics.median(v), 1), "p95_ms": round(_q(v, 0.95), 1),
               "max_ms": round(max(v), 1), "kb_p50": round(statistics.median(sizes[k]) / 1024, 1),
               "kb_max": round(max(sizes[k]) / 1024, 1)}
        out["endpoints"][k] = row
        print(f"{k:34s} {row['n']:4d} {row['p50_ms']:8.1f} {row['p95_ms']:8.1f} {row['max_ms']:8.1f} {row['kb_p50']:8.1f}")
    if a.out:
        Path(a.out).parent.mkdir(parents=True, exist_ok=True)
        Path(a.out).write_text(json.dumps(out, indent=1), encoding="utf-8")
        print(f"[web_bench] -> {a.out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
