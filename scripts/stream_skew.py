"""How much watermark delay a multi-partition topic would need (why patient-events has one partition).

    .venv\\Scripts\\python scripts\\stream_skew.py --sample 1000
    .venv\\Scripts\\python scripts\\stream_skew.py --sample 0

The topic is pre-filled (catch-up, restart after a pause). Events are spread over P partitions by a
hash of patient_id; each micro-batch takes from every partition a share of B messages proportional to
what that partition still holds (Spark's maxOffsetsPerTrigger). Spark's watermark for batch k is the
largest event time of batches < k minus the delay, over all partitions; an event of batch k older than
that is dropped. The needed delay is max over k of (max event time before k - min event time in k).
Output: data/processed/stream/skew_<sample>.json.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
from pathlib import Path

import numpy as np
import pyarrow.compute as pc
import pyarrow.parquet as pq

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / "src"))

from ctm.replay.source import load_patients, month_files, sample_patients  # noqa: E402


def needed_delay(per: list[np.ndarray], batch: int) -> tuple[int, int]:
    P = len(per)
    pos = [0] * P
    mx = None
    need = 0
    nb = 0
    while True:
        left = [len(per[k]) - pos[k] for k in range(P)]
        tot = sum(left)
        if tot == 0:
            return need, nb
        lo = hi = None
        for k in range(P):
            if left[k] <= 0:
                continue
            if tot <= batch:
                take = left[k]
            else:
                pr = batch * left[k] / tot
                take = min(left[k], int(pr) if pr >= 1 else 1)
            seg = per[k][pos[k]:pos[k] + take]
            pos[k] += take
            if len(seg):
                lo = seg[0] if lo is None else min(lo, seg[0])
                hi = seg[-1] if hi is None else max(hi, seg[-1])
        if mx is not None and lo is not None:
            need = max(need, int(mx - lo))
        if hi is not None:
            mx = hi if mx is None else max(mx, hi)
        nb += 1


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--sample", type=int, default=1000)
    ap.add_argument("--seed", type=int, default=6893)
    a = ap.parse_args(argv)
    pats = load_patients(REPO / "data/processed/patients")
    ids = [p["patient_id"] for p in sample_patients(pats, a.sample or None, a.seed)]
    pid_ts = []
    import pyarrow as pa

    keep = pa.array(ids, pa.string())
    for _, files in month_files(REPO / "data/processed/events", "replay"):
        for f in files:
            t = pq.read_table(str(f), columns=["patient_id", "ts"])
            if a.sample:
                t = t.filter(pc.is_in(t["patient_id"], value_set=keep))
            pid_ts.append((t["patient_id"].to_numpy(zero_copy_only=False),
                           t["ts"].cast(pa.int64()).to_numpy() // 1_000_000))
    pids = np.concatenate([x for x, _ in pid_ts])
    ts = np.concatenate([y for _, y in pid_ts])
    print(f"events {len(ts):,}")
    uniq, inv = np.unique(pids, return_inverse=True)
    h = np.array([int(hashlib.md5(u.encode()).hexdigest(), 16) % (2 ** 31) for u in uniq])
    res = {"sample": a.sample or "all", "events": int(len(ts)), "needed_delay_days": {}}
    for P in (1, 4, 16, 32):
        part = (h % P)[inv]
        per = [ts[part == k] for k in range(P)]
        for B in (20_000, 200_000):
            need, nb = needed_delay(per, B)
            res["needed_delay_days"][f"partitions={P},batch={B}"] = {"batches": nb, "days": round(need / 86400, 1)}
            print(P, B, nb, round(need / 86400, 1), flush=True)
    out = REPO / f"data/processed/stream/skew_{a.sample or 'all'}.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(res, indent=1), encoding="utf-8")
    print(f"wrote {out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
