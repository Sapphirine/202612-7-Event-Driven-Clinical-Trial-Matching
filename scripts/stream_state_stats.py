"""Size of the per-patient state in a streaming checkpoint (runs in the spark container).

    docker compose run --rm --no-deps spark python3 scripts/stream_state_stats.py /scratch/ctm_stream/<name>/checkpoint

Reads the operator's ValueState "patient" with Spark's state data source (``format("statestore")``) and
prints the distribution of the stored blob (zlib JSON) and of the JSON itself, as one JSON line.
"""

from __future__ import annotations

import json
import sys
import zlib
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))


def main() -> int:
    from ctm.stream.spark_job import spark_session

    ck = sys.argv[1]
    # the snapshot-lag report needs the StateStoreCoordinator, which only exists while a query runs
    spark = spark_session("ctm-state-stats", "local[8]", 8, kafka=False,
                          extra={"spark.sql.streaming.stateStore.coordinatorReportSnapshotUploadLag": "false"})
    df = spark.read.format("statestore").option("stateVarName", "patient").load(ck)
    cols = df.columns
    rows = df.select("value").toLocalIterator()
    stored, raw, tracked_raw = [], [], []
    evidence, compressed_no_ev, compressed_full = [], [], []
    parts: dict[str, int] = {}
    for r in rows:
        v = r["value"]
        b = bytes(v["blob"])
        stored.append(len(b))
        j = b if b[:1] == b"{" else zlib.decompress(b)
        raw.append(len(j))
        blob = json.loads(j)
        if blob["engine"].get("trials"):
            tracked_raw.append(len(j))
            # how much of the blob is evidence, and what parts are big
            e = blob["engine"]
            ev = sum(len(json.dumps(r.get("evidence") or [], separators=(",", ":")))
                     for r in (e.get("results") or {}).values())
            evidence.append(ev)
            for k, v in e.items():
                parts[k] = parts.get(k, 0) + len(json.dumps(v, separators=(",", ":")))
            compressed_no_ev.append(len(zlib.compress(json.dumps(
                {**blob, "engine": {**e, "results": {c: {kk: vv for kk, vv in r.items() if kk != "evidence"}
                                                     for c, r in (e.get("results") or {}).items()}}},
                separators=(",", ":")).encode(), 1)))
            compressed_full.append(len(zlib.compress(j, 1)))

    def q(v):
        v = sorted(v)
        n = len(v)
        if not n:
            return {"n": 0}
        return {"n": n, "mean": round(sum(v) / n), "median": v[n // 2], "p90": v[int(.9 * n)], "max": v[-1],
                "sum": sum(v)}

    print(json.dumps({"columns": cols, "stored_bytes": q(stored), "json_bytes": q(raw),
                      "json_bytes_tracked_patients": q(tracked_raw),
                      "evidence_json_bytes_tracked": q(evidence),
                      "tracked_zlib1_full": q(compressed_full), "tracked_zlib1_without_evidence": q(compressed_no_ev),
                      "engine_parts_json_bytes_tracked_sum": parts}))
    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
