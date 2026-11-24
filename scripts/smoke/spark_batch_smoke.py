"""Batch smoke test: JSON lines -> Parquet -> read back, counts must match.

Run in the spark container:
  docker compose run --rm spark python3 scripts/smoke/spark_batch_smoke.py [N]
"""
import json
import random
import shutil
import sys
import time

from _common import TMP, spark_session

N = int(sys.argv[1]) if len(sys.argv) > 1 else 20000


def main() -> None:
    work = TMP / "smoke_batch"
    shutil.rmtree(work, ignore_errors=True)
    work.mkdir(parents=True)
    src = work / "input.jsonl"
    rnd = random.Random(0)
    with src.open("w", encoding="utf-8") as f:
        for i in range(N):
            rec = {
                "nct_id": f"NCT{i:08d}",
                "status": rnd.choice(["RECRUITING", "COMPLETED", "WITHDRAWN"]),
                "min_age": rnd.randint(0, 80),
                "conditions": [rnd.choice(["Diabetes", "Asthma", "COPD"]) for _ in range(rnd.randint(1, 3))],
                "eligibility": {"text": "Inclusion: adults. Exclusion: pregnancy. " * rnd.randint(1, 5)},
            }
            f.write(json.dumps(rec) + "\n")

    spark = spark_session("batch-smoke")
    t0 = time.time()
    df = spark.read.json(str(src))
    n_json = df.count()
    out = work / "out.parquet"
    df.write.mode("overwrite").parquet(str(out))
    back = spark.read.parquet(str(out))
    n_parquet = back.count()
    by_status = {r["status"]: r["count"] for r in back.groupBy("status").count().collect()}
    dt = time.time() - t0
    spark.stop()

    ok = n_json == N and n_parquet == N and sum(by_status.values()) == N
    print(f"[batch] wrote={N} json_count={n_json} parquet_count={n_parquet} "
          f"by_status={by_status} time={dt:.1f}s -> {'OK' if ok else 'FAIL'}")
    shutil.rmtree(work, ignore_errors=True)
    if not ok:
        sys.exit(1)


if __name__ == "__main__":
    main()
