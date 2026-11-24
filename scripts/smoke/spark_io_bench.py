"""I/O benchmark: ~1 GB of synthetic JSON lines (~17 KB each, nested like CT.gov records).

Run in the spark container:
  docker compose run --rm spark python3 scripts/smoke/spark_io_bench.py [size_gb]

Times:
  a) read.json with schema inference + count   (two passes over the data)
  b) read.json with a given schema + count      (one pass)
  c) JSON -> Parquet (snappy) with a given schema
  d) Parquet read + count
The synthetic file and the Parquet output are deleted at the end.
Default location is data/tmp/io_bench (Windows disk via bind mount).
"""
import json
import os
import random
import shutil
import sys
import time

from pathlib import Path

from _common import TMP, spark_session

SIZE_GB = float(sys.argv[1]) if len(sys.argv) > 1 else 1.0
TARGET_BYTES = int(SIZE_GB * 1024**3)
WORDS = ("patient subjects must have history of type diabetes mellitus hemoglobin a1c greater than "
         "less within months prior screening exclusion inclusion criteria treatment therapy dose "
         "insulin metformin renal hepatic function eGFR creatinine pregnant breastfeeding consent "
         "cancer stage metastatic chemotherapy radiation trial study arm placebo randomized").split()


def text(rnd: random.Random, n_words: int) -> str:
    return " ".join(rnd.choices(WORDS, k=n_words))


def make_record(i: int, rnd: random.Random) -> dict:
    return {
        "protocolSection": {
            "identificationModule": {"nctId": f"NCT{i:08d}", "briefTitle": text(rnd, 15),
                                     "officialTitle": text(rnd, 30)},
            "statusModule": {"overallStatus": rnd.choice(["RECRUITING", "COMPLETED", "TERMINATED"]),
                             "startDateStruct": {"date": f"20{rnd.randint(0, 26):02d}-0{rnd.randint(1, 9)}"}},
            "descriptionModule": {"briefSummary": text(rnd, 180), "detailedDescription": text(rnd, 1100)},
            "conditionsModule": {"conditions": [text(rnd, 2) for _ in range(rnd.randint(1, 5))],
                                 "keywords": [text(rnd, 1) for _ in range(rnd.randint(0, 8))]},
            "eligibilityModule": {"eligibilityCriteria": text(rnd, 600), "sex": rnd.choice(["ALL", "FEMALE", "MALE"]),
                                  "minimumAge": f"{rnd.randint(0, 65)} Years", "healthyVolunteers": rnd.random() < 0.2},
            "armsInterventionsModule": {"interventions": [
                {"type": "DRUG", "name": text(rnd, 2), "description": text(rnd, 40)} for _ in range(rnd.randint(1, 4))]},
            "contactsLocationsModule": {"locations": [
                {"facility": text(rnd, 4), "city": text(rnd, 1), "country": "United States",
                 "geoPoint": {"lat": rnd.uniform(-60, 60), "lon": rnd.uniform(-180, 180)}}
                for _ in range(rnd.randint(1, 12))]},
        },
        "hasResults": rnd.random() < 0.3,
    }


def generate(path) -> tuple[int, int]:
    # Build a pool of distinct records, then write them with fresh ids until the size target is hit.
    rnd = random.Random(42)
    # 5000 distinct records: large enough that Parquet dictionary encoding cannot cheat.
    pool = [make_record(0, rnd) for _ in range(5000)]
    n = written = 0
    with path.open("w", encoding="utf-8") as f:
        while written < TARGET_BYTES:
            rec = pool[n % len(pool)]
            rec["protocolSection"]["identificationModule"]["nctId"] = f"NCT{n:08d}"
            line = json.dumps(rec, separators=(",", ":")) + "\n"
            f.write(line)
            written += len(line)
            n += 1
    return n, written


def timed(label, fn):
    t0 = time.time()
    out = fn()
    dt = time.time() - t0
    shown = out[0] if isinstance(out, tuple) else out
    print(f"[bench] {label}: {dt:.1f}s -> {shown}")
    return dt, out


def main() -> None:
    # BENCH_DIR=/scratch/io_bench puts the files on the Docker volume instead of the bind mount.
    work = Path(os.getenv("BENCH_DIR", str(TMP / "io_bench")))
    shutil.rmtree(work, ignore_errors=True)
    work.mkdir(parents=True)
    src = work / "synthetic.jsonl"
    t0 = time.time()
    n, size = generate(src)
    print(f"[bench] generated {n} records, {size/1024**3:.2f} GiB, avg {size/n/1024:.1f} KiB/record "
          f"in {time.time()-t0:.1f}s")

    spark = spark_session("io-bench")
    print(f"[bench] spark {spark.version}, defaultParallelism={spark.sparkContext.defaultParallelism}")
    try:
        dt_inf, (cnt_inf, schema) = timed("a) read.json infer schema + count",
                                          lambda: (lambda d: (d.count(), d.schema))(spark.read.json(str(src))))
        print(f"[bench]    inferred schema: {len(schema.fields)} top-level fields")
        dt_cnt, cnt = timed("b) read.json given schema + count",
                            lambda: spark.read.schema(schema).json(str(src)).count())
        out = work / "parquet"
        dt_pq, _ = timed("c) JSON -> Parquet (snappy)",
                         lambda: spark.read.schema(schema).json(str(src)).write.mode("overwrite").parquet(str(out)))
        pq_size = sum(p.stat().st_size for p in out.rglob("*.parquet"))
        dt_rd, cnt_pq = timed("d) Parquet read + count", lambda: spark.read.parquet(str(out)).count())
    finally:
        spark.stop()

    gb = size / 1024**3
    ok = cnt_inf == cnt == cnt_pq == n
    print(f"[bench] counts json={cnt} parquet={cnt_pq} generated={n} -> {'OK' if ok else 'FAIL'}")
    print(f"[bench] parquet size {pq_size/1024**2:.0f} MiB ({pq_size/size:.1%} of JSON)")
    scale = 10.6e9 / size  # registry is ~10.6 GB (decimal) of JSON
    print(f"[bench] throughput: infer+count {gb/dt_inf*1024:.0f} MiB/s, count {gb/dt_cnt*1024:.0f} MiB/s, "
          f"to-parquet {gb/dt_pq*1024:.0f} MiB/s")
    print(f"[bench] linear estimate for 10.6 GB: infer {dt_inf*scale/60:.1f} min, "
          f"count {dt_cnt*scale/60:.1f} min, to-parquet {dt_pq*scale/60:.1f} min")
    shutil.rmtree(work, ignore_errors=True)


if __name__ == "__main__":
    main()
