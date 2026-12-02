"""Build the cloned LOAD-TEST population for the throughput experiment (Experiment 5).

LOAD TEST DATA ONLY: every patient of the main population is repeated under new ids (see ``ctm.stream.loadgen``);
the result is used only to load the stream with 2x / 4x as many patients and never for any matching result.

    .venv\\Scripts\\python scripts\\run_capped.py --max-gb 6 -- .venv\\Scripts\\python scripts\\exp5_clone_population.py ^
        --copies 4 --replay-last-month 2017-10 --out data\\processed\\stream\\exp5\\clones_x4

Writes one Parquet file per month (one month in memory at a time), the cloned patient table, id lists
``patients_x1.txt`` / ``patients_x2.txt`` / ``patients_x4.txt`` (the 2x population is the first two copies) and
``LOAD_TEST_ONLY.json``.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / "src"))

from ctm.stream.config import EVENTS_DIR, PATIENTS_DIR, repo_path  # noqa: E402
from ctm.stream.loadgen import build_clones  # noqa: E402


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--events", default=EVENTS_DIR)
    ap.add_argument("--patients", default=PATIENTS_DIR)
    ap.add_argument("--copies", type=int, default=4)
    ap.add_argument("--replay-last-month", default=None, help="last replay month kept (YYYY-MM); history is all kept")
    ap.add_argument("--out", required=True)
    a = ap.parse_args(argv)
    out = Path(repo_path(a.out))
    if out.exists() and any(out.iterdir()):
        print(f"[clones] {out} is not empty; remove it first", file=sys.stderr)
        return 2
    info = build_clones(repo_path(a.events), repo_path(a.patients), out, a.copies, a.replay_last_month)
    print(json.dumps(info, indent=1))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
