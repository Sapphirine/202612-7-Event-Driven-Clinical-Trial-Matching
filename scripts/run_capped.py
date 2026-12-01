"""Run a command with a hard memory cap on its whole process tree (Windows Job Object; see ``ctm.memcap``).

On Linux the cap is a per-process ``RLIMIT_AS`` (best effort); on macOS no hard cap is enforced and one
warning line says so (the command still runs, and its peak resident memory is reported).

    .venv\\Scripts\\python scripts\\run_capped.py --max-gb 8 -- .venv\\Scripts\\python scripts\\stream_compare.py ...

If the tree reaches the cap it is killed (exit code 49374) with a message, instead of exhausting the machine's
memory. At the end it prints the exit code, the peak committed memory of the tree and the wall time; with
``--json FILE`` it also writes them to FILE. Heavy host-side scripts of this project should be run this way.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / "src"))

from ctm.memcap import run_capped  # noqa: E402


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--max-gb", type=float, default=8.0, help="cap on committed memory of the tree (default 8)")
    ap.add_argument("--json", default=None, help="write exit code / peak memory / wall time here")
    ap.add_argument("cmd", nargs=argparse.REMAINDER, help="-- command ...")
    a = ap.parse_args(argv)
    cmd = a.cmd[1:] if a.cmd and a.cmd[0] == "--" else a.cmd
    if not cmd:
        ap.error("no command given (put it after --)")
    res = run_capped(cmd, a.max_gb)
    print(res.summary(), file=sys.stderr, flush=True)
    if a.json:
        Path(a.json).write_text(json.dumps({"cmd": [Path(cmd[0]).name, *cmd[1:]], "returncode": res.returncode,
                                            "killed_at_cap": res.killed_at_cap, "max_gb": a.max_gb, "mode": res.mode,
                                            "peak_gb": None if res.peak_bytes is None
                                            else round(res.peak_bytes / 1024 ** 3, 3),
                                            "wall_s": round(res.wall_s, 1)}, indent=1), encoding="utf-8")
    return res.returncode


if __name__ == "__main__":
    raise SystemExit(main())
