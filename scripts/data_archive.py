"""Park large, currently unused data files on a remote machine and bring them back.

    python scripts/data_archive.py status
    python scripts/data_archive.py fetch synthea_full_base_csv
    python scripts/data_archive.py push  synthea_full_base_csv --delete-local

Transfers are a tar stream over ssh (no rsync needed). Every transfer is checked
with a per-file sha256 manifest computed on both sides; the local copy is removed
only when --delete-local is given AND every file matched. fetch never deletes
anything on the remote side.

The remote host and base directory are NOT stored in this repository. They come
from the environment variables CTM_ARCHIVE_HOST (an ssh host or alias) and
CTM_ARCHIVE_DIR (an absolute directory on that host), or, if those are unset, from
the git-ignored file data/archive_remote.json: {"host": "...", "dir": "..."}.
Inside the remote directory the local relative paths are mirrored (data/...).

Manifests are kept in data/archive_manifests/<item>.sha256 (sha256sum format,
paths relative to the item's base folder).
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import shlex
import shutil
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
MANIFEST_DIR = ROOT / "data" / "archive_manifests"
CONFIG_FILE = ROOT / "data" / "archive_remote.json"


@dataclass(frozen=True)
class Item:
    name: str
    base: str  # folder (relative to the repo root) the tar stream is taken from
    rel: str   # path of the file or folder inside `base`
    note: str = ""

    @property
    def local_path(self) -> Path:
        return ROOT / self.base / self.rel

    def remote_path(self, remote_dir: str) -> str:
        return f"{remote_dir.rstrip('/')}/{self.base}/{self.rel}"


_PILOTS = ["pilot_100", "pilot_1000", "pilot_1000_fullhist", "pilot_1000_hist5",
           "pilot_100_alltables", "pilot_keep_rare_100"]

ITEMS: dict[str, Item] = {
    i.name: i
    for i in [
        Item("ctgov_zip", "data/raw/ctgov", "ctg-studies.json.zip",
             "ClinicalTrials.gov bulk zip; source of data/raw/ctgov/ndjson"),
        Item("synthea_full_base_csv", "data/synthea", "full_base/csv"),
        Item("synthea_full_enriched_csv", "data/synthea", "full_enriched/csv"),
        Item("synthea_scale_5000_csv", "data/synthea", "scale_5000/csv"),
        *[Item(f"synthea_{p}", "data/synthea", p, "pilot run, whole folder") for p in _PILOTS],
    ]
}


# ---------------------------------------------------------------- pure helpers

def parse_manifest(text: str) -> dict[str, str]:
    """sha256sum output -> {relative path: hex digest}. Accepts ' *' binary markers."""
    out: dict[str, str] = {}
    for line in text.splitlines():
        line = line.rstrip("\r")
        if not line.strip():
            continue
        digest, sep, path = line.partition(" ")
        if not sep or len(digest) != 64:
            raise ValueError(f"bad manifest line: {line!r}")
        path = path[1:] if path[:1] in (" ", "*") else path
        if path in out:
            raise ValueError(f"duplicate path in manifest: {path}")
        out[path] = digest.lower()
    return out


def format_manifest(entries: dict[str, str]) -> str:
    return "".join(f"{entries[p]}  {p}\n" for p in sorted(entries))


def compare_manifests(expected: dict[str, str], actual: dict[str, str]) -> list[str]:
    """Return a list of human-readable problems; empty means identical."""
    problems = [f"missing: {p}" for p in sorted(expected.keys() - actual.keys())]
    problems += [f"extra: {p}" for p in sorted(actual.keys() - expected.keys())]
    problems += [f"sha256 differs: {p}" for p in sorted(expected.keys() & actual.keys())
                 if expected[p] != actual[p]]
    if not expected and not actual:
        problems.append("both manifests are empty")
    return problems


def resolve_remote(env: dict[str, str] | None = None, config_file: Path = CONFIG_FILE) -> tuple[str, str]:
    env = os.environ if env is None else env
    host, rdir = env.get("CTM_ARCHIVE_HOST"), env.get("CTM_ARCHIVE_DIR")
    if (not host or not rdir) and config_file.exists():
        cfg = json.loads(config_file.read_text(encoding="utf-8"))
        host, rdir = host or cfg.get("host"), rdir or cfg.get("dir")
    if not host or not rdir:
        raise SystemExit("set CTM_ARCHIVE_HOST and CTM_ARCHIVE_DIR, or create data/archive_remote.json")
    if not rdir.startswith("/"):
        raise SystemExit("CTM_ARCHIVE_DIR must be an absolute path on the remote host")
    return host, rdir


# ---------------------------------------------------------------- side effects

def ssh(host: str, command: str, **kw) -> subprocess.CompletedProcess:
    return subprocess.run(["ssh", "-o", "BatchMode=yes", host, command], **kw)


def local_manifest(item: Item) -> dict[str, str]:
    base = ROOT / item.base
    target = item.local_path
    files = [target] if target.is_file() else sorted(p for p in target.rglob("*") if p.is_file())
    out = {}
    for f in files:
        h = hashlib.sha256()
        with open(f, "rb") as fh:
            for chunk in iter(lambda: fh.read(1 << 20), b""):
                h.update(chunk)
        out[f.relative_to(base).as_posix()] = h.hexdigest()
    return out


def remote_manifest(item: Item, host: str, rdir: str) -> dict[str, str] | None:
    rbase = f"{rdir.rstrip('/')}/{item.base}"
    cmd = (f"cd {shlex.quote(rbase)} 2>/dev/null && test -e {shlex.quote(item.rel)} && "
           f"find {shlex.quote(item.rel)} -type f -print0 | LC_ALL=C sort -z | xargs -0 -r sha256sum")
    r = ssh(host, cmd, capture_output=True, text=True)
    if r.returncode != 0:
        return None
    return parse_manifest(r.stdout)


def pipe(producer: list[str], consumer: list[str], cwd: Path) -> None:
    """producer | consumer, both run in `cwd` (local tar never sees a drive-letter path)."""
    p1 = subprocess.Popen(producer, stdout=subprocess.PIPE, cwd=cwd)
    p2 = subprocess.Popen(consumer, stdin=p1.stdout, cwd=cwd)
    p1.stdout.close()
    rc2, rc1 = p2.wait(), p1.wait()
    if rc1 or rc2:
        raise SystemExit(f"transfer failed (producer rc={rc1}, consumer rc={rc2})")


def save_manifest(item: Item, entries: dict[str, str]) -> Path:
    MANIFEST_DIR.mkdir(parents=True, exist_ok=True)
    path = MANIFEST_DIR / f"{item.name}.sha256"
    path.write_text(format_manifest(entries), encoding="utf-8", newline="\n")
    return path


def report(problems: list[str], n_files: int) -> bool:
    if problems:
        print(f"VERIFY FAILED ({len(problems)} problems):")
        for p in problems[:20]:
            print("  " + p)
        return False
    print(f"verified: {n_files} files, sha256 identical on both sides")
    return True


def cmd_status(args) -> int:
    host, rdir = resolve_remote()
    checks = " ; ".join(
        f"if test -e {shlex.quote(i.remote_path(rdir))}; then echo {i.name} "
        f"$(du -sb {shlex.quote(i.remote_path(rdir))} | cut -f1); else echo {i.name} -; fi"
        for i in ITEMS.values())
    r = ssh(host, checks, capture_output=True, text=True)
    remote = dict(line.split(" ", 1) for line in r.stdout.splitlines() if " " in line)
    print(f"{'item':30} {'local':>14} {'remote':>14}  manifest")
    for i in ITEMS.values():
        p = i.local_path
        if p.is_file():
            loc = str(p.stat().st_size)
        elif p.is_dir():
            loc = str(sum(f.stat().st_size for f in p.rglob("*") if f.is_file()))
        else:
            loc = "-"
        man = "yes" if (MANIFEST_DIR / f"{i.name}.sha256").exists() else "no"
        print(f"{i.name:30} {loc:>14} {remote.get(i.name, '?'):>14}  {man}")
    return 0 if r.returncode == 0 else 1


def cmd_push(args) -> int:
    item = ITEMS[args.item]
    host, rdir = resolve_remote()
    if not item.local_path.exists():
        raise SystemExit(f"{item.local_path} does not exist locally")
    print(f"hashing local {item.base}/{item.rel} ...")
    local = local_manifest(item)
    existing = remote_manifest(item, host, rdir)
    if existing is None:
        rbase = f"{rdir.rstrip('/')}/{item.base}"
        print("transferring ...")
        pipe(["tar", "-cf", "-", item.rel],
             ["ssh", "-o", "BatchMode=yes", host,
              f"mkdir -p {shlex.quote(rbase)} && tar -xf - -C {shlex.quote(rbase)}"],
             cwd=ROOT / item.base)
        existing = remote_manifest(item, host, rdir) or {}
    else:
        print("remote copy already exists; verifying it instead of overwriting")
    ok = report(compare_manifests(local, existing), len(local))
    if not ok:
        return 1
    print(f"manifest: {save_manifest(item, local)}")
    if args.delete_local:
        p = item.local_path
        shutil.rmtree(p) if p.is_dir() else p.unlink()
        print(f"deleted local {p}")
    return 0


def cmd_fetch(args) -> int:
    item = ITEMS[args.item]
    host, rdir = resolve_remote()
    if item.local_path.exists():
        raise SystemExit(f"{item.local_path} already exists locally; not overwriting")
    remote = remote_manifest(item, host, rdir)
    if remote is None:
        raise SystemExit("item not found on the remote side")
    saved = MANIFEST_DIR / f"{item.name}.sha256"
    if saved.exists():
        problems = compare_manifests(parse_manifest(saved.read_text(encoding="utf-8")), remote)
        if problems:
            print("remote copy no longer matches the saved manifest:")
            report(problems, 0)
            return 1
    rbase = f"{rdir.rstrip('/')}/{item.base}"
    (ROOT / item.base).mkdir(parents=True, exist_ok=True)
    print("transferring ...")
    pipe(["ssh", "-o", "BatchMode=yes", host, f"tar -cf - -C {shlex.quote(rbase)} {shlex.quote(item.rel)}"],
         ["tar", "-xf", "-"], cwd=ROOT / item.base)
    return 0 if report(compare_manifests(remote, local_manifest(item)), len(remote)) else 1


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("status", help="show which items are present locally / remotely")
    for name in ("fetch", "push"):
        p = sub.add_parser(name)
        p.add_argument("item", choices=sorted(ITEMS))
        if name == "push":
            p.add_argument("--delete-local", action="store_true",
                           help="remove the local copy after a verified transfer")
    args = ap.parse_args(argv)
    return {"status": cmd_status, "push": cmd_push, "fetch": cmd_fetch}[args.cmd](args)


if __name__ == "__main__":
    sys.exit(main())
