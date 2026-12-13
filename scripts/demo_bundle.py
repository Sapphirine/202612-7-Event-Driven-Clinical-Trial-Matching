"""Demo bundle: export the data the demo needs into one folder and restore it on any machine with Docker.

    python scripts/demo_bundle.py plan                       # what would be exported, with sizes (read-only)
    python scripts/demo_bundle.py export --dry-run           # same as plan
    python scripts/demo_bundle.py export [--name demo1000]   # write data/demo_bundle/<name>/
    python scripts/demo_bundle.py verify data/demo_bundle/demo1000          # checksums only
    python scripts/demo_bundle.py import data/demo_bundle/demo1000          # restore on the target machine
    python scripts/demo_bundle.py serve                      # web pages on the bundle's schemas and rule set

What goes into a bundle (the default, see ``DEFAULT_SPEC``):

* PostgreSQL: schema ``stream_judge_1000`` (1,000-patient sample, full rule set ``full_a_conv3``, real Haiku
  answers) for the three static pages, and table ``web_dev.events`` (the same 1,000 patients' records) for the
  patient page. Each is one ``pg_dump`` custom-format file, written by the ``pg_dump`` of the postgres
  container (``docker exec``) or, with ``--pg-dump local``, by a local ``pg_dump`` over the port.
* Files under ``data/processed/``: the rule set, patients, vocabulary, the statistics files the query page
  reads, and the events of the same 1,000 patients only (both phases, same folder layout), so that the
  replayer and the stream can run a live segment with ``--sample 1000`` on the target machine.
* ``manifest.json``: every file with its size and SHA-256, and the exact row count of every table at export.

``import`` checks every checksum first, copies the files into ``data/processed/`` (an existing file with
different content is left alone unless ``--overwrite-files``), restores the dumps with ``pg_restore``, and
compares the row counts with the manifest. It refuses to restore into a schema that already exists unless
``--replace`` is given; ``--replace`` drops only schemas named in the bundle, and never one of
``PROTECTED`` (the working schemas of a full pipeline installation) unless the target is declared fresh with
``--fresh-target``.

Only the standard library plus pyarrow and psycopg (both in requirements.txt). Memory stays small: files are
hashed and copied in 1 MiB chunks and Parquet files are filtered one row group at a time.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
import subprocess
import sys
import time
from dataclasses import dataclass
from pathlib import Path, PurePosixPath

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / "src"))

BUNDLE_ROOT = REPO / "data" / "demo_bundle"
FORMAT = "ctm-demo-bundle/1"
CHUNK = 1 << 20
PG_CONTAINER = "ctm-postgres"

# Working schemas of a full pipeline installation: import never drops them unless the target is declared fresh.
PROTECTED = ("stream", "stream_demo_async", "web_dev", "stream_judge_1000", "stream_fpop", "stream_p1000")
PROTECTED_PREFIXES = ("stream_trialupd",)

# Rough ratio of a pg_dump custom-format file (default compression) to the table heap size, used only for the
# estimate printed by `plan` (the tables hold JSON text and repeated identifiers, which compress well).
DUMP_RATIO_LOW, DUMP_RATIO_HIGH = 0.15, 0.35


@dataclass(frozen=True)
class DbPart:
    name: str                      # file stem: db/<name>.dump
    schema: str
    tables: tuple[str, ...] = ()   # empty = the whole schema


@dataclass(frozen=True)
class Spec:
    sample: int = 1000
    seed: int = 6893
    patients_schema: str = "stream_judge_1000"    # whose patient list selects the events to copy
    db: tuple[DbPart, ...] = (DbPart("stream_judge_1000", "stream_judge_1000"),
                              DbPart("web_dev_events", "web_dev", ("events",)))
    files: tuple[str, ...] = (
        "data/processed/rules/full_a/criteria_rules.jsonl",
        "data/processed/rules/full_a/trials.json",
        "data/processed/rules/full_a/stats.json",
        "data/processed/rules/pilot_v2/criteria_rules.jsonl",
        "data/processed/rules/pilot_v2/trials.json",
        "data/processed/events/_MANIFEST.json",
        "data/processed/stats/job01_ingest.json",
        "data/processed/stats/job03_stats.json",
        "data/processed/stats/top50_criteria.csv",
        "data/processed/stats/age_upper_limit_by_year.csv",
        "data/processed/stats/age_upper_limit_by_year_adult_trials.csv",
        "data/processed/stats/age_upper_limit_by_disease_period_adult_trials.csv",
        "data/processed/stats/focus_subsets_recruiting.csv",
        "data/processed/replay/R4_pilot_v2_now_untrack_cascade/metrics.json",
        "data/processed/replay/R4_pilot_v2_now_untrack_cascade/trial_status_counts_monthly.csv",
        "data/processed/stream/perf/full_all_l16_sp24_v3.json",
        "data/processed/stream/perf/paced_y3.json",
    )
    dirs: tuple[str, ...] = ("data/processed/patients", "data/processed/vocab")
    events_dir: str = "data/processed/events"     # filtered to the sample's patients


DEFAULT_SPEC = Spec()


# ---------------------------------------------------------------------------------------------- pure helpers

def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        for block in iter(lambda: fh.read(CHUNK), b""):
            h.update(block)
    return h.hexdigest()


def safe_rel(rel: str) -> PurePosixPath:
    """A bundle-relative path: forward slashes, relative, no ``..`` (so a manifest cannot write elsewhere)."""
    if not isinstance(rel, str) or not rel or "\\" in rel or ":" in rel:
        raise ValueError(f"bad path in bundle: {rel!r}")
    p = PurePosixPath(rel)
    if p.is_absolute() or str(p) != rel or any(part in ("..", ".", "") for part in p.parts):
        raise ValueError(f"bad path in bundle: {rel!r}")
    return p


def file_entry(bundle: Path, rel: str) -> dict:
    p = bundle / safe_rel(rel)
    return {"path": rel, "bytes": p.stat().st_size, "sha256": sha256_file(p)}


def build_manifest(bundle: Path, rels: list[str], db: list[dict], meta: dict) -> dict:
    """Manifest for files already written under ``bundle`` (``rels`` bundle-relative, dumps included)."""
    files = [file_entry(bundle, r) for r in sorted(set(rels))]
    return {"format": FORMAT, **meta, "db": db, "files": files,
            "total_bytes": sum(f["bytes"] for f in files)}


def write_manifest(bundle: Path, manifest: dict) -> Path:
    p = bundle / "manifest.json"
    p.write_text(json.dumps(manifest, indent=1, sort_keys=True) + "\n", encoding="utf-8", newline="\n")
    return p


def read_manifest(bundle: Path) -> dict:
    m = json.loads((bundle / "manifest.json").read_text(encoding="utf-8"))
    if m.get("format") != FORMAT:
        raise ValueError(f"not a demo bundle manifest (format {m.get('format')!r})")
    for f in m.get("files", []):
        safe_rel(f["path"])
    return m


def verify_files(bundle: Path, manifest: dict) -> list[str]:
    """Problems found (empty list = every file present with the recorded size and checksum)."""
    problems = []
    for f in manifest.get("files", []):
        p = bundle / safe_rel(f["path"])
        if not p.is_file():
            problems.append(f"missing: {f['path']}")
        elif p.stat().st_size != f["bytes"]:
            problems.append(f"size differs: {f['path']} ({p.stat().st_size} != {f['bytes']})")
        elif sha256_file(p) != f["sha256"]:
            problems.append(f"checksum differs: {f['path']}")
    return problems


def compare_counts(expected: dict[str, int], actual: dict[str, int | None]) -> list[str]:
    """Row-count problems: a table missing on the target, or a count that differs."""
    out = []
    for t, n in sorted(expected.items()):
        a = actual.get(t)
        if a is None:
            out.append(f"table missing: {t}")
        elif a != n:
            out.append(f"row count differs: {t} ({a} != {n})")
    return out


def is_protected(schema: str) -> bool:
    return schema in PROTECTED or any(schema.startswith(p) for p in PROTECTED_PREFIXES)


def replace_plan(bundle_schemas: list[str], existing: set[str], replace: bool, fresh_target: bool) -> list[str]:
    """Schemas to drop before restoring; raises if the restore must not go ahead.

    A schema restored as a whole is dropped (only with ``replace``); a schema of which only some tables are
    restored is never dropped (only those tables would conflict and pg_restore reports them).
    """
    clash = [s for s in bundle_schemas if s in existing]
    if not clash:
        return []
    if not replace:
        raise SystemExit(f"schema(s) already exist on the target: {', '.join(clash)} (use --replace on a demo "
                         f"machine; nothing was changed)")
    bad = [s for s in clash if is_protected(s) and not fresh_target]
    if bad:
        raise SystemExit(f"refusing to drop {', '.join(bad)}: these are working schemas of a full pipeline installation. "
                         f"On a separate demo machine add --fresh-target.")
    return clash


def dump_cmd(part: DbPart, mode: str, user: str, db: str, host: str = "127.0.0.1", port: str = "5434",
             container: str = PG_CONTAINER) -> list[str]:
    """``pg_dump`` command writing a custom-format dump of one bundle part to stdout."""
    sel = ["-n", part.schema] if not part.tables else [a for t in part.tables for a in ("-t", f"{part.schema}.{t}")]
    core = ["pg_dump", "-U", user, "-d", db, "-Fc", "--no-owner", "--no-privileges", *sel]
    if mode == "docker":
        return ["docker", "exec", container, *core]
    if mode == "local":
        return [*core[:1], "-h", host, "-p", str(port), *core[1:]]
    raise ValueError(f"unknown pg_dump mode {mode!r}")


def restore_cmd(mode: str, user: str, db: str, host: str = "127.0.0.1", port: str = "5434",
                container: str = PG_CONTAINER, jobs: int = 1) -> list[str]:
    """``pg_restore`` reading a custom-format dump from stdin (``--jobs`` needs a file, so 1 here)."""
    core = ["pg_restore", "-U", user, "-d", db, "--no-owner", "--no-privileges", "--exit-on-error"]
    if mode == "docker":
        return ["docker", "exec", "-i", container, *core]
    if mode == "local":
        return [*core[:1], "-h", host, "-p", str(port), *core[1:]]
    raise ValueError(f"unknown pg_restore mode {mode!r}")


def fmt_bytes(n: float) -> str:
    for unit in ("B", "KB", "MB", "GB"):
        if abs(n) < 1000 or unit == "GB":
            return f"{n:.0f} {unit}" if unit == "B" else f"{n:.1f} {unit}"
        n /= 1000
    return f"{n:.1f} GB"


def dsn_parts(dsn: str) -> dict[str, str]:
    return dict(kv.split("=", 1) for kv in dsn.split() if "=" in kv)


# --------------------------------------------------------------------------------------- events filtering

def filter_events(src_dir: Path, dst_dir: Path, patient_ids: set[str], log=print) -> tuple[list[str], int]:
    """Copy every Parquet file of ``src_dir`` to the same relative path under ``dst_dir``, keeping only rows of
    ``patient_ids`` (one row group at a time). Returns (relative paths written, rows kept)."""
    import pyarrow as pa
    import pyarrow.compute as pc
    import pyarrow.parquet as pq

    ids = pa.array(sorted(patient_ids), type=pa.string())
    written, kept = [], 0
    files = sorted(p for p in src_dir.rglob("*.parquet"))
    for i, src in enumerate(files, 1):
        rel = src.relative_to(src_dir).as_posix()
        out = dst_dir / rel
        out.parent.mkdir(parents=True, exist_ok=True)
        pf = pq.ParquetFile(src)
        with pq.ParquetWriter(out, pf.schema_arrow, compression="snappy") as w:
            for g in range(pf.metadata.num_row_groups):
                t = pf.read_row_group(g)
                t = t.filter(pc.is_in(t["patient_id"], value_set=ids))
                kept += t.num_rows
                w.write_table(t)
        written.append(rel)
        if i % 200 == 0:
            log(f"[events] {i}/{len(files)} files, {kept:,} rows kept")
    return written, kept


# ------------------------------------------------------------------------------------------ database side

def _connect(read_only: bool = True):
    import psycopg

    from ctm.api.settings import load_env, pg_dsn

    load_env()
    conn = psycopg.connect(pg_dsn(), autocommit=True)
    if read_only:
        conn.execute("SET default_transaction_read_only = on")
    return conn


def catalog_sizes(conn, part: DbPart) -> list[dict]:
    """Per table: heap+toast size, index size, estimated rows (catalog only, no table scan)."""
    q = ("SELECT c.relname, pg_table_size(c.oid), pg_indexes_size(c.oid), greatest(c.reltuples, 0)::bigint "
         "FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
         "WHERE n.nspname = %s AND c.relkind IN ('r', 'p') ORDER BY pg_table_size(c.oid) DESC")
    rows = conn.execute(q, (part.schema,)).fetchall()
    return [{"table": f"{part.schema}.{r[0]}", "heap": int(r[1]), "index": int(r[2]), "rows_est": int(r[3])}
            for r in rows if not part.tables or r[0] in part.tables]


def exact_counts(conn, tables: list[str]) -> dict[str, int | None]:
    from psycopg import sql

    out: dict[str, int | None] = {}
    for t in tables:
        s, n = t.split(".", 1)
        try:
            out[t] = conn.execute(sql.SQL("SELECT count(*) FROM {}.{}").format(sql.Identifier(s),
                                                                               sql.Identifier(n))).fetchone()[0]
        except Exception:  # noqa: BLE001 - a missing table is reported, not raised
            out[t] = None
    return out


def existing_schemas(conn) -> set[str]:
    return {r[0] for r in conn.execute("SELECT nspname FROM pg_namespace").fetchall()}


# ----------------------------------------------------------------------------------------------- plan

def local_size(rel: str) -> int:
    p = REPO / rel
    if p.is_file():
        return p.stat().st_size
    if p.is_dir():
        return sum(f.stat().st_size for f in p.rglob("*") if f.is_file())
    return -1


def make_plan(spec: Spec, conn=None) -> dict:
    """Everything `export` would write, with measured sizes (catalog and file system only)."""
    plan: dict = {"db": [], "files": [], "dirs": [], "events": {}}
    if conn is not None:
        for part in spec.db:
            plan["db"].append({"name": part.name, "schema": part.schema, "tables": catalog_sizes(conn, part)})
        n_pat = conn.execute(f"SELECT count(*) FROM {spec.patients_schema}.patients").fetchone()[0]
    else:
        n_pat = spec.sample
    plan["files"] = [{"path": r, "bytes": local_size(r)} for r in spec.files]
    plan["dirs"] = [{"path": d, "bytes": local_size(d)} for d in spec.dirs]
    ev_all = local_size(spec.events_dir)
    try:
        from ctm.replay.source import load_patients
        total = len(load_patients(REPO / "data/processed/patients"))
    except Exception:  # noqa: BLE001
        total = None
    share = (n_pat / total) if total else None
    plan["events"] = {"path": spec.events_dir, "bytes_all": ev_all, "patients": n_pat, "patients_all": total,
                      "bytes_est": int(ev_all * share) if share and ev_all > 0 else None}
    return plan


def print_plan(plan: dict, out=sys.stdout) -> dict:
    heap = sum(t["heap"] for d in plan["db"] for t in d["tables"])
    idx = sum(t["index"] for d in plan["db"] for t in d["tables"])
    print("Demo bundle plan (nothing is written)\n", file=out)
    print("PostgreSQL (pg_dump -Fc, one file per part):", file=out)
    for d in plan["db"]:
        h = sum(t["heap"] for t in d["tables"])
        print(f"  {d['name']}: {d['schema']} ({'whole schema' if len(d['tables']) != 1 else d['tables'][0]['table']})"
              f", tables {fmt_bytes(h)} + indexes {fmt_bytes(sum(t['index'] for t in d['tables']))}", file=out)
        for t in d["tables"]:
            print(f"    {t['table']:<40} {t['rows_est']:>12,} rows (est.)  table {fmt_bytes(t['heap']):>9}"
                  f"  index {fmt_bytes(t['index']):>9}", file=out)
    print("\nFiles:", file=out)
    small = 0
    for f in plan["files"] + plan["dirs"]:
        flag = "" if f["bytes"] >= 0 else "  MISSING"
        small += max(f["bytes"], 0)
        print(f"  {f['path']:<78} {fmt_bytes(max(f['bytes'], 0)):>9}{flag}", file=out)
    ev = plan["events"]
    print(f"\nEvents: {ev['path']} filtered to {ev['patients']:,} of {ev['patients_all'] or '?'} patients: "
          f"all {fmt_bytes(ev['bytes_all'])}, estimated after filtering "
          f"{fmt_bytes(ev['bytes_est']) if ev['bytes_est'] else '?'} (Parquet, already compressed)", file=out)
    ev_est = ev["bytes_est"] or 0
    lo, hi = heap * DUMP_RATIO_LOW, heap * DUMP_RATIO_HIGH
    print("\nEstimated bundle size:", file=out)
    print(f"  database dumps   {fmt_bytes(lo)} to {fmt_bytes(hi)} (table data {fmt_bytes(heap)} x "
          f"{DUMP_RATIO_LOW}-{DUMP_RATIO_HIGH}; indexes are rebuilt on restore, not dumped)", file=out)
    print(f"  files            {fmt_bytes(small)}", file=out)
    print(f"  events           {fmt_bytes(ev_est)}", file=out)
    print(f"  total            {fmt_bytes(lo + small + ev_est)} to {fmt_bytes(hi + small + ev_est)}", file=out)
    print(f"  on the target after restore: database about {fmt_bytes(heap + idx)} plus files", file=out)
    return {"heap": heap, "index": idx, "files": small, "events_est": ev_est,
            "total_low": lo + small + ev_est, "total_high": hi + small + ev_est}


# --------------------------------------------------------------------------------------------- export

def _copy(src: Path, dst: Path) -> None:
    dst.parent.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(src, dst)


def cmd_export(a) -> int:
    spec = DEFAULT_SPEC
    if a.dry_run:
        with _connect() as conn:
            print_plan(make_plan(spec, conn))
        return 0
    bundle = BUNDLE_ROOT / a.name
    if bundle.exists() and any(bundle.iterdir()):
        raise SystemExit(f"{bundle} is not empty; choose another --name or remove it first")
    bundle.mkdir(parents=True, exist_ok=True)
    from ctm.api.settings import load_env, pg_dsn
    load_env()
    dp = dsn_parts(pg_dsn())
    rels: list[str] = []
    db_meta = []
    with _connect() as conn:
        pg_version = conn.execute("SHOW server_version").fetchone()[0]
        ids = {r[0] for r in conn.execute(f"SELECT patient_id FROM {spec.patients_schema}.patients").fetchall()}
        for part in spec.db:
            tables = [t["table"] for t in catalog_sizes(conn, part)]
            rel = f"db/{part.name}.dump"
            (bundle / "db").mkdir(exist_ok=True)
            env = {**os.environ, "PGPASSWORD": dp.get("password", "")}
            cmd = dump_cmd(part, a.pg_dump, dp.get("user", "ctm"), dp.get("dbname", "ctm"),
                           dp.get("host", "127.0.0.1"), dp.get("port", "5434"))
            print(f"[db] {part.name}: {' '.join(cmd[:4])} ... -> {rel}", flush=True)
            t0 = time.monotonic()
            with open(bundle / rel, "wb") as fh:
                r = subprocess.run(cmd, stdout=fh, stderr=subprocess.PIPE, env=env)
            if r.returncode != 0:
                raise SystemExit(f"pg_dump failed for {part.name}: {r.stderr.decode(errors='replace')[-500:]}")
            counts = exact_counts(conn, tables)
            db_meta.append({"name": part.name, "file": rel, "schema": part.schema, "tables": list(part.tables),
                            "whole_schema": not part.tables, "row_counts": counts})
            print(f"[db] {part.name}: {fmt_bytes((bundle / rel).stat().st_size)} in {time.monotonic() - t0:.0f} s",
                  flush=True)
            rels.append(rel)
    for f in spec.files:
        _copy(REPO / f, bundle / "files" / f)
        rels.append(f"files/{f}")
    for d in spec.dirs:
        for p in sorted((REPO / d).rglob("*")):
            if p.is_file():
                rel = p.relative_to(REPO).as_posix()
                _copy(p, bundle / "files" / rel)
                rels.append(f"files/{rel}")
    # the replayer and the stream draw the same sample from the full patient table
    from ctm.replay.source import load_patients, sample_patients
    drawn = {p["patient_id"] for p in sample_patients(load_patients(REPO / "data/processed/patients"),
                                                      spec.sample, spec.seed)}
    if drawn != ids:
        print(f"[events] WARNING: --sample {spec.sample} --seed {spec.seed} draws a different set than "
              f"{spec.patients_schema}.patients ({len(drawn ^ ids)} differ)", flush=True)
    written, kept = filter_events(REPO / spec.events_dir, bundle / "files" / spec.events_dir, ids)
    rels += [f"files/{spec.events_dir}/{w}" for w in written]
    meta = {"created_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "pg_server_version": pg_version,
            "live": {"sample": spec.sample, "seed": spec.seed, "patients": len(ids), "event_rows": kept,
                     "sample_matches_schema": drawn == ids},
            "web": {"schema": spec.db[0].schema, "events_schema": "web_dev", "rules": "full_a_conv3"}}
    m = build_manifest(bundle, rels, db_meta, meta)
    write_manifest(bundle, m)
    print(f"[done] {bundle}: {len(m['files'])} files, {fmt_bytes(m['total_bytes'])}", flush=True)
    return 0


# --------------------------------------------------------------------------------------------- import

def cmd_verify(a) -> int:
    bundle = Path(a.bundle)
    m = read_manifest(bundle)
    problems = verify_files(bundle, m)
    for p in problems:
        print(p)
    print(f"{'OK' if not problems else 'FAILED'}: {len(m['files'])} files, {fmt_bytes(m['total_bytes'])}")
    return 0 if not problems else 1


def install_files(bundle: Path, manifest: dict, overwrite: bool) -> tuple[int, list[str]]:
    """Copy ``files/...`` entries to the repository. Returns (copied, skipped because different)."""
    copied, skipped = 0, []
    for f in manifest["files"]:
        rel = safe_rel(f["path"])
        if rel.parts[0] != "files":
            continue
        dst = REPO / PurePosixPath(*rel.parts[1:])
        if dst.is_file():
            if dst.stat().st_size == f["bytes"] and sha256_file(dst) == f["sha256"]:
                continue
            if not overwrite:
                skipped.append(str(PurePosixPath(*rel.parts[1:])))
                continue
        _copy(bundle / rel, dst)
        copied += 1
    return copied, skipped


def cmd_import(a) -> int:
    bundle = Path(a.bundle)
    m = read_manifest(bundle)
    print(f"[verify] {len(m['files'])} files ...", flush=True)
    problems = verify_files(bundle, m)
    if problems:
        print("\n".join(problems))
        raise SystemExit("bundle is damaged; nothing was changed")
    copied, skipped = install_files(bundle, m, a.overwrite_files)
    print(f"[files] {copied} copied, {len(skipped)} left alone (differ; use --overwrite-files)", flush=True)
    for s in skipped[:10]:
        print(f"  differs: {s}")
    if a.files_only:
        return 0
    from ctm.api.settings import load_env, pg_dsn
    load_env()
    dp = dsn_parts(pg_dsn())
    with _connect(read_only=False) as conn:
        whole = [d["schema"] for d in m["db"] if d["whole_schema"]]
        drop = replace_plan(whole, existing_schemas(conn), a.replace, a.fresh_target)
        for s in drop:
            print(f"[db] DROP SCHEMA {s} CASCADE", flush=True)
            conn.execute(f'DROP SCHEMA "{s}" CASCADE')
        for d in m["db"]:
            if not d["whole_schema"]:
                conn.execute(f'CREATE SCHEMA IF NOT EXISTS "{d["schema"]}"')
                for t in d["tables"]:
                    if (d["schema"], t) in {(r[0], r[1]) for r in conn.execute(
                            "SELECT schemaname, tablename FROM pg_tables WHERE schemaname = %s",
                            (d["schema"],)).fetchall()}:
                        if not a.replace:
                            raise SystemExit(f"table {d['schema']}.{t} exists (use --replace)")
                        if is_protected(d["schema"]) and not a.fresh_target:
                            raise SystemExit(f"refusing to drop {d['schema']}.{t} (add --fresh-target on a demo "
                                             f"machine)")
                        conn.execute(f'DROP TABLE "{d["schema"]}"."{t}" CASCADE')
    env = {**os.environ, "PGPASSWORD": dp.get("password", "")}
    for d in m["db"]:
        cmd = restore_cmd(a.pg_dump, dp.get("user", "ctm"), dp.get("dbname", "ctm"),
                          dp.get("host", "127.0.0.1"), dp.get("port", "5434"))
        print(f"[db] restore {d['name']} ...", flush=True)
        t0 = time.monotonic()
        with open(bundle / safe_rel(d["file"]), "rb") as fh:
            r = subprocess.run(cmd, stdin=fh, stderr=subprocess.PIPE, env=env)
        if r.returncode != 0:
            raise SystemExit(f"pg_restore failed for {d['name']}: {r.stderr.decode(errors='replace')[-800:]}")
        print(f"[db] {d['name']} restored in {time.monotonic() - t0:.0f} s", flush=True)
    bad = []
    with _connect() as conn:
        for d in m["db"]:
            bad += compare_counts(d["row_counts"], exact_counts(conn, list(d["row_counts"])))
    with _connect(read_only=False) as conn:
        for d in m["db"]:
            for t in d["row_counts"]:
                s, n = t.split(".", 1)
                conn.execute(f'ANALYZE "{s}"."{n}"')
    print("\n".join(bad) if bad else "[check] all row counts match the manifest")
    return 0 if not bad else 1


# ---------------------------------------------------------------------------------------------- serve

def cmd_serve(a) -> int:
    """The web service on the bundle's schemas with the full rule set (``jobs/12_serve.py`` reads the pilot
    rules only, which would leave the rule text of most criteria empty)."""
    import uvicorn

    from ctm.api.app import create_app
    from ctm.api.settings import DATA, Settings, load_env

    load_env()
    s = Settings.from_env(schema=a.schema, events_schema=a.events_schema, port=a.port,
                          rules=DATA / "rules" / "full_a" / "criteria_rules.jsonl",
                          trials=DATA / "rules" / "full_a" / "trials.json")
    print(f"[serve] schema {s.schema}, events from {s.events_schema}.events, rules full_a -> "
          f"http://{s.host}:{s.port}/", flush=True)
    uvicorn.run(create_app(s), host=s.host, port=s.port, log_level="warning", access_log=False)
    return 0


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("plan", help="print what export would write (read-only catalog queries)")
    e = sub.add_parser("export", help="write data/demo_bundle/<name>/")
    e.add_argument("--name", default="demo1000")
    e.add_argument("--dry-run", action="store_true", help="print the plan only")
    e.add_argument("--pg-dump", choices=("docker", "local"), default="docker",
                   help="pg_dump inside the postgres container (default) or a local pg_dump over the port")
    v = sub.add_parser("verify", help="check sizes and checksums of a bundle")
    v.add_argument("bundle")
    i = sub.add_parser("import", help="restore a bundle on this machine")
    i.add_argument("bundle")
    i.add_argument("--pg-dump", choices=("docker", "local"), default="docker",
                   help="pg_restore inside the postgres container (default) or a local pg_restore")
    i.add_argument("--replace", action="store_true", help="drop the bundle's schemas first if they exist")
    i.add_argument("--fresh-target", action="store_true",
                   help="this is a demo-only machine: allow --replace on the protected working schemas")
    i.add_argument("--overwrite-files", action="store_true", help="replace data files that differ")
    i.add_argument("--files-only", action="store_true", help="copy files, do not touch the database")
    s = sub.add_parser("serve", help="web pages on the bundle (127.0.0.1 only)")
    s.add_argument("--schema", default="stream_judge_1000")
    s.add_argument("--events-schema", default="web_dev")
    s.add_argument("--port", type=int, default=8893)
    a = ap.parse_args(argv)
    if a.cmd == "plan":
        a.dry_run = True
        return cmd_export(a)
    return {"export": cmd_export, "verify": cmd_verify, "import": cmd_import, "serve": cmd_serve}[a.cmd](a)


if __name__ == "__main__":
    raise SystemExit(main())
