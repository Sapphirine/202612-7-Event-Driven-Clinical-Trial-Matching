"""PostgreSQL tables of the trial update consumer (its own schema, default ``stream_trialupd``).

Everything one micro-batch writes is committed in one transaction together with
its row in ``tu_batches``; a batch id that is already there is not written again
(a micro-batch re-run after a crash). Pairs of a trial are replaced as a whole
when a new version of the trial is applied; what changed is kept in
``pair_changes`` (``new`` / ``changed`` / ``removed``), so a removed pair is
deleted from ``pair_status`` and its last value stays in ``pair_changes``.
"""

from __future__ import annotations

import json
import re
import time
from datetime import datetime, timezone
from typing import Any, Iterable, Mapping

DEFAULT_SCHEMA = "stream_trialupd"
PROTECTED = frozenset({"stream", "stream_demo_async", "web_dev", "stream_judge_1000", "stream_fpop", "stream_p1000"})
_NAME = re.compile(r"^[a-z_][a-z0-9_]{0,62}$")

DDL = """
CREATE TABLE IF NOT EXISTS tu_batches (
    batch_id        bigint PRIMARY KEY,
    messages        int NOT NULL,
    trials_applied  int NOT NULL,
    versions_evaluated int NOT NULL,
    pairs_written   int NOT NULL,
    pair_changes    int NOT NULL,
    as_of           timestamptz NOT NULL,
    started_at      timestamptz NOT NULL,
    committed_at    timestamptz NOT NULL DEFAULT now(),
    resolve_ms      int,
    eval_ms         int,
    db_ms           int,
    total_ms        int,
    info            jsonb
);
CREATE TABLE IF NOT EXISTS trial_versions (
    nct_id          text PRIMARY KEY,
    version         text,
    in_scope        boolean NOT NULL,
    reason          text,
    update_ts       timestamptz,
    source          text,
    title           text,
    n_criteria      int,
    n_base          int,
    n_cache         int,
    n_unconverted   int,
    n_pairs         int,
    batch_id        bigint NOT NULL,
    applied_at      timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS trial_criteria (
    nct_id          text NOT NULL,
    criterion_id    text NOT NULL,
    version         text NOT NULL,
    polarity        text,
    status          text,
    source          text,
    unconverted     boolean NOT NULL,
    text_hash       text,
    text            text,
    record          jsonb,
    PRIMARY KEY (nct_id, criterion_id)
);
CREATE TABLE IF NOT EXISTS pair_status (
    patient_id      text NOT NULL,
    nct_id          text NOT NULL,
    version         text NOT NULL,
    cohort          text,
    status          text NOT NULL,
    blocking        int,
    failed          int,
    pending         int,
    to_confirm      int,
    opaque_pending  int,
    unconverted     int,
    as_of           timestamptz NOT NULL,
    batch_id        bigint NOT NULL,
    updated_at      timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (patient_id, nct_id)
);
CREATE INDEX IF NOT EXISTS tu_pair_status_trial ON pair_status (nct_id, status);
CREATE TABLE IF NOT EXISTS pair_changes (
    batch_id        bigint NOT NULL,
    nct_id          text NOT NULL,
    patient_id      text NOT NULL,
    change          text NOT NULL,
    from_status     text,
    to_status       text,
    from_blocking   int,
    to_blocking     int,
    from_version    text,
    to_version      text,
    PRIMARY KEY (batch_id, nct_id, patient_id)
);
CREATE TABLE IF NOT EXISTS update_log (
    kafka_partition int NOT NULL,
    kafka_offset    bigint NOT NULL,
    batch_id        bigint NOT NULL,
    nct_id          text NOT NULL,
    op              text,
    update_ts       timestamptz,
    source          text,
    outcome         text NOT NULL,
    version         text,
    kafka_ts        timestamptz,
    committed_at    timestamptz,
    latency_ms      bigint,
    PRIMARY KEY (kafka_partition, kafka_offset)
);
CREATE INDEX IF NOT EXISTS tu_update_log_trial ON update_log (nct_id)
"""

PAIR_COLS = ("patient_id", "nct_id", "version", "cohort", "status", "blocking", "failed", "pending", "to_confirm",
             "opaque_pending", "unconverted", "as_of", "batch_id")
CHANGE_COLS = ("batch_id", "nct_id", "patient_id", "change", "from_status", "to_status", "from_blocking",
               "to_blocking", "from_version", "to_version")
LOG_COLS = ("kafka_partition", "kafka_offset", "batch_id", "nct_id", "op", "update_ts", "source", "outcome",
            "version", "kafka_ts", "committed_at", "latency_ms")


def check_schema(schema: str) -> str:
    if not _NAME.match(schema):
        raise ValueError(f"bad schema name {schema!r}")
    if schema in PROTECTED:
        raise ValueError(f"schema {schema!r} belongs to the patient stream; use a schema of its own")
    return schema


def connect(dsn: str, schema: str, connect_timeout: int | None = None):
    import psycopg

    check_schema(schema)
    conn = psycopg.connect(dsn, **({"connect_timeout": connect_timeout} if connect_timeout else {}))
    with conn.cursor() as cur:
        cur.execute(f"CREATE SCHEMA IF NOT EXISTS {schema}")
        cur.execute(f"SET search_path TO {schema}")
        for s in DDL.split(";"):
            if s.strip():
                cur.execute(s)
    conn.commit()
    return conn


def reset(conn, schema: str) -> None:
    """Empty this consumer's tables (only in its own schema)."""
    check_schema(schema)
    with conn.cursor() as cur:
        cur.execute(f"SET search_path TO {schema}")
        cur.execute("TRUNCATE tu_batches, trial_versions, trial_criteria, pair_status, pair_changes, update_log")
    conn.commit()


def ts(v) -> datetime | None:
    if v is None:
        return None
    if isinstance(v, datetime):
        return v
    if isinstance(v, (int, float)):
        return datetime.fromtimestamp(v, tz=timezone.utc)
    return datetime.fromisoformat(str(v).replace("Z", "+00:00"))


def batch_done(conn, batch_id: int) -> bool:
    with conn.cursor() as cur:
        cur.execute("SELECT 1 FROM tu_batches WHERE batch_id = %s", (batch_id,))
        return cur.fetchone() is not None


def stored_versions(conn, ncts: Iterable[str]) -> dict[str, tuple[str | None, bool]]:
    """nct_id -> (version hash or None, in scope) for trials this consumer has applied before."""
    ncts = sorted(set(ncts))
    if not ncts:
        return {}
    with conn.cursor() as cur:
        cur.execute("SELECT nct_id, version, in_scope FROM trial_versions WHERE nct_id = ANY(%s)", (ncts,))
        return {n: (v, s) for n, v, s in cur.fetchall()}


def stored_pairs(conn, ncts: Iterable[str]) -> dict[str, dict[str, dict]]:
    """nct_id -> patient_id -> pair row, for the given trials."""
    ncts = sorted(set(ncts))
    out: dict[str, dict[str, dict]] = {n: {} for n in ncts}
    if not ncts:
        return out
    cols = PAIR_COLS[:11]
    with conn.cursor() as cur:
        cur.execute(f"SELECT {', '.join(cols)} FROM pair_status WHERE nct_id = ANY(%s)", (ncts,))
        for row in cur:
            r = dict(zip(cols, row))
            out[r["nct_id"]][r["patient_id"]] = r
    return out


def _copy(cur, table: str, cols, rows) -> None:
    with cur.copy(f"COPY {table} ({', '.join(cols)}) FROM STDIN") as cp:
        for r in rows:
            cp.write_row(r)


def commit_batch(conn, batch_id: int, *, versions: list[dict], criteria: list[dict], pairs: list[dict],
                 replaced: Iterable[str], changes: list[dict], log: list[dict], metrics: Mapping[str, Any]) -> dict:
    """Write one micro-batch in one transaction. Returns timings. Nothing is written if the batch is there."""
    t0 = time.perf_counter()
    replaced = sorted(set(replaced))
    with conn.cursor() as cur:
        cur.execute("SELECT pg_advisory_xact_lock(68931101)")
        cur.execute("SELECT 1 FROM tu_batches WHERE batch_id = %s", (batch_id,))
        if cur.fetchone() is not None:
            conn.rollback()
            return {"skipped": True}
        if replaced:
            cur.execute("DELETE FROM pair_status WHERE nct_id = ANY(%s)", (replaced,))
            cur.execute("DELETE FROM trial_criteria WHERE nct_id = ANY(%s)", (replaced,))
        _copy(cur, "pair_status", PAIR_COLS, ((r["patient_id"], r["nct_id"], r["version"], r.get("cohort"),
                                               r["status"], r["blocking"], r["failed"], r["pending"],
                                               r["to_confirm"], r["opaque_pending"], r["unconverted"],
                                               ts(r["as_of"]), batch_id) for r in pairs))
        _copy(cur, "trial_criteria", ("nct_id", "criterion_id", "version", "polarity", "status", "source",
                                      "unconverted", "text_hash", "text", "record"),
              ((c["nct_id"], c["criterion_id"], c["version"], c.get("polarity"), c.get("status"), c["source"],
                c["unconverted"], c.get("text_hash"), c.get("text"), json.dumps(c["record"])) for c in criteria))
        for v in versions:
            cur.execute(
                "INSERT INTO trial_versions (nct_id, version, in_scope, reason, update_ts, source, title, n_criteria,"
                " n_base, n_cache, n_unconverted, n_pairs, batch_id, applied_at)"
                " VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s, now())"
                " ON CONFLICT (nct_id) DO UPDATE SET version = EXCLUDED.version, in_scope = EXCLUDED.in_scope,"
                " reason = EXCLUDED.reason, update_ts = EXCLUDED.update_ts, source = EXCLUDED.source,"
                " title = EXCLUDED.title, n_criteria = EXCLUDED.n_criteria, n_base = EXCLUDED.n_base,"
                " n_cache = EXCLUDED.n_cache, n_unconverted = EXCLUDED.n_unconverted, n_pairs = EXCLUDED.n_pairs,"
                " batch_id = EXCLUDED.batch_id, applied_at = now()",
                (v["nct_id"], v["version"], v["in_scope"], v["reason"], ts(v.get("update_ts")), v.get("source"),
                 v.get("title"), v.get("n_criteria"), v.get("n_base"), v.get("n_cache"), v.get("n_unconverted"),
                 v.get("n_pairs"), batch_id))
        _copy(cur, "pair_changes", CHANGE_COLS, ((batch_id, c["nct_id"], c["patient_id"], c["change"],
                                                 c["from_status"], c["to_status"], c["from_blocking"],
                                                 c["to_blocking"], c["from_version"], c["to_version"])
                                                for c in changes))
        cur.execute("SELECT clock_timestamp()")   # just before the commit (now() is the transaction start)
        now = cur.fetchone()[0]
        rows = []
        for m in log:
            kts = ts(m.get("kafka_ts"))
            lat = None if kts is None else int((now - kts).total_seconds() * 1000)
            rows.append((m["partition"], m["offset"], batch_id, m["nct_id"], m.get("op"), ts(m.get("update_ts")),
                         m.get("source"), m["outcome"], m.get("version"), kts, now, lat))
        cur.execute("CREATE TEMP TABLE IF NOT EXISTS _tu_log (LIKE update_log) ON COMMIT DROP")
        _copy(cur, "_tu_log", LOG_COLS, rows)
        cur.execute(f"INSERT INTO update_log ({', '.join(LOG_COLS)}) SELECT {', '.join(LOG_COLS)} FROM _tu_log"
                    " ON CONFLICT DO NOTHING")
        db_ms = int((time.perf_counter() - t0) * 1000)
        m = dict(metrics)
        cur.execute(
            "INSERT INTO tu_batches (batch_id, messages, trials_applied, versions_evaluated, pairs_written,"
            " pair_changes, as_of, started_at, resolve_ms, eval_ms, db_ms, total_ms, info)"
            " VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
            (batch_id, m.get("messages", 0), len(versions), m.get("versions_evaluated", 0), len(pairs), len(changes),
             ts(m["as_of"]), ts(m["started_at"]), m.get("resolve_ms"), m.get("eval_ms"), db_ms,
             int((time.time() - m["started_at"]) * 1000), json.dumps(m.get("info") or {})))
    conn.commit()
    lats = sorted(r[-1] for r in rows if r[-1] is not None)
    return {"skipped": False, "db_ms": db_ms, "committed_at": now.isoformat(),
            "latency_ms": {"min": lats[0], "max": lats[-1], "p50": lats[len(lats) // 2]} if lats else None}


class PgStore:
    """The consumer's tables in PostgreSQL (one schema)."""

    def __init__(self, conn):
        self.conn = conn

    def batch_done(self, batch_id: int) -> bool:
        return batch_done(self.conn, batch_id)

    def stored_versions(self, ncts: Iterable[str]) -> dict[str, tuple[str | None, bool]]:
        return stored_versions(self.conn, ncts)

    def stored_pairs(self, ncts: Iterable[str]) -> dict[str, dict[str, dict]]:
        return stored_pairs(self.conn, ncts)

    def commit_batch(self, batch_id: int, **kw) -> dict:
        return commit_batch(self.conn, batch_id, **kw)


class MemoryStore:
    """The same tables as plain dictionaries (tests and host-side runs without a database)."""

    def __init__(self):
        self.batches: dict[int, dict] = {}
        self.versions: dict[str, dict] = {}
        self.criteria: dict[tuple[str, str], dict] = {}
        self.pairs: dict[tuple[str, str], dict] = {}
        self.changes: dict[tuple[int, str, str], dict] = {}
        self.log: dict[tuple[int, int], dict] = {}

    def batch_done(self, batch_id: int) -> bool:
        return batch_id in self.batches

    def stored_versions(self, ncts: Iterable[str]) -> dict[str, tuple[str | None, bool]]:
        return {n: (self.versions[n]["version"], self.versions[n]["in_scope"]) for n in set(ncts)
                if n in self.versions}

    def stored_pairs(self, ncts: Iterable[str]) -> dict[str, dict[str, dict]]:
        want = set(ncts)
        out: dict[str, dict[str, dict]] = {n: {} for n in want}
        for (pid, nct), r in self.pairs.items():
            if nct in want:
                out[nct][pid] = {k: r.get(k) for k in PAIR_COLS[:11]}
        return out

    def commit_batch(self, batch_id: int, *, versions, criteria, pairs, replaced, changes, log, metrics) -> dict:
        if batch_id in self.batches:
            return {"skipped": True}
        replaced = set(replaced)
        self.pairs = {k: v for k, v in self.pairs.items() if k[1] not in replaced}
        self.criteria = {k: v for k, v in self.criteria.items() if k[0] not in replaced}
        for r in pairs:
            self.pairs[(r["patient_id"], r["nct_id"])] = {**{k: r.get(k) for k in PAIR_COLS[:12]},
                                                          "batch_id": batch_id}
        for c in criteria:
            self.criteria[(c["nct_id"], c["criterion_id"])] = dict(c)
        for v in versions:
            self.versions[v["nct_id"]] = {**v, "batch_id": batch_id}
        for c in changes:
            self.changes[(batch_id, c["nct_id"], c["patient_id"])] = dict(c)
        now = time.time()
        lats = []
        for m in log:
            k = (m["partition"], m["offset"])
            if k in self.log:
                continue
            kts = m.get("kafka_ts")
            lat = None if kts is None else int((now - float(kts)) * 1000)
            if lat is not None:
                lats.append(lat)
            self.log[k] = {**m, "batch_id": batch_id, "latency_ms": lat}
        self.batches[batch_id] = dict(metrics)
        lats.sort()
        return {"skipped": False, "db_ms": 0,
                "latency_ms": {"min": lats[0], "max": lats[-1], "p50": lats[len(lats) // 2]} if lats else None}
