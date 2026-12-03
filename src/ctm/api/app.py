"""FastAPI application: the read-only JSON API and the three pages.

Pages (plain HTML/CSS/JS from ``web/``): ``/how`` how it works, ``/`` live run, ``/patient``, ``/query``.
API under ``/api`` (see the route list below). Every response carries a ``Server-Timing``
header with the time spent in the handler.
"""

from __future__ import annotations

import json
import time
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.responses import FileResponse, JSONResponse, Response
from fastapi.staticfiles import StaticFiles

from ctm.api.db import DatabaseUnavailable, Pool
from ctm.api.explain import Explainer
from ctm.api.queries import NotFound, Store
from ctm.api.reference import Reference
from ctm.api.settings import WEB_DIR, Settings, load_env, pg_dsn

NOTICE = "Synthetic patients (Synthea). Research prototype. Not medical advice."


def J(obj) -> Response:
    """JSON without FastAPI's per-field encoder (payloads here are plain dicts; 5-10x faster)."""
    body = json.dumps(obj, ensure_ascii=False, separators=(",", ":"), default=str)
    return Response(body, media_type="application/json")


def create_app(settings: Settings | None = None, store: Store | None = None, web_dir: Path = WEB_DIR) -> FastAPI:
    load_env()
    settings = settings or Settings.from_env()
    if store is None:
        ref = Reference(settings.data_dir, settings.rules, settings.trials)
        pool = Pool(pg_dsn(), size=8, statement_timeout_ms=settings.statement_timeout_ms)
        store = Store(pool, settings, ref)

    @asynccontextmanager
    async def lifespan(app):
        warm = getattr(store, "ref", None)
        if warm is not None:  # load the reference files once, before the first request
            for name in ("rules", "trials", "demographics", "registry", "population", "stream_perf"):
                getattr(warm, name)
        yield
        pool_ = getattr(store, "pool", None)
        if pool_ is not None:
            pool_.close()

    app = FastAPI(lifespan=lifespan, title="Event-driven clinical trial matching (read-only API)",
                  description=NOTICE, version="0.1", docs_url="/api/docs", openapi_url="/api/openapi.json")
    app.state.store = store
    app.state.settings = settings

    @app.middleware("http")
    async def timing(request: Request, call_next):
        t0 = time.perf_counter()
        resp = await call_next(request)
        ms = (time.perf_counter() - t0) * 1000
        resp.headers["Server-Timing"] = f"app;dur={ms:.1f}"
        if request.url.path.startswith("/api/"):
            resp.headers["Cache-Control"] = "no-store"
        elif request.url.path.startswith("/static/"):
            resp.headers["Cache-Control"] = "no-cache"  # revalidate (ETag) so edits show up at once
        return resp

    @app.exception_handler(DatabaseUnavailable)
    async def db_down(request: Request, exc: DatabaseUnavailable):
        return JSONResponse({"detail": str(exc), "notice": NOTICE}, status_code=503)

    @app.exception_handler(NotFound)
    async def not_found(request: Request, exc: NotFound):
        return JSONResponse({"detail": f"not found: {exc}"}, status_code=404)

    # ------------------------------------------------------------------ API

    @app.get("/api/health")
    def health():
        return J({**store.health(), "notice": NOTICE})

    @app.get("/api/meta")
    def meta():
        return J({**store.meta(), "notice": NOTICE})

    @app.get("/api/dashboard")
    def dashboard():
        return J({**store.dashboard(), "notice": NOTICE})

    @app.get("/api/patients")
    def patients(q: str | None = Query(None, max_length=64), limit: int = Query(30, ge=1, le=200)):
        return J(store.patients(q, limit))

    @app.get("/api/patients/{pid}")
    def patient(pid: str):
        _check_id(pid)
        return J({**store.patient(pid), "notice": NOTICE})

    @app.get("/api/patients/{pid}/pairs/{nct}")
    def patient_pair(pid: str, nct: str):
        _check_id(pid)
        if not nct.startswith("NCT") or len(nct) > 16 or not nct[3:].isalnum():
            raise HTTPException(404, "not a trial id")
        return J(store.patient_pair(pid, nct))

    @app.get("/api/patients/{pid}/events")
    def patient_events(pid: str, phase: str = Query("replay", pattern="^(replay|history|all)$"),
                       kind: str | None = Query(None, max_length=32), before: str | None = Query(None, max_length=32),
                       limit: int = Query(200, ge=1, le=1000), only_changes: bool = False):
        _check_id(pid)
        return J(store.patient_events(pid, phase, kind, before, limit, only_changes))

    @app.get("/api/patients/{pid}/event_summary")
    def patient_event_summary(pid: str):
        _check_id(pid)
        return J(store.patient_event_summary(pid))

    @app.get("/api/trials")
    def trials():
        return J(store.trials())

    @app.get("/api/trials/{nct}")
    def trial(nct: str, limit: int = Query(200, ge=1, le=1000)):
        if not nct.startswith("NCT") or len(nct) > 16:
            raise HTTPException(404, "not a trial id")
        return J({**store.trial(nct, limit), "notice": NOTICE})

    @app.get("/api/registry")
    def registry():
        return J({**store.registry(), "notice": NOTICE})

    explainer = getattr(store, "explainer", None) or Explainer(store)

    @app.get("/api/explain")
    def explain():
        return J({**explainer.get(), "notice": NOTICE})

    @app.get("/api/patients/{pid}/timeline")
    def patient_timeline(pid: str):
        return J(explainer.timeline(pid))

    @app.get("/api/batch_flow")
    def batch_flow():
        return J({"batches": explainer.batch_flow()})

    @app.get("/api/capabilities")
    def capabilities():
        """The API routes this service has (the pages skip optional ones that are absent), and the map from raw
        match statuses to the page's two states."""
        from ctm.api.present import STATE_WORDS

        return J({"routes": sorted({r.path for r in app.routes if getattr(r, "path", "").startswith("/api/")}),
                  "states": STATE_WORDS})

    __import__("ctm.api.demo", fromlist=["install"]).install(app, settings, store)  # /api/pipeline; demo routes if on

    # ------------------------------------------------------------------ pages

    def page(name: str):
        def handler():
            return FileResponse(web_dir / name, headers={"Cache-Control": "no-cache"})
        return handler

    app.add_api_route("/", page("index.html"), include_in_schema=False)
    app.add_api_route("/patient", page("patient.html"), include_in_schema=False)
    app.add_api_route("/query", page("query.html"), include_in_schema=False)
    app.add_api_route("/how", page("how.html"), include_in_schema=False)
    if (web_dir / "static").is_dir():
        app.mount("/static", StaticFiles(directory=web_dir / "static"), name="static")
    return app


def _check_id(pid: str) -> None:
    if not (1 <= len(pid) <= 64) or not all(ch.isalnum() or ch == "-" for ch in pid):
        raise HTTPException(404, "not a patient id")
