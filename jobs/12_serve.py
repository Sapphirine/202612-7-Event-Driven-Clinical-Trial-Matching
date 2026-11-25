"""Serve the web pages and the read-only API (FastAPI + uvicorn), on 127.0.0.1 only.

    .venv\\Scripts\\python jobs\\12_serve.py                         # schema web_dev, http://127.0.0.1:8893
    .venv\\Scripts\\python jobs\\12_serve.py --schema stream         # read the live stream tables
    .venv\\Scripts\\python jobs\\12_serve.py --schema stream_demo --events-schema web_dev --port 8894

Pages: /  (dashboard)   /patient   /query        API docs: /api/docs
Events for the patient page come from <events-schema>.events (scripts/web_load_events.py).
"""

from __future__ import annotations

import argparse
import sys


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--schema", default=None, help="schema with the stream tables (default web_dev or CTM_WEB_SCHEMA)")
    ap.add_argument("--events-schema", default=None, help="schema with the events table (default web_dev)")
    ap.add_argument("--host", default=None, help="127.0.0.1 (default) or another loopback name")
    ap.add_argument("--port", type=int, default=None, help="default 8893")
    a = ap.parse_args(argv)

    import uvicorn

    from ctm.api.app import create_app
    from ctm.api.settings import Settings, load_env

    load_env()
    s = Settings.from_env(schema=a.schema, events_schema=a.events_schema, host=a.host, port=a.port)
    app = create_app(s)
    print(f"[serve] schema {s.schema}, events from {s.events_schema}.events -> http://{s.host}:{s.port}/", flush=True)
    uvicorn.run(app, host=s.host, port=s.port, log_level="warning", access_log=False)
    return 0


if __name__ == "__main__":
    sys.exit(main())
