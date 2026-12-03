"""Serve the web pages and the read-only API (FastAPI + uvicorn), on 127.0.0.1 only.

    .venv\\Scripts\\python jobs\\12_serve.py                         # schema web_dev, pilot rules, http://127.0.0.1:8893
    .venv\\Scripts\\python jobs\\12_serve.py --schema stream_judge_1000 --rules full_a_conv3
    .venv\\Scripts\\python jobs\\12_serve.py --schema stream_live --rules full_a_conv3 --port 8894
    .venv\\Scripts\\python jobs\\12_serve.py --schema stream_live --rules full_a_conv3 --topic patient-events-live --demo-controls

``--rules`` must be the rule set the stream ran with (the same names as jobs/08 --rules: pilot_v2,
full_a_conv3, full_a_cancer; or a path to a criteria JSONL). With the wrong set the pages still work but
the rule text, thresholds and categories of most criteria are empty; the pages then show a warning bar.

Pages: /  (dashboard)   /patient   /query        API docs: /api/docs
Events for the patient page come from <events-schema>.events (scripts/web_load_events.py).
"""

from __future__ import annotations

import argparse
import sys


def parse(argv=None) -> argparse.Namespace:
    from ctm.api.settings import RULE_SETS

    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--schema", default=None, help="schema with the stream tables (default web_dev or CTM_WEB_SCHEMA)")
    ap.add_argument("--events-schema", default=None, help="schema with the events table (default web_dev)")
    ap.add_argument("--rules", default=None,
                    help=f"rule set the stream ran with: {', '.join(RULE_SETS)} or a criteria JSONL path "
                         "(default pilot_v2 or CTM_WEB_RULES)")
    ap.add_argument("--trials", default=None, help="trial metadata JSON (default: the one of the rule set)")
    ap.add_argument("--host", default=None, help="127.0.0.1 (default) or another loopback name")
    ap.add_argument("--port", type=int, default=None, help="default 8893")
    ap.add_argument("--topic", default=None,
                    help="event topic the stream of --schema reads (Kafka offsets in GET /api/pipeline)")
    ap.add_argument("--demo-controls", action="store_true",
                    help="live demo controls: GET /api/demo/scenarios, POST /api/demo/events (writes one record to "
                         "Kafka), GET /api/trace/{event_id}. Off by default: those routes then return 404")
    return ap.parse_args(argv)


def settings_from_args(a: argparse.Namespace):
    from ctm.api.settings import Settings, load_env

    load_env()
    return Settings.from_env(schema=a.schema, events_schema=a.events_schema, host=a.host, port=a.port,
                             rule_set=a.rules, trials=a.trials, topic=getattr(a, "topic", None),
                             demo_controls=True if getattr(a, "demo_controls", False) else None)


def main(argv=None) -> int:
    a = parse(argv)
    import uvicorn

    from ctm.api.app import create_app

    s = settings_from_args(a)
    app = create_app(s)
    print(f"[serve] schema {s.schema}, events from {s.events_schema}.events, rules {s.rules_name}"
          + (", demo controls on" if s.demo_controls else "") + f" -> http://{s.host}:{s.port}/", flush=True)
    uvicorn.run(app, host=s.host, port=s.port, log_level="warning", access_log=False)
    return 0


if __name__ == "__main__":
    sys.exit(main())
