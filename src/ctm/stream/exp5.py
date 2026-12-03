"""Analysis of the throughput experiment (Experiment 5): per-step numbers from the stream's batch metrics.

Inputs (all written by ``scripts/exp5_ladder.py``):

* the batch rows of the run's ``batch_metrics`` table (wall-clock commit time, events, stage times, latency
  histogram, Spark's progress JSON with the Kafka end offsets of the batch);
* the producer timeline: ``(wall clock, messages sent)`` samples, about one per second;
* the rate steps (wall-clock start and end of each step, rate);
* the clock offset between the Docker VM (where commits are timed) and the Windows host (where the Kafka message
  timestamps are set), measured before and after the run.

Definitions (summarised in ``docs/experiments/5_throughput.md``):

* measured window of a step = [step start + warm-up, step end];
* input rate = messages the producer sent in the window / window length;
* processed rate = Kafka offsets consumed by batches committed in the window (difference of the processed end
  offset at the window's end and start) / window length;
* backlog at time t = messages in the topic at t - processed end offset at t (offsets of the last batch committed
  by t); sampled right after every batch commit (the low point of the saw tooth), and its trend is the slope of a
  least-squares line through those samples;
* latency of an event = commit time of its batch - its Kafka message timestamp, minus the VM - host clock offset;
* a step is **sustained** when, in its window, the backlog slope is below 5% of the input rate (the backlog
  sampled after each commit does not grow), with at least 3 batches committed in the window. The processed rate is
  reported next to it but not used: over a window that starts and ends at arbitrary points of the batch saw tooth,
  and right after a rate change (batches still growing towards their new size, or a backlog from the previous step
  being worked off), it is biased either way.
"""

from __future__ import annotations

import bisect
import json
import math
import re
import statistics
from typing import Iterable, Mapping, Sequence

STAGE_RE = re.compile(r"\[stream\] batch (\d+): stateful step (\d+) ms, staging (\d+) ms")
MIN_BATCHES = 3
SLOPE_SHARE = 0.05


def parse_stage_log(lines: Iterable[str]) -> dict[int, dict]:
    """``{batch: {"stateful_ms", "staging_ms"}}`` from the stream job's console log (last attempt wins)."""
    out: dict[int, dict] = {}
    for ln in lines:
        m = STAGE_RE.search(ln)
        if m:
            out[int(m.group(1))] = {"stateful_ms": int(m.group(2)), "staging_ms": int(m.group(3))}
    return out


def end_offset_total(progress: Mapping | str | None, topic: str | None = None) -> int | None:
    """Sum over partitions of the end offset of the batch's Kafka source (from Spark's progress JSON)."""
    if progress is None:
        return None
    p = json.loads(progress) if isinstance(progress, str) else progress
    for s in p.get("sources") or []:
        eo = s.get("endOffset")
        if eo is None:
            continue
        eo = json.loads(eo) if isinstance(eo, str) else eo
        tot = 0
        for t, parts in eo.items():
            if topic is None or t == topic:
                tot += sum(int(v) for v in parts.values())
        return tot
    return None


def merge_hists(hists: Iterable[Mapping | str | None]) -> dict[int, int]:
    out: dict[int, int] = {}
    for h in hists:
        if not h:
            continue
        h = json.loads(h) if isinstance(h, str) else h
        for k, n in h.items():
            out[int(k)] = out.get(int(k), 0) + int(n)
    return out


def hist_quantiles(hist: Mapping[int, int], qs: Sequence[float] = (0.5, 0.95, 0.99), shift_ms: float = 0) -> dict:
    """Quantiles of a value -> count histogram, each value shifted by ``shift_ms`` (clock correction)."""
    items = sorted(hist.items())
    total = sum(n for _, n in items)
    out: dict = {"n": total}
    if not total:
        return {**out, **{f"p{int(round(q * 100))}": None for q in qs}, "max": None}
    for q in qs:
        need = math.ceil(q * total)
        acc = 0
        for v, n in items:
            acc += n
            if acc >= need:
                out[f"p{int(round(q * 100))}"] = v - shift_ms
                break
    out["max"] = items[-1][0] - shift_ms
    return out


class Timeline:
    """Producer progress: messages sent by wall-clock time t (linear between samples, flat outside)."""

    def __init__(self, samples: Sequence[tuple[float, int]], base: int = 0):
        s = sorted(samples)
        self.t = [a for a, _ in s]
        self.n = [b for _, b in s]
        self.base = base  # messages in the topic before the producer started (ticks)

    def sent(self, t: float) -> float:
        if not self.t or t <= self.t[0]:
            return float(self.n[0]) if self.t and t >= self.t[0] else 0.0
        if t >= self.t[-1]:
            return float(self.n[-1])
        i = bisect.bisect_right(self.t, t)
        t0, t1, n0, n1 = self.t[i - 1], self.t[i], self.n[i - 1], self.n[i]
        return n0 + (n1 - n0) * (t - t0) / (t1 - t0) if t1 > t0 else float(n1)

    def in_topic(self, t: float) -> float:
        return self.base + self.sent(t)


def processed_at(batches: Sequence[Mapping], t: float) -> int | None:
    """Processed end offset at time t: that of the last batch committed by t (batches sorted by commit time)."""
    best = None
    for b in batches:
        if b["commit_t"] <= t and b.get("end_offset") is not None:
            best = b["end_offset"]
    return best


def slope(points: Sequence[tuple[float, float]]) -> float | None:
    if len(points) < 2:
        return None
    mx = statistics.fmean(x for x, _ in points)
    my = statistics.fmean(y for _, y in points)
    den = sum((x - mx) ** 2 for x, _ in points)
    if den == 0:
        return None
    return sum((x - mx) * (y - my) for x, y in points) / den


def _median(xs):
    xs = [x for x in xs if x is not None]
    return statistics.median(xs) if xs else None


def _pct(xs, q):
    xs = sorted(x for x in xs if x is not None)
    if not xs:
        return None
    return xs[min(len(xs) - 1, math.ceil(q * len(xs)) - 1)]


def step_metrics(step: Mapping, batches: Sequence[Mapping], timeline: Timeline, warmup_s: float,
                 clock_offset_ms: float = 0.0) -> dict:
    """Numbers of one rate step. ``batches``: dicts with commit_t (epoch s), end_offset, events, batch_ms,
    stateful_ms, staging_ms, merge_ms, latency_hist, dropped; sorted by commit_t."""
    ws, we = step["start_t"] + warmup_s, step["end_t"]
    win = max(we - ws, 1e-9)
    inb = [b for b in batches if ws < b["commit_t"] <= we]
    sent = timeline.sent(we) - timeline.sent(ws)
    p0, p1 = processed_at(batches, ws), processed_at(batches, we)
    processed = (p1 - p0) if (p0 is not None and p1 is not None) else None
    in_rate = sent / win
    proc_rate = processed / win if processed is not None else None
    back = [(b["commit_t"], timeline.in_topic(b["commit_t"]) - b["end_offset"]) for b in inb
            if b.get("end_offset") is not None]
    sl = slope(back)
    b_start = (timeline.in_topic(ws) - p0) if p0 is not None else None
    b_end = (timeline.in_topic(we) - p1) if p1 is not None else None
    lat = hist_quantiles(merge_hists(b.get("latency_hist") for b in inb), shift_ms=clock_offset_ms)
    ok_slope = sl is not None and in_rate > 0 and sl < SLOPE_SHARE * in_rate
    if len(inb) < MIN_BATCHES:
        verdict = "inconclusive"
    else:
        verdict = "sustained" if ok_slope else "not sustained"
    return {
        "step": step.get("step"), "rate": step.get("rate"), "window_s": round(win, 1), "warmup_s": warmup_s,
        "batches": len(inb), "input_rate": round(in_rate, 1),
        "processed_rate": round(proc_rate, 1) if proc_rate is not None else None,
        "processed_share": round(proc_rate / in_rate, 3) if (proc_rate is not None and in_rate > 0) else None,
        "events_applied": sum(b.get("events") or 0 for b in inb),
        "backlog_start": round(b_start) if b_start is not None else None,
        "backlog_end": round(b_end) if b_end is not None else None,
        "backlog_slope_per_s": round(sl, 2) if sl is not None else None,
        "batch_s_median": _r(_median(b.get("batch_ms") for b in inb), 1000),
        "batch_s_p95": _r(_pct([b.get("batch_ms") for b in inb], 0.95), 1000),
        "batch_s_max": _r(max((b.get("batch_ms") or 0 for b in inb), default=None), 1000),
        "batch_events_median": _median(b.get("events") for b in inb),
        "stateful_s_median": _r(_median(b.get("stateful_ms") for b in inb), 1000),
        "staging_s_median": _r(_median(b.get("staging_ms") for b in inb), 1000),
        "merge_s_median": _r(_median(b.get("merge_ms") for b in inb), 1000),
        "stateful_share": _share(inb, "stateful_ms"), "staging_share": _share(inb, "staging_ms"),
        "merge_share": _share(inb, "merge_ms"),
        "latency_s": {k: (_r(v, 1000) if k != "n" else v) for k, v in lat.items()},
        "dropped_by_watermark": sum(b.get("dropped") or 0 for b in inb),
        "verdict": verdict,
    }


def _r(v, div):
    return None if v is None else round(v / div, 2)


def _share(inb, key):
    tot = sum((b.get("batch_ms") or 0) for b in inb)
    part = sum((b.get(key) or 0) for b in inb)
    return round(part / tot, 3) if tot else None


def ladder_summary(steps: Sequence[Mapping]) -> dict:
    """Highest sustained rate and the first rate (in step order) that was not sustained."""
    best = None
    first_fail = None
    for s in steps:
        if s["verdict"] == "sustained":
            if first_fail is None:
                best = s["rate"] if best is None else max(best, s["rate"])
        elif s["verdict"] == "not sustained" and first_fail is None:
            first_fail = s["rate"]
    return {"highest_sustained_rate": best, "first_failing_rate": first_fail}


__all__ = ["Timeline", "end_offset_total", "hist_quantiles", "ladder_summary", "merge_hists", "parse_stage_log",
           "processed_at", "slope", "step_metrics"]
