"""Session 10 – a local event "topic" with offsets, no broker needed.

A JSONL file plays the role of a topic; the line count is the offset. A producer appends events;
a consumer reads only new events (from the stored offset) and lands them in Bronze. This teaches
event / producer / consumer / offset / replay / idempotence without installing Kafka.
"""

from __future__ import annotations

import datetime as dt
import json
import random

import polars as pl

from eshop.config import settings

EVENT_TYPES = ["view", "click", "add_to_cart", "purchase"]


def _events_dir():
    p = settings.data_dir / "events"
    p.mkdir(parents=True, exist_ok=True)
    return p


def _topic():
    return _events_dir() / "orders_topic.jsonl"


def _offset_file():
    return _events_dir() / ".offset"


def _lines() -> list[str]:
    t = _topic()
    return t.read_text(encoding="utf-8").splitlines() if t.exists() else []


def produce(n: int = 100, seed: int = 0) -> int:
    """Append n events to the topic (the producer)."""
    rng = random.Random(seed)
    base = len(_lines())
    with _topic().open("a", encoding="utf-8") as f:
        for i in range(n):
            # The producer serializes a business event as one JSON record per line.
            event = {
                "event_id": base + i,
                "customer_id": rng.randint(1, settings.n_customers),
                "type": rng.choice(EVENT_TYPES),
                "ts": dt.datetime.now().isoformat(),
            }
            f.write(json.dumps(event) + "\n")
    return n


def read_offset() -> int:
    f = _offset_file()
    return int(f.read_text()) if f.exists() else 0


def consume() -> int:
    """Read only new events from the stored offset, land them in Bronze, advance the offset."""
    lines = _lines()
    offset = read_offset()
    # The offset is how far we've already consumed – only lines after it are new.
    new = lines[offset:]
    if new:
        df = pl.DataFrame([json.loads(line) for line in new])
        out = settings.bronze_dir / "web_events"
        out.mkdir(parents=True, exist_ok=True)
        df.write_parquet(out / f"part-{offset:08d}-{offset + len(new):08d}.parquet")
    _offset_file().write_text(str(len(lines)))
    return len(new)


def replay(from_offset: int = 0) -> list[dict]:
    """Harder: re-read events from a given offset WITHOUT advancing the consumer (event replay).

    Replay is a superpower of log-based systems: because events are retained, you can reprocess
    history (e.g. after a bug fix) by reading again from an earlier offset.
    """
    lines = _lines()
    return [json.loads(line) for line in lines[from_offset:]]
