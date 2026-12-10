"""
Topic Pulse collector: records Bluesky posts and deletes from Jetstream into Parquet files.

Bronze-style: it keeps each event's raw JSON plus a few columns for partitioning and
de-duplication. All parsing and cleaning happens later in Databricks.

Two ways to run it:

  Dev sample on your laptop (live tail for 1 hour):
    python collector/collect.py --out data/raw --max-seconds 3600

  Scheduled catch-up (GitHub Actions): replay from the saved cursor until caught up to "now":
    python collector/collect.py --out out --cursor-file cursor.txt \
        --lookback-minutes 35 --until-caught-up --max-seconds 1200

The cursor is Jetstream's time_us (unix microseconds). After a run, the cursor file holds the
newest time_us seen, so the next run replays from there. Overlap between runs creates a few
duplicates on purpose; remove them later by (did, rkey, operation, time_us).
"""

import argparse
import asyncio
import json
import time
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import websockets

INSTANCES = [
    "jetstream2.us-east.bsky.network",
    "jetstream1.us-east.bsky.network",
    "jetstream1.us-west.bsky.network",
    "jetstream2.us-west.bsky.network",
]
COLLECTION = "app.bsky.feed.post"
RECONNECT_REWIND_US = 5_000_000  # replay 5 s on reconnect so nothing is skipped

SCHEMA = pa.schema([
    ("time_us", pa.int64()),      # when Jetstream saw the event; also the cursor
    ("did", pa.string()),         # account ID
    ("kind", pa.string()),        # commit / identity / account
    ("operation", pa.string()),   # create / update / delete (commits only)
    ("rkey", pa.string()),        # record key; did + rkey identifies a post
    ("raw", pa.string()),         # the full event JSON, untouched
])


def now_us() -> int:
    return int(time.time() * 1_000_000)


class ParquetWriter:
    """Buffers events and writes one Parquet file per batch, named by its time range."""

    def __init__(self, out_dir: Path, batch_size: int):
        self.out_dir = out_dir
        self.batch_size = batch_size
        self.rows: list[dict] = []
        self.files: list[str] = []
        self.out_dir.mkdir(parents=True, exist_ok=True)

    def add(self, row: dict) -> None:
        self.rows.append(row)
        if len(self.rows) >= self.batch_size:
            self.flush()

    def flush(self) -> None:
        if not self.rows:
            return
        times = [r["time_us"] for r in self.rows if r["time_us"] is not None]
        lo, hi = (min(times), max(times)) if times else (0, 0)
        path = self.out_dir / f"events_{lo}_{hi}.parquet"
        table = pa.Table.from_pylist(self.rows, schema=SCHEMA)
        pq.write_table(table, path, compression="zstd")
        self.files.append(path.name)
        self.rows = []


def read_cursor(path: Path | None) -> int | None:
    if path and path.exists():
        text = path.read_text().strip()
        if text.isdigit():
            return int(text)
    return None


class Run:
    """Everything one collector run tracks."""

    def __init__(self, args):
        self.args = args
        self.start_us = now_us()
        self.cursor_path = Path(args.cursor_file) if args.cursor_file else None
        cursor = read_cursor(self.cursor_path)
        if cursor is None and args.lookback_minutes > 0:
            cursor = self.start_us - args.lookback_minutes * 60 * 1_000_000
        self.start_cursor_us = cursor
        self.last_us = cursor
        self.first_event_us = None
        self.caught_up = False
        self.deadline = time.monotonic() + args.max_seconds
        self.writer = ParquetWriter(Path(args.out), args.batch_size)
        self.stats = {"events": 0, "creates": 0, "deletes": 0, "updates": 0, "reconnects": 0}
        self.error = None

    def record(self, msg) -> None:
        text = msg if isinstance(msg, str) else msg.decode("utf-8")
        ev = json.loads(text)
        t = ev.get("time_us")
        commit = ev.get("commit") or {}
        op = commit.get("operation")
        self.writer.add({
            "time_us": t,
            "did": ev.get("did"),
            "kind": ev.get("kind"),
            "operation": op,
            "rkey": commit.get("rkey"),
            "raw": text,
        })
        self.stats["events"] += 1
        if op in ("create", "delete", "update"):
            self.stats[op + "s"] += 1
        if t:
            self.first_event_us = self.first_event_us or t
            self.last_us = max(self.last_us or 0, t)
            if self.args.until_caught_up and t >= self.start_us:
                self.caught_up = True

    def time_left(self) -> bool:
        return time.monotonic() < self.deadline

    async def stream(self) -> None:
        attempt = 0
        while self.time_left() and not self.caught_up:
            host = INSTANCES[attempt % len(INSTANCES)]
            url = f"wss://{host}/subscribe?wantedCollections={COLLECTION}"
            if self.last_us:
                url += f"&cursor={max(self.last_us - RECONNECT_REWIND_US, 0)}"
            print(f"connecting to {host} (cursor={self.last_us})", flush=True)
            try:
                async with websockets.connect(url, max_size=2**22, open_timeout=20, ping_interval=20) as ws:
                    while self.time_left() and not self.caught_up:
                        self.record(await asyncio.wait_for(ws.recv(), timeout=60))
            except (websockets.exceptions.WebSocketException, asyncio.TimeoutError, OSError) as e:
                # Dropped connections, rejected handshakes (e.g. an instance returning 429 or 503)
                # and network errors: rotate to the next instance and resume from the cursor.
                self.stats["reconnects"] += 1
                attempt += 1
                print(f"connection problem ({type(e).__name__}: {e}); retrying", flush=True)
                if self.time_left():
                    await asyncio.sleep(5)

    def finish(self) -> dict:
        # Always runs, even after an unexpected error, so collected events are never lost.
        self.writer.flush()
        if self.cursor_path and self.last_us:
            self.cursor_path.write_text(str(self.last_us))
        summary = {
            **self.stats,
            "run_start_us": self.start_us,
            "start_cursor_us": self.start_cursor_us,
            "first_event_us": self.first_event_us,
            "end_cursor_us": self.last_us,
            "caught_up": self.caught_up,
            "seconds": round(self.args.max_seconds - (self.deadline - time.monotonic()), 1),
            "files": self.writer.files,
            "error": self.error,
        }
        summary_path = Path(self.args.out) / f"run_{self.start_us}.json"
        summary_path.write_text(json.dumps(summary, indent=2))
        print(json.dumps(summary, indent=2), flush=True)
        return summary


async def collect(args) -> dict:
    run = Run(args)
    try:
        await run.stream()
    except Exception as e:
        run.error = f"{type(e).__name__}: {e}"
        raise
    finally:
        summary = run.finish()
    return summary


def main() -> None:
    p = argparse.ArgumentParser(description="Record Bluesky posts from Jetstream to Parquet.")
    p.add_argument("--out", default="data/raw", help="folder for Parquet files")
    p.add_argument("--cursor-file", help="file holding the last time_us; read at start, written at end")
    p.add_argument("--lookback-minutes", type=int, default=0,
                   help="if no cursor file, start this many minutes in the past (0 = live tail)")
    p.add_argument("--until-caught-up", action="store_true",
                   help="stop once replay reaches the moment this run started")
    p.add_argument("--max-seconds", type=int, default=3600, help="hard stop")
    p.add_argument("--batch-size", type=int, default=50_000, help="events per Parquet file")
    args = p.parse_args()
    try:
        asyncio.run(collect(args))
    except KeyboardInterrupt:
        # Ctrl+C: everything collected so far was already saved by Run.finish().
        print("stopped by Ctrl+C; collected posts were saved", flush=True)


if __name__ == "__main__":
    main()
