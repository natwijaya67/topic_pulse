# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# dependencies = [
#   "websockets>=12",
# ]
# ///
# MAGIC %md
# MAGIC # Collect Jetstream into the volume
# MAGIC Runs as a scheduled job every 30 minutes. Each run replays Bluesky posts from the saved
# MAGIC cursor until it catches up to "now", then writes Parquet files straight into the volume.
# MAGIC
# MAGIC Layout in the volume:
# MAGIC - `events/` Parquet event batches (Bronze input)
# MAGIC - `_runs/` one JSON summary per run
# MAGIC - `_state/cursor.txt` where the next run starts

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

import argparse
import asyncio
import shutil
import sys
import tempfile
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

# This notebook lives in the repo's databricks/ folder; the collector is in ../collector.
sys.path.append(str(Path.cwd().parent / "collector"))
import collect  # noqa: E402

VOLUME = Path("/Volumes/workspace/topic_pulse/raw")
EVENTS = VOLUME / "events"
RUNS = VOLUME / "_runs"
STATE = VOLUME / "_state"
for p in (EVENTS, RUNS, STATE):
    p.mkdir(parents=True, exist_ok=True)

# COMMAND ----------

# Write to local scratch first, then copy into the volume. The cursor is copied last,
# so a run that fails halfway gets replayed next time instead of leaving a hole.
work = Path(tempfile.mkdtemp())
cursor_local = work / "cursor.txt"
cursor_vol = STATE / "cursor.txt"
if cursor_vol.exists():
    shutil.copy(cursor_vol, cursor_local)

args = argparse.Namespace(
    out=str(work / "out"),
    cursor_file=str(cursor_local),
    lookback_minutes=35,      # only used on the very first run, when no cursor exists yet
    until_caught_up=True,
    max_seconds=1200,         # hard stop at 20 minutes
    batch_size=50_000,
)

# Notebooks already run an event loop, so run the async collector in its own thread.
with ThreadPoolExecutor(max_workers=1) as pool:
    summary = pool.submit(asyncio.run, collect.collect(args)).result()

# COMMAND ----------

out = Path(args.out)
for f in sorted(out.glob("events_*.parquet")):
    shutil.copy(f, EVENTS / f.name)
for f in out.glob("run_*.json"):
    shutil.copy(f, RUNS / f.name)
if cursor_local.exists():
    shutil.copy(cursor_local, cursor_vol)

print(f"events={summary['events']} caught_up={summary['caught_up']} "
      f"files={len(summary['files'])} reconnects={summary['reconnects']}")

# Fail the job run visibly if it never caught up, so the Jobs UI shows it in red.
if not summary["caught_up"]:
    raise RuntimeError(f"Collector did not catch up within {args.max_seconds}s: {summary}")