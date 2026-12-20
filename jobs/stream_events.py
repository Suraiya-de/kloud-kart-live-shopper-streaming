"""Kloud Kart live shopper events: landing folder -> PostgreSQL, continuously.

    docker compose exec spark spark-submit --master "local[2]" \
        /opt/kloudkart/jobs/stream_events.py --source-dir live --checkpoint live_events

Stop it cleanly (outside a database write) by creating <checkpoint dir>/STOP, or kill it:
either is safe, because a batch only takes effect when its PostgreSQL
transaction commits (runbook.md).

Where it sits in the pipeline:
    CSV files land in a folder -> THIS FILE (Spark reads them continuously)
    -> kk_parse.py cleans each line -> kk_sink.py writes each micro-batch to
    PostgreSQL.

This is the program you start with spark-submit. It is the "main" of the
streaming side. It reads the folder (or, as a stretch goal, a Kafka topic),
and every few seconds hands the new lines to kk_sink.write_batch().

Terms used below:
  - Structured Streaming: Spark's way of treating a folder that keeps growing
    as an unending table, and processing new rows as they appear.
  - Micro-batch: the small group of new lines Spark collects each trigger
    (every --trigger-seconds) and processes in one go.
  - foreachBatch: a Spark hook that says "for every micro-batch, call my
    Python function with the batch and its number".
  - Checkpoint: a folder where Spark saves which files it has read, so a
    restart carries on where it stopped instead of starting again.
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import logging
import os
import sys
import threading
import time

import kk_parse
import kk_sink
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

# A logger writes timestamped messages to the screen. Messages are named
# "stream_events" so they are easy to find in the output.
log = logging.getLogger("stream_events")


def _query_id(checkpoint: str) -> str:
    """Reads this streaming query's id out of the checkpoint folder.

    Why it exists: the id, together with the batch number, is the key in the
    PostgreSQL ledger that stops a batch being applied twice (kk_sink.py).
    Goes in: checkpoint, the path of the checkpoint folder.
    Comes out: the id as text (Spark's own unique id, e.g. "3f2a...").
    Side effects: reads the file <checkpoint>/metadata. Raises an error if
    the file is missing, which happens if Spark has not started the query yet.
    """
    # Spark writes the query id into the checkpoint once and keeps it across
    # restarts; a new checkpoint gets a new id, so ledger keys never collide.
    # The metadata file holds JSON, e.g. {"id": "..."}. json.load turns it into
    # a Python dict, and ["id"] picks out the value stored under "id".
    with open(os.path.join(checkpoint, "metadata")) as fh:
        return json.load(fh)["id"]


def _source(spark: SparkSession, args) -> DataFrame:
    """Creates the streaming input: the lines of new files (or Kafka messages).

    Goes in: spark, the running SparkSession; args, the parsed command-line
    options (see main()).
    Comes out: a streaming DataFrame with three columns, as kk_parse.parse()
    expects: value (one raw line), source_file (file name) and landed_ts
    (when the file landed).
    Side effects: none yet. Spark starts reading only when the query starts.
    Raises KeyError if LANDING_DIR (or KAFKA_BOOTSTRAP for Kafka) is not set.
    """
    if args.kafka_topic:
        # Stretch (ADR-006): the same parse and sink, fed from a topic. Each
        # message value is one CSV line; the batch_file header stands in for the file name.
        raw = (spark.readStream.format("kafka")
               .option("kafka.bootstrap.servers", os.environ["KAFKA_BOOTSTRAP"])
               .option("subscribe", args.kafka_topic)
               .option("startingOffsets", "earliest")
               .option("includeHeaders", "true")
               .option("maxOffsetsPerTrigger", args.max_offsets)
               .load())
        # Read the "batch_file" header of the message and decode it to text.
        # The "h -> h.key = ..." part is a small inline function (a lambda)
        # that keeps only the header with that name.
        batch_file = F.expr("decode(filter(headers, h -> h.key = 'batch_file')[0].value, 'UTF-8')")
        return raw.select(F.col("value").cast("string").alias("value"),
                          batch_file.alias("source_file"),
                          F.col("timestamp").alias("landed_ts"))
    # Folder mode (the normal one). LANDING_DIR comes from the environment.
    landing = os.path.join(os.environ["LANDING_DIR"], args.source_dir)
    # "text" format gives one row per line of each file. Only files named
    # events_*.csv are read, and at most max_files per micro-batch.
    # _metadata is a hidden column Spark adds with the file's name and the
    # time the file was last modified; we use that as the landing time.
    return (spark.readStream.format("text")
            .option("pathGlobFilter", "events_*.csv")
            .option("maxFilesPerTrigger", args.max_files)
            .load(landing)
            .select("value",
                    F.col("_metadata.file_name").alias("source_file"),
                    F.col("_metadata.file_modification_time").alias("landed_ts")))


def main() -> int:
    """Starts the streaming job and keeps it running until it stops or fails.

    Goes in: nothing directly; options come from the command line (--source-dir,
    --checkpoint, --trigger-seconds, --max-files, --kafka-topic, --max-offsets)
    and the environment (LANDING_DIR, CHECKPOINT_DIR and the PG* settings).
    Comes out: an exit code. 0 means a clean stop, 1 means the query failed.
    Side effects: starts Spark, creates the checkpoint folder, writes to
    PostgreSQL through kk_sink, prints log lines, and removes the STOP file.
    """
    # argparse reads the options typed after the script name.
    ap = argparse.ArgumentParser()
    ap.add_argument("--source-dir", default="live", help="folder under LANDING_DIR")
    ap.add_argument("--checkpoint", default="live_events", help="folder under CHECKPOINT_DIR")
    ap.add_argument("--trigger-seconds", type=float, default=5.0)
    ap.add_argument("--max-files", type=int, default=500,
                    help="cap per batch so a backlog after an outage is drained in bounded steps")
    ap.add_argument("--kafka-topic", default="", help="read this topic instead of the folder (stretch)")
    ap.add_argument("--max-offsets", type=int, default=50000)
    args = ap.parse_args()

    logging.basicConfig(stream=sys.stdout, level=logging.INFO,
                        format="%(asctime)s %(levelname)s %(name)s %(message)s")
    logging.Formatter.converter = time.gmtime

    checkpoint = os.path.join(os.environ["CHECKPOINT_DIR"], args.checkpoint)
    stop_file = os.path.join(checkpoint, "STOP")
    # A label stored in the ledger to show which kind of loader wrote a batch.
    loader = "spark-kafka" if args.kafka_topic else "spark"

    spark = (SparkSession.builder.appName("kloudkart-live-events")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "2")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    # Clean every line, then keep the 22 columns in the sink's expected order.
    # "*names" unpacks a tuple into separate arguments.
    staged = kk_parse.parse(_source(spark, args)).select(*kk_sink.STAGE_COLUMNS)
    # conn_holder is a small dict that remembers the database connection between
    # batches. (A nested function can read it and change its contents.)
    conn_holder = {}
    # A lock lets only one thread hold it at a time. It tells the stop-watcher
    # loop below whether a database write is in progress right now.
    writing = threading.Lock()

    def write(batch_df, batch_id: int) -> None:
        """Spark calls this once per micro-batch; it takes the lock, then writes.

        Goes in: batch_df, the batch's rows as a DataFrame; batch_id, its number.
        Comes out: nothing. Side effects: whatever _write does (database writes).
        """
        # "with writing:" holds the lock for the block and releases it after,
        # even if an error happens.
        with writing:
            _write(batch_df, batch_id)

    def _write(batch_df, batch_id: int) -> None:
        """Collects one micro-batch and applies it to PostgreSQL.

        Goes in: batch_df, the batch's rows; batch_id, its number.
        Comes out: nothing. Side effects: writes to PostgreSQL through
        kk_sink.write_batch and logs one line of counts as JSON. If the write
        raises an error, Spark stops the query and retries the same batch on
        restart; the ledger makes that retry safe.
        """
        started = dt.datetime.now(dt.timezone.utc)
        t0 = time.monotonic()
        # collect() pulls the batch's rows from Spark into this Python process.
        # The list comprehension turns each Spark Row into a plain tuple.
        rows = [tuple(r) for r in batch_df.collect()]
        t_collect = time.monotonic() - t0
        # Reuse the open connection, or open a new one if there is none or it closed.
        conn = conn_holder.get("conn")
        if conn is None or conn.closed:
            conn = conn_holder["conn"] = kk_sink.connect()
        result = kk_sink.write_batch(conn, loader, _query_id(checkpoint), batch_id, started, rows)
        # Log the batch as one JSON line. "**result" copies every key of the
        # result dict into this one.
        log.info("batch %s", json.dumps({
            "batch_id": batch_id, "lines": len(rows), "collect_s": round(t_collect, 3),
            "total_s": round(time.monotonic() - t0, 3), **result}))

    # Remove a leftover STOP file so a new run does not stop immediately.
    if os.path.exists(stop_file):
        os.remove(stop_file)
    # Start the stream. Each micro-batch goes to write(), progress is saved in
    # the checkpoint, and a batch is attempted every trigger_seconds.
    query = (staged.writeStream.queryName("live_events")
             .foreachBatch(write)
             .option("checkpointLocation", checkpoint)
             .trigger(processingTime=f"{args.trigger_seconds} seconds")
             .start())
    log.info("started query_id=%s checkpoint=%s source=%s", query.id, checkpoint,
             args.kafka_topic or args.source_dir)

    # Watch loop: keep going while the query runs.
    while query.isActive:
        # Prefer to stop outside a database write. Spark may be listing or
        # planning (isTriggerActive is true most of the time on a slow folder),
        # which is safe to interrupt. The lock is released before stop() so a
        # batch waiting on it cannot deadlock the shutdown; if one slips in
        # between, the ledger still makes it all-or-nothing (ADR-001).
        if os.path.exists(stop_file) and writing.acquire(blocking=False):
            writing.release()
            log.info("STOP file found, stopping outside a write")
            query.stop()
            os.remove(stop_file)
            break
        # Wait up to 1 second for the query to end, then check again.
        query.awaitTermination(1)
    # If the query stopped because of an error, report it and exit with 1.
    if query.exception():
        log.error("query failed: %s", query.exception())
        return 1
    return 0


# Runs main() only when this file is started directly, not when imported.
if __name__ == "__main__":
    sys.exit(main())
