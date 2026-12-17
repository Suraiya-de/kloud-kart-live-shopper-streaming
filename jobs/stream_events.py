"""Kloud Kart live shopper events: landing folder -> PostgreSQL, continuously.

    docker compose exec spark spark-submit --master "local[2]" \
        /opt/kloudkart/jobs/stream_events.py --source-dir live --checkpoint live_events

Stop it cleanly (outside a database write) by creating <checkpoint dir>/STOP, or kill it:
either is safe, because a batch only takes effect when its PostgreSQL
transaction commits (runbook.md).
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

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

import kk_parse
import kk_sink

log = logging.getLogger("stream_events")


def _query_id(checkpoint: str) -> str:
    # Spark writes the query id into the checkpoint once and keeps it across
    # restarts; a new checkpoint gets a new id, so ledger keys never collide.
    with open(os.path.join(checkpoint, "metadata")) as fh:
        return json.load(fh)["id"]


def _source(spark: SparkSession, args) -> DataFrame:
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
        batch_file = F.expr("decode(filter(headers, h -> h.key = 'batch_file')[0].value, 'UTF-8')")
        return raw.select(F.col("value").cast("string").alias("value"),
                          batch_file.alias("source_file"),
                          F.col("timestamp").alias("landed_ts"))
    landing = os.path.join(os.environ["LANDING_DIR"], args.source_dir)
    return (spark.readStream.format("text")
            .option("pathGlobFilter", "events_*.csv")
            .option("maxFilesPerTrigger", args.max_files)
            .load(landing)
            .select("value",
                    F.col("_metadata.file_name").alias("source_file"),
                    F.col("_metadata.file_modification_time").alias("landed_ts")))


def main() -> int:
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
    loader = "spark-kafka" if args.kafka_topic else "spark"

    spark = (SparkSession.builder.appName("kloudkart-live-events")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "2")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    staged = kk_parse.parse(_source(spark, args)).select(*kk_sink.STAGE_COLUMNS)
    conn_holder = {}
    writing = threading.Lock()

    def write(batch_df, batch_id: int) -> None:
        with writing:
            _write(batch_df, batch_id)

    def _write(batch_df, batch_id: int) -> None:
        started = dt.datetime.now(dt.timezone.utc)
        t0 = time.monotonic()
        rows = [tuple(r) for r in batch_df.collect()]
        t_collect = time.monotonic() - t0
        conn = conn_holder.get("conn")
        if conn is None or conn.closed:
            conn = conn_holder["conn"] = kk_sink.connect()
        result = kk_sink.write_batch(conn, loader, _query_id(checkpoint), batch_id, started, rows)
        log.info("batch %s", json.dumps({
            "batch_id": batch_id, "lines": len(rows), "collect_s": round(t_collect, 3),
            "total_s": round(time.monotonic() - t0, 3), **result}))

    if os.path.exists(stop_file):
        os.remove(stop_file)
    query = (staged.writeStream.queryName("live_events")
             .foreachBatch(write)
             .option("checkpointLocation", checkpoint)
             .trigger(processingTime=f"{args.trigger_seconds} seconds")
             .start())
    log.info("started query_id=%s checkpoint=%s source=%s", query.id, checkpoint,
             args.kafka_topic or args.source_dir)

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
        query.awaitTermination(1)
    if query.exception():
        log.error("query failed: %s", query.exception())
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
