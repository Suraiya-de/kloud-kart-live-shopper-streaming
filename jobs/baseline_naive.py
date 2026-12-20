"""Phase 1 baseline only: the obvious design (header CSV -> JDBC append).

Kept to reproduce the failures it has (results/baseline/); never used in production.

Where it sits in the pipeline: it is NOT part of it. It is the "before"
picture: Spark reads CSV files that have a header row and appends every row to
a PostgreSQL table called naive_events over JDBC (Java's database connection).
It has no duplicate protection, no quarantine and no ledger, so a re-uploaded
file inserts its rows twice. Compare with stream_events.py, the real job.

Run it by hand: spark-submit baseline_naive.py <landing folder> <checkpoint folder>
"""
import os
import sys

from pyspark.sql import SparkSession
from pyspark.sql.types import StringType, StructField, StructType

# The 12 columns the baseline expects, in file order. A list of names.
COLUMNS = ["event_id", "event_time", "session_id", "customer_id", "product_id",
           "category", "event_type", "quantity", "unit_price", "currency",
           "device", "city"]


def main(landing: str, checkpoint: str) -> None:
    """Runs the naive stream: read CSV files, append rows to PostgreSQL.

    Goes in: landing, the folder to watch for events_*.csv files; checkpoint,
    the folder where Spark saves its progress (which files it has read).
    Comes out: nothing; it blocks until the stream stops (awaitTermination).
    Side effects: inserts rows into the naive_events table with no checks, and
    needs PGHOST, PGPORT, PGDATABASE, PGUSER and PGPASSWORD in the environment
    (a missing one raises KeyError).
    """
    spark = SparkSession.builder.appName("kloudkart-baseline-naive").getOrCreate()
    # Every column is read as text. This list comprehension makes one field
    # definition per column name.
    schema = StructType([StructField(c, StringType()) for c in COLUMNS])
    # JDBC connection address and login, built from environment variables.
    url = f"jdbc:postgresql://{os.environ['PGHOST']}:{os.environ['PGPORT']}/{os.environ['PGDATABASE']}"
    props = {"user": os.environ["PGUSER"], "password": os.environ["PGPASSWORD"],
             "driver": "org.postgresql.Driver"}

    # The stream: treat the first line of each file as a header and skip it.
    # (This is the weakness: a file with no header loses its first row.)
    events = (spark.readStream.schema(schema).option("header", "true")
              .option("pathGlobFilter", "events_*.csv").csv(landing))

    def append(batch_df, _batch_id):
        """Adds one micro-batch to the naive_events table.

        Goes in: batch_df, the batch's rows; _batch_id, the batch number (unused,
        which is why it starts with an underscore). Comes out: nothing.
        Side effects: appends rows to PostgreSQL. A replayed batch adds its
        rows again, because nothing checks what is already stored.
        """
        batch_df.write.jdbc(url, "naive_events", mode="append", properties=props)

    # foreachBatch: call append() for every micro-batch (a few seconds of new
    # lines). The checkpoint folder lets Spark resume; the trigger runs a
    # batch every 5 seconds; awaitTermination keeps the program alive.
    (events.writeStream.foreachBatch(append)
     .option("checkpointLocation", checkpoint)
     .trigger(processingTime="5 seconds")
     .start()
     .awaitTermination())


# Runs only when started directly. sys.argv[1] and [2] are the two arguments
# typed after the script name.
if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2])
