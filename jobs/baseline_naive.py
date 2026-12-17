"""Phase 1 baseline only: the obvious design (header CSV -> JDBC append).

Kept to reproduce the failures it has (results/baseline/); never used in production.
"""
import os
import sys

from pyspark.sql import SparkSession
from pyspark.sql.types import StringType, StructField, StructType

COLUMNS = ["event_id", "event_time", "session_id", "customer_id", "product_id",
           "category", "event_type", "quantity", "unit_price", "currency",
           "device", "city"]


def main(landing: str, checkpoint: str) -> None:
    spark = SparkSession.builder.appName("kloudkart-baseline-naive").getOrCreate()
    schema = StructType([StructField(c, StringType()) for c in COLUMNS])
    url = f"jdbc:postgresql://{os.environ['PGHOST']}:{os.environ['PGPORT']}/{os.environ['PGDATABASE']}"
    props = {"user": os.environ["PGUSER"], "password": os.environ["PGPASSWORD"],
             "driver": "org.postgresql.Driver"}

    events = (spark.readStream.schema(schema).option("header", "true")
              .option("pathGlobFilter", "events_*.csv").csv(landing))

    def append(batch_df, _batch_id):
        batch_df.write.jdbc(url, "naive_events", mode="append", properties=props)

    (events.writeStream.foreachBatch(append)
     .option("checkpointLocation", checkpoint)
     .trigger(processingTime="5 seconds")
     .start()
     .awaitTermination())


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2])
