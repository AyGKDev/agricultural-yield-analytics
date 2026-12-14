"""Process JSON event files with Spark Structured Streaming and checkpointed sinks."""

import argparse
from pathlib import Path

from pyspark.sql import SparkSession, functions as F, types as T

SCHEMA = T.StructType([
    T.StructField("event_id", T.StringType()),
    T.StructField("event_time", T.TimestampType()),
    T.StructField("region", T.StringType()),
    T.StructField("crop", T.StringType()),
    T.StructField("soil_type", T.StringType()),
    T.StructField("rainfall_mm", T.DoubleType()),
    T.StructField("temperature_celsius", T.DoubleType()),
    T.StructField("yield_tons_per_hectare", T.DoubleType()),
])


def write_stream(events, output, name, fmt):
    query = (
        events.writeStream.format(fmt)
        .option("checkpointLocation", str(output / "checkpoints" / name))
        .option("path", str(output / name))
        .outputMode("append")
        .trigger(availableNow=True)
        .start()
    )
    query.awaitTermination()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    args.output.mkdir(parents=True)
    spark = (
        SparkSession.builder.appName("Agricultural yield replay")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    try:
        raw = spark.readStream.schema(SCHEMA).option("maxFilesPerTrigger", 1).json(str(args.input))
        value = F.col("yield_tons_per_hectare")
        valid = (
            F.col("event_id").isNotNull() & F.col("event_time").isNotNull()
            & F.col("region").isNotNull() & value.isNotNull() & ~F.isnan(value) & (value > 0)
        )
        write_stream(raw.filter(~valid), args.output, "rejected", "json")
        deduplicated = (
            raw.filter(valid).withWatermark("event_time", "5 minutes")
            .dropDuplicatesWithinWatermark(["event_id"])
        )
        write_stream(deduplicated, args.output, "accepted", "parquet")

        # Separate the two stateful operations at a durable Parquet boundary.
        accepted = spark.readStream.schema(SCHEMA).parquet(str(args.output / "accepted"))
        metrics = accepted.groupBy(F.window("event_time", "10 minutes", "5 minutes"), "region").agg(
            F.count("*").alias("events"),
            F.round(F.avg(value), 3).alias("mean_yield_tonnes_per_hectare"),
            F.round(F.avg("rainfall_mm"), 1).alias("mean_rainfall_mm"),
        )
        query = (
            metrics.writeStream.format("memory").queryName("replay_windows")
            .option("checkpointLocation", str(args.output / "checkpoints" / "windows"))
            .outputMode("complete").trigger(availableNow=True).start()
        )
        query.awaitTermination()
        (
            spark.table("replay_windows")
            .select(
                F.col("window.start").alias("start_utc"), F.col("window.end").alias("end_utc"),
                "region", "events", "mean_yield_tonnes_per_hectare", "mean_rainfall_mm",
            )
            .orderBy("start_utc", "region")
            .coalesce(1).write.option("header", True).csv(str(args.output / "windows"))
        )
        print(f"Accepted events: {spark.read.parquet(str(args.output / 'accepted')).count()}")
        print(f"Rejected events: {spark.read.schema(SCHEMA).json(str(args.output / 'rejected')).count()}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
