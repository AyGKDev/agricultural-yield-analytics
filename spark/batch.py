"""Aggregate crop yields and measure data quality with Spark SQL."""

import argparse
from pathlib import Path

from pyspark.sql import SparkSession, functions as F, types as T

SCHEMA = T.StructType([
    T.StructField("Region", T.StringType()),
    T.StructField("Soil_Type", T.StringType()),
    T.StructField("Crop", T.StringType()),
    T.StructField("Rainfall_mm", T.DoubleType()),
    T.StructField("Temperature_Celsius", T.DoubleType()),
    T.StructField("Fertilizer_Used", T.StringType()),
    T.StructField("Irrigation_Used", T.StringType()),
    T.StructField("Weather_Condition", T.StringType()),
    T.StructField("Days_to_Harvest", T.IntegerType()),
    T.StructField("Yield_tons_per_hectare", T.DoubleType()),
    T.StructField("record_id", T.StringType()),
    T.StructField("observation_date", T.DateType()),
])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    args.output.mkdir(parents=True)
    spark = (
        SparkSession.builder.appName("Agricultural yield batch")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    try:
        rows = (spark.read.schema(SCHEMA)
                .option("header", True)
                .option("enforceSchema", False)
                .csv(str(args.input)))
        value = F.col("Yield_tons_per_hectare")
        labelled = rows.withColumn(
            "quality",
            F.when(F.col("record_id").isNull() | F.col("observation_date").isNull(), "missing_id_or_date")
            .when(value.isNull() | F.isnan(value) | (value <= 0), "invalid_yield")
            .when(F.col("Soil_Type").isNull() | (F.col("Soil_Type") == "Unknown"), "unknown_soil")
            .otherwise("valid"),
        ).cache()
        valid = labelled.filter(F.col("quality") == "valid")

        for name, dataset, groups in (
            ("quality", labelled, ["quality"]),
            ("yield_by_crop", valid, ["Region", "Soil_Type", "Crop"]),
            ("yield_by_month", valid.withColumn("month", F.trunc("observation_date", "month")), ["month"]),
            ("yield_by_practice", valid, ["Fertilizer_Used", "Irrigation_Used"]),
        ):
            grouped = dataset.groupBy(*groups)
            if name == "quality":
                result = grouped.count()
            else:
                result = grouped.agg(
                    F.count("*").alias("observations"),
                    F.round(F.avg(value), 3).alias("mean_yield_tonnes_per_hectare"),
                )
            result.orderBy(*groups).coalesce(1).write.option("header", True).csv(str(args.output / name))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
