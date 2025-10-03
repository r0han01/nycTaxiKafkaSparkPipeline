import json
import sys
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, window, avg, sum as _sum, count as _count, expr, min as _min, max as _max, stddev_samp, when, to_timestamp
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType

# Ensure the parent 'spark' directory is on sys.path so we can import utils
BASE_DIR = Path(__file__).resolve().parents[1]  # .../spark
if str(BASE_DIR) not in sys.path:
    sys.path.insert(0, str(BASE_DIR))

from utils.kafkaIoUtils import read_kafka_stream, write_kafka_stream


def get_event_schema() -> StructType:
    return StructType([
        StructField("eventTime", StringType(), False),
        StructField("pickupLocationId", IntegerType(), False),
        StructField("dropoffLocationId", IntegerType(), False),
        StructField("tripDistance", DoubleType(), False),
        StructField("fareAmount", DoubleType(), False),
        StructField("tipAmount", DoubleType(), False),
        StructField("totalAmount", DoubleType(), False),
        StructField("paymentType", IntegerType(), False),
        StructField("vendorId", IntegerType(), False),
        StructField("tollsAmount", DoubleType(), True),
        StructField("mtaTax", DoubleType(), True),
        StructField("extra", DoubleType(), True),
        StructField("improvementSurcharge", DoubleType(), True),
        StructField("cbdCongestionFee", DoubleType(), True),
        StructField("passengerCount", DoubleType(), True),
        StructField("congestionSurcharge", DoubleType(), True),
        StructField("rateCodeID", DoubleType(), True),
        StructField("storeAndFwdFlag", StringType(), True),
        StructField("airportFee", DoubleType(), True),
        StructField("tripDuration", DoubleType(), True),
    ])


def main():
    project_root = Path(__file__).resolve().parents[2]
    cfg_path = project_root / "spark" / "config" / "zoneMetricsConfig.json"
    with open(cfg_path, "r") as f:
        cfg = json.load(f)

    spark = (
        SparkSession.builder
        .appName("zoneMetricsJob")
        .config("spark.sql.shuffle.partitions", "6")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    raw = read_kafka_stream(
        spark,
        cfg["kafkaBootstrapServers"],
        cfg["inputTopic"],
        cfg["startingOffsets"],
    )

    schema = get_event_schema()
    events = raw.selectExpr("CAST(value AS STRING) AS json") \
                .select(from_json(col("json"), schema).alias("e")) \
                .select("e.*")

    # Ensure eventTime is a proper timestamp for watermark/window
    events_ts = events.withColumn("eventTimeTs", to_timestamp(col("eventTime")))

    # Windowed aggregates per pickup zone
    windowed = (
        events_ts
        .withWatermark("eventTimeTs", f"{cfg['watermarkMinutes']} minutes")
        .groupBy(
            window(col("eventTimeTs"), f"{cfg['windowMinutes']} minutes"),
            col("pickupLocationId")
        )
        .agg(
            _count(expr("1")).alias("tripCount"),
            _sum(col("totalAmount")).alias("revenue"),
            avg(col("fareAmount")).alias("avgFare"),
            avg(col("tripDistance")).alias("avgTripDistance"),
            _min(col("fareAmount")).alias("minFare"),
            _max(col("fareAmount")).alias("maxFare"),
            stddev_samp(col("tripDistance")).alias("stddevTripDistance"),
            expr("percentile_approx(tripDistance, 0.95)").alias("p95TripDistance"),
            expr("approx_count_distinct(dropoffLocationId)").alias("uniqueDoZones"),
            avg(when(col("fareAmount") > 0, col("tipAmount")/col("fareAmount")).otherwise(None)).alias("avgTipRate")
        )
    )

    out = windowed.selectExpr(
        "to_json(named_struct(\n"
        " 'windowStart', CAST(window.start AS STRING),\n"
        " 'windowEnd', CAST(window.end AS STRING),\n"
        " 'pickupLocationId', pickupLocationId,\n"
        " 'tripCount', tripCount,\n"
        " 'revenue', revenue,\n"
        " 'avgFare', avgFare,\n"
        " 'avgTripDistance', avgTripDistance,\n"
        " 'minFare', minFare,\n"
        " 'maxFare', maxFare,\n"
        " 'stddevTripDistance', stddevTripDistance,\n"
        " 'p95TripDistance', p95TripDistance,\n"
        " 'uniqueDoZones', uniqueDoZones,\n"
        " 'avgTipRate', avgTipRate\n"
        ")) AS value"
    )

    query = write_kafka_stream(
        out,
        cfg["kafkaBootstrapServers"],
        cfg["outputTopic"],
        cfg["checkpointLocation"],
        cfg["triggerInterval"],
    )

    query.awaitTermination()


if __name__ == "__main__":
    main()


