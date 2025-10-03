import json
import sys
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    from_json,
    window,
    avg,
    sum as _sum,
    count as _count,
    min as _min,
    max as _max,
    stddev_samp as _stddev,
    expr,
    when,
    to_timestamp,
    percentile_approx,
)
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType

# Ensure the parent 'spark' directory is on sys.path so we can import utils
BASE_DIR = Path(__file__).resolve().parents[1]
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
    cfg_path = project_root / "spark" / "config" / "vendorMetricsConfig.json"
    with open(cfg_path, "r") as f:
        cfg = json.load(f)

    spark = (
        SparkSession.builder
        .appName("vendorMetricsJob")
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

    events_ts = events.withColumn("eventTimeTs", to_timestamp(col("eventTime")))

    # Comprehensive aggregates per VendorID per window (append mode, no joins)
    by_vendor = (
        events_ts
        .withWatermark("eventTimeTs", f"{cfg['watermarkMinutes']} minutes")
        .groupBy(
            window(col("eventTimeTs"), f"{cfg['windowMinutes']} minutes"),
            col("VendorID")
        )
        .agg(
            _count(expr("1")).alias("tripCount"),
            _sum(col("totalAmount")).alias("totalRevenue"),
            _sum(col("fareAmount")).alias("totalFare"),
            _sum(col("tipAmount")).alias("totalTip"),
            _sum(col("tollsAmount")).alias("totalTolls"),
            _sum(col("congestionSurcharge")).alias("totalCongestion"),
            _sum(col("airportFee")).alias("totalAirportFee"),
            avg(col("fareAmount")).alias("avgFare"),
            avg(col("tripDistance")).alias("avgTripDistance"),
            _min(col("fareAmount")).alias("minFare"),
            _max(col("fareAmount")).alias("maxFare"),
            _stddev(col("tripDistance")).alias("stddevTripDistance"),
            percentile_approx(col("tripDistance"), 0.95).alias("p95TripDistance"),
            avg(when(col("fareAmount") > 0, col("tipAmount")/col("fareAmount")).otherwise(None)).alias("avgTipRate"),
            _sum(when(col("paymentType") == 1, 1).otherwise(0)).alias("cardTrips"),
            _sum(when(col("paymentType") == 2, 1).otherwise(0)).alias("cashTrips"),
        )
    )

    out = by_vendor.selectExpr(
        "CAST(VendorID AS STRING) AS key",
        "to_json(named_struct(\n"
        " 'windowStart', CAST(window.start AS STRING),\n"
        " 'windowEnd', CAST(window.end AS STRING),\n"
        " 'VendorID', VendorID,\n"
        " 'tripCount', tripCount,\n"
        " 'totalRevenue', totalRevenue,\n"
        " 'totalFare', totalFare,\n"
        " 'totalTip', totalTip,\n"
        " 'totalTolls', totalTolls,\n"
        " 'totalCongestion', totalCongestion,\n"
        " 'totalAirportFee', totalAirportFee,\n"
        " 'avgFare', avgFare,\n"
        " 'avgTripDistance', avgTripDistance,\n"
        " 'minFare', minFare,\n"
        " 'maxFare', maxFare,\n"
        " 'stddevTripDistance', stddevTripDistance,\n"
        " 'p95TripDistance', p95TripDistance,\n"
        " 'avgTipRate', avgTipRate,\n"
        " 'cardTrips', cardTrips,\n"
        " 'cashTrips', cashTrips\n"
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


