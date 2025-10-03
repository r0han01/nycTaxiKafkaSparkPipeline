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
    collect_list,
    size,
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
    cfg_path = project_root / "spark" / "config" / "trafficMetricsConfig.json"
    with open(cfg_path, "r") as f:
        cfg = json.load(f)

    spark = (
        SparkSession.builder
        .appName("trafficMetricsJob")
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

    # Comprehensive traffic analysis by pickup zone
    pickup_traffic = (
        events_ts
        .withWatermark("eventTimeTs", f"{cfg['watermarkMinutes']} minutes")
        .groupBy(
            window(col("eventTimeTs"), f"{cfg['windowMinutes']} minutes"),
            col("pickupLocationId")
        )
        .agg(
            _count(expr("1")).alias("pickupCount"),
            _sum(col("totalAmount")).alias("pickupRevenue"),
            avg(col("tripDistance")).alias("avgTripDistanceFromZone"),
            _min(col("tripDistance")).alias("minTripDistanceFromZone"),
            _max(col("tripDistance")).alias("maxTripDistanceFromZone"),
            _stddev(col("tripDistance")).alias("stddevTripDistanceFromZone"),
            percentile_approx(col("tripDistance"), 0.95).alias("p95TripDistanceFromZone"),
            avg(col("tripDuration")).alias("avgTripDurationFromZone"),
            _sum(col("passengerCount")).alias("totalPassengersFromZone"),
            avg(col("passengerCount")).alias("avgPassengersPerTrip"),
            _sum(when(col("paymentType") == 1, 1).otherwise(0)).alias("cardPickups"),
            _sum(when(col("paymentType") == 2, 1).otherwise(0)).alias("cashPickups"),
            _sum(when(col("tripDistance") > 10, 1).otherwise(0)).alias("longDistancePickups"),
            _sum(when(col("tripDistance") < 1, 1).otherwise(0)).alias("shortDistancePickups"),
            _sum(when(col("tripDuration") > 30, 1).otherwise(0)).alias("longDurationPickups"),
            _sum(when(col("tripDuration") < 5, 1).otherwise(0)).alias("shortDurationPickups"),
        )
    )

    # Comprehensive traffic analysis by dropoff zone
    dropoff_traffic = (
        events_ts
        .withWatermark("eventTimeTs", f"{cfg['watermarkMinutes']} minutes")
        .groupBy(
            window(col("eventTimeTs"), f"{cfg['windowMinutes']} minutes"),
            col("dropoffLocationId")
        )
        .agg(
            _count(expr("1")).alias("dropoffCount"),
            _sum(col("totalAmount")).alias("dropoffRevenue"),
            avg(col("tripDistance")).alias("avgTripDistanceToZone"),
            _min(col("tripDistance")).alias("minTripDistanceToZone"),
            _max(col("tripDistance")).alias("maxTripDistanceToZone"),
            _stddev(col("tripDistance")).alias("stddevTripDistanceToZone"),
            percentile_approx(col("tripDistance"), 0.95).alias("p95TripDistanceToZone"),
            avg(col("tripDuration")).alias("avgTripDurationToZone"),
            _sum(col("passengerCount")).alias("totalPassengersToZone"),
            avg(col("passengerCount")).alias("avgPassengersPerTrip"),
            _sum(when(col("paymentType") == 1, 1).otherwise(0)).alias("cardDropoffs"),
            _sum(when(col("paymentType") == 2, 1).otherwise(0)).alias("cashDropoffs"),
            _sum(when(col("tripDistance") > 10, 1).otherwise(0)).alias("longDistanceDropoffs"),
            _sum(when(col("tripDistance") < 1, 1).otherwise(0)).alias("shortDistanceDropoffs"),
            _sum(when(col("tripDuration") > 30, 1).otherwise(0)).alias("longDurationDropoffs"),
            _sum(when(col("tripDuration") < 5, 1).otherwise(0)).alias("shortDurationDropoffs"),
        )
    )

    # Route analysis (pickup -> dropoff pairs)
    route_traffic = (
        events_ts
        .withWatermark("eventTimeTs", f"{cfg['watermarkMinutes']} minutes")
        .groupBy(
            window(col("eventTimeTs"), f"{cfg['windowMinutes']} minutes"),
            col("pickupLocationId"),
            col("dropoffLocationId")
        )
        .agg(
            _count(expr("1")).alias("routeCount"),
            _sum(col("totalAmount")).alias("routeRevenue"),
            avg(col("tripDistance")).alias("avgRouteDistance"),
            avg(col("tripDuration")).alias("avgRouteDuration"),
            _sum(col("passengerCount")).alias("totalRoutePassengers"),
            _sum(when(col("paymentType") == 1, 1).otherwise(0)).alias("cardRoutes"),
            _sum(when(col("paymentType") == 2, 1).otherwise(0)).alias("cashRoutes"),
        )
    )

    # Combine all traffic metrics into single output
    # Pickup zone metrics
    pickup_out = pickup_traffic.selectExpr(
        "CONCAT('PU_', CAST(pickupLocationId AS STRING)) AS key",
        "to_json(named_struct(\n"
        " 'windowStart', CAST(window.start AS STRING),\n"
        " 'windowEnd', CAST(window.end AS STRING),\n"
        " 'zoneType', 'pickup',\n"
        " 'zoneId', pickupLocationId,\n"
        " 'tripCount', pickupCount,\n"
        " 'totalRevenue', pickupRevenue,\n"
        " 'avgTripDistance', avgTripDistanceFromZone,\n"
        " 'minTripDistance', minTripDistanceFromZone,\n"
        " 'maxTripDistance', maxTripDistanceFromZone,\n"
        " 'stddevTripDistance', stddevTripDistanceFromZone,\n"
        " 'p95TripDistance', p95TripDistanceFromZone,\n"
        " 'avgTripDuration', avgTripDurationFromZone,\n"
        " 'totalPassengers', totalPassengersFromZone,\n"
        " 'avgPassengersPerTrip', avgPassengersPerTrip,\n"
        " 'cardTrips', cardPickups,\n"
        " 'cashTrips', cashPickups,\n"
        " 'longDistanceTrips', longDistancePickups,\n"
        " 'shortDistanceTrips', shortDistancePickups,\n"
        " 'longDurationTrips', longDurationPickups,\n"
        " 'shortDurationTrips', shortDurationPickups\n"
        ")) AS value"
    )

    # Dropoff zone metrics
    dropoff_out = dropoff_traffic.selectExpr(
        "CONCAT('DO_', CAST(dropoffLocationId AS STRING)) AS key",
        "to_json(named_struct(\n"
        " 'windowStart', CAST(window.start AS STRING),\n"
        " 'windowEnd', CAST(window.end AS STRING),\n"
        " 'zoneType', 'dropoff',\n"
        " 'zoneId', dropoffLocationId,\n"
        " 'tripCount', dropoffCount,\n"
        " 'totalRevenue', dropoffRevenue,\n"
        " 'avgTripDistance', avgTripDistanceToZone,\n"
        " 'minTripDistance', minTripDistanceToZone,\n"
        " 'maxTripDistance', maxTripDistanceToZone,\n"
        " 'stddevTripDistance', stddevTripDistanceToZone,\n"
        " 'p95TripDistance', p95TripDistanceToZone,\n"
        " 'avgTripDuration', avgTripDurationToZone,\n"
        " 'totalPassengers', totalPassengersToZone,\n"
        " 'avgPassengersPerTrip', avgPassengersPerTrip,\n"
        " 'cardTrips', cardDropoffs,\n"
        " 'cashTrips', cashDropoffs,\n"
        " 'longDistanceTrips', longDistanceDropoffs,\n"
        " 'shortDistanceTrips', shortDistanceDropoffs,\n"
        " 'longDurationTrips', longDurationDropoffs,\n"
        " 'shortDurationTrips', shortDurationDropoffs\n"
        ")) AS value"
    )

    # Route metrics
    route_out = route_traffic.selectExpr(
        "CONCAT('ROUTE_', CAST(pickupLocationId AS STRING), '_', CAST(dropoffLocationId AS STRING)) AS key",
        "to_json(named_struct(\n"
        " 'windowStart', CAST(window.start AS STRING),\n"
        " 'windowEnd', CAST(window.end AS STRING),\n"
        " 'zoneType', 'route',\n"
        " 'pickupLocationId', pickupLocationId,\n"
        " 'dropoffLocationId', dropoffLocationId,\n"
        " 'tripCount', routeCount,\n"
        " 'totalRevenue', routeRevenue,\n"
        " 'avgTripDistance', avgRouteDistance,\n"
        " 'avgTripDuration', avgRouteDuration,\n"
        " 'totalPassengers', totalRoutePassengers,\n"
        " 'cardTrips', cardRoutes,\n"
        " 'cashTrips', cashRoutes\n"
        ")) AS value"
    )

    # Union all traffic metrics
    all_traffic = pickup_out.union(dropoff_out).union(route_out)

    query = write_kafka_stream(
        all_traffic,
        cfg["kafkaBootstrapServers"],
        cfg["outputTopic"],
        cfg["checkpointLocation"],
        cfg["triggerInterval"],
    )

    query.awaitTermination()


if __name__ == "__main__":
    main()
