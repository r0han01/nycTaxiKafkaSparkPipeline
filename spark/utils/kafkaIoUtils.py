from pyspark.sql import DataFrame


def read_kafka_stream(spark, bootstrap_servers: str, topic: str, starting_offsets: str) -> DataFrame:
    return (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", bootstrap_servers)
        .option("subscribe", topic)
        .option("startingOffsets", starting_offsets)
        .load()
    )


def write_kafka_stream(df: DataFrame, bootstrap_servers: str, topic: str, checkpoint: str, trigger_interval: str):
    return (
        df.writeStream
        .format("kafka")
        .option("kafka.bootstrap.servers", bootstrap_servers)
        .option("topic", topic)
        .option("checkpointLocation", checkpoint)
        .trigger(processingTime=trigger_interval)
        .outputMode("update")
        .start()
    )


def write_kafka_stream_with_mode(df: DataFrame, bootstrap_servers: str, topic: str, checkpoint: str, trigger_interval: str, output_mode: str):
    return (
        df.writeStream
        .format("kafka")
        .option("kafka.bootstrap.servers", bootstrap_servers)
        .option("topic", topic)
        .option("checkpointLocation", checkpoint)
        .trigger(processingTime=trigger_interval)
        .outputMode(output_mode)
        .start()
    )


