"""Main Spark Structured Streaming job.

Three independent streaming queries share the same two Kafka topics:
  1. raw upsert      - every validated delta -> inventory_events + a running
                        increment of inventory_current. No windowing: this
                        is the "what is the stock right now" path and can't
                        wait for a window to close.
  2. window aggregate - 5-minute tumbling windows (2-minute watermark for
                        late data) per warehouse/product, feeding rule-based
                        volume-spike anomaly detection.
  3. stream join      - order.placed left-joined against the "sale" delta
                        events that should follow it, to catch orders the
                        warehouse never fulfilled.

Submit with:
  spark-submit --master local[2] --conf spark.driver.memory=1g \\
    --conf spark.sql.shuffle.partitions=4 \\
    --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.7,org.postgresql:postgresql:42.7.3 \\
    spark/inventory_pipeline.py
"""

import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, expr, from_json, sum as spark_sum, to_timestamp, window
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

from spark.anomaly_detection import detect_unfulfilled_orders, detect_window_anomalies
from spark.utils import (
    apply_inventory_current_deltas,
    compute_net_deltas,
    get_postgres_connection,
    insert_anomalies,
    run_with_pg_retry,
    upsert_inventory_events,
    upsert_window_aggregates,
)

WAREHOUSE_DELTA_SCHEMA = StructType(
    [
        StructField("event_id", StringType(), nullable=False),
        StructField("idempotency_key", StringType(), nullable=False),
        StructField("warehouse_id", StringType(), nullable=False),
        StructField("product_id", StringType(), nullable=False),
        StructField("delta_quantity", IntegerType(), nullable=False),
        StructField("event_type", StringType(), nullable=False),
        StructField("event_timestamp", StringType(), nullable=False),
    ]
)

ORDER_PLACED_SCHEMA = StructType(
    [
        StructField("order_id", StringType(), nullable=False),
        StructField("idempotency_key", StringType(), nullable=False),
        StructField("warehouse_id", StringType(), nullable=False),
        StructField("product_id", StringType(), nullable=False),
        StructField("quantity", IntegerType(), nullable=False),
        StructField("customer_id", StringType(), nullable=False),
        StructField("order_timestamp", StringType(), nullable=False),
    ]
)

KAFKA_BROKER = os.environ.get("KAFKA_BROKER", "redpanda:9092")
VALIDATED_TOPIC = "warehouse.inventory.delta.validated"
ORDER_TOPIC = "order.placed"

WATERMARK_LATENESS = "2 minutes"
WINDOW_DURATION = "5 minutes"
JOIN_FULFILLMENT_GRACE = "2 minutes"


def build_spark_session() -> SparkSession:
    return (
        SparkSession.builder.appName("inventory-sync-pipeline")
        .master("local[2]")
        .config("spark.driver.memory", "1g")
        .config("spark.executor.memory", "1g")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )


def read_kafka_json(spark: SparkSession, topic: str, schema):
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BROKER)
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .load()
    )
    return raw.select(from_json(col("value").cast("string"), schema).alias("data")).select("data.*")


def run_raw_upsert_query(warehouse_delta_df):
    def process_batch(batch_df, _batch_id):
        rows = [r.asDict() for r in batch_df.collect()]
        if not rows:
            return

        def _write():
            conn = get_postgres_connection()
            try:
                # foreachBatch is at-least-once: a redelivered event must be
                # rejected here AND excluded from the running-stock delta, or
                # inventory_current double-counts it even though
                # inventory_events correctly de-dupes the row.
                inserted_keys = upsert_inventory_events(conn, rows)
                net_deltas = compute_net_deltas(rows, inserted_keys)
                apply_inventory_current_deltas(conn, net_deltas)
            finally:
                conn.close()

        run_with_pg_retry(_write)

    return (
        warehouse_delta_df.writeStream.foreachBatch(process_batch)
        .option("checkpointLocation", "/tmp/spark-checkpoints/raw-upsert")
        .outputMode("update")
        .start()
    )


def run_window_aggregate_query(warehouse_delta_df):
    windowed = (
        warehouse_delta_df.withWatermark("event_ts", WATERMARK_LATENESS)
        .groupBy(window(col("event_ts"), WINDOW_DURATION), col("warehouse_id"), col("product_id"))
        .agg(spark_sum("delta_quantity").alias("net_delta"), count("*").alias("event_count"))
    )

    def process_batch(batch_df, _batch_id):
        rows = [
            {
                "warehouse_id": r["warehouse_id"],
                "product_id": r["product_id"],
                "window_start": r["window"]["start"],
                "window_end": r["window"]["end"],
                "net_delta": r["net_delta"],
                "event_count": r["event_count"],
            }
            for r in batch_df.collect()
        ]
        if not rows:
            return

        anomalies = detect_window_anomalies(rows)

        def _write():
            conn = get_postgres_connection()
            try:
                upsert_window_aggregates(conn, rows)
                insert_anomalies(conn, anomalies)
            finally:
                conn.close()

        run_with_pg_retry(_write)

    return (
        windowed.writeStream.foreachBatch(process_batch)
        .option("checkpointLocation", "/tmp/spark-checkpoints/window-aggregate")
        .outputMode("update")
        .start()
    )


def run_fulfillment_join_query(order_df, warehouse_delta_df):
    orders = order_df.withWatermark("order_ts", WATERMARK_LATENESS)
    sales = (
        warehouse_delta_df.filter(col("event_type") == "sale")
        .withWatermark("event_ts", WATERMARK_LATENESS)
        .select(
            col("warehouse_id").alias("sale_warehouse_id"),
            col("product_id").alias("sale_product_id"),
            (-col("delta_quantity")).alias("sale_quantity"),
            col("event_ts").alias("sale_ts"),
        )
    )

    joined = orders.join(
        sales,
        (orders.warehouse_id == sales.sale_warehouse_id)
        & (orders.product_id == sales.sale_product_id)
        & (orders.quantity == sales.sale_quantity)
        & (sales.sale_ts >= orders.order_ts)
        & (sales.sale_ts <= orders.order_ts + expr(f"INTERVAL {JOIN_FULFILLMENT_GRACE}")),
        "left",
    )

    unmatched = joined.filter(col("sale_ts").isNull()).select(
        "order_id", "warehouse_id", "product_id", "quantity", "order_timestamp"
    )

    def process_batch(batch_df, _batch_id):
        rows = [r.asDict() for r in batch_df.collect()]
        if not rows:
            return
        anomalies = detect_unfulfilled_orders(rows)

        def _write():
            conn = get_postgres_connection()
            try:
                insert_anomalies(conn, anomalies)
            finally:
                conn.close()

        run_with_pg_retry(_write)

    return (
        unmatched.writeStream.foreachBatch(process_batch)
        .option("checkpointLocation", "/tmp/spark-checkpoints/fulfillment-join")
        # Stream-stream outer joins only support append mode: an unmatched
        # left row is only emitted once the watermark proves no late-arriving
        # match is still possible, so it's never revisited/updated after that.
        .outputMode("append")
        .start()
    )


def run() -> None:
    spark = build_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    warehouse_delta_df = read_kafka_json(spark, VALIDATED_TOPIC, WAREHOUSE_DELTA_SCHEMA).withColumn(
        "event_ts", to_timestamp(col("event_timestamp"))
    )
    order_df = read_kafka_json(spark, ORDER_TOPIC, ORDER_PLACED_SCHEMA).withColumn(
        "order_ts", to_timestamp(col("order_timestamp"))
    )

    queries = [
        run_raw_upsert_query(warehouse_delta_df),
        run_window_aggregate_query(warehouse_delta_df),
        run_fulfillment_join_query(order_df, warehouse_delta_df),
    ]

    for q in queries:
        q.awaitTermination()


if __name__ == "__main__":
    run()
