# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# DBTITLE 1,Parts 8 & 9 — Joins
# MAGIC %md
# MAGIC # Parts 8 & 9 — Stream–Static and Stream–Stream Joins
# MAGIC
# MAGIC **Part 8 (10 pts):** Enrich `silver_order_lines` with `dim_stores` (city, region)
# MAGIC and `dim_menu_items` (item_name, category) → `gold_enriched_order_lines`.
# MAGIC
# MAGIC **Part 9 (15 pts):** Join orders stream to payments stream on `order_id`,
# MAGIC producing `gold_unpaid_orders` — orders never paid within 15 minutes.
# MAGIC
# MAGIC **Prerequisites:** Run `01_bronze_ingest` first.

# COMMAND ----------

# DBTITLE 1,Imports and helpers
import time
from pyspark.sql.functions import col, explode, to_date, to_timestamp, sum as _sum, count as _count, lit, expr

def run_pass(streaming_df, checkpoint, table, label, output_mode="append"):
    q = (streaming_df.writeStream
         .outputMode(output_mode)
         .option("checkpointLocation", checkpoint)
         .trigger(availableNow=True)
         .toTable(table))
    q.awaitTermination()
    p = q.lastProgress or {}
    wm = (p.get("eventTime") or {}).get("watermark", "—")
    dropped = sum(op.get("numRowsDroppedByWatermark", 0) or 0
                  for op in (p.get("stateOperators") or []))
    print(f"[{label}] batch={p.get('batchId')} rows={p.get('numInputRows')} "
          f"watermark={wm} droppedByWatermark={dropped}")
    return p

def demo_loop(streaming_df, checkpoint, table, label, passes=10, sleep_s=15):
    for i in range(1, passes + 1):
        print(f"--- {label} pass {i}/{passes} ---")
        run_pass(streaming_df, checkpoint, table, label)
        time.sleep(sleep_s)

print("✅ Helpers defined: run_pass(), demo_loop()")

# COMMAND ----------

# DBTITLE 1,Part 8 — Stream–Static Join header
# MAGIC %md
# MAGIC ## Part 8 — Stream–Static Join (10 points)
# MAGIC
# MAGIC Enrich `silver_order_lines` with `dim_stores` (city, region) and `dim_menu_items`
# MAGIC (item_name, category). Write `gold_enriched_order_lines`.
# MAGIC
# MAGIC **Key concept:** A stream–static join loads the static side **once, at query start**.
# MAGIC Dimension changes made after the stream starts are NOT seen until the query restarts.
# MAGIC This is the point of the stale-dimension experiment.

# COMMAND ----------

# DBTITLE 1,Define stream–static join
# Read silver_order_lines as stream
silver_stream = spark.readStream.table("main.qsr_stream.silver_order_lines")

# Read dimension tables as STATIC DataFrames
dim_stores = spark.table("main.qsr_stream.dim_stores")
dim_menu = spark.table("main.qsr_stream.dim_menu_items")

# Stream–static join: enrich with store and menu item details
enriched_stream = (silver_stream
    .join(dim_stores, "store_id", "left")
    .join(dim_menu, "item_id", "left")
    .select(
        col("order_id"), col("store_id"), col("store_name"),
        col("city"), col("region"), col("channel"), col("payment_method"),
        col("event_time"), col("order_date"), col("currency"), col("order_total"),
        col("item_id"), col("item_name"), col("category"),
        col("base_price"), col("qty"), col("unit_price"), col("line_amount"),
        col("ingestion_time"), col("source_file")
    )
)

print("✅ enriched_stream defined (stream–static join with dim_stores + dim_menu_items)")

# COMMAND ----------

# DBTITLE 1,Run stream–static join passes
demo_loop(
    streaming_df=enriched_stream,
    checkpoint="/Volumes/main/qsr_stream/landing/_checkpoints/gold_enriched",
    table="main.qsr_stream.gold_enriched_order_lines",
    label="enriched",
    passes=3,
    sleep_s=30
)

# COMMAND ----------

display(
    spark.sql("""
        SELECT
            order_id,
            store_id,
            store_name,
            city,
            region,
            channel,
            payment_method,
            item_id,
            item_name,
            category,
            qty,
            unit_price,
            line_amount,
            event_time
        FROM main.qsr_stream.gold_enriched_order_lines
        ORDER BY ingestion_time DESC
        LIMIT 20
    """)
)

# COMMAND ----------

# DBTITLE 1,Verify enriched output
# MAGIC %sql
# MAGIC SELECT order_id, store_name, city, region, item_name, category, qty, line_amount
# MAGIC FROM main.qsr_stream.gold_enriched_order_lines
# MAGIC ORDER BY event_time DESC
# MAGIC LIMIT 20;

# COMMAND ----------

# DBTITLE 1,Report Q2 — Stale dimension experiment
# MAGIC %md
# MAGIC ### Report Q2: Stale-dimension experiment
# MAGIC
# MAGIC **Steps:**
# MAGIC 1. Keep the stream running above
# MAGIC 2. Insert a new store `STR-09` into `dim_stores`
# MAGIC 3. Have your producer emit orders for `STR-09`
# MAGIC 4. Check if those orders appear in the join output
# MAGIC
# MAGIC **Expected:** They will NOT appear because the stream loaded dim_stores at
# MAGIC query start. The new row is invisible until the query restarts.
# MAGIC
# MAGIC Run the SQL cell below to insert STR-09, then run the producer, then check.

# COMMAND ----------

# DBTITLE 1,Insert STR-09 into dim_stores
# MAGIC %sql
# MAGIC -- Insert a ninth outlet into dim_stores
# MAGIC INSERT INTO main.qsr_stream.dim_stores
# MAGIC VALUES ('STR-09', 'Spice Route BKC', 'Mumbai', 'West', '2024-01-01');
# MAGIC
# MAGIC -- Verify it was inserted
# MAGIC SELECT * FROM main.qsr_stream.dim_stores WHERE store_id = 'STR-09';

# COMMAND ----------

# DBTITLE 1,Check if STR-09 orders appear
# MAGIC %sql
# MAGIC -- After producer emits orders for STR-09, check if they appear in enriched output
# MAGIC -- They should NOT appear because the stream loaded dim_stores at query start
# MAGIC SELECT count(*) as str09_orders_in_enriched
# MAGIC FROM main.qsr_stream.gold_enriched_order_lines
# MAGIC WHERE store_id = 'STR-09';

# COMMAND ----------

# DBTITLE 1,Report Q3 — Dimension refresh options
# MAGIC %md
# MAGIC ### Report Q3: Two ways to make the dimension refresh
# MAGIC
# MAGIC 1. **Restart the streaming query** — stop and re-run with the same checkpoint.
# MAGIC    Trade-off: brief gap in processing, watermark resets if checkpoint is deleted.
# MAGIC
# MAGIC 2. **Use `streamingTable`/`readStream` for the dimension** — treat dim_stores
# MAGIC    as a streaming table with its own refresh. Trade-off: more complex, needs
# MAGIC    watermark or dedup on the dimension side.
# MAGIC
# MAGIC Write your full analysis in REPORT.md.

# COMMAND ----------

# DBTITLE 1,Part 9 — Stream–Stream Join header
# MAGIC %md
# MAGIC ## Part 9 — Stream–Stream Join (15 points)
# MAGIC
# MAGIC **Business requirement:** find orders never paid for within 15 minutes.
# MAGIC
# MAGIC Join the orders stream to the payments stream on `order_id`, producing
# MAGIC `gold_unpaid_orders`.
# MAGIC
# MAGIC **Requirements:**
# MAGIC - Watermark **both** sides
# MAGIC - Include an event-time range condition: payment at or after the order,
# MAGIC   and no more than 15 minutes after
# MAGIC - Choose the join type that surfaces orders with no matching payment
# MAGIC - Run with `--unpaid-pct 15`

# COMMAND ----------

# DBTITLE 1,Define orders and payments streams with watermarks
# Orders stream: read bronze_orders with watermark on event_time
orders_stream_join = (spark.readStream.table("main.qsr_stream.bronze_orders")
    .withWatermark("event_time", "2 minutes")
    .select(
        col("order_id"), col("store_id"), col("channel"),
        col("payment_method"), col("event_time").alias("order_event_time"),
        col("order_total")
    )
)

# Payments stream: read bronze_payments with watermark on event_time
payments_stream_join = (spark.readStream.table("main.qsr_stream.bronze_payments")
    .withWatermark("event_time", "2 minutes")
    .select(
        col("order_id"), col("payment_id"), col("status"), col("amount"),
        col("event_time").alias("payment_event_time"), col("method")
    )
)

print("✅ Both streams defined with 2-minute watermarks")

# COMMAND ----------

# DBTITLE 1,Define stream–stream join
# Stream–stream join: left outer join to surface orders with no payment
# Time constraint: payment event_time between order_event_time and order_event_time + 15 min

unpaid_orders_stream = (orders_stream_join.join(
    payments_stream_join,
    expr("""
        orders_stream_join.order_id = payments_stream_join.order_id
        AND payment_event_time >= order_event_time
        AND payment_event_time <= order_event_time + interval 15 minutes
    """),
    "leftOuter"
).select(
    col("order_id"), col("store_id"), col("channel"), col("payment_method"),
    col("order_event_time"), col("order_total"),
    col("payment_id"), col("status"), col("amount"), col("payment_event_time"),
    col("method")
))

print("✅ unpaid_orders_stream defined (left outer, 15-min time range)")

# COMMAND ----------

# DBTITLE 1,Define stream–stream join (FIXED)
from pyspark.sql.functions import expr

# Stream–stream join with proper column references
# Use DataFrame.column syntax for the join condition, not SQL aliases in expr()
unpaid_orders_stream = (orders_stream_join.join(
    payments_stream_join,
    # Join on order_id AND time range constraints
    (orders_stream_join.order_id == payments_stream_join.order_id) &
    (payments_stream_join.payment_event_time >= orders_stream_join.order_event_time) &
    (payments_stream_join.payment_event_time <= orders_stream_join.order_event_time + expr("interval 15 minutes")),
    "leftOuter"
).select(
    orders_stream_join.order_id,
    orders_stream_join.store_id,
    orders_stream_join.channel,
    orders_stream_join.payment_method,
    orders_stream_join.order_event_time,
    orders_stream_join.order_total,
    payments_stream_join.payment_id,
    payments_stream_join.status,
    payments_stream_join.amount,
    payments_stream_join.payment_event_time,
    payments_stream_join.method
))

print("✅ unpaid_orders_stream defined (left outer, 15-min time range, FIXED)")

# COMMAND ----------

# DBTITLE 1,Run stream–stream join passes
# Run passes — producer should be running with --unpaid-pct 15
demo_loop(
    streaming_df=unpaid_orders_stream,
    checkpoint="/Volumes/main/qsr_stream/landing/_checkpoints/gold_unpaid",
    table="main.qsr_stream.gold_unpaid_orders",
    label="unpaid_orders",
    passes=5,
    sleep_s=30
)

# COMMAND ----------

# DBTITLE 1,Verify unpaid orders
# MAGIC %sql
# MAGIC -- Show unpaid orders (payment_id is NULL = no payment matched within 15 min)
# MAGIC SELECT order_id, store_id, order_event_time, order_total, payment_id, status
# MAGIC FROM main.qsr_stream.gold_unpaid_orders
# MAGIC WHERE payment_id IS NULL
# MAGIC ORDER BY order_event_time DESC
# MAGIC LIMIT 20;

# COMMAND ----------

# DBTITLE 1,Unpaid orders summary
# MAGIC %sql
# MAGIC -- Summary: total vs unpaid
# MAGIC SELECT 
# MAGIC     count(*) as total_orders,
# MAGIC     count(payment_id) as paid_orders,
# MAGIC     count(*) - count(payment_id) as unpaid_orders,
# MAGIC     round((count(*) - count(payment_id)) * 100.0 / count(*), 1) as unpaid_pct
# MAGIC FROM main.qsr_stream.gold_unpaid_orders;

# COMMAND ----------

# DBTITLE 1,Report Q2 — Error reproduction header
# MAGIC %md
# MAGIC ### Report Q2: Outer join without watermark error
# MAGIC
# MAGIC Try an outer join **without** a watermark on one side. Paste the exact error.
# MAGIC
# MAGIC The cell below demonstrates this — it should fail with an error explaining
# MAGIC that Spark cannot determine the event-time range without a watermark.

# COMMAND ----------

# DBTITLE 1,Error: outer join without watermark
# This should FAIL: outer join without watermark on payments side
# Spark cannot decide when to emit a row with no match without a watermark

orders_no_wm = (spark.readStream.table("main.qsr_stream.bronze_orders")
    .withWatermark("event_time", "2 minutes")
    .select(col("order_id"), col("event_time").alias("order_event_time"))
)

payments_no_wm = (spark.readStream.table("main.qsr_stream.bronze_payments")
    # NO watermark — this should cause an error for outer join
    .select(col("order_id"), col("event_time").alias("payment_event_time"))
)

try:
    bad_join = (orders_no_wm.join(
        payments_no_wm,
        # Use proper column references, not SQL aliases
        (orders_no_wm.order_id == payments_no_wm.order_id) &
        (payments_no_wm.payment_event_time >= orders_no_wm.order_event_time) &
        (payments_no_wm.payment_event_time <= orders_no_wm.order_event_time + expr("interval 15 minutes")),
        "leftOuter"
    ).select(
        orders_no_wm.order_id,
        orders_no_wm.order_event_time,
        payments_no_wm.payment_event_time
    ))
    # Try to write — this is where the error typically surfaces
    q = (bad_join.writeStream
         .outputMode("append")
         .option("checkpointLocation", "/Volumes/main/qsr_stream/landing/_checkpoints/bad_join_test")
         .trigger(availableNow=True)
         .toTable("main.qsr_stream.bad_join_test"))
    q.awaitTermination()
except Exception as e:
    print(f"EXPECTED ERROR: {e}")

# COMMAND ----------

# DBTITLE 1,Part 9 report questions
# MAGIC %md
# MAGIC ### Report Questions (write in REPORT.md)
# MAGIC
# MAGIC 1. Which join type did you use, and why does the side the streaming data sits on
# MAGIC    determine what is legal here?
# MAGIC 2. Try an outer join without a watermark on one side. Paste the exact error.
# MAGIC    Explain what Spark cannot decide without it.
# MAGIC 3. **Watermark vs time constraint.** Define each in one sentence. Then, for your
# MAGIC    specific watermark values and range condition, state how long records from
# MAGIC    each side are retained in state and how you derived those numbers.
# MAGIC 4. An unpaid order can only be identified after the 15-minute window expires.
# MAGIC    What does that mean for how fast ops can act? If they wanted alerts within
# MAGIC    5 minutes, what would you change and what would you sacrifice?
# MAGIC 5. Run for ~10 minutes and record state store size over time. Is it growing
# MAGIC    without bound? If so, what is misconfigured?

# COMMAND ----------

