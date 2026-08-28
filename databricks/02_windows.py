# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# DBTITLE 1,Parts 6 & 7 — Tumbling and Sliding Windows
# MAGIC %md
# MAGIC # Parts 6 & 7 — Tumbling and Sliding Windows
# MAGIC
# MAGIC **Part 6 (10 pts):** `gold_store_revenue_tumbling` — revenue, order count,
# MAGIC units sold per **1-minute** tumbling window per store, **append** mode.
# MAGIC
# MAGIC **Part 7 (10 pts):** `gold_store_revenue_sliding` — same metrics over a
# MAGIC **2-minute window sliding every 30 seconds**.
# MAGIC
# MAGIC **Prerequisites:** Run `01_bronze_ingest` first to create bronze/silver tables.

# COMMAND ----------

# DBTITLE 1,Imports and helpers
import time
from pyspark.sql.functions import col, explode, to_date, window, sum as _sum, count as _count, lit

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

# DBTITLE 1,Define watermarked silver stream
silver_base = (spark.readStream.table("main.qsr_stream.silver_order_lines")
    .withWatermark("event_time", "2 minutes")
)
print("✅ silver_base stream defined with 2-minute watermark")

# COMMAND ----------

# DBTITLE 1,Part 6 — Tumbling windows header
# MAGIC %md
# MAGIC ## Part 6 — Tumbling Windows (10 points)
# MAGIC
# MAGIC Build `gold_store_revenue_tumbling`: revenue, order count, units sold
# MAGIC per **1-minute** tumbling window per store, **append** output mode.
# MAGIC
# MAGIC Windows appear only once the watermark passes the window end.
# MAGIC Expect an empty first pass — this is expected, not a bug.

# COMMAND ----------

# DBTITLE 1,Define tumbling window stream
tumbling_stream = (silver_base
    .groupBy(
        col("store_id"),
        window(col("event_time"), "1 minute")
    )
    .agg(
        _sum("line_amount").alias("revenue"),
        _count("order_id").alias("order_count"),
        _sum("qty").alias("units_sold")
    )
    .select(
        col("store_id"),
        col("window.start").alias("window_start"),
        col("window.end").alias("window_end"),
        col("revenue"),
        col("order_count"),
        col("units_sold")
    )
)
print("✅ tumbling_stream defined (1-min window, append mode)")

# COMMAND ----------

# DBTITLE 1,Run tumbling window passes
demo_loop(
    streaming_df=tumbling_stream,
    checkpoint="/Volumes/main/qsr_stream/landing/_checkpoints/gold_tumbling",
    table="main.qsr_stream.gold_store_revenue_tumbling",
    label="tumbling",
    passes=5,
    sleep_s=30
)

# COMMAND ----------

# DBTITLE 1,Verify tumbling results
# MAGIC %sql
# MAGIC SELECT store_id, window_start, window_end, revenue, order_count, units_sold
# MAGIC FROM main.qsr_stream.gold_store_revenue_tumbling
# MAGIC ORDER BY window_start DESC, store_id
# MAGIC LIMIT 20;

# COMMAND ----------

# MAGIC %sql
# MAGIC --date in silver order lines
# MAGIC SELECT
# MAGIC     COUNT(*) AS rows,
# MAGIC     MIN(event_time) AS first_event,
# MAGIC     MAX(event_time) AS last_event
# MAGIC FROM main.qsr_stream.silver_order_lines;

# COMMAND ----------

# MAGIC %sql
# MAGIC --sliding gold period
# MAGIC SELECT
# MAGIC     COUNT(*) AS windows,
# MAGIC     MIN(window_start) AS first_window,
# MAGIC     MAX(window_end) AS last_window
# MAGIC FROM main.qsr_stream.gold_store_revenue_sliding;

# COMMAND ----------

# MAGIC %sql
# MAGIC --sliding window datain gold
# MAGIC SELECT
# MAGIC     store_id,
# MAGIC     window_start,
# MAGIC     window_end,
# MAGIC     revenue,
# MAGIC     order_count,
# MAGIC     units_sold
# MAGIC FROM main.qsr_stream.gold_store_revenue_sliding
# MAGIC ORDER BY window_start
# MAGIC LIMIT 50;

# COMMAND ----------

# MAGIC %sql
# MAGIC --find an order in Silver and calculate its four windows.
# MAGIC SELECT
# MAGIC     order_id,
# MAGIC     store_id,
# MAGIC     MIN(event_time) AS event_time,
# MAGIC     SUM(line_amount) AS order_revenue,
# MAGIC     SUM(qty) AS units
# MAGIC FROM main.qsr_stream.silver_order_lines
# MAGIC WHERE event_time >= '2026-08-25T15:35:00Z'
# MAGIC   AND event_time < '2026-08-25T15:40:00Z'
# MAGIC GROUP BY order_id, store_id
# MAGIC ORDER BY event_time
# MAGIC LIMIT 20;

# COMMAND ----------

# MAGIC %sql
# MAGIC --sliding windows for a single order
# MAGIC SELECT
# MAGIC     store_id,
# MAGIC     window_start,
# MAGIC     window_end,
# MAGIC     revenue,
# MAGIC     order_count,
# MAGIC     units_sold
# MAGIC FROM main.qsr_stream.gold_store_revenue_sliding
# MAGIC WHERE store_id = 'STR-006'
# MAGIC   AND window_start >= '2026-08-25T15:35:00Z'
# MAGIC   AND window_start <= '2026-08-25T15:36:30Z'
# MAGIC ORDER BY window_start;

# COMMAND ----------

# DBTITLE 1,Tumbling reconciliation
# MAGIC %sql
# MAGIC WITH tumbling_totals AS (
# MAGIC     SELECT store_id, sum(revenue) as total_revenue, sum(order_count) as total_orders
# MAGIC     FROM main.qsr_stream.gold_store_revenue_tumbling
# MAGIC     GROUP BY store_id
# MAGIC ),
# MAGIC silver_totals AS (
# MAGIC     SELECT store_id, sum(line_amount) as total_revenue, count(distinct order_id) as total_orders
# MAGIC     FROM main.qsr_stream.silver_order_lines
# MAGIC     GROUP BY store_id
# MAGIC )
# MAGIC SELECT 
# MAGIC     t.store_id,
# MAGIC     t.total_revenue as tumbling_revenue,
# MAGIC     s.total_revenue as silver_revenue,
# MAGIC     t.total_orders as tumbling_orders,
# MAGIC     s.total_orders as silver_orders
# MAGIC FROM tumbling_totals t
# MAGIC JOIN silver_totals s ON t.store_id = s.store_id
# MAGIC ORDER BY t.store_id;

# COMMAND ----------

# DBTITLE 1,Part 7 — Sliding windows header
# MAGIC %md
# MAGIC ## Part 7 — Sliding Windows (10 points)
# MAGIC
# MAGIC Build `gold_store_revenue_sliding`: same metrics over a **2-minute window
# MAGIC sliding every 30 seconds**.
# MAGIC
# MAGIC Run with `--burst` for at least 10 minutes to capture several spikes.

# COMMAND ----------

# DBTITLE 1,Define sliding window stream
sliding_stream = (silver_base
    .groupBy(
        col("store_id"),
        window(col("event_time"), "2 minutes", "30 seconds")
    )
    .agg(
        _sum("line_amount").alias("revenue"),
        _count("order_id").alias("order_count"),
        _sum("qty").alias("units_sold")
    )
    .select(
        col("store_id"),
        col("window.start").alias("window_start"),
        col("window.end").alias("window_end"),
        col("revenue"),
        col("order_count"),
        col("units_sold")
    )
)
print("✅ sliding_stream defined (2-min window, 30s slide, append mode)")

# COMMAND ----------

# DBTITLE 1,Run sliding window passes
demo_loop(
    streaming_df=sliding_stream,
    checkpoint="/Volumes/main/qsr_stream/landing/_checkpoints/gold_sliding",
    table="main.qsr_stream.gold_store_revenue_sliding",
    label="sliding",
    passes=5,
    sleep_s=30
)

# COMMAND ----------

# DBTITLE 1,Verify sliding results
# MAGIC %sql
# MAGIC SELECT store_id, window_start, window_end, revenue, order_count, units_sold
# MAGIC FROM main.qsr_stream.gold_store_revenue_sliding
# MAGIC where store_id = "STR-03"
# MAGIC ORDER BY window_start
# MAGIC

# COMMAND ----------

# DBTITLE 1,Report Q1 — All windows for one order
# MAGIC %sql
# MAGIC -- Report Q1: Show every window a specific order appears in
# MAGIC -- Expected count: window_length / slide = 120s / 30s = 4 windows
# MAGIC WITH order_in_sliding AS (
# MAGIC     SELECT s.window_start, s.window_end, s.store_id, s.revenue
# MAGIC     FROM main.qsr_stream.gold_store_revenue_sliding s
# MAGIC     JOIN main.qsr_stream.silver_order_lines sol
# MAGIC       ON sol.store_id = s.store_id
# MAGIC       AND sol.event_time >= s.window_start
# MAGIC       AND sol.event_time < s.window_end
# MAGIC     WHERE sol.order_id = 'ORD-20260825-000031'
# MAGIC     GROUP BY s.window_start, s.window_end, s.store_id, s.revenue
# MAGIC )
# MAGIC SELECT * FROM order_in_sliding ORDER BY window_start;

# COMMAND ----------

# DBTITLE 1,Report Q2 — Sliding vs tumbling totals
# MAGIC %sql
# MAGIC -- Report Q2: Compare sliding vs tumbling totals
# MAGIC WITH sliding_totals AS (
# MAGIC     SELECT store_id, sum(revenue) as sliding_revenue
# MAGIC     FROM main.qsr_stream.gold_store_revenue_sliding
# MAGIC     GROUP BY store_id
# MAGIC ),
# MAGIC tumbling_totals AS (
# MAGIC     SELECT store_id, sum(revenue) as tumbling_revenue
# MAGIC     FROM main.qsr_stream.gold_store_revenue_tumbling
# MAGIC     GROUP BY store_id
# MAGIC )
# MAGIC SELECT 
# MAGIC     t.store_id,
# MAGIC     t.tumbling_revenue,
# MAGIC     s.sliding_revenue,
# MAGIC     s.sliding_revenue - t.tumbling_revenue as difference
# MAGIC FROM tumbling_totals t
# MAGIC JOIN sliding_totals s ON t.store_id = s.store_id
# MAGIC ORDER BY t.store_id;

# COMMAND ----------

# DBTITLE 1,Report Q3 — Burst at tumbling boundary
# MAGIC %sql
# MAGIC -- Report Q3: Find burst straddling tumbling boundary
# MAGIC SELECT store_id, window_start, window_end, revenue, order_count
# MAGIC FROM main.qsr_stream.gold_store_revenue_tumbling
# MAGIC WHERE order_count > 5
# MAGIC ORDER BY window_start
# MAGIC LIMIT 10;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- finding burst candidate
# MAGIC WITH minute_revenue AS (
# MAGIC     SELECT
# MAGIC         date_trunc('minute', event_time) AS minute_start,
# MAGIC         SUM(line_amount) AS revenue,
# MAGIC         COUNT(DISTINCT order_id) AS orders,
# MAGIC         SUM(qty) AS units
# MAGIC     FROM main.qsr_stream.silver_order_lines
# MAGIC     GROUP BY date_trunc('minute', event_time)
# MAGIC ),
# MAGIC
# MAGIC boundary_pairs AS (
# MAGIC     SELECT
# MAGIC         minute_start,
# MAGIC         revenue AS current_minute_revenue,
# MAGIC         orders AS current_minute_orders,
# MAGIC         LAG(revenue) OVER (ORDER BY minute_start) AS previous_minute_revenue,
# MAGIC         LAG(orders) OVER (ORDER BY minute_start) AS previous_minute_orders
# MAGIC     FROM minute_revenue
# MAGIC )
# MAGIC
# MAGIC SELECT
# MAGIC     minute_start AS boundary,
# MAGIC     previous_minute_revenue,
# MAGIC     current_minute_revenue,
# MAGIC     previous_minute_orders,
# MAGIC     current_minute_orders,
# MAGIC     previous_minute_revenue + current_minute_revenue AS combined_revenue
# MAGIC FROM boundary_pairs
# MAGIC WHERE previous_minute_revenue IS NOT NULL
# MAGIC ORDER BY combined_revenue DESC
# MAGIC LIMIT 10;

# COMMAND ----------

# MAGIC %sql
# MAGIC --store with biggest activity around spanning the boundary 2:51utc
# MAGIC WITH store_minutes AS (
# MAGIC     SELECT
# MAGIC         store_id,
# MAGIC         date_trunc('minute', event_time) AS minute_start,
# MAGIC         SUM(line_amount) AS revenue,
# MAGIC         COUNT(DISTINCT order_id) AS order_count,
# MAGIC         SUM(qty) AS units_sold
# MAGIC     FROM main.qsr_stream.silver_order_lines
# MAGIC     WHERE event_time >= '2026-08-26T02:50:00Z'
# MAGIC       AND event_time <  '2026-08-26T02:52:00Z'
# MAGIC     GROUP BY
# MAGIC         store_id,
# MAGIC         date_trunc('minute', event_time)
# MAGIC )
# MAGIC
# MAGIC SELECT
# MAGIC     store_id,
# MAGIC     SUM(revenue) AS two_minute_revenue,
# MAGIC     SUM(order_count) AS two_minute_orders,
# MAGIC     SUM(units_sold) AS two_minute_units
# MAGIC FROM store_minutes
# MAGIC GROUP BY store_id
# MAGIC ORDER BY two_minute_revenue DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC --tumbling buckets for str 02
# MAGIC SELECT
# MAGIC     store_id,
# MAGIC     date_trunc('minute', event_time) AS minute_start,
# MAGIC     SUM(line_amount) AS revenue,
# MAGIC     COUNT(DISTINCT order_id) AS order_count,
# MAGIC     SUM(qty) AS units_sold
# MAGIC FROM main.qsr_stream.silver_order_lines
# MAGIC WHERE store_id = 'STR-02'
# MAGIC   AND event_time >= '2026-08-26T02:50:00Z'
# MAGIC   AND event_time <  '2026-08-26T02:52:00Z'
# MAGIC GROUP BY
# MAGIC     store_id,
# MAGIC     date_trunc('minute', event_time)
# MAGIC ORDER BY minute_start;

# COMMAND ----------

# MAGIC %sql
# MAGIC --corresponding sliding window for str-02
# MAGIC SELECT
# MAGIC     store_id,
# MAGIC     window_start,
# MAGIC     window_end,
# MAGIC     revenue,
# MAGIC     order_count,
# MAGIC     units_sold
# MAGIC FROM main.qsr_stream.gold_store_revenue_sliding
# MAGIC WHERE store_id = 'STR-02'
# MAGIC   AND window_start = '2026-08-26T02:50:00.000+00:00'
# MAGIC   AND window_end = '2026-08-26T02:52:00.000+00:00';

# COMMAND ----------

# DBTITLE 1,Imports and helpers
import time
from pyspark.sql.functions import col, explode, to_date, window, sum as _sum, count as _count, lit

# --- run_pass: single AvailableNow pass with watermark/drop metrics ---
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

# --- demo_loop: controlled iteration ---
def demo_loop(streaming_df, checkpoint, table, label, passes=10, sleep_s=15):
    for i in range(1, passes + 1):
        print(f"--- {label} pass {i}/{passes} ---")
        run_pass(streaming_df, checkpoint, table, label)
        time.sleep(sleep_s)

print("✅ Helpers defined: run_pass(), demo_loop()")

# COMMAND ----------

# DBTITLE 1,Define watermarked silver stream
# Read silver_order_lines as a stream with watermark
# Watermark is required for append-mode windows to finalize

silver_base = (spark.readStream.table("main.qsr_stream.silver_order_lines")
    .withWatermark("event_time", "2 minutes")
)

print("✅ silver_base stream defined with 2-minute watermark")

# COMMAND ----------

