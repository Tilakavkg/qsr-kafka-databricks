# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# DBTITLE 1,Section 7: Bronze Ingestion with Auto Loader
# MAGIC %md
# MAGIC # Section 7: Bronze Ingestion with Auto Loader
# MAGIC
# MAGIC **Assignment Part 4 — 10 points**
# MAGIC
# MAGIC This notebook implements:
# MAGIC - **7.1** Setup: Reference data (stores, menu_items)
# MAGIC - **7.2** Auto Loader streams: `landing/orders` → `bronze_orders`, `landing/payments` → `bronze_payments`
# MAGIC - **7.2** Silver transformation: `bronze_orders` → `silver_order_lines` (explode items)
# MAGIC - **7.3** Serverless helper functions: `run_pass()`, `demo_loop()`
# MAGIC
# MAGIC **Path structure:**
# MAGIC - Catalog: `main`
# MAGIC - Schema: `qsr_stream`
# MAGIC - Volume: `landing`
# MAGIC - Full path: `/Volumes/main/qsr_stream/landing/`

# COMMAND ----------

# DBTITLE 1,7.1 Setup: Create schema and verify volume
# MAGIC %sql
# MAGIC -- Verify structure exists
# MAGIC SHOW SCHEMAS IN main;
# MAGIC SHOW VOLUMES IN main.qsr_stream;

# COMMAND ----------

# DBTITLE 1,Verify landing directories
# Verify subdirectories exist
for subdir in ['orders', 'payments', '_checkpoints', '_schemas']:
    path = f"/Volumes/main/qsr_stream/landing/{subdir}"
    try:
        files = dbutils.fs.ls(path)
        print(f"✅ {path} exists ({len(files)} files)")
    except Exception as e:
        print(f"❌ {path} missing - creating it")
        dbutils.fs.mkdirs(path)

# COMMAND ----------

# DBTITLE 1,7.1 Load reference data: dim_stores
# Create dim_stores from inline data
# (DBFS root is disabled on Free Edition — load from inline rows instead of CSV file)

stores_data = [
    ("STR-01", "Spice Route Andheri",    "Mumbai",     "West",  "2023-01-15"),
    ("STR-02", "Spice Route Connaught",  "Delhi",      "North", "2023-03-20"),
    ("STR-03", "Spice Route Koramangala", "Bengaluru",  "South", "2023-02-10"),
    ("STR-04", "Spice Route T-Nagar",    "Chennai",    "South", "2023-04-05"),
    ("STR-05", "Spice Route Salt Lake",  "Kolkata",    "East",  "2023-05-12"),
    ("STR-06", "Spice Route Banjara",    "Hyderabad",  "South", "2023-06-18"),
    ("STR-07", "Spice Route FC Road",    "Pune",       "West",  "2023-07-22"),
    ("STR-08", "Spice Route Satellite",  "Ahmedabad",  "West",  "2023-08-30"),
]

stores_df = spark.createDataFrame(stores_data, schema="store_id STRING, store_name STRING, city STRING, region STRING, opened_date STRING")

stores_df.write.mode("overwrite").saveAsTable("main.qsr_stream.dim_stores")
print(f"✅ Created dim_stores with {stores_df.count()} stores")
display(stores_df)

# COMMAND ----------

# DBTITLE 1,7.1 Load reference data: dim_menu_items
# Create dim_menu_items from inline data
# (DBFS root is disabled on Free Edition — load from inline rows instead of CSV file)

from decimal import Decimal

menu_data = [
    ("ITM-01", "Butter Chicken",      "Main",       Decimal("280.00"), "N"),
    ("ITM-02", "Paneer Tikka",        "Main",       Decimal("240.00"), "Y"),
    ("ITM-03", "Chicken Biryani",     "Main",       Decimal("320.00"), "N"),
    ("ITM-04", "Veg Biryani",         "Main",       Decimal("260.00"), "Y"),
    ("ITM-05", "Masala Dosa",         "Main",       Decimal("180.00"), "Y"),
    ("ITM-06", "Chicken 65",          "Starter",    Decimal("220.00"), "N"),
    ("ITM-07", "Gobi Manchurian",      "Starter",    Decimal("180.00"), "Y"),
    ("ITM-08", "Masala Chai",         "Beverage",    Decimal("40.00"), "Y"),
    ("ITM-09", "Fresh Lime Soda",    "Beverage",    Decimal("60.00"), "Y"),
    ("ITM-10", "Gulab Jamun",        "Dessert",     Decimal("90.00"), "V"),
    ("ITM-11", "Rasmalai",           "Dessert",    Decimal("120.00"), "Y"),
    ("ITM-12", "Chicken Roll",       "Main",       Decimal("185.00"), "N"),
]

menu_df = spark.createDataFrame(menu_data, schema="item_id STRING, item_name STRING, category STRING, base_price DECIMAL(10,2), is_vegetarian STRING")

menu_df.write.mode("overwrite").saveAsTable("main.qsr_stream.dim_menu_items")
print(f"✅ Created dim_menu_items with {menu_df.count()} items")
display(menu_df)

# COMMAND ----------

# DBTITLE 1,7.2 Bronze Layer: Explicit Schemas
# MAGIC %md
# MAGIC ## 7.2 Bronze Ingestion
# MAGIC
# MAGIC **Critical:** Auto Loader must use **explicit schemas**, not inference.
# MAGIC
# MAGIC Why?
# MAGIC - Schema inference is non-deterministic in a stream
# MAGIC - New files with slightly different field orders can cause failures
# MAGIC - Production pipelines require schema enforcement and validation

# COMMAND ----------

# DBTITLE 1,Define explicit schema for orders
from pyspark.sql.types import (
    StructType, StructField, StringType, TimestampType, 
    DecimalType, ArrayType, IntegerType
)

# Schema for qsr.orders topic
orders_schema = StructType([
    StructField("order_id", StringType(), False),
    StructField("store_id", StringType(), False),
    StructField("channel", StringType(), False),
    StructField("payment_method", StringType(), False),
    StructField("order_ts", StringType(), False),  # Will parse to timestamp
    StructField("currency", StringType(), False),
    StructField("order_total", DecimalType(10, 2), False),
    StructField("items", ArrayType(StructType([
        StructField("item_id", StringType(), False),
        StructField("qty", IntegerType(), False),
        StructField("unit_price", DecimalType(10, 2), False)
    ])), False)
])

print("✅ Orders schema defined")

# COMMAND ----------

# DBTITLE 1,Define explicit schema for payments
# Schema for qsr.payments topic
payments_schema = StructType([
    StructField("payment_id", StringType(), False),
    StructField("order_id", StringType(), False),
    StructField("payment_ts", StringType(), False),  # Will parse to timestamp
    StructField("status", StringType(), False),
    StructField("amount", DecimalType(10, 2), False),
    StructField("method", StringType(), False)
])

print("✅ Payments schema defined")

# COMMAND ----------

# DBTITLE 1,Auto Loader: landing/orders → bronze_orders
from pyspark.sql.functions import col, current_timestamp, to_timestamp

# Auto Loader stream for orders
orders_stream = (spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("cloudFiles.schemaLocation", "/Volumes/main/qsr_stream/landing/_schemas/orders")
    .schema(orders_schema)  # Explicit schema
    .load("/Volumes/main/qsr_stream/landing/orders/")
    .withColumn("event_time", to_timestamp(col("order_ts")))  # Parse event time
    .withColumn("ingestion_time", current_timestamp())
    .withColumn("source_file", col("_metadata.file_name"))
)

print("✅ Auto Loader stream created for orders")

# COMMAND ----------

# DBTITLE 1,Auto Loader: landing/payments → bronze_payments
# Auto Loader stream for payments
payments_stream = (spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("cloudFiles.schemaLocation", "/Volumes/main/qsr_stream/landing/_schemas/payments")
    .schema(payments_schema)  # Explicit schema
    .load("/Volumes/main/qsr_stream/landing/payments/")
    .withColumn("event_time", to_timestamp(col("payment_ts")))  # Parse event time
    .withColumn("ingestion_time", current_timestamp())
    .withColumn("source_file", col("_metadata.file_name"))
)

print("✅ Auto Loader stream created for payments")

# COMMAND ----------

# DBTITLE 1,Silver: bronze_orders → silver_order_lines (explode items)
from pyspark.sql.functions import explode, col, to_date

# Read bronze_orders as a stream
bronze_orders_stream = spark.readStream.table("main.qsr_stream.bronze_orders")

# Explode items array to one row per line item
silver_stream = (bronze_orders_stream
    .withColumn("item", explode(col("items")))
    .select(
        col("order_id"),
        col("store_id"),
        col("channel"),
        col("payment_method"),
        col("event_time"),
        to_date(col("event_time")).alias("order_date"),
        col("currency"),
        col("order_total"),
        col("item.item_id").alias("item_id"),
        col("item.qty").alias("qty"),
        col("item.unit_price").alias("unit_price"),
        (col("item.qty") * col("item.unit_price")).alias("line_amount"),
        col("ingestion_time"),
        col("source_file")
    )
)

print("✅ Silver transformation created (exploded order lines)")

# COMMAND ----------

# DBTITLE 1,7.3 Serverless Streaming Helpers
# MAGIC %md
# MAGIC ## 7.3 Serverless Trigger Constraint
# MAGIC
# MAGIC Serverless supports **only** `Trigger.AvailableNow()` — not `ProcessingTime` or `Continuous`.
# MAGIC
# MAGIC To simulate continuous processing:
# MAGIC - Re-trigger against the **same checkpoint**
# MAGIC - State and watermark **persist** in the checkpoint
# MAGIC - Each pass resumes exactly where the last stopped
# MAGIC - Watermark advances across iterations
# MAGIC
# MAGIC **These helpers are used by every remaining part.**

# COMMAND ----------

# DBTITLE 1,Helper: run_pass() - single streaming pass
import time

def run_pass(streaming_df, checkpoint, table, label, output_mode="append"):
    """
    Run a single streaming pass with Trigger.AvailableNow().
    
    Returns lastProgress dict with watermark and dropped row metrics.
    """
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

print("✅ run_pass() defined")

# COMMAND ----------

# DBTITLE 1,Helper: demo_loop() - controlled iteration
def demo_loop(streaming_df, checkpoint, table, label, passes=10, sleep_s=15):
    """
    Run multiple streaming passes with controlled timing.
    
    Use for development and watermark experiments where you need
    tight control over when each pass happens.
    
    WARNING: Keep passes bounded. Never use while True.
    """
    for i in range(1, passes + 1):
        print(f"\n--- {label} pass {i}/{passes} ---")
        run_pass(streaming_df, checkpoint, table, label)
        if i < passes:  # Don't sleep after last pass
            time.sleep(sleep_s)
    print(f"\n✅ {label} completed {passes} passes")

print("✅ demo_loop() defined")

# COMMAND ----------

# DBTITLE 1,Initial Test Runs
# MAGIC %md
# MAGIC ## Initial Test Runs
# MAGIC
# MAGIC ⚠️ **Before running these cells:**
# MAGIC 1. Make sure your `bridge_consumer.py` is NOT running yet
# MAGIC 2. We'll start with just the pipeline structure
# MAGIC 3. Once verified, start your producer + bridge on your laptop
# MAGIC
# MAGIC **Run order:**
# MAGIC 1. Start bronze_orders stream
# MAGIC 2. Start bronze_payments stream  
# MAGIC 3. Start silver_order_lines stream
# MAGIC 4. Then start producer + bridge on laptop
# MAGIC 5. Monitor with additional passes

# COMMAND ----------

# DBTITLE 1,Test: Start bronze_orders stream (1 pass)
# Single pass to initialize bronze_orders
run_pass(
    streaming_df=orders_stream,
    checkpoint="/Volumes/main/qsr_stream/landing/_checkpoints/bronze_orders",
    table="main.qsr_stream.bronze_orders",
    label="bronze_orders"
)

# COMMAND ----------

# DBTITLE 1,Test: Start bronze_payments stream (1 pass)
# Single pass to initialize bronze_payments
run_pass(
    streaming_df=payments_stream,
    checkpoint="/Volumes/main/qsr_stream/landing/_checkpoints/bronze_payments",
    table="main.qsr_stream.bronze_payments",
    label="bronze_payments"
)

# COMMAND ----------

# DBTITLE 1,Test: Start silver_order_lines stream (1 pass)
# Single pass to initialize silver_order_lines
# This will be empty until bronze_orders has data
run_pass(
    streaming_df=silver_stream,
    checkpoint="/Volumes/main/qsr_stream/landing/_checkpoints/silver_order_lines",
    table="main.qsr_stream.silver_order_lines",
    label="silver_order_lines"
)

# COMMAND ----------

# DBTITLE 1,Verify tables created
# MAGIC %sql
# MAGIC -- Check that all tables were created
# MAGIC SHOW TABLES IN main.qsr_stream;

# COMMAND ----------

# DBTITLE 1,Quick check: Row counts
# Check row counts (will be 0 initially)
print("Row counts:")
print(f"  bronze_orders:       {spark.table('main.qsr_stream.bronze_orders').count()}")
print(f"  bronze_payments:     {spark.table('main.qsr_stream.bronze_payments').count()}")
print(f"  silver_order_lines:  {spark.table('main.qsr_stream.silver_order_lines').count()}")
print("\n✅ All tables initialized")
print("\n📝 Next step: Start your producer + bridge_consumer on your laptop")

# COMMAND ----------

# DBTITLE 1,Run multiple passes to process incoming data
# Run 5 passes with 15-second intervals to process incoming files
import time

print("\n=== Running 5 passes to process incoming data ===")
print("Each pass will pick up new files from the landing folders\n")

for i in range(1, 6):
    print(f"\n--- Pass {i}/5 ---")
    
    # Bronze orders
    p1 = run_pass(
        streaming_df=orders_stream,
        checkpoint="/Volumes/main/qsr_stream/landing/_checkpoints/bronze_orders",
        table="main.qsr_stream.bronze_orders",
        label="bronze_orders"
    )
    
    # Bronze payments
    p2 = run_pass(
        streaming_df=payments_stream,
        checkpoint="/Volumes/main/qsr_stream/landing/_checkpoints/bronze_payments",
        table="main.qsr_stream.bronze_payments",
        label="bronze_payments"
    )
    
    # Silver order lines
    p3 = run_pass(
        streaming_df=silver_stream,
        checkpoint="/Volumes/main/qsr_stream/landing/_checkpoints/silver_order_lines",
        table="main.qsr_stream.silver_order_lines",
        label="silver_order_lines"
    )
    
    if i < 5:  # Don't sleep after last pass
        time.sleep(15)

print("\n✅ Completed 5 passes")
print("\nFinal counts:")
print(f"  bronze_orders:       {spark.table('main.qsr_stream.bronze_orders').count()}")
print(f"  bronze_payments:     {spark.table('main.qsr_stream.bronze_payments').count()}")
print(f"  silver_order_lines:  {spark.table('main.qsr_stream.silver_order_lines').count()}")

# COMMAND ----------

# DBTITLE 1,Next Steps
# MAGIC %md
# MAGIC ## Next Steps
# MAGIC
# MAGIC ### On Your Laptop:
# MAGIC
# MAGIC ```bash
# MAGIC # Terminal 1: Start producer
# MAGIC python producer.py --rate 2 --late-pct 5 --burst
# MAGIC
# MAGIC # Terminal 2: Start bridge consumer
# MAGIC python bridge_consumer.py --group-id qsr-bridge --batch-size 50 --flush-seconds 10
# MAGIC ```
# MAGIC
# MAGIC ### In This Notebook:
# MAGIC
# MAGIC After files start landing in the volume, run additional passes to process them:
# MAGIC
# MAGIC ```python
# MAGIC # Run 5 passes with 15-second intervals
# MAGIC demo_loop(
# MAGIC     streaming_df=orders_stream,
# MAGIC     checkpoint="/Volumes/main/qsr_stream/landing/_checkpoints/bronze_orders",
# MAGIC     table="main.qsr_stream.bronze_orders",
# MAGIC     label="bronze_orders",
# MAGIC     passes=5,
# MAGIC     sleep_s=15
# MAGIC )
# MAGIC ```
# MAGIC
# MAGIC ### Section 7.4: Scheduled Job (later)
# MAGIC
# MAGIC For unattended operation, create a scheduled Job that runs these streams every 2 minutes.
# MAGIC
# MAGIC ### Section 7.5: Report Questions
# MAGIC
# MAGIC Answer these after you have data flowing:
# MAGIC 1. Event time vs processing time
# MAGIC 2. Auto Loader checkpoint vs Kafka consumer group
# MAGIC 3. Why not infer schema in production?
# MAGIC 4. End-to-end latency measurement

# COMMAND ----------



# COMMAND ----------

# DBTITLE 1,Part 5 — Watermarking (20 points)
# MAGIC %md
# MAGIC ## Part 5 — Watermarking (20 points)
# MAGIC
# MAGIC The core of the assignment. Every task needs **evidence**, not just code.
# MAGIC
# MAGIC Late drops are **silent** — no error, no warning, the row simply never appears.
# MAGIC `numRowsDroppedByWatermark` from `run_pass()` is your only proof. Screenshot it.
# MAGIC
# MAGIC **Prerequisites:**
# MAGIC - Bronze and silver streams initialized (cells above)
# MAGIC - Producer + bridge running on your laptop
# MAGIC - `inject.py` available for deterministic experiments
# MAGIC
# MAGIC **Two stream variants defined below:**
# MAGIC 1. `silver_wm_stream` — watermarked, NO dedup (Tasks 5.1, 5.5, 5.6)
# MAGIC 2. `silver_dedup_stream` — watermarked + deduped (Tasks 5.2, 5.3, 5.4)

# COMMAND ----------

# DBTITLE 1,Define watermarked silver streams
from pyspark.sql.functions import col, explode, to_date

# --- Stream 1: Watermarked silver (NO dedup) — Tasks 5.1, 5.5, 5.6 ---
silver_wm_stream = (spark.readStream.table("main.qsr_stream.bronze_orders")
    .withColumn("item", explode(col("items")))
    .select(
        col("order_id"), col("store_id"), col("channel"), col("payment_method"),
        col("event_time"), to_date(col("event_time")).alias("order_date"),
        col("currency"), col("order_total"),
        col("item.item_id").alias("item_id"),
        col("item.qty").alias("qty"),
        col("item.unit_price").alias("unit_price"),
        (col("item.qty") * col("item.unit_price")).alias("line_amount"),
        col("ingestion_time"), col("source_file")
    )
    .withWatermark("event_time", "2 minutes")
)
print("✅ silver_wm_stream defined (watermark=2min, no dedup)")

# --- Stream 2: Watermarked + deduped silver — Tasks 5.2, 5.3, 5.4 ---
# Dedup at order level BEFORE explode so we don't lose line items
silver_dedup_stream = (spark.readStream.table("main.qsr_stream.bronze_orders")
    .withWatermark("event_time", "2 minutes")
    .dropDuplicates(["order_id"])
    .withColumn("item", explode(col("items")))
    .select(
        col("order_id"), col("store_id"), col("channel"), col("payment_method"),
        col("event_time"), to_date(col("event_time")).alias("order_date"),
        col("currency"), col("order_total"),
        col("item.item_id").alias("item_id"),
        col("item.qty").alias("qty"),
        col("item.unit_price").alias("unit_price"),
        (col("item.qty") * col("item.unit_price")).alias("line_amount"),
        col("ingestion_time"), col("source_file")
    )
)
print("✅ silver_dedup_stream defined (watermark=2min + dropDuplicates order_id)")

# COMMAND ----------

# DBTITLE 1,Task 5.1 — Establish the watermark
# MAGIC %md
# MAGIC ### Task 5.1 — Establish the watermark
# MAGIC
# MAGIC **On your laptop:**
# MAGIC ```bash
# MAGIC python producer.py --rate 2  # no anomalies, steady flow
# MAGIC ```
# MAGIC
# MAGIC **In this notebook:** Run 5 passes and observe the watermark value at each pass.
# MAGIC The watermark should advance and never move backwards.
# MAGIC
# MAGIC **Report:** the watermark value at five consecutive passes. Does it ever move backwards?
# MAGIC State the rule that guarantees your answer.

# COMMAND ----------

# DBTITLE 1,Task 5.1 — Run 5 passes and observe watermark
# Run 5 passes against the watermarked stream (no dedup)
# Producer should be running steadily with --rate 2, no anomalies

demo_loop(
    streaming_df=silver_wm_stream,
    checkpoint="/Volumes/main/qsr_stream/landing/_checkpoints/silver_wm_5_1",
    table="main.qsr_stream.silver_wm_5_1",
    label="Task5.1_watermark",
    passes=5,
    sleep_s=30
)

# COMMAND ----------

# DBTITLE 1,Task 5.1 — Check watermark and row counts
# MAGIC %sql
# MAGIC -- Check watermark progression and row counts
# MAGIC SELECT 
# MAGIC     min(event_time) as min_event_time,
# MAGIC     max(event_time) as max_event_time,
# MAGIC     count(*) as row_count,
# MAGIC     count(distinct order_id) as unique_orders
# MAGIC FROM main.qsr_stream.silver_wm_5_1;

# COMMAND ----------

# DBTITLE 1,Task 5.2 — Application-level duplicates
# MAGIC %md
# MAGIC ### Task 5.2 — Application-level duplicates
# MAGIC
# MAGIC **On your laptop:**
# MAGIC ```bash
# MAGIC python producer.py --rate 2 --dup-pct 10
# MAGIC ```
# MAGIC
# MAGIC **In this notebook:** Run passes against BOTH the watermarked stream (no dedup)
# MAGIC and the deduped stream. Compare counts.
# MAGIC
# MAGIC **Report:** counts with and without dedup over the same window. What bounds the
# MAGIC memory `dropDuplicates` uses here? What would happen if you removed the watermark?

# COMMAND ----------

# DBTITLE 1,Task 5.2 — Run dedup stream and compare
# Run 5 passes with dedup
# Producer should be running with --dup-pct 10

demo_loop(
    streaming_df=silver_dedup_stream,
    checkpoint="/Volumes/main/qsr_stream/landing/_checkpoints/silver_dedup_5_2",
    table="main.qsr_stream.silver_dedup_5_2",
    label="Task5.2_dedup",
    passes=5,
    sleep_s=30
)

# COMMAND ----------

# DBTITLE 1,Task 5.2 — Compare counts with/without dedup
# MAGIC %sql
# MAGIC -- Compare: deduped vs non-deduped counts in the overlapping time range
# MAGIC SELECT 'deduped' as stream, count(*) as rows, count(distinct order_id) as unique_orders
# MAGIC FROM main.qsr_stream.silver_dedup_5_2
# MAGIC WHERE event_time <= '2026-08-25T16:06:09.317Z'
# MAGIC UNION ALL
# MAGIC SELECT 'non-deduped', count(*), count(distinct order_id)
# MAGIC FROM main.qsr_stream.silver_wm_5_1;

# COMMAND ----------

# DBTITLE 1,Task 5.3 — Infrastructure-level duplicates
# MAGIC %md
# MAGIC ### Task 5.3 — Infrastructure-level duplicates
# MAGIC
# MAGIC **On your laptop:**
# MAGIC ```bash
# MAGIC # Step 1: Start bridge with crash flag
# MAGIC python bridge_consumer.py --group-id qsr-bridge --batch-size 50 --flush-seconds 10 --crash-after-upload
# MAGIC
# MAGIC # Step 2: After it crashes, restart WITHOUT the flag
# MAGIC python bridge_consumer.py --group-id qsr-bridge --batch-size 50 --flush-seconds 10
# MAGIC ```
# MAGIC
# MAGIC **In this notebook:** Run passes to pick up both files (original + replay).
# MAGIC
# MAGIC **Report:** show the duplicate reaching bronze. Did `dropDuplicates` catch it?
# MAGIC Are these distinguishable from `--dup-pct` ones once they reach silver?

# COMMAND ----------

# DBTITLE 1,Task 5.3 — Show crash duplicates in bronze
# MAGIC %sql
# MAGIC -- Find duplicate order_ids in bronze from bridge crash replay
# MAGIC -- Duplicates will have different source_file names
# MAGIC SELECT order_id, count(*) as occurrences, collect_set(source_file) as files
# MAGIC FROM main.qsr_stream.bronze_orders
# MAGIC GROUP BY order_id
# MAGIC HAVING count(*) > 1
# MAGIC ORDER BY occurrences DESC
# MAGIC LIMIT 20;

# COMMAND ----------

# DBTITLE 1,Task 5.3 — Check dedup caught infrastructure duplicates
# MAGIC %sql
# MAGIC -- Check if dedup caught the infrastructure duplicates
# MAGIC -- If dedup worked, each order_id appears once in silver_dedup_5_2
# MAGIC SELECT 
# MAGIC     'dedup_output' as source,
# MAGIC     count(*) as total_rows, 
# MAGIC     count(distinct order_id) as unique_orders,
# MAGIC     count(*) - count(distinct order_id) as duplicate_rows_removed
# MAGIC FROM main.qsr_stream.silver_dedup_5_2;

# COMMAND ----------

# DBTITLE 1,Task 5.4 — Duplicates outside the watermark
# MAGIC %md
# MAGIC ### Task 5.4 — Duplicates outside the watermark
# MAGIC
# MAGIC **On your laptop:**
# MAGIC ```bash
# MAGIC # Step 1: Inject one order
# MAGIC python inject.py --order-id ORD-TEST-006 --store STR-03 --ts-offset -0s
# MAGIC
# MAGIC # Step 2: Wait ~3 minutes (so watermark passes order_ts + 2 min)
# MAGIC
# MAGIC # Step 3: Re-send the identical order
# MAGIC python inject.py --order-id ORD-TEST-006 --store STR-03 --ts-offset -0s
# MAGIC ```
# MAGIC
# MAGIC **In this notebook:** Run passes between each inject to advance the watermark.
# MAGIC
# MAGIC **Report:** was it caught? Explain in terms of **dedup state expiry**, not
# MAGIC "the watermark filtered it." Those are different mechanisms.

# COMMAND ----------

# DBTITLE 1,Task 5.4 — Run passes to advance watermark
# STEP 1: Run 3 passes after FIRST inject to advance watermark past order_ts + 2min
# This allows the dedup state to expire

demo_loop(
    streaming_df=silver_dedup_stream,
    checkpoint="/Volumes/main/qsr_stream/landing/_checkpoints/silver_dedup_5_4",
    table="main.qsr_stream.silver_dedup_5_4",
    label="Task5.4_outside_wm",
    passes=5,  # Run 5 passes to ensure watermark advances past first order + 2 min
    sleep_s=30
)

# COMMAND ----------

# DBTITLE 1,Task 5.4 — Run passes after second inject (Step 2: 2 more passes)
# STEP 2: Run 2 MORE passes after SECOND inject
# By now, the dedup state has expired, so the duplicate should NOT be caught

demo_loop(
    streaming_df=silver_dedup_stream,
    checkpoint="/Volumes/main/qsr_stream/landing/_checkpoints/silver_dedup_5_4",
    table="main.qsr_stream.silver_dedup_5_4",
    label="Task5.4_outside_wm",
    passes=2,  # Run 2 more passes
    sleep_s=30
)

# COMMAND ----------

# DBTITLE 1,Task 5.4 — Check if duplicate was caught or missed
# MAGIC %sql
# MAGIC -- Check if ORD-TEST-006 appears once (caught) or twice (missed due to state expiry)
# MAGIC SELECT order_id, count(*) as occurrences, min(event_time), max(event_time)
# MAGIC FROM main.qsr_stream.silver_dedup_5_4
# MAGIC WHERE order_id = 'ORD-TEST-006'
# MAGIC GROUP BY order_id;

# COMMAND ----------

# DBTITLE 1,DIAGNOSTIC: Run single pass to check if stream processes backlog
# DIAGNOSTIC: Run ONE pass to see if streaming query picks up the 2,680 unprocessed rows
print("=== Running ONE diagnostic pass ===\n")
print(f"Before: Bronze has {spark.table('main.qsr_stream.bronze_orders').count()} rows")
print(f"Before: Silver has {spark.table('main.qsr_stream.silver_dedup_5_4').count()} rows")
print(f"Silver stopped at: {spark.sql('SELECT MAX(event_time) FROM main.qsr_stream.silver_dedup_5_4').collect()[0][0]}")
print("\nRunning silver stream...\n")

run_pass(
    streaming_df=silver_dedup_stream,
    checkpoint="/Volumes/main/qsr_stream/landing/_checkpoints/silver_dedup_5_4",
    table="main.qsr_stream.silver_dedup_5_4",
    label="diagnostic"
)

print(f"\nAfter: Silver has {spark.table('main.qsr_stream.silver_dedup_5_4').count()} rows")
print(f"After: Silver stopped at: {spark.sql('SELECT MAX(event_time) FROM main.qsr_stream.silver_dedup_5_4').collect()[0][0]}")

# COMMAND ----------

# DBTITLE 1,FIX: Delete checkpoint and restart clean
from pyspark.sql.functions import col, explode, to_date

# Step 1: Delete the stuck checkpoint
print("Deleting checkpoint...")
dbutils.fs.rm("/Volumes/main/qsr_stream/landing/_checkpoints/silver_dedup_5_4", recurse=True)
print("✅ Checkpoint deleted\n")

# Step 2: Recreate the stream definition (fresh connection to bronze)
print("Recreating silver_dedup_stream...")
silver_dedup_stream = (spark.readStream.table("main.qsr_stream.bronze_orders")
    .withWatermark("event_time", "2 minutes")
    .dropDuplicates(["order_id"])
    .withColumn("item", explode(col("items")))
    .select(
        col("order_id"), col("store_id"), col("channel"), col("payment_method"),
        col("event_time"), to_date(col("event_time")).alias("order_date"),
        col("currency"), col("order_total"),
        col("item.item_id").alias("item_id"),
        col("item.qty").alias("qty"),
        col("item.unit_price").alias("unit_price"),
        (col("item.qty") * col("item.unit_price")).alias("line_amount"),
        col("ingestion_time"), col("source_file")
    )
)
print("✅ Stream recreated\n")

# Step 3: Run ONE test pass
print("Running ONE test pass...\n")
run_pass(
    streaming_df=silver_dedup_stream,
    checkpoint="/Volumes/main/qsr_stream/landing/_checkpoints/silver_dedup_5_4",
    table="main.qsr_stream.silver_dedup_5_4",
    label="Task5.4_restart"
)

print(f"\n✅ Done! Silver now has {spark.table('main.qsr_stream.silver_dedup_5_4').count()} rows")
print(f"Latest event_time: {spark.sql('SELECT MAX(event_time) FROM main.qsr_stream.silver_dedup_5_4').collect()[0][0]}")
print("\n📝 Next: Run Cell 36 for 3-5 more passes to fully process the backlog")

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Check bronze: all unprocessed orders
# MAGIC SELECT 
# MAGIC   'bronze_unprocessed' as location,
# MAGIC   COUNT(*) as total_orders,
# MAGIC   MIN(event_time) as earliest,
# MAGIC   MAX(event_time) as latest
# MAGIC FROM main.qsr_stream.bronze_orders
# MAGIC WHERE event_time > (SELECT COALESCE(MAX(event_time), '2000-01-01') FROM main.qsr_stream.silver_dedup_5_4)
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC -- Check silver: latest watermark position
# MAGIC SELECT 
# MAGIC   'silver_processed' as location,
# MAGIC   COUNT(*) as total_orders,
# MAGIC   MIN(event_time) as earliest,
# MAGIC   MAX(event_time) as latest
# MAGIC FROM main.qsr_stream.silver_dedup_5_4;

# COMMAND ----------

# DBTITLE 1,Task 5.4 — Check if both ORD-TEST-005 orders reached bronze
# MAGIC %sql
# MAGIC -- Check if both ORD-TEST-006 injections made it to bronze
# MAGIC -- Should see 2 rows with different event_times and ingestion_times
# MAGIC SELECT order_id, event_time, ingestion_time, source_file
# MAGIC FROM main.qsr_stream.bronze_orders
# MAGIC WHERE order_id = 'ORD-TEST-006'
# MAGIC ORDER BY ingestion_time;

# COMMAND ----------

# DBTITLE 1,Task 5.4 — Run MORE passes to process second order
# Run 2-3 MORE passes to advance watermark past the second order's event_time
# The second order has event_time=02:40:14, so we need watermark > 02:42:14

demo_loop(
    streaming_df=silver_dedup_stream,
    checkpoint="/Volumes/main/qsr_stream/landing/_checkpoints/silver_dedup_5_4",
    table="main.qsr_stream.silver_dedup_5_4",
    label="Task5.4_outside_wm",
    passes=3,  # Run 3 more passes
    sleep_s=30
)

# COMMAND ----------

# DBTITLE 1,Task 5.4 — COMPLETE RESET (drop table AND checkpoint)
# Complete reset for Task 5.4 - deletes BOTH checkpoint and table
dbutils.fs.rm("/Volumes/main/qsr_stream/landing/_checkpoints/silver_dedup_5_4", recurse=True)
spark.sql("DROP TABLE IF EXISTS main.qsr_stream.silver_dedup_5_4")
print("✅ Task 5.4 completely reset - checkpoint AND table deleted")
print("\n📝 Next: Inject TWO orders within 10-15 seconds using -300s, THEN run Cell 36")

# COMMAND ----------

# DBTITLE 1,Task 5.5 — Late but inside the watermark
# MAGIC %md
# MAGIC ### Task 5.5 — Late but inside the watermark
# MAGIC
# MAGIC **On your laptop:**
# MAGIC ```bash
# MAGIC python inject.py --order-id ORD-LATE-IN --store STR-03 --ts-offset -45s
# MAGIC ```
# MAGIC With a 2-minute tolerance, a 45-second delay is inside the watermark.
# MAGIC
# MAGIC **In this notebook:** Run passes to process the late record.
# MAGIC
# MAGIC **Report:** did it reach silver? Which window did it land in?
# MAGIC Was `numRowsDroppedByWatermark` still zero?

# COMMAND ----------

# DBTITLE 1,Task 5.5 — Run passes for late-but-inside
# Run 3 passes — the -45s record should arrive inside the watermark

demo_loop(
    streaming_df=silver_wm_stream,
    checkpoint="/Volumes/main/qsr_stream/landing/_checkpoints/silver_wm_5_5",
    table="main.qsr_stream.silver_wm_5_5",
    label="Task5.5_late_inside",
    passes=3,
    sleep_s=30
)

# COMMAND ----------

# DBTITLE 1,Task 5.5 — Verify ORD-LATE-IN reached silver
# MAGIC %sql
# MAGIC -- Verify ORD-LATE-IN reached silver (should be present)
# MAGIC SELECT * FROM main.qsr_stream.silver_wm_5_5
# MAGIC WHERE order_id = 'ORD-LATE-IN';

# COMMAND ----------

# DBTITLE 1,Task 5.6 — Late and outside the watermark
# MAGIC %md
# MAGIC ### Task 5.6 — Late and outside the watermark
# MAGIC
# MAGIC **On your laptop:**
# MAGIC ```bash
# MAGIC python inject.py --order-id ORD-LATE-OUT --store STR-03 --ts-offset -25m
# MAGIC ```
# MAGIC A 25-minute delay is far outside the 2-minute watermark.
# MAGIC
# MAGIC **In this notebook:** Run passes — the record should be silently dropped.
# MAGIC
# MAGIC **Report (must be proven):**
# MAGIC - Show `numRowsDroppedByWatermark` incrementing
# MAGIC - Show a query confirming `ORD-LATE-OUT` is absent from the output
# MAGIC - The record still exists in Kafka, Volume, and bronze_orders
# MAGIC - Describe how you would recover it. Would deleting the checkpoint and
# MAGIC   reprocessing bring it back? Justify.

# COMMAND ----------

# DBTITLE 1,Task 5.6 — Run passes for late-and-outside
# Run 3 passes — the -25m record should be DROPPED by watermark
# Watch for numRowsDroppedByWatermark > 0 in the output

demo_loop(
    streaming_df=silver_dedup_stream,
    checkpoint="/Volumes/main/qsr_stream/landing/_checkpoints/silver_wm_5_6_Real",
    table="main.qsr_stream.silver_wm_5_6_Real",
    label="Task5.6_late_outside",
    passes=5,
    sleep_s=30
)

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     order_id,
# MAGIC     event_time
# MAGIC FROM main.qsr_stream.bronze_orders
# MAGIC WHERE order_id = 'ORD-LATE-REAL';

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Proof 1: ORD-LATE-OUT should be ABSENT from silver output
# MAGIC SELECT count(*) as silver_count
# MAGIC FROM main.qsr_stream.silver_wm_5_6_Real
# MAGIC WHERE order_id = 'ORD-LATE-REAL';

# COMMAND ----------

checkpoint_path = "/Volumes/main/qsr_stream/landing/_checkpoints/silver_wm_5_6_Real"

print(dbutils.fs.head(f"{checkpoint_path}/offsets/1", 5000))

# COMMAND ----------

# DBTITLE 1,Task 5.7 — Setting the threshold
# MAGIC %md
# MAGIC ### Task 5.4 — RESET: Drop table and checkpoint
# MAGIC
# MAGIC **Run this to completely reset Task 5.4:**
# MAGIC
# MAGIC You used 2 minutes because you were told to. Now argue it.
# MAGIC
# MAGIC **Report:**
# MAGIC - Delivery orders from the partner app can lag up to 8 minutes during network issues.
# MAGIC - Ops wants dashboards fresh within 1 minute.
# MAGIC - Recommend a watermark and justify it against both constraints.
# MAGIC - Your bridge adds its own delay before records ever reach Spark. Does that
# MAGIC   change your answer? Explain precisely why or why not.
# MAGIC
# MAGIC Write your analysis in REPORT.md.