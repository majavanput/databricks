# Databricks notebook source
# MAGIC %md
# MAGIC # Databricks practice: build a music-listening pipeline
# MAGIC
# MAGIC These 10 exercises use **fictional music-app events**. Together, they build a small bronze → silver → gold pipeline, then explore streaming, recovery and orchestration.
# MAGIC **Free Edition note:** use serverless compute and small datasets. In serverless notebooks, streaming queries need `.trigger(availableNow=True)`; continuously running `processingTime` triggers aren’t supported. Free Edition also has [usage limits](https://learn.microsoft.com/en-us/azure/databricks/getting-started/free-edition-limitations) and is for non-commercial use.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup: create your practice data
# MAGIC Create a Python notebook. The code below uses the catalog currently in use in your session, which is normally your workspace's default catalog.

# COMMAND ----------

from databricks.sdk.runtime import display, spark
from pyspark.sql import Window
from pyspark.sql import functions as F

catalog = spark.catalog.currentCatalog()  # The catalog currently in use in this session.
schema = "music_practice"
namespace = f"`{catalog}`.`{schema}`"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {namespace}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {namespace}.checkpoints")

bronze_table = f"{namespace}.bronze_events"
checkpoint_root = f"/Volumes/{catalog}/{schema}/checkpoints"

batch_1 = [
    ("e1", "ena",  "2026-01-01 09:00:00", "play",  "Watashi wa Ame"),
    ("e2", "ena",  "2026-01-01 09:10:00", "play",  "Lavie"),
    ("e3", "ena",  "2026-01-01 09:50:00", "pause", "Lavie"),
    ("e4", "mizuki",  "2026-01-01 09:05:00", "play",  "Kokuhaku"),
    ("e2", "ena",  "2026-01-01 09:10:00", "play",  "Lavie"),  # duplicate
    (None, "tokai teio", "2026-01-01 09:15:00", "play",  "winning the soul"),  # invalid
]

batch_2 = [
    ("e5", "ena",  "2026-01-01 09:55:00", "play", "Watashi wa Ame"),
    ("e6", "tokai teio", "2026-01-01 10:05:00", "play", "winning the soul"),
    ("e2", "ena",  "2026-01-01 09:10:00", "play", "Lavie"),  # replay
]

def make_events(rows):
    return (
        spark.createDataFrame(
            rows,
            "event_id string, listener string, event_time string, "
            "action string, song string",
        )
        .withColumn("event_time", F.to_timestamp("event_time"))
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Run this initial write only once.
# MAGIC
# MAGIC
# MAGIC Keep `batch_2` for exercise 5. Don’t rerun the initial write: the table already exists after the first run.

# COMMAND ----------

if not spark.catalog.tableExists(bronze_table):
    make_events(batch_1).write.format("delta").saveAsTable(bronze_table)

display(spark.table(bronze_table))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Explore the bronze layer
# MAGIC
# MAGIC **Practise:** Spark DataFrames, SQL and data inspection.
# MAGIC
# MAGIC 1. Inspect the schema and display the events ordered by `event_time`.
# MAGIC 2. Count all rows, rows with a missing `event_id`, and occurrences of each event ID.
# MAGIC 3. Explain why keeping the duplicate and invalid row in bronze can be useful.
# MAGIC
# MAGIC **Check:** There are **6 rows**, including **1 missing ID** and **2 rows with ID `e2`**.
# MAGIC - Raw events are ingested into bronze before downstream validation and transformation. [Medallion architecture docs](https://learn.microsoft.com/en-us/azure/databricks/lakehouse/medallion)
# MAGIC

# COMMAND ----------

bronze_df = spark.table(bronze_table)

# 1. Inspect the schema and display the events ordered by `event_time`
bronze_df.printSchema()
display(bronze_df.orderBy("event_time"))

# 2. Count all rows, rows with a missing `event_id`, and occurrences of each event ID
display(bronze_df.count())
display(bronze_df.filter("event_id IS NULL").count())
display(bronze_df.groupBy("event_id").count())

# 3. Explain why keeping the duplicate and invalid row in bronze can be useful.
# You have the original raw data. You can trace back issues and for auditing purposes, it is also useful.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Create a clean silver table
# MAGIC
# MAGIC **Practise:** Validation, deduplication and Delta tables.
# MAGIC
# MAGIC 1. Read the bronze table as a batch.
# MAGIC 2. Keep rows with a non-null `event_id`, `listener` and `event_time`.
# MAGIC 3. Deduplicate by `event_id`.
# MAGIC 4. Save the result as `silver_events` in your practice schema.
# MAGIC 5. Separately display the invalid rows so they aren’t silently forgotten.
# MAGIC
# MAGIC **Check:** Silver has **4 events**: `e1`–`e4`. There is **1 invalid source row**.
# MAGIC
# MAGIC **Think about:** `dropDuplicates(["event_id"])` is sufficient for these identical duplicates. What rule would you need if two rows with the same ID contained different values?

# COMMAND ----------

# Set up a window to rank events by event_time within each event_id
w = Window.partitionBy("event_id").orderBy(F.col("event_time").desc())

# Apply the transformations to create the silver DataFrame
bronze_df = spark.table(bronze_table)
silver_df = (
    bronze_df
    .dropna(subset=["event_id", "listener", "event_time"])
    .withColumn("rank", F.row_number().over(w))
    .filter("rank = 1")
    .drop("rank")

)

# Show invalid rows for inspection
invalid_rows = bronze_df.exceptAll(silver_df)
display(invalid_rows)

# Save the silver DataFrame as a Delta table
silver_table = f"{namespace}.silver_events"
silver_df.write.format("delta").mode("overwrite").saveAsTable(silver_table)
display(silver_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Create a gold summary
# MAGIC
# MAGIC **Practise:** Aggregation and the purpose of each data layer.
# MAGIC
# MAGIC 1. From `silver_events`, count events per listener and action.
# MAGIC 2. Save the result as `gold_listener_actions`.
# MAGIC 3. Query the table using SQL.
# MAGIC
# MAGIC **Check:** Ena has **2 plays and 1 pause**; Mizuki has **1 play**.
# MAGIC
# MAGIC **Think about:** Why is a summary useful to an analyst, but not a replacement for the individual silver events?

# COMMAND ----------

# Apply aggregation to create the gold DataFrame
silver_df = spark.table(silver_table)
gold_df = (
    silver_df.groupBy("listener", "action")
    .agg(F.count("*").alias("event_count"))
)

# Save the gold DataFrame as a Delta table
gold_table = f"{namespace}.gold_listener_actions"
gold_df.write.format("delta").mode("overwrite").saveAsTable(gold_table)
display(gold_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Process micro-batches with `foreachBatch`
# MAGIC
# MAGIC **Practise:** The core streaming pattern.
# MAGIC
# MAGIC 1. Create a **new, empty** Delta table called `silver_stream_events` with the same schema as `silver_events`.
# MAGIC 2. Read `bronze_events` using `spark.readStream.table(...)`.
# MAGIC 3. Write a function `process_batch(batch_df, batch_id)` that:
# MAGIC    - Handles an empty batch.
# MAGIC    - Filters invalid rows and deduplicates IDs **within that batch**.
# MAGIC    - Writes the result to `silver_stream_events`.
# MAGIC 4. Start the stream with `foreachBatch(process_batch)`, a dedicated checkpoint under `checkpoint_root`, and `trigger(availableNow=True)`.
# MAGIC 5. Wait for it to finish with `query.awaitTermination()`.
# MAGIC
# MAGIC **Check:** The target has **4 events**. Identify what the DataFrame and batch ID represent.
# MAGIC
# MAGIC **Important:** This first version only deduplicates within a batch. It does **not** prevent a replayed event appearing in a later batch.
# MAGIC
# MAGIC - The `bronze-to-silver pipeline` defines a function that processes a batch and updates downstream tables. [Official `foreachBatch` docs](https://learn.microsoft.com/en-us/azure/databricks/structured-streaming/foreach)

# COMMAND ----------

# Create an empty Delta table with same schema as the original silver table and a bronze stream DataFrame
silver_table_stream = f"{namespace}.silver_stream_events"
spark.sql(f"CREATE TABLE IF NOT EXISTS {silver_table_stream} LIKE {silver_table}") # LIKE copies the table definition, not the rows
bronze_df_stream = spark.readStream.table(bronze_table)

# Define the batch processing function
# batch_df: DataFrame representing the current micro-batch of data
# batch_id: Unique identifier for the current micro-batch
def process_batch(batch_df, batch_id):
    if batch_df.isEmpty():
        print(f"Batch {batch_id} is empty. Skipping.")
        return

    w = Window.partitionBy("event_id").orderBy(F.col("event_time").desc())

    silver_df_batch = (
        batch_df.dropna(subset=["event_id", "listener", "event_time"])
        .withColumn("rank", F.row_number().over(w))
        .filter("rank = 1")
        .drop("rank")
    )

    silver_df_batch.write.format("delta").mode("append").saveAsTable(silver_table_stream)

# Start the streaming query with foreachBatch
query = (
    bronze_df_stream.writeStream.foreachBatch(process_batch)
    .option("checkpointLocation", f"{checkpoint_root}/bronze_to_silver")
    .trigger(availableNow=True)
    .start()
)

# Wait for the streaming query to finish
query.awaitTermination()
display(spark.table(silver_table_stream))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Make the stream safe for repeated event IDs
# MAGIC 
# MAGIC **Practise:** Incremental processing and Delta `MERGE`.
# MAGIC 
# MAGIC  1. Change your batch function to **merge** valid, per-batch-deduplicated rows into `silver_stream_events` on `event_id`, inserting only IDs not already present.
# MAGIC  2. Append `batch_2` to bronze **once**:
# MAGIC 
# MAGIC    ```python
# MAGIC    make_events(batch_2).write.mode("append").saveAsTable(bronze_table)
# MAGIC    ```
# MAGIC 
# MAGIC  3. Run the stream again with the **same checkpoint**.
# MAGIC  4. Run it a third time without adding data.
# MAGIC 
# MAGIC **Check:** Bronze now has **9 rows**. The streaming silver table has **6 unique IDs**: `e1`–`e6`. The replay of `e2` doesn’t create another silver row; the third run adds nothing.
# MAGIC 
# MAGIC  **Think about:** Why are both the checkpoint and the merge useful? They solve different problems.
# MAGIC 
# MAGIC  [Delta merge docs](https://learn.microsoft.com/en-us/azure/databricks/delta/merge) · [Delta streaming docs](https://learn.microsoft.com/en-us/azure/databricks/structured-streaming/delta-lake)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Simulate a failure and retry
# MAGIC 
# MAGIC **Practise:** Recovery and idempotency.
# MAGIC 
# MAGIC 1. Create a separate empty target table and a **new checkpoint** for this experiment.
# MAGIC 2. In your `foreachBatch` function, merge the batch into the target, then deliberately raise an exception **after** the merge.
# MAGIC 3. Run the stream and confirm it fails.
# MAGIC 4. Remove the deliberate exception and restart with the **same checkpoint and target**.
# MAGIC 5. Check the target for duplicate event IDs.
# MAGIC 
# MAGIC  **Check:** The retry completes without duplicate IDs. Explain why a write can succeed even though the streaming batch is subsequently reported as failed.
# MAGIC 
# MAGIC  `foreachBatch` provides **at-least-once** guarantees by default; your sink logic must account for retries. Don’t suppress the deliberate exception. [Checkpoint docs](https://learn.microsoft.com/en-us/azure/databricks/structured-streaming/checkpoints)
# MAGIC 

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Explore late events and watermarks
# MAGIC **Practise:** Event time, state and late-arriving data.
# MAGIC
# MAGIC Use a **separate streaming query, checkpoint and target** for this exercise.
# MAGIC
# MAGIC 1. Read bronze as a stream and filter invalid rows.
# MAGIC 2. Apply a watermark on `event_time`, then use `dropDuplicatesWithinWatermark(["event_id"])`.
# MAGIC 3. Run with `availableNow=True`.
# MAGIC 4. Append a new event whose event time advances the stream substantially, run again, then append an older event and run again.
# MAGIC 5. Inspect the output and streaming progress. Compare the older event’s timestamp with the watermark.
# MAGIC
# MAGIC **Check:** You can explain the difference between *arrival order* and *event time*, and why data outside the watermark threshold is not guaranteed to be processed.
# MAGIC
# MAGIC **Think about:** A watermark bounds state; it is not a promise to retain every late event. [Watermark docs](https://learn.microsoft.com/en-us/azure/databricks/structured-streaming/watermarks)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. Build listening sessions
# MAGIC
# MAGIC **Practise:** Window functions and session boundaries.
# MAGIC
# MAGIC For this exercise, use a **batch read of the six unique events** from exercise 5. Define a practice session as a listener’s events separated by **no more than 30 minutes**.
# MAGIC
# MAGIC 1. Order events by listener and event time.
# MAGIC 2. Use `lag` to compare each event with the previous one.
# MAGIC 3. Start a new session when the listener changes or the gap exceeds 30 minutes.
# MAGIC 4. Produce a table with listener, session start, session end and event count.
# MAGIC
# MAGIC **Check:** Ena has **2 sessions**, Mizuki has **1**, and Tokai Teio has **1**. Ena’s second session ends at **09:55**.
# MAGIC
# MAGIC **Challenge:** Append an event for Ena at 09:30 and recompute. Does it connect her earlier sessions? What does that imply for incremental processing?
# MAGIC
# MAGIC - The project derives sessions from events and handles session continuations. Your 30-minute rule is an exercise rule. The session definition can be different depending on the needs.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 9. Add data-quality checks
# MAGIC
# MAGIC **Practise:** Operational checks rather than just transformations.
# MAGIC
# MAGIC Create a small report for bronze and your streaming silver table:
# MAGIC
# MAGIC 1. Count missing event IDs.
# MAGIC 2. Count duplicate event IDs.
# MAGIC 3. Count events per listener.
# MAGIC 4. Record the latest event time.
# MAGIC 5. Decide which checks should **fail a job** and which should be **reported for investigation**.
# MAGIC
# MAGIC **Check:** Bronze has missing and repeated IDs; your silver target should have neither. Explain why duplicates in raw input can be expected while duplicates in a deduplicated output may indicate a problem.
# MAGIC
# MAGIC - The `session and event job` runs a silver-layer data-quality report after streaming.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 10. Orchestrate and troubleshoot a job
# MAGIC
# MAGIC **Practise:** Jobs, dependencies and run history.
# MAGIC
# MAGIC 1. Split your work into notebooks or tasks: **prepare input → update silver → check quality → refresh gold**.
# MAGIC 2. Create a Lakeflow Job with those dependencies. Run it manually first.
# MAGIC 3. Introduce a deliberate failure in the quality task and run it again.
# MAGIC 4. Inspect the failed task and confirm that dependent work doesn’t proceed as if the check succeeded.
# MAGIC 5. Fix the issue, rerun, and inspect the resulting tables and run history.
# MAGIC
# MAGIC **Check:** You can point to the failed task, explain its downstream effect, and describe how you verified the successful rerun.
# MAGIC
# MAGIC - Job definitions and task dependencies are an important part of understanding how the repository runs. [Lakeflow Jobs docs](https://learn.microsoft.com/en-us/azure/databricks/jobs/)
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ### Suggested order
# MAGIC
# MAGIC Do **1–3** for the data layers, **4–7** for streaming and recovery, then **8–10** for session logic and operations. Keep separate checkpoints for different streaming queries; never share one between them.
