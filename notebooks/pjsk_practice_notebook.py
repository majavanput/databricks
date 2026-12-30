# Databricks notebook source
# MAGIC %md
# MAGIC # Project Sekai: data engineering practice
# MAGIC
# MAGIC Fill in every `___`. The answers are at the very bottom.
# MAGIC The players and scores are made up; the songs and units are real.
# MAGIC
# MAGIC 1. Loops with `withColumns`
# MAGIC 2. Comparing query plans
# MAGIC 3. Joining and saving
# MAGIC 4. Job, pipeline and compute

# COMMAND ----------

from databricks.sdk.runtime import display, spark
from pyspark.sql import functions as F  # noqa: F401

schema = """player string, song string, unit_code string, difficulty string,
            perfect int, great int, good int, bad int, miss int"""

rows = [
    ("  Maja", "needLe ", "LN", "expert ", 812, 40, 3, None, 2),
    ("Maja ", "Idol Shin'eitai", " MMJ", "hard", 640, 12, None, None, None),
    ("Maja", " Ready Steady", "VBS", " master", 905, 130, 21, 6, 14),
    ("Yuki ", "needLe", "LN ", "master", 1010, 25, None, None, None),
    (" Yuki", "Kuyamu to Kaite Mirai", "N25", "expert", 980, None, None, None, None),
    ("Yuki", "Ready Steady ", "VBS", "expert", 870, 31, 2, 1, None),
    ("Sora", " Sekai wa Mada Hajimatte Sura Inai", "WxS", "hard ", 590, 44, 8, 2, 5),
    ("Sora ", "Kuyamu to Kaite Mirai ", " N25", "hard", 610, 50, 4, None, 3),
]

bronze = spark.createDataFrame(rows, schema)
display(bronze)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 1: loops with withColumns
# MAGIC
# MAGIC ### Exercise 1a: remove extra spaces
# MAGIC Trim the spaces around the text in all string columns, using a single `withColumns`.
# MAGIC `bronze.dtypes` returns a list like `[("player", "string"), ("perfect", "int")]`.

# COMMAND ----------

# MAGIC %md
# MAGIC ```python
# MAGIC cleaned = bronze.withColumns({
# MAGIC     c: ___
# MAGIC     for c, t in bronze.dtypes if ___
# MAGIC })
# MAGIC display(cleaned)
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 1b: turn missing values into 0
# MAGIC An empty `miss` means zero misses here. Replace null with 0 in the five judgement columns.

# COMMAND ----------

# MAGIC %md
# MAGIC ```python
# MAGIC judgements = ["perfect", "great", "good", "bad", "miss"]
# MAGIC
# MAGIC filled = cleaned.withColumns({
# MAGIC     ___: ___
# MAGIC     for c in judgements
# MAGIC })
# MAGIC display(filled)
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 1c: columns that depend on each other
# MAGIC First create `total` (the sum of the five judgements), then `pct_perfect`, `pct_great`, and so on.
# MAGIC
# MAGIC Think about it: why is `total` a separate step?

# COMMAND ----------

# MAGIC %md
# MAGIC ```python
# MAGIC # sum() starts at 0 and adds up the columns: 0 + perfect + great + ...
# MAGIC total = sum(F.col(c) for c in judgements)
# MAGIC
# MAGIC silver = (
# MAGIC     filled
# MAGIC     .withColumn("total", ___)
# MAGIC     .withColumns({
# MAGIC         f"pct_{c}": F.round(___, 1)
# MAGIC         for c in judgements
# MAGIC     })
# MAGIC     # Full combo: no good, bad or miss
# MAGIC     .withColumn("full_combo", ___)
# MAGIC )
# MAGIC display(silver)
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 2: comparing query plans
# MAGIC Run both cells and compare the section under `Parsed Logical Plan`.
# MAGIC How many times do you see `Project` in the first one, and how many in the second?

# COMMAND ----------

# MAGIC %md
# MAGIC ```python
# MAGIC slow = silver
# MAGIC for i in range(100):
# MAGIC     slow = slow.withColumn(f"bonus_{i}", F.col("perfect") + i)
# MAGIC slow.explain(True)
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ```python
# MAGIC fast = silver.withColumns({f"bonus_{i}": F.col("perfect") + i for i in range(100)})
# MAGIC fast.explain(True)
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 3: joining and saving
# MAGIC `units` is a tiny table. With a broadcast join, every worker gets its own copy,
# MAGIC so the large table doesn't have to be redistributed over the network (no shuffle).

# COMMAND ----------

# MAGIC %md
# MAGIC ```python
# MAGIC units = spark.createDataFrame([
# MAGIC     ("LN", "Leo/need"),
# MAGIC     ("MMJ", "MORE MORE JUMP!"),
# MAGIC     ("VBS", "Vivid BAD SQUAD"),
# MAGIC     ("WxS", "Wonderlands x Showtime"),
# MAGIC     ("N25", "25-ji, Nightcord de."),
# MAGIC ], "unit_code string, unit string")
# MAGIC
# MAGIC with_unit = silver.join(___, on="unit_code", how="left")
# MAGIC with_unit.write.mode("overwrite").saveAsTable("pjsk_silver")
# MAGIC display(spark.table("pjsk_silver"))
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 4: job, pipeline and compute
# MAGIC
# MAGIC ### Exercise 4a: a job with two tasks
# MAGIC 1. Create a new notebook called `pjsk_gold` with this cell:
# MAGIC
# MAGIC ```python
# MAGIC from pyspark.sql import functions as F
# MAGIC
# MAGIC gold = (
# MAGIC     spark.table("pjsk_silver")
# MAGIC     .groupBy("unit")
# MAGIC     .agg(
# MAGIC         F.round(F.avg("pct_perfect"), 1).alias("avg_pct_perfect"),
# MAGIC         F.sum(F.col("full_combo").cast("int")).alias("full_combos"),
# MAGIC     )
# MAGIC )
# MAGIC gold.write.mode("overwrite").saveAsTable("pjsk_gold")
# MAGIC ```
# MAGIC
# MAGIC 2. Create a job. Task `silver` = this notebook, task `gold` = the new notebook.
# MAGIC 3. Make `gold` depend on `silver` and give `silver` 1 retry.
# MAGIC 4. Run the job and check how long each task took.
# MAGIC 5. Put a deliberate typo in the source table name in `pjsk_gold`. Run the job again, fix the
# MAGIC    typo and use **Repair run**. Which task runs again?
# MAGIC
# MAGIC ### Exercise 4b (bonus): the same thing as a pipeline
# MAGIC Create a pipeline with the same catalog and schema as `pjsk_silver`, using this SQL:
# MAGIC
# MAGIC ```sql
# MAGIC CREATE OR REFRESH MATERIALIZED VIEW pjsk_gold_mv AS
# MAGIC SELECT unit, ROUND(AVG(pct_perfect), 1) AS avg_pct_perfect
# MAGIC FROM pjsk_silver
# MAGIC GROUP BY unit;
# MAGIC ```
# MAGIC
# MAGIC Compared with the notebook, what do you no longer have to handle yourself?
# MAGIC
# MAGIC ### Exercise 4c: which compute would you choose?
# MAGIC 1. Running the silver notebook every night at 03:00.
# MAGIC 2. A dashboard of full combos per unit that runs SQL queries all day.
# MAGIC 3. A nightly job that needs a special cluster setting that serverless doesn't support.

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC # Answers (no peeking!)
# MAGIC
# MAGIC **1a**
# MAGIC ```python
# MAGIC cleaned = bronze.withColumns({
# MAGIC     c: F.trim(F.col(c))
# MAGIC     for c, t in bronze.dtypes if t == "string"
# MAGIC })
# MAGIC ```
# MAGIC
# MAGIC **1b**
# MAGIC ```python
# MAGIC filled = cleaned.withColumns({
# MAGIC     c: F.coalesce(F.col(c), F.lit(0))
# MAGIC     for c in judgements
# MAGIC })
# MAGIC ```
# MAGIC
# MAGIC **1c**
# MAGIC ```python
# MAGIC silver = (
# MAGIC     filled
# MAGIC     .withColumn("total", total)
# MAGIC     .withColumns({
# MAGIC         f"pct_{c}": F.round(F.col(c) / F.col("total") * 100, 1)
# MAGIC         for c in judgements
# MAGIC     })
# MAGIC     .withColumn("full_combo", F.col("good") + F.col("bad") + F.col("miss") == 0)
# MAGIC )
# MAGIC ```
# MAGIC `total` has to exist before the percentages can use it, so it needs its own step.
# MAGIC Three calls are fine. It only becomes a problem with dozens or hundreds.
# MAGIC
# MAGIC **2** The loop adds `Project` 100 times, `withColumns` only once. The optimized plans
# MAGIC may look alike: the gain is in planning the query, not in computing the result.
# MAGIC
# MAGIC **3** `F.broadcast(units)`. Spark often does this by itself for tables this small.
# MAGIC
# MAGIC **4a** Only `gold` runs again, because `silver` had already succeeded.
# MAGIC
# MAGIC **4b** You don't write any `write` or `saveAsTable`: you describe the result and the pipeline
# MAGIC maintains the table. With more tables in it, it also works out the order.
# MAGIC
# MAGIC **4c** 1: serverless jobs. 2: serverless SQL warehouse. 3: classic jobs compute.
