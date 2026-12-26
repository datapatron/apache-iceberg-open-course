# Databricks notebook source
# MAGIC %md
# MAGIC # How a read is planned
# MAGIC **Goal:** follow a query from filter to files, and measure how much work each level skips.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC The next cell starts (or reuses) the open-source Iceberg lab on this driver and points `spark` at it. The first run takes a few minutes, later runs take seconds.

# COMMAND ----------

# MAGIC %run ../../00_setup/lab_setup

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. The three levels of skipping
# MAGIC **Concept.** For `WHERE country = 'US' AND event_id = 1234` the engine narrows down in steps:
# MAGIC
# MAGIC | Step | Reads | Skips by |
# MAGIC |---|---|---|
# MAGIC | 1. Manifest list | One small file | **Partition summaries**: drop whole manifests |
# MAGIC | 2. Manifests that remain | A few Avro files | **Partition values**, then **column min and max**: drop data files |
# MAGIC | 3. Data files that remain | Parquet footers | **Row group and page statistics**, bloom filters: drop parts of files |
# MAGIC
# MAGIC Steps 1 and 2 need no directory listing and do not touch the data files.
# MAGIC
# MAGIC **What the code does.** It creates 4 countries with 5 files each. Within a country, each file holds its own range of `event_id`, so min and max values are useful.

# COMMAND ----------

fresh_namespace("scan")
spark.sql("CREATE TABLE lab.scan.events (event_id BIGINT, country STRING, payload STRING) USING iceberg PARTITIONED BY (country)")
for c_index, country in enumerate(["IN", "US", "DE", "BR"]):
    base = c_index * 100_000
    (spark.range(base, base + 50_000, 1, 5)
        .select(F.col("id").alias("event_id"), F.lit(country).alias("country"), F.expr("uuid()").alias("payload"))
        .sortWithinPartitions("event_id")
        .writeTo("lab.scan.events").option("distribution-mode", "none").append())

(spark.table("lab.scan.events.files")
    .selectExpr("partition.country", "record_count",
                "readable_metrics.event_id.lower_bound AS min_id", "readable_metrics.event_id.upper_bound AS max_id")
    .orderBy("country", "min_id").show())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Count the files each filter needs
# MAGIC **Concept.** Iceberg reports scan metrics for every query. In the Spark UI you see them on the `BatchScan` node. The lab helper `scan_report(df)` runs a query and returns the same numbers.
# MAGIC
# MAGIC **What to look for**
# MAGIC - No filter: all 20 files are read
# MAGIC - Partition filter: 3 of 4 manifests are skipped **without being opened**, and 5 files are read
# MAGIC - Partition and column filter: 1 file is read
# MAGIC - Column filter alone: also 1 file, but all 4 manifests had to be opened. The partition summary says nothing about `event_id`.
# MAGIC - Filter on `payload`: 20 files. Random strings give every file a wide range, so min and max cannot help.
# MAGIC
# MAGIC `files_skipped` counts files that were skipped inside opened manifests. Files in a skipped manifest are not counted, because Iceberg never looked at them.

# COMMAND ----------

events = spark.table("lab.scan.events")
tests = {
    "no filter":                      "true",
    "country = 'US'":                 "country = 'US'",
    "country = 'US' and one id":      "country = 'US' AND event_id = 120000",
    "one id, no partition filter":    "event_id = 120000",
    "random string column":           "payload = '5f0c'",
}
for label, condition in tests.items():
    print(f"{label:30} {scan_report(events.where(condition))}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Read the physical plan
# MAGIC **Concept.** Look at `BatchScan` in `explain()`. The `filters=` part shows what was pushed into Iceberg planning. A filter that appears only in a separate `Filter` node was not used to skip files.
# MAGIC
# MAGIC A common mistake is to wrap the column in a function that Iceberg cannot translate. In the second plan below, `filters=` holds only the null check, so every file is read.

# COMMAND ----------

events.where("event_id = 120000").explain()
events.where("abs(event_id) = 120000").explain()
print("abs(event_id):", scan_report(events.where("abs(event_id) = 120000")))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Why sorting matters more than partitioning
# MAGIC **Concept.** Min and max values help only when each file covers a **narrow range**. If the same rows are spread randomly, every file covers the full range and nothing is skipped.
# MAGIC
# MAGIC **What the code does.** It writes the same rows twice, first shuffled and then sorted, and compares the number of files read for one ID.

# COMMAND ----------

rows = events.select("event_id", "payload")
rows.repartition(10).writeTo("lab.scan.shuffled").using("iceberg").create()
rows.repartitionByRange(10, "event_id").sortWithinPartitions("event_id").writeTo("lab.scan.clustered").using("iceberg").create()

for t in ("shuffled", "clustered"):
    total = spark.table(f"lab.scan.{t}.files").count()
    hit = scan_report(spark.table(f"lab.scan.{t}").where("event_id = 120000"))["files_read"]
    print(f"{t:10} reads {hit} of {total} files")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Which columns get statistics
# MAGIC **Concept.** Iceberg collects statistics for the first **100** columns by default. (Delta collects them for the first 32.) Strings are truncated to 16 characters, to keep manifests small.
# MAGIC
# MAGIC | Property | Default | Use |
# MAGIC |---|---|---|
# MAGIC | `write.metadata.metrics.default` | `truncate(16)` | Mode for all columns: `none`, `counts`, `truncate(n)`, `full` |
# MAGIC | `write.metadata.metrics.column.<name>` | not set | Mode for one column |
# MAGIC | `write.metadata.metrics.max-inferred-column-defaults` | 100 | How many columns get the default mode |
# MAGIC
# MAGIC For a wide table, turn off statistics for long text columns that nobody filters on. This makes manifests smaller and planning faster. The setting affects new files only.

# COMMAND ----------

spark.sql("ALTER TABLE lab.scan.events SET TBLPROPERTIES ('write.metadata.metrics.column.payload' = 'none')")
spark.sql("INSERT INTO lab.scan.events VALUES (999999, 'US', 'no stats for this column')")
(spark.table("lab.scan.events.files")
    .selectExpr("record_count", "readable_metrics.payload.lower_bound AS payload_min")
    .orderBy("record_count").show(3, truncate=False))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Bloom filters for lookups on random values
# MAGIC **Concept.** Min and max fail for high-cardinality random values such as UUIDs. A **bloom filter** can answer "this value is definitely not in this row group". It is stored in the Parquet file, so the engine still opens each file. It saves reading the data, not planning the file.
# MAGIC
# MAGIC Turn it on per column. It costs write time and file size, so use it for real point-lookup columns only.

# COMMAND ----------

spark.sql("""
CREATE TABLE lab.scan.sessions (session_id STRING, user_id BIGINT) USING iceberg
TBLPROPERTIES ('write.parquet.bloom-filter-enabled.column.session_id' = 'true')
""")
spark.range(0, 20000).selectExpr("uuid() AS session_id", "id AS user_id").writeTo("lab.scan.sessions").append()
live_files("lab.scan.sessions").show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Key points
# MAGIC 1. Planning prunes in the order: manifests, data files, row groups.
# MAGIC 2. A partition filter is only one kind of pruning. Column min and max also skip files, if the data is clustered.
# MAGIC 3. Check pruning with the scan metrics (Spark UI, or `scan_report` here) and with `filters=` in the plan. Do not use `df.inputFiles()`: it returns an empty list for Iceberg tables.
# MAGIC 4. Filters pushed to Iceberg must be on plain columns or known transforms.
# MAGIC
# MAGIC **Next:** `04_metadata_tables`
