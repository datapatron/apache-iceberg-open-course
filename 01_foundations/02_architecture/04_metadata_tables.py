# Databricks notebook source
# MAGIC %md
# MAGIC # Metadata tables: SQL over the table's internals
# MAGIC **Goal:** answer operational questions without opening Avro files.
# MAGIC
# MAGIC Every Iceberg table has extra read-only tables under its own name, such as `lab.ns.t.files`. Delta has no direct match. The nearest are `DESCRIBE HISTORY` and `DESCRIBE DETAIL`.
# MAGIC
# MAGIC > **On Databricks:** the public docs do not describe these tables for managed Iceberg tables. From an external Iceberg engine they work as shown here.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC The next cell starts (or reuses) the open-source Iceberg lab on this driver and points `spark` at it. The first run takes a few minutes, later runs take seconds.

# COMMAND ----------

# MAGIC %run ../../00_setup/lab_setup

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Build a table with some history

# COMMAND ----------

fresh_namespace("meta")
spark.sql("""
CREATE TABLE lab.meta.sales (id BIGINT, region STRING, amount DOUBLE) USING iceberg PARTITIONED BY (region)
TBLPROPERTIES ('write.delete.mode' = 'merge-on-read')
""")
for i, region in enumerate(["EU", "US", "EU"]):
    (spark.range(i * 100, i * 100 + 100, 1, 2)
        .selectExpr("id", f"'{region}' AS region", "id * 1.0 AS amount").writeTo("lab.meta.sales").append())
spark.sql("DELETE FROM lab.meta.sales WHERE id IN (5, 6, 120)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. `snapshots` and `history`
# MAGIC **Concept.** They look alike but answer different questions:
# MAGIC - `snapshots`: every version that still exists, on any branch, with its summary
# MAGIC - `history`: which snapshot was **current** at which time. `is_current_ancestor = false` marks work that was rolled back.

# COMMAND ----------

spark.table("lab.meta.sales.snapshots").select("committed_at", "snapshot_id", "operation", "summary").show(truncate=60)
spark.table("lab.meta.sales.history").show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. `files`, `data_files` and `delete_files`
# MAGIC **Concept.** `files` lists all live files in the current snapshot. The `content` column says what kind: 0 is data, 1 is position deletes (including deletion vectors), 2 is equality deletes.
# MAGIC
# MAGIC `readable_metrics` decodes the min and max values for you.

# COMMAND ----------

(spark.table("lab.meta.sales.files")
    .selectExpr("content", "partition.region", "record_count", "file_size_in_bytes AS bytes",
                "readable_metrics.id.lower_bound AS min_id", "readable_metrics.id.upper_bound AS max_id")
    .orderBy("content", "region", "min_id").show())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. `partitions`
# MAGIC **Concept.** One row per partition, with counts of data files and delete files. This is the fastest way to find small-file and skew problems.
# MAGIC
# MAGIC `record_count` counts rows in the data files. It does **not** subtract the deleted rows, which are listed separately.

# COMMAND ----------

(spark.table("lab.meta.sales.partitions")
    .select("partition", "record_count", "file_count", "position_delete_record_count", "position_delete_file_count")
    .show(truncate=False))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. `manifests` and `entries`
# MAGIC **Concept.** `manifests` shows the content of the manifest list. `entries` shows the raw manifest rows, with their `status` and `sequence_number`. You need `entries` when you debug **which delete applies to which file**.

# COMMAND ----------

(spark.table("lab.meta.sales.manifests")
    .select("content", "added_data_files_count", "existing_data_files_count", "added_delete_files_count", "partition_summaries")
    .show(truncate=False))
(spark.table("lab.meta.sales.entries")
    .selectExpr("status", "sequence_number", "data_file.content", "data_file.record_count")
    .orderBy("sequence_number").show())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. `refs` and `metadata_log_entries`
# MAGIC **Concept.** `refs` lists branches and tags. `metadata_log_entries` lists the metadata files that led to the current one, which helps when you must find an older `metadata.json` to recover a table.

# COMMAND ----------

spark.table("lab.meta.sales.refs").show(truncate=False)
spark.table("lab.meta.sales.metadata_log_entries").select("timestamp", "latest_snapshot_id", "latest_sequence_number").show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. The `all_` tables
# MAGIC **Concept.** `files` covers the current snapshot only. `all_data_files`, `all_files`, `all_manifests` and `all_entries` cover **every snapshot that still exists**. Use them to see how much storage old snapshots hold.
# MAGIC
# MAGIC One file can appear several times, because several snapshots refer to it. Always deduplicate by path before you add up sizes.
# MAGIC
# MAGIC **What the code does.** It deletes the whole `US` partition, which removes files from the current snapshot only. The two totals now differ, and the gap is the storage that expiring snapshots would free.

# COMMAND ----------

spark.sql("DELETE FROM lab.meta.sales WHERE region = 'US'")
live = spark.table("lab.meta.sales.files").agg(F.sum("file_size_in_bytes")).first()[0]
all_ = (spark.table("lab.meta.sales.all_files").select("file_path", "file_size_in_bytes").distinct()
        .agg(F.sum("file_size_in_bytes")).first()[0])
print(f"Live files: {live:,} bytes. Files kept by all snapshots: {all_:,} bytes.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. Hidden columns on every row
# MAGIC **Concept.** You can select `_file`, `_pos`, `_partition` and `_spec_id` from any Iceberg table. `_file` and `_pos` together identify a row, and position deletes store exactly this pair. Use them to find the file that holds a bad record.

# COMMAND ----------

(spark.table("lab.meta.sales").where("id IN (4, 7)")
    .select("id", "region", F.element_at(F.split("_file", "/"), -1).alias("file"), "_pos", "_spec_id").show(truncate=False))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Which table answers which question
# MAGIC | Question | Table |
# MAGIC |---|---|
# MAGIC | Who changed the table, and when? | `snapshots` |
# MAGIC | Was the table rolled back? | `history` |
# MAGIC | Do I have small files? | `partitions` or `files` |
# MAGIC | Are deletes piling up? | `delete_files` or `partitions` |
# MAGIC | Why is planning slow? | `manifests` |
# MAGIC | Which snapshots cannot expire, and why? | `refs` |
# MAGIC | How much storage do old snapshots use? | `all_files`, deduplicated |
# MAGIC
# MAGIC **Next:** `02_table_design/01_partitioning/01_hidden_partitioning`
