# Databricks notebook source
# MAGIC %md
# MAGIC # Compaction
# MAGIC **Goal:** merge small files and remove delete files, at the lowest cost.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC The next cell starts (or reuses) the open-source Iceberg lab on this driver and points `spark` at it. The first run takes a few minutes, later runs take seconds.

# COMMAND ----------

# MAGIC %run ../../00_setup/lab_setup

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Create the small-file problem
# MAGIC **Concept.** Small files hurt twice. Planning must read more manifest entries, and reading opens more objects. They come from frequent commits, too many partitions, or a missing shuffle before the write.
# MAGIC
# MAGIC **What the code does.** It simulates a stream: 20 commits with 2 files each. The table uses merge-on-read, so updates add delete files.

# COMMAND ----------

fresh_namespace("compact")
spark.sql("""CREATE TABLE lab.compact.clicks (id BIGINT, day INT, url STRING) USING iceberg PARTITIONED BY (day)
             TBLPROPERTIES ('write.update.mode' = 'merge-on-read', 'write.delete.mode' = 'merge-on-read', 'write.distribution-mode' = 'none')""")
for i in range(20):
    spark.range(i * 1000, i * 1000 + 1000, 1, 2).selectExpr("id", f"{i // 10} AS day", "concat('/page/', id % 50) AS url").writeTo("lab.compact.clicks").append()
spark.sql("DELETE FROM lab.compact.clicks WHERE id % 1000 = 1")

def summary(label):
    f = spark.table("lab.compact.clicks.files")
    r = f.agg(F.sum(F.when(F.col("content") == 0, 1).otherwise(0)).alias("data"),
              F.sum(F.when(F.col("content") > 0, 1).otherwise(0)).alias("deletes")).first()
    print(f"{label:28} data files={r['data']:3}  delete files={r['deletes']:3}  scan={scan_report(spark.table('lab.compact.clicks').select('id'))}")
summary("before")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Bin-packing: the default strategy
# MAGIC **Concept.** `rewrite_data_files` groups files within a partition and rewrites them close to the target size. It changes no rows, so the snapshot operation is `replace`.
# MAGIC
# MAGIC Which files are chosen?
# MAGIC
# MAGIC | Option | Default | Meaning |
# MAGIC |---|---|---|
# MAGIC | `target-file-size-bytes` | 512 MB (table property) | Desired output size |
# MAGIC | `min-file-size-bytes` | 75% of target | Smaller files are candidates |
# MAGIC | `max-file-size-bytes` | 180% of target | Larger files are candidates |
# MAGIC | `min-input-files` | 5 | A group with at least this many files is rewritten |
# MAGIC | `delete-file-threshold` | very high | Rewrite a file with at least this many delete files |
# MAGIC | `delete-ratio-threshold` | 0.3 | Rewrite a file when this share of its rows is deleted |
# MAGIC
# MAGIC **What the code does.** It compacts only `day = 0`. Always limit the range with `where` in production, normally to partitions that no longer receive writes.
# MAGIC
# MAGIC **Notice the delete files.** The table still lists 20 of them, but a scan now applies only 10. The other 10 belong to data files that were just rewritten, so they apply to nothing. These are **dangling deletes**. They cost planning time until you remove them with the option `remove-dangling-deletes = true`, or with the procedure in section 6.

# COMMAND ----------

spark.sql("CALL lab.system.rewrite_data_files(table => 'compact.clicks', where => 'day = 0')").show()
summary("after compacting day 0")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Compact again: nothing happens
# MAGIC **Concept.** Bin-packing is idempotent. The partition now has one file, which is below `min-input-files`, so there is nothing to do. This makes it safe to schedule often. `rewrite-all = true` turns the check off and rewrites everything, every time.

# COMMAND ----------

spark.sql("CALL lab.system.rewrite_data_files(table => 'compact.clicks', where => 'day = 0')").show()
spark.sql("CALL lab.system.rewrite_data_files(table => 'compact.clicks')").show()
summary("after compacting all")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Sort while you compact
# MAGIC **Concept.** If you rewrite the data anyway, you can also improve its order.
# MAGIC
# MAGIC | Strategy | Cost | Benefit |
# MAGIC |---|---|---|
# MAGIC | `binpack` | Lowest, no shuffle | Fewer files |
# MAGIC | `sort` | Shuffle and sort | Fewer files with narrow ranges |
# MAGIC | `sort` with `zorder(a, b)` | The highest | Fairly narrow ranges on several columns |
# MAGIC
# MAGIC If the table has a `WRITE ORDERED BY` order, leave `sort_order` out and the procedure uses it.

# COMMAND ----------

spark.sql("""CALL lab.system.rewrite_data_files(table => 'compact.clicks', strategy => 'sort', sort_order => 'url ASC NULLS LAST, id',
             options => map('rewrite-all', 'true'))""").show()
snapshots("lab.compact.clicks").orderBy(F.desc("committed_at")).select("operation").limit(3).show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Large tables: partial progress
# MAGIC **Concept.** By default the whole rewrite is **one** commit. On a large table that means hours of work that one conflict can throw away. With `partial-progress.enabled = true`, finished groups are committed as they complete.
# MAGIC
# MAGIC - Benefit: a conflict loses one group, not everything. Files become useful earlier.
# MAGIC - Cost: more snapshots (limited by `partial-progress.max-commits`, default 10).
# MAGIC
# MAGIC Other controls for large jobs are `max-concurrent-file-group-rewrites` (default 5), `max-file-group-size-bytes` (default 100 GB) and `rewrite-job-order`.

# COMMAND ----------

for i in range(10):
    spark.range(50_000 + i * 100, 50_000 + i * 100 + 100, 1, 1).selectExpr("id", f"{i % 2} AS day", "'/new' AS url").writeTo("lab.compact.clicks").append()
spark.sql("""CALL lab.system.rewrite_data_files(table => 'compact.clicks',
             options => map('partial-progress.enabled', 'true', 'partial-progress.max-commits', '2', 'min-input-files', '2'))""").show()
snapshots("lab.compact.clicks").orderBy(F.desc("committed_at")).select("operation").limit(3).show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Only the delete files
# MAGIC **Concept.** For v2 tables, `rewrite_position_delete_files` merges small position delete files and removes **dangling** ones, whose data files no longer exist. It does not remove the deleted rows from the data files. For that you need `rewrite_data_files`.
# MAGIC
# MAGIC In v3 there is at most one deletion vector per data file, so this procedure matters much less.

# COMMAND ----------

spark.sql("DELETE FROM lab.compact.clicks WHERE id % 1000 = 2")
spark.sql("CALL lab.system.rewrite_position_delete_files(table => 'compact.clicks', options => map('rewrite-all', 'true'))").show()
summary("after delete file rewrite")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Compaction does not free storage
# MAGIC **Concept.** The old small files still belong to older snapshots. Right after compaction the table uses **more** storage than before. Space is freed only when you expire snapshots, which is the next notebook. This surprises many teams, and interviewers like it.

# COMMAND ----------

on_disk = sum(os.path.getsize(f) for f in glob.glob(f"{table_dir('lab.compact.clicks')}/data/**/*.parquet", recursive=True))
live = spark.table("lab.compact.clicks.files").agg(F.sum("file_size_in_bytes")).first()[0]
print(f"live: {live:,} bytes | on disk: {on_disk:,} bytes")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Compared with Delta
# MAGIC `OPTIMIZE` is the same idea, and on Databricks **predictive optimization** runs it for you on managed tables, including managed Iceberg. In open-source Iceberg nothing runs by itself. You own the schedule.
# MAGIC
# MAGIC ## Key points
# MAGIC 1. Use bin-packing often, and sort compaction where queries need it.
# MAGIC 2. Limit by `where`. Turn on partial progress for large tables.
# MAGIC 3. `delete-file-threshold` and `delete-ratio-threshold` matter for merge-on-read tables.
# MAGIC 4. Compaction adds storage until snapshots expire.
# MAGIC
# MAGIC **Next:** `02_cleanup/01_expire_orphans_manifests`
