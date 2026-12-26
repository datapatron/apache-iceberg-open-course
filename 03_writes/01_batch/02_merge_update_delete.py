# Databricks notebook source
# MAGIC %md
# MAGIC # Copy-on-write and merge-on-read
# MAGIC **Goal:** see what each mode writes, and choose between them with numbers.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC The next cell starts (or reuses) the open-source Iceberg lab on this driver and points `spark` at it. The first run takes a few minutes, later runs take seconds.

# COMMAND ----------

# MAGIC %run ../../00_setup/lab_setup

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Two ways to change one row
# MAGIC **Concept.** Parquet files cannot be edited. To change one row in a file with a million rows, you can:
# MAGIC
# MAGIC | | Copy-on-write (COW) | Merge-on-read (MOR) |
# MAGIC |---|---|---|
# MAGIC | On write | Rewrite the whole file without or with the changed row | Write a small **delete file** that marks the old row, plus a new file with the new version |
# MAGIC | On read | Nothing extra | Apply the deletes to the data |
# MAGIC | Good for | Read-heavy tables, large batch updates | Frequent small updates |
# MAGIC | Bad for | Frequent small updates (write amplification) | Tables that are never compacted (read cost grows) |
# MAGIC
# MAGIC You set the mode per command. In Iceberg 1.12 the default for all three is **copy-on-write**:
# MAGIC
# MAGIC `write.delete.mode`, `write.update.mode`, `write.merge.mode`
# MAGIC
# MAGIC **What the code does.** It creates two equal tables with 4 files of 50,000 rows each. The only difference is the mode.

# COMMAND ----------

fresh_namespace("rowlevel")
base = spark.range(0, 200_000, 1, 4).selectExpr("id", "uuid() AS payload", "'v1' AS version")
for name, mode in (("cow", "copy-on-write"), ("mor", "merge-on-read")):
    (base.writeTo(f"lab.rowlevel.{name}").using("iceberg").tableProperty("format-version", "2")
        .tableProperty("write.delete.mode", mode).tableProperty("write.update.mode", mode)
        .tableProperty("write.merge.mode", mode).create())
    live_files(f"lab.rowlevel.{name}").select("kind", "record_count", "file_size_in_bytes").show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Run the same merge on both
# MAGIC **Concept.** The merge touches 40 rows, spread over all 4 files, and adds 10 new rows. This is a typical CDC pattern: few rows, many files.

# COMMAND ----------

updates = spark.sql("SELECT id * 5000 AS id, 'changed' AS payload, 'v2' AS version FROM range(40) "
                    "UNION ALL SELECT 900000 + id, 'new', 'v2' FROM range(10)")
updates.createOrReplaceTempView("updates")
for name in ("cow", "mor"):
    spark.sql(f"""MERGE INTO lab.rowlevel.{name} t USING updates s ON t.id = s.id
                  WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Compare what was written
# MAGIC **Concept.** This is **write amplification**. Copy-on-write rewrote all 200,000 rows to change 40. Merge-on-read wrote only the changed rows plus delete files.

# COMMAND ----------

def last_commit(table):
    s = spark.table(f"{table}.snapshots").orderBy(F.desc("committed_at")).first()["summary"]
    keys = ("added-data-files", "deleted-data-files", "added-records", "added-delete-files", "added-position-deletes", "added-files-size")
    return {k: int(s[k]) for k in keys if k in s}

for name in ("cow", "mor"):
    print(name, last_commit(f"lab.rowlevel.{name}"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Compare what a read must do
# MAGIC **Concept.** Both tables return the same rows. The merge-on-read table has delete files to open and apply on every read, until compaction removes them.

# COMMAND ----------

for name in ("cow", "mor"):
    df = spark.table(f"lab.rowlevel.{name}")
    print(name, "rows:", df.count(), "| v2 rows:", df.where("version = 'v2'").count(), "|", scan_report(df.select("id")))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Watch the read cost grow
# MAGIC **Concept.** Each small update adds a small data file, a manifest and more deleted positions. Reads get slower little by little, and no error tells you. This is the most common way that merge-on-read goes wrong in production.
# MAGIC
# MAGIC **What the code does.** It runs five more small updates, then compacts the table. Watch `files_read` and `manifests_read` climb by one per update and drop back after compaction.
# MAGIC
# MAGIC **A detail to notice:** `delete_files` stays at 5. Current Spark writers merge new positions with the existing delete file of the same data file. In v2 that is a choice of the writer, so other engines may leave many delete files behind. In v3 it is a rule of the spec.

# COMMAND ----------

for i in range(5):
    spark.sql(f"UPDATE lab.rowlevel.mor SET version = 'v{i + 3}' WHERE id % 20000 = {i}")
    print("after update", i + 1, scan_report(spark.table("lab.rowlevel.mor").select("id")))

spark.sql("""CALL lab.system.rewrite_data_files(table => 'rowlevel.mor',
             options => map('delete-file-threshold', '1', 'remove-dangling-deletes', 'true'))""").show()
print("after compaction", scan_report(spark.table("lab.rowlevel.mor").select("id")))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Merge performance: help Iceberg find the files
# MAGIC **Concept.** A merge must first find the files that hold matching keys. Two things reduce that search:
# MAGIC
# MAGIC 1. **Add a partition or range predicate** to the `ON` clause, such as `AND t.id BETWEEN 0 AND 9`. Iceberg uses it to skip target files.
# MAGIC 2. **Keep the target clustered by the merge key**, so that min and max values are narrow.
# MAGIC
# MAGIC **What the code does.** It measures the scan of the target side for a batch that holds IDs 0 to 9, with and without the range.

# COMMAND ----------

spark.sql("SELECT id, 'x' AS payload, 'v9' AS version FROM range(10)").createOrReplaceTempView("small_batch")
base.sortWithinPartitions("id").writeTo("lab.rowlevel.clustered").using("iceberg").create()

target = spark.table("lab.rowlevel.clustered").select("id")
print("target scan, key only   :", scan_report(target))
print("target scan, key + range:", scan_report(target.where("id BETWEEN 0 AND 9")))

spark.sql("""MERGE INTO lab.rowlevel.clustered t USING small_batch s
             ON t.id = s.id AND t.id BETWEEN 0 AND 9 WHEN MATCHED THEN UPDATE SET *""")
print("merge rewrote:", last_commit("lab.rowlevel.clustered"))

# COMMAND ----------

# MAGIC %md
# MAGIC **The trap: a merge can undo your clustering.** A merge joins, and a join shuffles rows by the hash of the key. If the table has no sort order, the rewritten rows land in files with wide key ranges.
# MAGIC
# MAGIC **What the code does.** It shows the ID range per file for the `cow` table after its merge in section 2. Before that merge, each file covered 50,000 neighboring IDs. Now every file covers almost everything, so a range filter skips nothing. `ALTER TABLE ... WRITE ORDERED BY id` prevents this, because the merge then sorts its output.

# COMMAND ----------

(spark.table("lab.rowlevel.cow.files")
    .selectExpr("record_count", "readable_metrics.id.lower_bound AS min_id", "readable_metrics.id.upper_bound AS max_id").show())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. How to decide
# MAGIC | Situation | Choose |
# MAGIC |---|---|
# MAGIC | Nightly batch that changes a large part of each file | COW |
# MAGIC | CDC every few minutes, few rows per file | MOR, **with scheduled compaction** |
# MAGIC | Dashboards need the lowest latency, writes are rare | COW |
# MAGIC | Deletes for privacy requests, spread over many files | MOR, then compact and expire snapshots to remove the data physically |
# MAGIC | Nobody owns table maintenance | COW. MOR without compaction is worse than either. |
# MAGIC
# MAGIC **A question to ask first:** what share of each file changes per commit? If it is large, COW wastes little.
# MAGIC
# MAGIC ## Compared with Delta
# MAGIC Delta uses copy-on-write unless deletion vectors are on, and then it behaves like merge-on-read. The difference in Iceberg v2 is the format: **position delete files**, which are separate Parquet files with file paths and positions. Iceberg v3 replaces them with deletion vectors that are binary compatible with Delta's.
# MAGIC
# MAGIC **Next:** `02_row_level_deletes/01_delete_files_and_deletion_vectors`
