# Databricks notebook source
# MAGIC %md
# MAGIC # Table health checks
# MAGIC **Goal:** find out which tables need maintenance, from metadata alone.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC The next cell starts (or reuses) the open-source Iceberg lab on this driver and points `spark` at it. The first run takes a few minutes, later runs take seconds.

# COMMAND ----------

# MAGIC %run ../../00_setup/lab_setup

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. What to measure
# MAGIC | Signal | Metadata table | Why it matters | A starting threshold |
# MAGIC |---|---|---|---|
# MAGIC | Average data file size | `files` | Small files slow down planning and reading | Below 25% of the target size |
# MAGIC | Files per partition | `partitions` | Shows where to compact | More than 20 small files |
# MAGIC | Deleted rows as a share of all rows | `files` | Merge-on-read read cost | More than 10% |
# MAGIC | Number of snapshots | `snapshots` | Expiry is not running | More than 500 |
# MAGIC | Number of manifests | `manifests` | Planning cost | More than 100 |
# MAGIC | Forgotten references | `refs` | They block expiry | Any without retention |
# MAGIC
# MAGIC The thresholds are starting points and not official limits. Tune them to your tables.

# COMMAND ----------

fresh_namespace("health")
spark.sql("""CREATE TABLE lab.health.good (id BIGINT, day INT) USING iceberg PARTITIONED BY (day)""")
spark.range(0, 400_000, 1, 4).selectExpr("id", "cast(id % 2 as int) AS day").writeTo("lab.health.good").append()

spark.sql("""CREATE TABLE lab.health.neglected (id BIGINT, day INT) USING iceberg PARTITIONED BY (day)
             TBLPROPERTIES ('write.delete.mode' = 'merge-on-read')""")
for i in range(15):
    spark.range(i * 100, i * 100 + 100, 1, 1).selectExpr("id", "cast(id % 2 as int) AS day").writeTo("lab.health.neglected").append()
spark.sql("DELETE FROM lab.health.neglected WHERE id % 5 = 0")
spark.sql("ALTER TABLE lab.health.neglected CREATE BRANCH old_test")
print("tables ready")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. A health report for one table
# MAGIC **Concept.** The function reads metadata tables only, so it is cheap even on very large tables. It returns the numbers together with recommended actions, and you can run it for a whole namespace.
# MAGIC
# MAGIC The target size is a parameter, because the lab tables are tiny. In production, read `write.target-file-size-bytes` from the table.

# COMMAND ----------

def table_health(table, target_bytes=512 * 1024 * 1024):
    files = spark.table(f"{table}.files").agg(
        F.count(F.when(F.col("content") == 0, 1)).alias("data_files"),
        F.count(F.when(F.col("content") > 0, 1)).alias("delete_files"),
        F.avg(F.when(F.col("content") == 0, F.col("file_size_in_bytes"))).alias("avg_bytes"),
        F.sum(F.when(F.col("content") == 0, F.col("record_count"))).alias("data_rows"),
        F.coalesce(F.sum(F.when(F.col("content") == 1, F.col("record_count"))), F.lit(0)).alias("deleted_rows")).first()
    snapshot_count = spark.table(f"{table}.snapshots").count()
    manifest_count = spark.table(f"{table}.manifests").count()
    unbounded_refs = [r["name"] for r in spark.table(f"{table}.refs")
                      .where("name <> 'main' AND max_reference_age_in_ms IS NULL").collect()]

    deleted_share = files["deleted_rows"] / max(files["data_rows"] or 1, 1)
    actions = []
    if files["data_files"] > 5 and (files["avg_bytes"] or 0) < 0.25 * target_bytes:
        actions.append("compact: rewrite_data_files")
    if deleted_share > 0.10:
        actions.append("remove deletes: rewrite_data_files with delete-file-threshold")
    if snapshot_count > 500:
        actions.append("expire_snapshots")
    if manifest_count > 100:
        actions.append("rewrite_manifests")
    if unbounded_refs:
        actions.append(f"review references without retention: {unbounded_refs}")
    return (table, files["data_files"], files["delete_files"], int(files["avg_bytes"] or 0),
            round(deleted_share, 3), snapshot_count, manifest_count, "; ".join(actions) or "healthy")

schema = "table STRING, data_files INT, delete_files INT, avg_bytes BIGINT, deleted_share DOUBLE, snapshots INT, manifests INT, actions STRING"
tables = [f"lab.health.{r['tableName']}" for r in spark.sql("SHOW TABLES IN lab.health").collect()]
report = spark.createDataFrame([table_health(t, target_bytes=400_000) for t in tables], schema)
report.show(vertical=True, truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Find the partitions worth compacting
# MAGIC **Concept.** Do not compact the whole table when three partitions cause the problem. This query ranks partitions by the number of files, and you can pass the result to the `where` argument.

# COMMAND ----------

(spark.table("lab.health.neglected.files").where("content = 0")
    .groupBy("partition").agg(F.count("*").alias("files"), F.avg("file_size_in_bytes").cast("int").alias("avg_bytes"),
                              F.sum("record_count").alias("rows"))
    .where("files >= 5").orderBy(F.desc("files")).show())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Write activity over time
# MAGIC **Concept.** The snapshot summary shows the write pattern. Many commits with few rows each mean that the writer should batch more. This attacks the cause, while compaction only treats the symptom.

# COMMAND ----------

(spark.table("lab.health.neglected.snapshots")
    .select(F.date_trunc("minute", "committed_at").alias("minute"), "operation",
            F.col("summary")["added-records"].cast("long").alias("added_rows"),
            F.col("summary")["added-data-files"].cast("long").alias("added_files"))
    .groupBy("minute", "operation").agg(F.count("*").alias("commits"), F.sum("added_rows").alias("rows"), F.sum("added_files").alias("files"))
    .orderBy("minute").show(truncate=False))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. A maintenance job
# MAGIC **Concept.** Combine the report with the right order of steps from the previous notebook. In production this runs as a scheduled job with one task per table.

# COMMAND ----------

def maintain(table, target_bytes):
    name = table.split(".", 1)[1]
    actions = table_health(table, target_bytes)[-1]
    if "rewrite_data_files" in actions:
        spark.sql(f"""CALL lab.system.rewrite_data_files(table => '{name}',
                      options => map('delete-file-threshold', '1', 'remove-dangling-deletes', 'true'))""")
    if "rewrite_manifests" in actions:
        spark.sql(f"CALL lab.system.rewrite_manifests('{name}')")
    spark.sql(f"CALL lab.system.expire_snapshots(table => '{name}')")       # default: older than 5 days
    return actions

for t in tables:
    print(t, "->", maintain(t, 400_000))
spark.createDataFrame([table_health(t, 400_000) for t in tables], schema).select("table", "data_files", "delete_files", "deleted_share", "actions").show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Key points
# MAGIC 1. Metadata tables make monitoring cheap. Never scan data to check health.
# MAGIC 2. Watch the share of deleted rows on merge-on-read tables.
# MAGIC 3. The best fix for small files is fewer, larger commits. Compaction comes second.
# MAGIC
# MAGIC **Next:** `06_format_versions/01_v3/01_row_lineage_and_variant`
