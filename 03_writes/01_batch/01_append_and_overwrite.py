# Databricks notebook source
# MAGIC %md
# MAGIC # Append, overwrite and idempotent loads
# MAGIC **Goal:** choose the right write mode, and build a batch load that is safe to run twice.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC The next cell starts (or reuses) the open-source Iceberg lab on this driver and points `spark` at it. The first run takes a few minutes, later runs take seconds.

# COMMAND ----------

# MAGIC %run ../../00_setup/lab_setup

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Three ways to replace data
# MAGIC **Concept.** "Overwrite" means different things. Pick by what you want to replace:
# MAGIC
# MAGIC | Call | Replaces | Risk |
# MAGIC |---|---|---|
# MAGIC | `overwritePartitions()` | Every partition that appears in the new data | Meaning depends on the partition spec |
# MAGIC | `overwrite(condition)` | Exactly the rows that match the condition | You must state the right condition |
# MAGIC | `createOrReplace()` | The whole table, schema and spec included. History is kept. | Drops all current rows |

# COMMAND ----------

fresh_namespace("batch")
spark.sql("CREATE TABLE lab.batch.daily_sales (sale_date DATE, store INT, amount DOUBLE) USING iceberg PARTITIONED BY (sale_date)")

def sales(rows):
    return spark.createDataFrame(rows, "sale_date STRING, store INT, amount DOUBLE").withColumn("sale_date", F.to_date("sale_date"))

sales([("2026-01-01", 1, 10.0), ("2026-01-01", 2, 20.0), ("2026-01-02", 1, 30.0)]).writeTo("lab.batch.daily_sales").append()

# Reload only 1 January. 2 January must stay.
sales([("2026-01-01", 1, 11.0)]).writeTo("lab.batch.daily_sales").overwritePartitions()
spark.table("lab.batch.daily_sales").orderBy("sale_date", "store").show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Overwrite by condition
# MAGIC **Concept.** This is the safest reload. The delete and the insert are one atomic commit, so readers never see an empty day. It is the match for Delta's `replaceWhere`.
# MAGIC
# MAGIC One difference: Delta checks that the new rows match the condition. Iceberg does not make the same promise through this API, so filter the input yourself.

# COMMAND ----------

reload = sales([("2026-01-02", 1, 31.0), ("2026-01-02", 5, 55.0)])
reload.writeTo("lab.batch.daily_sales").overwrite(F.col("sale_date") == F.lit("2026-01-02").cast("date"))
spark.table("lab.batch.daily_sales").orderBy("sale_date", "store").show()
snapshots("lab.batch.daily_sales").select("operation").show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. The SQL trap: static or dynamic
# MAGIC **Concept.** `INSERT OVERWRITE` behaves by a Spark setting, `spark.sql.sources.partitionOverwriteMode`. The default is **static**: without a `PARTITION` clause it replaces the **whole table**. With `dynamic` it replaces only the partitions in the new data.
# MAGIC
# MAGIC The same SQL can therefore destroy a table on a cluster with other settings. Prefer `writeTo`, where the method name states the intent.

# COMMAND ----------

spark.sql("INSERT OVERWRITE lab.batch.daily_sales VALUES (DATE'2026-01-03', 9, 99.0)")
print("static mode, rows left :", spark.table("lab.batch.daily_sales").count(), "(everything else was replaced)")

previous = spark.table("lab.batch.daily_sales.snapshots").orderBy(F.desc("committed_at")).collect()[1]["snapshot_id"]
spark.sql(f"CALL lab.system.rollback_to_snapshot('batch.daily_sales', {previous})")

spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
spark.sql("INSERT OVERWRITE lab.batch.daily_sales VALUES (DATE'2026-01-03', 9, 99.0)")
print("dynamic mode, rows left:", spark.table("lab.batch.daily_sales").count())
spark.conf.unset("spark.sql.sources.partitionOverwriteMode")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Make an append idempotent
# MAGIC **Concept.** An append that runs twice duplicates data. There are three standard answers:
# MAGIC
# MAGIC 1. **Overwrite by condition**, if a batch maps to a clear range.
# MAGIC 2. **Merge on a key**, if rows have one.
# MAGIC 3. **Record the batch ID in the snapshot**, and check it before writing. This works for pure append data without a key.
# MAGIC
# MAGIC **What the code does.** It shows option 3. Any write option that starts with `snapshot-property.` is stored in the snapshot summary, in the **same atomic commit** as the data. Delta's counterpart is `txnAppId` with `txnVersion`, but there Delta does the check for you.
# MAGIC
# MAGIC **Limit.** The check and the write are two steps, so this protects against retries and not against two copies running at once. The marker also disappears when the snapshot expires, so keep snapshots longer than your longest retry window.

# COMMAND ----------

def append_once(df, table, batch_id):
    done = spark.table(f"{table}.snapshots").where(F.col("summary")["batch-id"] == batch_id).count() > 0
    if done:
        print(f"{batch_id}: already loaded, skipped")
        return
    df.writeTo(table).option("snapshot-property.batch-id", batch_id).append()
    print(f"{batch_id}: loaded")

batch = sales([("2026-01-04", 1, 40.0)])
append_once(batch, "lab.batch.daily_sales", "2026-01-04-run")
append_once(batch, "lab.batch.daily_sales", "2026-01-04-run")
print("Rows for 4 January:", spark.table("lab.batch.daily_sales").where("sale_date = DATE'2026-01-04'").count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Delete whole partitions cheaply
# MAGIC **Concept.** If a `DELETE` condition covers complete files, Iceberg only removes them from metadata. No data file is read or written. This makes retention jobs on partitioned tables almost free.
# MAGIC
# MAGIC **What the code does.** It deletes one day and checks the summary: files were removed and none were added.

# COMMAND ----------

spark.sql("DELETE FROM lab.batch.daily_sales WHERE sale_date = DATE'2026-01-01'")
last = spark.table("lab.batch.daily_sales.snapshots").orderBy(F.desc("committed_at")).first()
print(last["operation"], {k: v for k, v in last["summary"].items() if k in ("added-data-files", "deleted-data-files", "deleted-records")})

# COMMAND ----------

# MAGIC %md
# MAGIC ## Key points
# MAGIC 1. Prefer `overwrite(condition)` for reloads. It does not depend on the partition spec or session settings.
# MAGIC 2. `INSERT OVERWRITE` in static mode can replace the whole table.
# MAGIC 3. Snapshot properties store your batch ID atomically with the data.
# MAGIC
# MAGIC **Next:** `02_merge_update_delete`
