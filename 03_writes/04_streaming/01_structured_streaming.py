# Databricks notebook source
# MAGIC %md
# MAGIC # Structured Streaming with Iceberg
# MAGIC **Goal:** write a stream into Iceberg, read a stream from it, and know the limits.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC The next cell starts (or reuses) the open-source Iceberg lab on this driver and points `spark` at it. The first run takes a few minutes, later runs take seconds.

# COMMAND ----------

# MAGIC %run ../../00_setup/lab_setup

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Write a stream
# MAGIC **Concept.** Each micro-batch is one Iceberg commit. The checkpoint stores progress, and Iceberg stores the query ID and batch ID in the snapshot summary. After a restart, Iceberg can see that a batch was already committed and skips it. This gives **exactly-once** results for appends.
# MAGIC
# MAGIC **What the code does.** It streams files from a folder with `availableNow`, which processes everything that is there and then stops. This keeps the demo short. A continuous job would use `processingTime`, and Iceberg advises an interval of at least one minute.

# COMMAND ----------

fresh_namespace("stream")
landing, checkpoint = f"{LAB_DIR}/landing", f"{LAB_DIR}/checkpoints"
for p in (landing, checkpoint):
    shutil.rmtree(p, ignore_errors=True)

def land_files(start, n_files):
    spark.range(start, start + n_files * 100, 1, n_files).selectExpr(
        "id AS event_id", "id % 3 AS device", "TIMESTAMP'2026-01-01 00:00:00' + make_dt_interval(0, 0, cast(id % 600 as int)) AS ts"
    ).write.mode("append").parquet(landing)

spark.sql("CREATE TABLE lab.stream.events (event_id BIGINT, device BIGINT, ts TIMESTAMP) USING iceberg PARTITIONED BY (days(ts))")

def run_stream():
    q = (spark.readStream.schema("event_id BIGINT, device BIGINT, ts TIMESTAMP")
        .option("maxFilesPerTrigger", 1).parquet(landing)
        .writeStream.format("iceberg").outputMode("append")
        .option("checkpointLocation", f"{checkpoint}/ingest")
        .option("fanout-enabled", "true")
        .trigger(availableNow=True)
        .toTable("lab.stream.events"))
    q.awaitTermination()

land_files(0, 3)
run_stream()
print("rows:", spark.table("lab.stream.events").count(), "| commits:", spark.table("lab.stream.events.snapshots").count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Restart safely
# MAGIC **Concept.** Running the stream again with no new files adds nothing. New files are picked up once. The last output shows the query ID and epoch that Iceberg stored in each snapshot.

# COMMAND ----------

run_stream()
print("rerun, no new files:", spark.table("lab.stream.events").count())
land_files(1000, 2)
run_stream()
print("after 2 new files  :", spark.table("lab.stream.events").count())
(spark.table("lab.stream.events.snapshots").orderBy("committed_at")
    .select("operation", F.col("summary")["spark.sql.streaming.epochId"].alias("epoch"),
            F.col("summary")["added-records"].alias("added")).show())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Read a stream from Iceberg
# MAGIC **Concept.** An Iceberg table can be a streaming source. Each micro-batch reads the files added by new **append** snapshots. Useful options:
# MAGIC
# MAGIC | Option | Meaning |
# MAGIC |---|---|
# MAGIC | `stream-from-timestamp` | Start from snapshots after this time, in milliseconds |
# MAGIC | `streaming-max-files-per-micro-batch` | Limit the batch size by files |
# MAGIC | `streaming-max-rows-per-micro-batch` | Soft limit by rows |

# COMMAND ----------

spark.sql("CREATE TABLE lab.stream.copy (event_id BIGINT, device BIGINT, ts TIMESTAMP) USING iceberg")

def run_downstream(**options):
    reader = spark.readStream.format("iceberg").option("streaming-max-files-per-micro-batch", 2)
    for k, v in options.items():
        reader = reader.option(k.replace("_", "-"), v)
    (reader.load("lab.stream.events").writeStream.format("iceberg")
        .option("checkpointLocation", f"{checkpoint}/copy").trigger(availableNow=True)
        .toTable("lab.stream.copy")).awaitTermination()

run_downstream()
print("copied rows:", spark.table("lab.stream.copy").count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. The limit: only appends
# MAGIC **Concept.** The streaming source cannot process an `overwrite` or `delete` snapshot. By default the stream **fails** when it meets one, which protects you from silent errors. You can skip them:
# MAGIC
# MAGIC - `streaming-skip-delete-snapshots = true`
# MAGIC - `streaming-skip-overwrite-snapshots = true`
# MAGIC
# MAGIC Skipping means that updates and deletes never reach the target. `replace` snapshots from compaction are ignored automatically, because they change no rows.
# MAGIC
# MAGIC If you need changes as well as inserts, use the changelog view in folder `04`, or a CDC source upstream.

# COMMAND ----------

spark.sql("UPDATE lab.stream.events SET device = 99 WHERE event_id = 5")
expect_error(run_downstream)

run_downstream(streaming_skip_overwrite_snapshots="true")
print("target still has the old value:", spark.table("lab.stream.copy").where("event_id = 5").first()["device"])

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Upserts from a stream
# MAGIC **Concept.** `append` mode cannot update rows. For upserts, use `foreachBatch` and run a `MERGE` for each micro-batch:
# MAGIC
# MAGIC ```python
# MAGIC def upsert(batch_df, batch_id):
# MAGIC     latest = (batch_df.withColumn("rn", F.row_number().over(Window.partitionBy("id").orderBy(F.desc("ts"))))
# MAGIC               .where("rn = 1").drop("rn"))
# MAGIC     latest.createOrReplaceTempView("batch")
# MAGIC     batch_df.sparkSession.sql("MERGE INTO target t USING batch s ON t.id = s.id "
# MAGIC                               "WHEN MATCHED AND s.ts > t.ts THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *")
# MAGIC
# MAGIC stream.writeStream.foreachBatch(upsert).option("checkpointLocation", ...).start()
# MAGIC ```
# MAGIC
# MAGIC Three points matter in interviews:
# MAGIC 1. **Deduplicate inside the batch**, or the merge fails when two source rows match one target row.
# MAGIC 2. **Compare timestamps** (`s.ts > t.ts`), so that late data does not overwrite newer data.
# MAGIC 3. `foreachBatch` is **at least once**. The merge makes it safe, because running it twice gives the same result.
# MAGIC
# MAGIC **What the code does.** It runs that function by hand on two batches, the second one twice, to show that a retry is harmless. (Running it through `foreachBatch` needs a matching Python version on the lab server, so the lab calls it directly.)

# COMMAND ----------

spark.sql("CREATE TABLE lab.stream.latest (id BIGINT, status STRING, ts INT) USING iceberg TBLPROPERTIES ('write.merge.mode' = 'merge-on-read')")

def upsert(batch_df, batch_id):
    latest = (batch_df.withColumn("rn", F.row_number().over(Window.partitionBy("id").orderBy(F.desc("ts"))))
              .where("rn = 1").drop("rn"))
    latest.createOrReplaceTempView("batch")
    spark.sql("MERGE INTO lab.stream.latest t USING batch s ON t.id = s.id "
              "WHEN MATCHED AND s.ts > t.ts THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *")

columns = "id BIGINT, status STRING, ts INT"
upsert(spark.createDataFrame([(1, "new", 1), (1, "paid", 3), (2, "new", 2)], columns), 0)
second = spark.createDataFrame([(1, "LATE", 2), (2, "paid", 5)], columns)
upsert(second, 1)
upsert(second, 1)                                    # a retry of the same batch
spark.table("lab.stream.latest").orderBy("id").show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Streaming needs maintenance
# MAGIC **Concept.** One commit per minute is 1,440 snapshots, and at least as many small files, per day. Plan these from the start:
# MAGIC
# MAGIC | Task | Typical schedule |
# MAGIC |---|---|
# MAGIC | Compact recent partitions | Hourly |
# MAGIC | Expire snapshots | Daily |
# MAGIC | Rewrite manifests | Daily or weekly |
# MAGIC | `write.metadata.delete-after-commit.enabled = true` | Set once. Limits old `metadata.json` files. |
# MAGIC
# MAGIC ## Compared with Delta
# MAGIC Delta streaming also stops on updates and deletes unless you set `skipChangeCommits`. Delta offers Change Data Feed as a **streaming** source of row changes. Open-source Iceberg has only the batch changelog view.
# MAGIC
# MAGIC **Next:** `04_snapshots/01_time_travel/01_time_travel_and_rollback`
