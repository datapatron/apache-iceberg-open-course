# Databricks notebook source
# MAGIC %md
# MAGIC # Capstone: a small CDC pipeline
# MAGIC **Goal:** combine the course into one pipeline: ingest changes, audit them on a branch, merge, publish, and maintain the tables.
# MAGIC
# MAGIC ```
# MAGIC change files ──> raw_changes (append only)
# MAGIC                       │  incremental read since the last processed snapshot
# MAGIC                       ▼
# MAGIC                 deduplicate, keep the newest change per key
# MAGIC                       │  MERGE into a branch
# MAGIC                       ▼
# MAGIC                 audit ──fail──> drop the branch, main is untouched
# MAGIC                       │ pass
# MAGIC                       ▼
# MAGIC                 fast-forward main ──> customers (current state)
# MAGIC ```
# MAGIC
# MAGIC **Design decisions to defend**
# MAGIC | Decision | Reason |
# MAGIC |---|---|
# MAGIC | Raw table is append-only | It can be replayed, and incremental reads work on it |
# MAGIC | `customers` uses merge-on-read, format v3 | Few changes per file, and deletion vectors keep reads bounded |
# MAGIC | `customers` is bucketed by key and sorted | Merges and lookups are by key |
# MAGIC | Merge on a branch | Bad data never reaches readers |
# MAGIC | State is stored as a snapshot property | It is committed in the same atomic step as the data |

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC The next cell starts (or reuses) the open-source Iceberg lab on this driver and points `spark` at it. The first run takes a few minutes, later runs take seconds.

# COMMAND ----------

# MAGIC %run ../../00_setup/lab_setup

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Create the tables

# COMMAND ----------

fresh_namespace("capstone")
spark.sql("""
CREATE TABLE lab.capstone.raw_changes (op STRING, id BIGINT, name STRING, email STRING, change_ts BIGINT, batch INT)
USING iceberg PARTITIONED BY (batch)""")

spark.sql("""
CREATE TABLE lab.capstone.customers (id BIGINT, name STRING, email STRING, change_ts BIGINT)
USING iceberg PARTITIONED BY (bucket(4, id))
TBLPROPERTIES ('format-version' = '3', 'write.merge.mode' = 'merge-on-read',
               'write.metadata.delete-after-commit.enabled' = 'true', 'write.metadata.previous-versions-max' = '20')""")
spark.sql("ALTER TABLE lab.capstone.customers WRITE ORDERED BY id")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Land the change data
# MAGIC **Concept.** Real CDC is messy, so this data contains three typical problems:
# MAGIC - Batch 1 has **two changes for one key**. Only the newest counts.
# MAGIC - Batch 2 has a **late** change, older than the current state. It must be ignored.
# MAGIC - Batch 3 has an **invalid** email. The audit must stop the whole batch.

# COMMAND ----------

columns = "op STRING, id BIGINT, name STRING, email STRING, change_ts BIGINT, batch INT"
batches = {
    1: [("I", 1, "Asha", "asha@x.com", 100, 1), ("I", 2, "Ben", "ben@x.com", 100, 1), ("U", 1, "Asha K", "asha@x.com", 110, 1), ("I", 3, "Chen", "chen@x.com", 105, 1)],
    2: [("U", 2, "Benjamin", "ben@x.com", 200, 2), ("U", 1, "OLD NAME", "asha@x.com", 90, 2), ("D", 3, None, None, 210, 2), ("I", 4, "Dee", "dee@x.com", 205, 2)],
    3: [("U", 4, "Dee", "not-an-email", 300, 3), ("I", 5, "Eli", "eli@x.com", 301, 3)],
}
def land(batch):
    spark.createDataFrame(batches[batch], columns).coalesce(1).writeTo("lab.capstone.raw_changes").append()
print("ready")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. The processing step
# MAGIC **Concept.** Read this function closely. It uses six ideas from the course:
# MAGIC
# MAGIC 1. **State**: the last processed raw snapshot is read from the summary of the newest `customers` snapshot that has one.
# MAGIC 2. **Incremental read**: only raw files added since then.
# MAGIC 3. **Deduplication** with a window function.
# MAGIC 4. **Merge on a branch**, with `s.change_ts > t.change_ts` to ignore late changes.
# MAGIC 5. **Audit** on the branch.
# MAGIC 6. **Publish** with a fast-forward, or discard.
# MAGIC
# MAGIC The state is written by a very small extra commit on the same branch. So the state and the data become visible **together**, when `main` moves.
# MAGIC
# MAGIC **A design weakness to notice:** a delete removes the row, and with it the `change_ts` that protects against late updates. A late update for a deleted key would insert it again. Production systems keep a soft-delete flag for some days.

# COMMAND ----------

RAW, TARGET, STATE_KEY = "lab.capstone.raw_changes", "lab.capstone.customers", "raw-snapshot-id"

def last_processed():
    on_main = spark.table(f"{TARGET}.history").where("is_current_ancestor").select("snapshot_id")
    row = (spark.table(f"{TARGET}.snapshots").join(on_main, "snapshot_id", "left_semi")
           .where(F.col("summary")[STATE_KEY].isNotNull()).orderBy(F.desc("committed_at")).first())
    return row["summary"][STATE_KEY] if row else None

def process():
    end, start = str(current_snapshot(RAW)), last_processed()
    if start == end:
        return "nothing new"

    # 1 and 2: read only new raw data
    if start:
        changes = (spark.read.format("iceberg").option("start-snapshot-id", start)
                   .option("end-snapshot-id", end).load(RAW))
    else:
        changes = spark.table(RAW)

    # 3: newest change per key
    newest = Window.partitionBy("id").orderBy(F.desc("change_ts"))
    (changes.withColumn("rn", F.row_number().over(newest)).where("rn = 1").drop("rn", "batch")
        .writeTo("lab.capstone.staged").using("iceberg").createOrReplace())

    # 4: merge on a branch
    spark.sql(f"ALTER TABLE {TARGET} CREATE OR REPLACE BRANCH audit")
    spark.sql(f"""
        MERGE INTO {TARGET}.branch_audit t USING lab.capstone.staged s ON t.id = s.id
        WHEN MATCHED AND s.op = 'D' AND s.change_ts > t.change_ts THEN DELETE
        WHEN MATCHED AND s.op <> 'D' AND s.change_ts > t.change_ts
             THEN UPDATE SET name = s.name, email = s.email, change_ts = s.change_ts
        WHEN NOT MATCHED AND s.op <> 'D' THEN INSERT (id, name, email, change_ts) VALUES (s.id, s.name, s.email, s.change_ts)""")
    (spark.table(TARGET).limit(0).writeTo(f"{TARGET}.branch_audit")
        .option(f"snapshot-property.{STATE_KEY}", end).append())

    # 5: audit
    staged = spark.sql(f"SELECT * FROM {TARGET} VERSION AS OF 'audit'")
    bad_emails = staged.where("email IS NULL OR email NOT LIKE '%_@_%'").count()
    duplicate_keys = staged.groupBy("id").count().where("count > 1").count()

    # 6: publish or discard
    ok = bad_emails == 0 and duplicate_keys == 0
    if ok:
        spark.sql(f"CALL lab.system.fast_forward('{TARGET.split('.', 1)[1]}', 'main', 'audit')")
    spark.sql(f"ALTER TABLE {TARGET} DROP BRANCH audit")
    return "published" if ok else f"rejected: {bad_emails} bad email(s), {duplicate_keys} duplicate key(s)"

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Run batches 1 and 2
# MAGIC **What to check**
# MAGIC - `Asha K`, not `Asha`: deduplication works.
# MAGIC - `OLD NAME` never appears: the late change was ignored.
# MAGIC - Chen (id 3) is gone after batch 2.
# MAGIC - A second run without new data does nothing: the pipeline is **idempotent**.

# COMMAND ----------

for b in (1, 2):
    land(b)
    print(f"batch {b}:", process())
    spark.table(TARGET).orderBy("id").show()
print("run again:", process())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Batch 3 fails the audit
# MAGIC **Concept.** `main` does not change. The state does not advance either, because it was on the dropped branch. So after the source is corrected, the next run processes batch 3 again.
# MAGIC
# MAGIC **What the code does.** It runs the bad batch, then lands a correction with a newer timestamp, and runs again.

# COMMAND ----------

land(3)
print("batch 3:", process())
print("main is unchanged:", [r["id"] for r in spark.table(TARGET).orderBy("id").collect()])

spark.createDataFrame([("U", 4, "Dee", "dee@new.com", 310, 4)], columns).writeTo(RAW).append()
print("after the correction:", process())
spark.table(TARGET).orderBy("id").show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Maintenance
# MAGIC **Concept.** The order is: compact, then manifests, then expiry. The raw table can keep a long history. The current-state table needs frequent compaction, because it is merge-on-read.
# MAGIC
# MAGIC **The dependency to remember:** the pipeline needs the last processed raw snapshot. If you expire it, the next incremental read fails. The default of 5 days means that the pipeline may stop for at most 5 days.

# COMMAND ----------

name = TARGET.split(".", 1)[1]
print("before:", scan_report(spark.table(TARGET)))
spark.sql(f"""CALL lab.system.rewrite_data_files(table => '{name}',
              options => map('min-input-files', '2', 'delete-file-threshold', '1', 'remove-dangling-deletes', 'true'))""").show()
spark.sql(f"CALL lab.system.rewrite_manifests('{name}')")
spark.sql(f"CALL lab.system.expire_snapshots(table => '{name}', retain_last => 5)")      # default: older than 5 days
print("after :", scan_report(spark.table(TARGET)))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Exercises
# MAGIC 1. Add a soft-delete flag, and show that a late update no longer brings a customer back.
# MAGIC 2. Expire the raw snapshot that `last_processed()` returns. Run the pipeline and read the error. Then design a fallback.
# MAGIC 3. Change `customers` to copy-on-write and compare `added-files-size` per batch.
# MAGIC 4. Add a column to the source. Which steps of the pipeline break, and in which order do you fix them?
# MAGIC 5. Two copies of `process()` run at the same time. Which step protects you, and what happens to the loser?
# MAGIC
# MAGIC **Next:** `10_interview_questions`
