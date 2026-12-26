# Databricks notebook source
# MAGIC %md
# MAGIC # Concurrent writers, conflicts and isolation
# MAGIC **Goal:** predict which concurrent writes succeed, and know what to do when one fails.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC The next cell starts (or reuses) the open-source Iceberg lab on this driver and points `spark` at it. The first run takes a few minutes, later runs take seconds.

# COMMAND ----------

# MAGIC %run ../../00_setup/lab_setup

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Optimistic concurrency
# MAGIC **Concept.** Iceberg takes no locks while a job runs. Each writer:
# MAGIC
# MAGIC 1. Reads the current metadata (its **base**).
# MAGIC 2. Does all its work: reads, computes, writes files.
# MAGIC 3. Tries to swap the catalog pointer.
# MAGIC 4. If someone else committed first, it loads the new metadata and **checks for a real conflict**.
# MAGIC    - No conflict: it writes new metadata on top and tries again. The **data files are reused**.
# MAGIC    - Conflict: the operation fails with a `ValidationException`.
# MAGIC
# MAGIC So there are two different events. A **commit retry** is cheap and normal. A **validation failure** means that the whole job must run again.
# MAGIC
# MAGIC **What the code does.** Four threads append at the same time. Appends never conflict, so all of them succeed through retries.

# COMMAND ----------

from concurrent.futures import ThreadPoolExecutor
fresh_namespace("conc")
spark.sql("CREATE TABLE lab.conc.t (id BIGINT, part INT, v STRING) USING iceberg PARTITIONED BY (part) TBLPROPERTIES ('commit.retry.num-retries' = '20')")

def append(n):
    spark.range(n * 100, n * 100 + 100, 1, 1).selectExpr("id", f"{n} AS part", "'a' AS v").writeTo("lab.conc.t").append()

with ThreadPoolExecutor(4) as pool:
    list(pool.map(append, range(4)))
print("rows:", spark.table("lab.conc.t").count(), "| snapshots:", spark.table("lab.conc.t.snapshots").count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. A real conflict
# MAGIC **Concept.** Two updates that touch the **same file** cannot both apply. The second one computed its new file from data that no longer exists. If it committed, the first update would be lost.
# MAGIC
# MAGIC **What the code does.** Four threads update different rows in the **same partition**, which is one file. In copy-on-write mode all of them want to replace that file. Usually one succeeds and the others fail. The number can vary, because it depends on timing.

# COMMAND ----------

def update_row(row_id):
    try:
        spark.sql(f"UPDATE lab.conc.t SET v = 'updated' WHERE id = {row_id}")
        return f"id {row_id}: committed"
    except Exception as e:
        reason = next((l for l in str(e).splitlines() if "onflict" in l or "issing" in l or "annot" in l), str(e).splitlines()[0])
        return f"id {row_id}: FAILED  {reason[:170]}"

with ThreadPoolExecutor(4) as pool:
    print("\n".join(pool.map(update_row, [1, 2, 3, 4])))
print("rows updated:", spark.table("lab.conc.t").where("v = 'updated'").count())

# COMMAND ----------

# MAGIC %md
# MAGIC **What to notice.** The rows were different, but the conflict is at **file** level. With merge-on-read in v2 or v3 the check is still about files: v3 allows one deletion vector per data file, so two writers that delete in the same file also conflict.
# MAGIC
# MAGIC Databricks offers row-level concurrency on managed Iceberg **v3** tables, but not on v2.
# MAGIC
# MAGIC ## 3. Different partitions do not conflict
# MAGIC **Concept.** Same test, but each update stays in its own partition and says so in its `WHERE` clause. Iceberg uses that condition to check for conflicts, so all four succeed.
# MAGIC
# MAGIC **This is the main design rule for parallel writers:** give each job its own partition, and put the partition predicate in the statement.

# COMMAND ----------

def update_partition(p):
    try:
        spark.sql(f"UPDATE lab.conc.t SET v = 'by_partition' WHERE part = {p} AND id % 100 = 7")
        return f"partition {p}: committed"
    except Exception as e:
        return f"partition {p}: FAILED {str(e).splitlines()[0][:150]}"

with ThreadPoolExecutor(4) as pool:
    print("\n".join(pool.map(update_partition, range(4))))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Isolation levels
# MAGIC **Concept.** Readers always get **snapshot isolation**: a query uses one snapshot from start to end. The level below is about **writers**. It applies to delete, update and merge:
# MAGIC
# MAGIC | Level | Fails if, since the base snapshot, another writer... | Allows |
# MAGIC |---|---|---|
# MAGIC | `serializable` (default) | changed the files this job rewrites, **or added** rows that could match this job's condition | The result equals some serial order |
# MAGIC | `snapshot` | changed the files this job rewrites | New matching rows that this job did not see |
# MAGIC
# MAGIC Properties: `write.delete.isolation-level`, `write.update.isolation-level`, `write.merge.isolation-level`.
# MAGIC
# MAGIC **What the code does.** To get the same result every time, it does not rely on timing. The DataFrame overwrite accepts `validate-from-snapshot-id`, which tells Iceberg "I read the table at this snapshot". Then another writer inserts into the same partition before the overwrite commits.

# COMMAND ----------

spark.sql("CREATE OR REPLACE TABLE lab.conc.iso (id BIGINT, part INT) USING iceberg PARTITIONED BY (part)")
spark.sql("INSERT INTO lab.conc.iso VALUES (1, 0), (2, 1)")

def overwrite_with(level):
    base = current_snapshot("lab.conc.iso")                                  # our job reads here
    spark.sql("INSERT INTO lab.conc.iso VALUES (100, 0)")                    # another writer adds a row to partition 0
    (spark.createDataFrame([(1, 0)], "id BIGINT, part INT").writeTo("lab.conc.iso")
        .option("isolation-level", level).option("validate-from-snapshot-id", str(base))
        .overwritePartitions())

expect_error(lambda: overwrite_with("serializable"))
overwrite_with("snapshot")
print("snapshot level: committed. Partition 0 now has ids", [r.id for r in spark.table("lab.conc.iso").where("part = 0").collect()],
      "-> the other writer's row 100 was silently replaced")

# COMMAND ----------

# MAGIC %md
# MAGIC **The lesson.** `snapshot` isolation allows more concurrency and can lose the effect of a concurrent insert. Relax the level only when you can explain why that is harmless, for example when the other writer inserts only new keys.
# MAGIC
# MAGIC ## 5. Compaction as a concurrent writer
# MAGIC **Concept.** Compaction rewrites files, so it can conflict with updates and deletes. The rules are friendly by design:
# MAGIC
# MAGIC - Compaction and **append**: no conflict.
# MAGIC - Compaction and an update that **replaced** the same files: the compaction fails.
# MAGIC - Compaction and new deletes for the same files: with **position** deletes or DVs it conflicts. With **equality** deletes it is safe, because the rewritten file keeps the old sequence number (`use-starting-sequence-number`, on by default), so the newer delete still applies.
# MAGIC
# MAGIC In practice, compact only partitions that are no longer changing, and set `partial-progress.enabled` so that one conflict does not lose all the work.
# MAGIC
# MAGIC ## 6. What to do when it fails
# MAGIC | Symptom | Response |
# MAGIC |---|---|
# MAGIC | `CommitFailedException`, too many retries | Many writers on one table. Raise `commit.retry.num-retries` (default 4), or commit less often. |
# MAGIC | `ValidationException` | Real conflict. Run the **whole job** again, from the read. |
# MAGIC | `CommitStateUnknownException` | The catalog did not answer. The commit may have worked. **Check the table first**, then decide. Never delete the files. |
# MAGIC
# MAGIC **What the code does.** A small wrapper that re-runs a job on conflict. The important part is that the function re-reads its input each time.

# COMMAND ----------

def run_with_retry(job, attempts=8):
    for n in range(1, attempts + 1):
        try:
            job()
            return n
        except Exception as e:
            if not re.search("ValidationException|CommitFailed|onflict|issing required files", str(e)) or n == attempts:
                raise
            time.sleep(0.3 * n)

with ThreadPoolExecutor(3) as pool:
    tries = list(pool.map(lambda i: run_with_retry(
        lambda: spark.sql(f"UPDATE lab.conc.t SET v = 'retried' WHERE id = {i}")), [10, 11, 12]))
print("attempts per job:", tries, "| rows updated:", spark.table("lab.conc.t").where("v = 'retried'").count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Compared with Delta
# MAGIC | | Delta on Databricks | Iceberg |
# MAGIC |---|---|---|
# MAGIC | Default writer isolation | `WriteSerializable` | `serializable` for delete, update and merge |
# MAGIC | Conflict unit | File, or row with row-level concurrency | File |
# MAGIC | Who arbitrates | Log file creation, or the catalog for catalog-managed tables | The catalog's compare-and-swap |
# MAGIC
# MAGIC ## Key points
# MAGIC 1. Retries are cheap because only metadata is redone. Validation failures are expensive because the job is redone.
# MAGIC 2. Appends never conflict with each other.
# MAGIC 3. Avoid conflicts by design: separate partitions, with predicates that say so.
# MAGIC
# MAGIC **Next:** `04_streaming/01_structured_streaming`
