# Databricks notebook source
# MAGIC %md
# MAGIC # Incremental reads and change data
# MAGIC **Goal:** process only what changed since the last run.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC The next cell starts (or reuses) the open-source Iceberg lab on this driver and points `spark` at it. The first run takes a few minutes, later runs take seconds.

# COMMAND ----------

# MAGIC %run ../../00_setup/lab_setup

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Incremental append read
# MAGIC **Concept.** Give a start snapshot (**exclusive**) and an end snapshot (inclusive), and Iceberg returns only rows from files that were **appended** in between. It reads no other files. Store the last processed snapshot ID in your job's state, and use it as the next start.
# MAGIC
# MAGIC It is available through DataFrame options only, not SQL.

# COMMAND ----------

fresh_namespace("cdc")
spark.sql("CREATE TABLE lab.cdc.orders (id BIGINT, status STRING) USING iceberg")
spark.sql("INSERT INTO lab.cdc.orders VALUES (1, 'new'), (2, 'new')")
checkpoint_id = current_snapshot("lab.cdc.orders")
spark.sql("INSERT INTO lab.cdc.orders VALUES (3, 'new')")
spark.sql("INSERT INTO lab.cdc.orders VALUES (4, 'new')")

(spark.read.format("iceberg").option("start-snapshot-id", checkpoint_id).load("lab.cdc.orders").orderBy("id").show())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. The trap: updates and deletes are not returned
# MAGIC **Concept.** This read covers `append` snapshots only. An update is an `overwrite` snapshot, so its changes are **missing without an error**. Use this method only for append-only tables.

# COMMAND ----------

before_update = current_snapshot("lab.cdc.orders")
spark.sql("UPDATE lab.cdc.orders SET status = 'paid' WHERE id = 1")
spark.sql("DELETE FROM lab.cdc.orders WHERE id = 2")
n = spark.read.format("iceberg").option("start-snapshot-id", before_update).load("lab.cdc.orders").count()
print("rows from the incremental read after one update and one delete:", n)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. The changelog view: all row changes
# MAGIC **Concept.** `create_changelog_view` compares files between snapshots and returns one row per change, with extra columns:
# MAGIC
# MAGIC | Column | Meaning |
# MAGIC |---|---|
# MAGIC | `_change_type` | `INSERT`, `DELETE`, `UPDATE_BEFORE`, `UPDATE_AFTER` |
# MAGIC | `_change_ordinal` | Order of the change |
# MAGIC | `_commit_snapshot_id` | Snapshot that made it |
# MAGIC
# MAGIC `identifier_columns` tells Iceberg which rows are "the same" row. Without it, an update appears as a delete plus an insert. This is the nearest match for Delta's Change Data Feed.

# COMMAND ----------

spark.sql("""
CALL lab.system.create_changelog_view(
    table => 'cdc.orders', changelog_view => 'orders_changes', identifier_columns => array('id'))
""").show()
spark.table("orders_changes").orderBy("_change_ordinal", "id", F.desc("_change_type")).show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Net changes over a range
# MAGIC **Concept.** A downstream sync often needs only the **final** effect of a range. `net_changes => true` removes steps that cancel out. It cannot be combined with `identifier_columns`, because it does not compute update images.
# MAGIC
# MAGIC **What the code does.** Row 9 is inserted and then deleted inside the range. The full changelog shows both events. The net changelog does not show row 9.

# COMMAND ----------

start = current_snapshot("lab.cdc.orders")
spark.sql("INSERT INTO lab.cdc.orders VALUES (9, 'temporary')")
spark.sql("DELETE FROM lab.cdc.orders WHERE id = 9")
spark.sql("UPDATE lab.cdc.orders SET status = 'shipped' WHERE id = 3")

for net in ("false", "true"):
    spark.sql(f"""CALL lab.system.create_changelog_view(table => 'cdc.orders', changelog_view => 'v_{net}',
                  options => map('start-snapshot-id', '{start}'), net_changes => {net})""")
    print("net_changes =", net)
    spark.table(f"v_{net}").select("id", "status", "_change_type").orderBy("_change_ordinal", "id").show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Apply changes to a target
# MAGIC **Concept.** The usual pattern is: read the changelog since the last snapshot, keep the last change per key, then merge into the target. `DELETE` rows delete, and all others upsert.
# MAGIC
# MAGIC **Note the staging table.** The changes are written to a small table before the merge. Using the changelog view directly as the merge source fails on Spark 4.1 with an internal planning error. A staged batch is also easier to debug and to replay.

# COMMAND ----------

spark.sql("CREATE TABLE lab.cdc.replica (id BIGINT, status STRING) USING iceberg")

def sync(start_snapshot=None):
    options = f", options => map('start-snapshot-id', '{start_snapshot}')" if start_snapshot else ""
    spark.sql(f"""CALL lab.system.create_changelog_view(table => 'cdc.orders', changelog_view => 'chg',
                  identifier_columns => array('id'){options})""")
    latest = (spark.table("chg").where("_change_type <> 'UPDATE_BEFORE'")
        .withColumn("rn", F.row_number().over(Window.partitionBy("id").orderBy(F.desc("_change_ordinal"))))
        .where("rn = 1"))
    latest.writeTo("lab.cdc.staged_changes").using("iceberg").createOrReplace()
    spark.sql("""MERGE INTO lab.cdc.replica t USING lab.cdc.staged_changes s ON t.id = s.id
                 WHEN MATCHED AND s._change_type = 'DELETE' THEN DELETE
                 WHEN MATCHED THEN UPDATE SET t.status = s.status
                 WHEN NOT MATCHED AND s._change_type <> 'DELETE' THEN INSERT (id, status) VALUES (s.id, s.status)""")
    return current_snapshot("lab.cdc.orders")

state = sync()
spark.sql("UPDATE lab.cdc.orders SET status = 'closed' WHERE id = 4")
state = sync(state)

source_rows = {tuple(r) for r in spark.table("lab.cdc.orders").collect()}
replica_rows = {tuple(r) for r in spark.table("lab.cdc.replica").collect()}
print("replica equals source:", source_rows == replica_rows, sorted(replica_rows))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. The limit you must know: delete files
# MAGIC **Concept.** The changelog scan does **not** support delete files. If any snapshot in the range wrote position deletes, equality deletes or deletion vectors, the read fails. In Iceberg 1.12 it works for **copy-on-write** changes only.
# MAGIC
# MAGIC So today, in open-source Iceberg on Spark, you choose between cheap updates (merge-on-read) and a readable changelog.
# MAGIC
# MAGIC **What the code does.** It creates a merge-on-read table and shows the error. Note that creating the view succeeds, and only the **read** fails.

# COMMAND ----------

spark.sql("""CREATE TABLE lab.cdc.mor (id BIGINT, status STRING) USING iceberg
             TBLPROPERTIES ('format-version' = '3', 'write.delete.mode' = 'merge-on-read')""")
spark.sql("INSERT INTO lab.cdc.mor SELECT /*+ COALESCE(1) */ id, 'new' FROM range(5)")
spark.sql("DELETE FROM lab.cdc.mor WHERE id = 2")
spark.sql("CALL lab.system.create_changelog_view(table => 'cdc.mor', changelog_view => 'mor_changes')")
expect_error(lambda: spark.table("mor_changes").show())

# COMMAND ----------

# MAGIC %md
# MAGIC **What to do instead**
# MAGIC - Keep the original CDC feed (Kafka, Debezium) as the source for downstream systems.
# MAGIC - With format v3, use **row lineage**: `_last_updated_sequence_number` finds inserted and updated rows, also with deletion vectors. It does not list deleted rows. Folder `06` shows it.
# MAGIC - Compare two snapshots with a join, if the table is small.
# MAGIC
# MAGIC ## 7. Expiry breaks consumers
# MAGIC **Concept.** If maintenance expires the snapshot that a consumer stored, the next incremental read fails and the consumer must reload everything. Agree on a retention longer than the longest consumer outage. Another option is a **tag per consumer**, moved after each successful run.
# MAGIC
# MAGIC ## Compared with Delta
# MAGIC | | Delta Change Data Feed | Iceberg changelog view |
# MAGIC |---|---|---|
# MAGIC | Must be enabled before | Yes, as a table property | No |
# MAGIC | Extra write cost | Yes, in some cases | No |
# MAGIC | Work at read time | Low | High: it compares files |
# MAGIC | Streaming source | Yes | No |
# MAGIC | Merge-on-read tables | Yes | Not supported in 1.12 |
# MAGIC
# MAGIC **Next:** `05_maintenance/01_compaction/01_compaction`
