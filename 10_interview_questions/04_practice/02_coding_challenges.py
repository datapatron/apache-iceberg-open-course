# Databricks notebook source
# MAGIC %md
# MAGIC # Coding challenges
# MAGIC Short hands-on tasks, as in a live interview. Each task has an **empty cell for your solution**, then a cell with one possible solution.
# MAGIC
# MAGIC **Rule:** try for 10 minutes before you look.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC The next cell starts (or reuses) the open-source Iceberg lab on this driver and points `spark` at it. The first run takes a few minutes, later runs take seconds.

# COMMAND ----------

# MAGIC %run ../../00_setup/lab_setup

# COMMAND ----------

# MAGIC %md
# MAGIC ## Prepare the data

# COMMAND ----------

fresh_namespace("ch")
spark.sql("""CREATE TABLE lab.ch.orders (order_id BIGINT, customer_id BIGINT, amount DOUBLE, status STRING, updated_at TIMESTAMP)
             USING iceberg PARTITIONED BY (days(updated_at)) TBLPROPERTIES ('write.distribution-mode' = 'none')""")
for d in range(4):
    (spark.range(d * 1000, d * 1000 + 1000, 1, 3).selectExpr(
        "id AS order_id", "id % 100 AS customer_id", "id * 1.0 AS amount", "'NEW' AS status",
        f"TIMESTAMP'2026-01-0{d + 1} 00:00:00' + make_dt_interval(0, 0, cast(id % 1000 as int)) AS updated_at")
        .writeTo("lab.ch.orders").append())
print("rows:", spark.table("lab.ch.orders").count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Challenge 1: who changed the table?
# MAGIC Write a query that returns, for each commit: the time, the operation, the added rows and the total rows after it. Use the newest first.

# COMMAND ----------

# your solution

# COMMAND ----------

# MAGIC %md
# MAGIC ### Solution 1
# MAGIC The `snapshots` table has a `summary` map. The values are strings, so cast them.

# COMMAND ----------

(spark.table("lab.ch.orders.snapshots").orderBy(F.desc("committed_at"))
    .select("committed_at", "operation",
            F.col("summary")["added-records"].cast("long").alias("added_rows"),
            F.col("summary")["total-records"].cast("long").alias("total_rows")).show(truncate=False))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Challenge 2: deduplicate and upsert
# MAGIC The batch below has duplicates and a row that is older than the table. Merge it so that only the newest version wins.

# COMMAND ----------

dirty = spark.sql("""
SELECT 1L AS order_id, 1L AS customer_id, 50.0D AS amount, 'PAID' AS status, TIMESTAMP'2026-01-05 10:00:00' AS updated_at UNION ALL
SELECT 1L, 1L, 55.0D, 'SHIPPED', TIMESTAMP'2026-01-05 12:00:00' UNION ALL
SELECT 2L, 2L, 99.0D, 'STALE',   TIMESTAMP'2025-12-01 00:00:00' UNION ALL
SELECT 9999L, 9L, 10.0D, 'NEW',  TIMESTAMP'2026-01-05 09:00:00'""")

# your solution

# COMMAND ----------

# MAGIC %md
# MAGIC ### Solution 2
# MAGIC Three points that an interviewer looks for: a window function to deduplicate, the timestamp check in the `MATCHED` branch, and what you say about cost. Here the key alone cannot prune partitions, because an order can be in any day. Say that, and propose `bucket(order_id)` if this merge runs often.

# COMMAND ----------

w = Window.partitionBy("order_id").orderBy(F.desc("updated_at"))
(dirty.withColumn("rn", F.row_number().over(w)).where("rn = 1").drop("rn").createOrReplaceTempView("clean_batch"))
spark.sql("""MERGE INTO lab.ch.orders t USING clean_batch s ON t.order_id = s.order_id
             WHEN MATCHED AND s.updated_at > t.updated_at THEN UPDATE SET *
             WHEN NOT MATCHED THEN INSERT *""")
spark.table("lab.ch.orders").where("order_id IN (1, 2, 9999)").orderBy("order_id").show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Challenge 3: what did the last commit change?
# MAGIC Show the rows that are different between the current version and the version before it. Do not use the changelog view.

# COMMAND ----------

# your solution

# COMMAND ----------

# MAGIC %md
# MAGIC ### Solution 3
# MAGIC `exceptAll` in both directions works on any table, also with delete files. It reads both versions completely, so mention that it does not scale to very large tables.

# COMMAND ----------

old_id = spark.table("lab.ch.orders.snapshots").orderBy(F.desc("committed_at")).first()["parent_id"]
now, old = spark.table("lab.ch.orders"), spark.read.option("versionAsOf", old_id).table("lab.ch.orders")
(old.exceptAll(now).withColumn("change", F.lit("removed"))
    .unionByName(now.exceptAll(old).withColumn("change", F.lit("added"))).orderBy("order_id", F.desc("change")).show())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Challenge 4: find the partitions that need compaction
# MAGIC List partitions with more than 2 data files, with the number of files and the average size. Then compact **only one** of them.

# COMMAND ----------

# your solution

# COMMAND ----------

# MAGIC %md
# MAGIC ### Solution 4
# MAGIC Filter `content = 0`, so that delete files are not counted. The `where` argument of the procedure uses table columns, not partition fields.

# COMMAND ----------

(spark.table("lab.ch.orders.files").where("content = 0").groupBy("partition")
    .agg(F.count("*").alias("files"), F.avg("file_size_in_bytes").cast("int").alias("avg_bytes")).where("files > 2").orderBy("partition").show())
spark.sql("""CALL lab.system.rewrite_data_files(table => 'ch.orders',
             where => 'updated_at >= "2026-01-02" AND updated_at < "2026-01-03"', options => map('min-input-files', '2'))""").show()

# COMMAND ----------

# MAGIC %md
# MAGIC The cause is visible in the table properties: `write.distribution-mode = none`. Each of the 3 tasks wrote its own file. Name the cause as well as the fix.
# MAGIC
# MAGIC ## Challenge 5: safe publish
# MAGIC Load a batch so that readers never see it if any `amount` is negative. Test it with a bad batch.

# COMMAND ----------

# your solution

# COMMAND ----------

# MAGIC %md
# MAGIC ### Solution 5
# MAGIC Branch, check, fast-forward or drop. Drop the branch in every case, or it blocks expiry.

# COMMAND ----------

def publish(df):
    spark.sql("ALTER TABLE lab.ch.orders CREATE OR REPLACE BRANCH candidate")
    df.writeTo("lab.ch.orders.branch_candidate").append()
    bad = spark.sql("SELECT * FROM lab.ch.orders VERSION AS OF 'candidate'").where("amount < 0").count()
    if bad == 0:
        spark.sql("CALL lab.system.fast_forward('ch.orders', 'main', 'candidate')")
    spark.sql("ALTER TABLE lab.ch.orders DROP BRANCH candidate")
    return "published" if bad == 0 else f"rejected ({bad} bad rows)"

row = "SELECT {id}L AS order_id, 1L AS customer_id, {amount}D AS amount, 'NEW' AS status, TIMESTAMP'2026-01-06 00:00:00' AS updated_at"
print(publish(spark.sql(row.format(id=30001, amount=5.0))), "|", publish(spark.sql(row.format(id=30002, amount=-5.0))))
print("visible:", [r[0] for r in spark.table("lab.ch.orders").where("order_id > 30000").select("order_id").collect()])

# COMMAND ----------

# MAGIC %md
# MAGIC ## Challenge 6: prove that a filter prunes
# MAGIC Show that a filter on `updated_at` reads fewer files than a filter on `customer_id`. Then change the table so that the `customer_id` filter also skips files.

# COMMAND ----------

# your solution

# COMMAND ----------

# MAGIC %md
# MAGIC ### Solution 6
# MAGIC Sort compaction on `customer_id` gives narrow ranges per file. The small target size is only there because the demo table is tiny. Compaction sorts inside each partition, so the filter still reads at least one file per day. A customer filter without a date can never do better than that on this table.

# COMMAND ----------

t = spark.table("lab.ch.orders")
print("by day     ", scan_report(t.where("updated_at >= '2026-01-03' AND updated_at < '2026-01-04'")))
print("by customer", scan_report(t.where("customer_id = 7")))
spark.sql("""CALL lab.system.rewrite_data_files(table => 'ch.orders', strategy => 'sort', sort_order => 'customer_id',
             options => map('rewrite-all', 'true', 'target-file-size-bytes', '6000'))""")
print("after sort ", scan_report(t.where("customer_id = 7")), "| files in table:", spark.table("lab.ch.orders.files").where("content = 0").count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Challenge 7: undo a mistake without losing good work
# MAGIC The next cell runs a bad update and then a good insert. Restore the amounts and keep the new order.

# COMMAND ----------

good_version = current_snapshot("lab.ch.orders")
spark.sql("UPDATE lab.ch.orders SET amount = 0 WHERE customer_id = 7")
spark.sql("INSERT INTO lab.ch.orders VALUES (40000, 7, 70.0, 'NEW', TIMESTAMP'2026-01-06 00:00:00')")

# your solution

# COMMAND ----------

# MAGIC %md
# MAGIC ### Solution 7
# MAGIC A rollback would remove order 40000. Repair forward with a merge from the good version, and touch only rows that differ.

# COMMAND ----------

spark.sql(f"""MERGE INTO lab.ch.orders t
              USING (SELECT order_id, amount FROM lab.ch.orders VERSION AS OF {good_version} WHERE customer_id = 7) g
              ON t.order_id = g.order_id WHEN MATCHED AND t.amount <> g.amount THEN UPDATE SET amount = g.amount""")
print("rows still zero:", spark.table("lab.ch.orders").where("customer_id = 7 AND amount = 0").count(),
      "| order 40000 kept:", spark.table("lab.ch.orders").where("order_id = 40000").count() == 1)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Rate yourself
# MAGIC For each challenge, ask three questions:
# MAGIC 1. Did it work without looking at the solution?
# MAGIC 2. Did I explain the **cost** of my solution?
# MAGIC 3. Did I name one case where it would fail?
# MAGIC
# MAGIC Two of three is a good interview answer.
