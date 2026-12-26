# Databricks notebook source
# MAGIC %md
# MAGIC # Time travel and rollback
# MAGIC **Goal:** read old versions, undo a bad write, and know when time travel stops working.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC The next cell starts (or reuses) the open-source Iceberg lab on this driver and points `spark` at it. The first run takes a few minutes, later runs take seconds.

# COMMAND ----------

# MAGIC %run ../../00_setup/lab_setup

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Create a table with a short history
# MAGIC **What the code does.** It makes three commits, and the third one is a mistake: it sets all prices to zero.

# COMMAND ----------

fresh_namespace("tt")
spark.sql("CREATE TABLE lab.tt.prices (sku STRING, price DOUBLE) USING iceberg")
spark.sql("INSERT INTO lab.tt.prices VALUES ('A', 10.0), ('B', 20.0)")
time.sleep(1.5)
spark.sql("INSERT INTO lab.tt.prices VALUES ('C', 30.0)")
time.sleep(1.5)
spark.sql("UPDATE lab.tt.prices SET price = 0")
s1, s2, s3 = [r.snapshot_id for r in snapshots("lab.tt.prices").collect()]
snapshots("lab.tt.prices").show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Read an old version
# MAGIC **Concept.** You can address a version by snapshot ID, by timestamp, or by branch and tag name.
# MAGIC
# MAGIC - `VERSION AS OF <snapshot id>` is exact.
# MAGIC - `TIMESTAMP AS OF` returns the snapshot that was **current** at that time. It uses the snapshot log, so it respects rollbacks.
# MAGIC - With DataFrames, use the options `versionAsOf` or `timestampAsOf`, the same names as in Delta. Many blog posts use the older Iceberg options `snapshot-id` and `as-of-timestamp`. Iceberg 1.12 on Spark 4.1 rejects them, as the last line shows.

# COMMAND ----------

spark.sql(f"SELECT * FROM lab.tt.prices VERSION AS OF {s1}").show()

ts2_text = spark.table("lab.tt.prices.snapshots").where(f"snapshot_id = {s2}").select(F.expr("cast(committed_at + interval 100 milliseconds as string)")).first()[0]
spark.sql(f"SELECT * FROM lab.tt.prices TIMESTAMP AS OF '{ts2_text}'").orderBy("sku").show()

print("DataFrame API:", spark.read.option("versionAsOf", s2).table("lab.tt.prices").count(), "rows")
expect_error(lambda: spark.read.format("iceberg").option("snapshot-id", s2).load("lab.tt.prices").count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Compare two versions
# MAGIC **Concept.** Two versions are two DataFrames, so ordinary operations work. This is a quick way to see what a bad job changed.

# COMMAND ----------

before = spark.read.option("versionAsOf", s2).table("lab.tt.prices")
after = spark.table("lab.tt.prices")
(before.withColumnRenamed("price", "old_price").join(after.withColumnRenamed("price", "new_price"), "sku", "full")
    .where("old_price IS DISTINCT FROM new_price").orderBy("sku").show())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Undo: rollback
# MAGIC **Concept.** A rollback only moves the pointer of the `main` branch to an older snapshot. No data is copied, and no new snapshot is created. It takes about a second on any table size.
# MAGIC
# MAGIC | Procedure | Rule |
# MAGIC |---|---|
# MAGIC | `rollback_to_snapshot` | The target must be an **ancestor** of the current snapshot |
# MAGIC | `rollback_to_timestamp` | Same, chosen by time |
# MAGIC | `set_current_snapshot` | **Any** snapshot, also from another branch. Use it to undo a rollback. |
# MAGIC
# MAGIC Delta's `RESTORE` is different: it writes a **new** commit that re-adds the old files.

# COMMAND ----------

spark.sql(f"CALL lab.system.rollback_to_snapshot('tt.prices', {s2})").show()
spark.table("lab.tt.prices").orderBy("sku").show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. What a rollback leaves behind
# MAGIC **Concept.** The bad snapshot still exists until it expires. `history` marks it as not a current ancestor. You can go back to it with `set_current_snapshot`.

# COMMAND ----------

spark.table("lab.tt.prices.history").select("made_current_at", "snapshot_id", "is_current_ancestor").show(truncate=False)
expect_error(lambda: spark.sql(f"CALL lab.system.rollback_to_snapshot('tt.prices', {s3})"))
spark.sql(f"CALL lab.system.set_current_snapshot('tt.prices', {s3})").show()
spark.sql(f"CALL lab.system.set_current_snapshot('tt.prices', {s2})")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. A rollback undoes everything after that point
# MAGIC **Concept.** If good writes came after the bad one, a rollback removes them too. Three options, in the order you should consider them:
# MAGIC
# MAGIC 1. Repair forward: write the correct values with a `MERGE` from the old version.
# MAGIC 2. Roll back, then replay the good jobs.
# MAGIC 3. Roll back, then `cherrypick_snapshot` the good snapshots. This works for appends and dynamic overwrites only.
# MAGIC
# MAGIC **What the code does.** It shows option 1: a bad update is followed by a good insert. The merge restores the prices from the old version and keeps the new row.

# COMMAND ----------

spark.sql("UPDATE lab.tt.prices SET price = -1")                      # bad
spark.sql("INSERT INTO lab.tt.prices VALUES ('D', 40.0)")             # good, must survive
spark.sql(f"""
MERGE INTO lab.tt.prices t USING (SELECT * FROM lab.tt.prices VERSION AS OF {s2}) old
ON t.sku = old.sku WHEN MATCHED AND t.price <> old.price THEN UPDATE SET price = old.price
""")
spark.table("lab.tt.prices").orderBy("sku").show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. When time travel stops working
# MAGIC **Concept.** Time travel works only while the snapshot exists. `expire_snapshots` removes it, with the files that only it used. By default the procedure keeps snapshots for **5 days**, and always at least one.
# MAGIC
# MAGIC **Trap question: "Can I use time travel as a backup?"** No. The history is in the same storage, is deleted by the same maintenance, and disappears with the table. Use a tag for a version that you must keep, and a real copy in another location for a backup.

# COMMAND ----------

spark.sql("CALL lab.system.expire_snapshots(table => 'tt.prices', older_than => current_timestamp(), retain_last => 1)").show()
expect_error(lambda: spark.sql(f"SELECT * FROM lab.tt.prices VERSION AS OF {s1}").show())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Key points
# MAGIC 1. A snapshot ID is exact. A timestamp means "what was current then".
# MAGIC 2. A rollback moves a pointer. `RESTORE` in Delta writes a new commit.
# MAGIC 3. After other good writes, repair forward instead of rolling back.
# MAGIC 4. Time travel is not a backup.
# MAGIC
# MAGIC **Next:** `02_branches_and_tags/01_branches_tags_wap`
