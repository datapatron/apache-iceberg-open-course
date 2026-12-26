# Databricks notebook source
# MAGIC %md
# MAGIC # Branches, tags and write-audit-publish
# MAGIC **Goal:** test data in the real table before anyone can see it, and keep important versions.
# MAGIC
# MAGIC Delta has no direct match for branches inside one table. The nearest tool is a shallow clone.
# MAGIC
# MAGIC > **On Databricks:** managed and foreign Iceberg tables do not support branches or tags. Use this with open-source engines.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC The next cell starts (or reuses) the open-source Iceberg lab on this driver and points `spark` at it. The first run takes a few minutes, later runs take seconds.

# COMMAND ----------

# MAGIC %run ../../00_setup/lab_setup

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. References
# MAGIC **Concept.** A reference is a name that points to a snapshot:
# MAGIC
# MAGIC - A **tag** never moves. Use it for "end of quarter 4".
# MAGIC - A **branch** moves forward with each commit to it. `main` is just the default branch.
# MAGIC
# MAGIC Creating one writes a few bytes of metadata. No data is copied.

# COMMAND ----------

fresh_namespace("refs")
spark.sql("CREATE TABLE lab.refs.ledger (id BIGINT, amount DOUBLE) USING iceberg")
spark.sql("INSERT INTO lab.refs.ledger VALUES (1, 100.0), (2, 200.0)")

spark.sql("ALTER TABLE lab.refs.ledger CREATE TAG q4_2025 RETAIN 365 DAYS")
spark.sql("ALTER TABLE lab.refs.ledger CREATE BRANCH experiment RETAIN 7 DAYS")
spark.table("lab.refs.ledger.refs").show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Write to a branch
# MAGIC **Concept.** Add `.branch_<name>` to the table name. Changes on the branch are invisible to readers of `main`. The branch must exist first, because a write does not create it.

# COMMAND ----------

spark.sql("INSERT INTO lab.refs.ledger.branch_experiment VALUES (3, 300.0)")
spark.sql("UPDATE lab.refs.ledger.branch_experiment SET amount = amount * 2 WHERE id = 1")

print("main      :", [tuple(r) for r in spark.table("lab.refs.ledger").orderBy("id").collect()])
print("experiment:", [tuple(r) for r in spark.sql("SELECT * FROM lab.refs.ledger VERSION AS OF 'experiment'").orderBy("id").collect()])
print("tag       :", [tuple(r) for r in spark.sql("SELECT * FROM lab.refs.ledger VERSION AS OF 'q4_2025'").orderBy("id").collect()])

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Write-audit-publish (WAP) with a branch
# MAGIC **Concept.** This pattern stops bad data from reaching users:
# MAGIC
# MAGIC 1. **Write** the new batch to a branch.
# MAGIC 2. **Audit** the branch with quality checks.
# MAGIC 3. **Publish** by fast-forwarding `main` to the branch. This is one atomic pointer move.
# MAGIC
# MAGIC If the audit fails, drop the branch. Users never saw anything.
# MAGIC
# MAGIC The setting `spark.wap.branch` sends **all** writes of the session to the branch, so existing ETL code runs unchanged. The table needs `write.wap.enabled = true`.

# COMMAND ----------

spark.sql("CREATE TABLE lab.refs.payments (id BIGINT, amount DOUBLE) USING iceberg TBLPROPERTIES ('write.wap.enabled' = 'true')")
spark.sql("INSERT INTO lab.refs.payments VALUES (1, 10.0)")

def load_with_audit(rows, batch):
    branch = f"audit_{batch}"
    spark.sql(f"ALTER TABLE lab.refs.payments CREATE BRANCH {branch}")
    spark.conf.set("spark.wap.branch", branch)
    try:
        # 1. write: ordinary code, no mention of the branch
        spark.createDataFrame(rows, "id BIGINT, amount DOUBLE").writeTo("lab.refs.payments").append()
        # 2. audit
        staged = spark.sql(f"SELECT * FROM lab.refs.payments VERSION AS OF '{branch}'")
        bad = staged.where("amount IS NULL OR amount < 0").count()
    finally:
        spark.conf.unset("spark.wap.branch")
    # 3. publish or discard
    if bad == 0:
        spark.sql(f"CALL lab.system.fast_forward('refs.payments', 'main', '{branch}')")
    spark.sql(f"ALTER TABLE lab.refs.payments DROP BRANCH {branch}")
    print(f"batch {batch}: {'published' if bad == 0 else f'rejected, {bad} bad row(s)'} | main has {spark.table('lab.refs.payments').count()} rows")

load_with_audit([(2, 20.0), (3, 30.0)], "monday")
load_with_audit([(4, 40.0), (5, -5.0)], "tuesday")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. When fast-forward fails
# MAGIC **Concept.** `fast_forward` works only if `main` has not moved since the branch was created. In other words, `main` must be an **ancestor** of the branch. Iceberg has no general merge of two branches as Git does.
# MAGIC
# MAGIC If `main` moved, you have two options:
# MAGIC - `cherrypick_snapshot`: re-apply **one append** from the branch on top of `main`
# MAGIC - Delete the branch and run the load again

# COMMAND ----------

spark.sql("ALTER TABLE lab.refs.payments CREATE BRANCH late_audit")
spark.sql("INSERT INTO lab.refs.payments.branch_late_audit VALUES (50, 50.0)")
spark.sql("INSERT INTO lab.refs.payments VALUES (60, 60.0)")                       # main moves on

expect_error(lambda: spark.sql("CALL lab.system.fast_forward('refs.payments', 'main', 'late_audit')"))
staged_snapshot = spark.table("lab.refs.payments.refs").where("name = 'late_audit'").first()["snapshot_id"]
spark.sql(f"CALL lab.system.cherrypick_snapshot('refs.payments', {staged_snapshot})").show()
spark.table("lab.refs.payments").orderBy("id").show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. References and retention
# MAGIC **Concept.** A reference **protects** its snapshot from expiry, and with it all files that snapshot uses. This has two sides:
# MAGIC
# MAGIC - Good: a tag keeps an audit version for a year, while normal history expires after 5 days.
# MAGIC - Bad: a forgotten branch keeps old files forever. Storage grows and nobody knows why. It also keeps rows that you deleted for privacy reasons.
# MAGIC
# MAGIC Always set `RETAIN` when you create one. Expiry removes references that are older than that.

# COMMAND ----------

spark.sql("DELETE FROM lab.refs.ledger WHERE id = 2")
spark.sql("CALL lab.system.expire_snapshots(table => 'refs.ledger', older_than => current_timestamp(), retain_last => 1)")
print("main:", spark.table("lab.refs.ledger").count(), "row(s) | tag q4_2025 still readable:",
      spark.sql("SELECT * FROM lab.refs.ledger VERSION AS OF 'q4_2025'").count(), "rows, including the deleted id 2")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. One schema for all branches
# MAGIC **Concept.** A table has one current schema, and branches share it. If you add a column, you see it on every branch. A tag shows the schema of its own snapshot. So a branch isolates **data** changes, not **schema** changes. For a risky schema change, test on a copy.

# COMMAND ----------

spark.sql("ALTER TABLE lab.refs.ledger ADD COLUMN note STRING")
print("branch:", spark.sql("SELECT * FROM lab.refs.ledger VERSION AS OF 'experiment'").columns)
print("tag   :", spark.sql("SELECT * FROM lab.refs.ledger VERSION AS OF 'q4_2025'").columns)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Key points
# MAGIC 1. Tags are fixed and branches move. Both are pointers, not copies.
# MAGIC 2. WAP is: write to a branch, check it, fast-forward `main`.
# MAGIC 3. `fast_forward` needs `main` to be an ancestor. There is no real merge.
# MAGIC 4. References hold back expiry. Set `RETAIN`.
# MAGIC
# MAGIC **Next:** `03_change_data/01_incremental_and_changelog`
