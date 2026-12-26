# Databricks notebook source
# MAGIC %md
# MAGIC # Expire snapshots, remove orphans, rewrite manifests
# MAGIC **Goal:** free storage safely and keep planning fast. Know which command deletes what.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC The next cell starts (or reuses) the open-source Iceberg lab on this driver and points `spark` at it. The first run takes a few minutes, later runs take seconds.

# COMMAND ----------

# MAGIC %run ../../00_setup/lab_setup

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Three cleanup jobs, three problems
# MAGIC | Command | Removes | Problem it solves |
# MAGIC |---|---|---|
# MAGIC | `expire_snapshots` | Old snapshots, and files that **only they** used | Storage growth, privacy deletes |
# MAGIC | `remove_orphan_files` | Files that **no** metadata mentions | Leftovers of failed jobs |
# MAGIC | `rewrite_manifests` | Nothing. It reorganizes metadata. | Slow planning |
# MAGIC
# MAGIC Delta combines the first two in `VACUUM`. In Iceberg they are separate, because the risk is very different.

# COMMAND ----------

fresh_namespace("clean")
spark.sql("CREATE TABLE lab.clean.t (id BIGINT, day INT) USING iceberg PARTITIONED BY (day)")
for i in range(12):
    spark.range(i * 10, i * 10 + 10, 1, 1).selectExpr("id", f"{i % 3} AS day").writeTo("lab.clean.t").append()
spark.sql("CALL lab.system.rewrite_data_files(table => 'clean.t', options => map('min-input-files', '2'))")

def disk(label):
    root = table_dir("lab.clean.t")
    count = lambda p: len(glob.glob(f"{root}/{p}", recursive=True))
    print(f"{label:26} data={count('data/**/*.parquet'):3}  manifest lists={count('metadata/snap-*.avro'):3}"
          f"  manifests={count('metadata/*-m*.avro'):3}  metadata.json={count('metadata/*.metadata.json'):3}"
          f"  snapshots={spark.table('lab.clean.t.snapshots').count()}")
disk("start")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Expire snapshots
# MAGIC **Concept.** A snapshot is removed if it is older than `older_than` **and** not among the last `retain_last`. Branches and tags protect theirs. Then Iceberg compares the files of removed and remaining snapshots, and deletes only what nothing else uses.
# MAGIC
# MAGIC Defaults: `older_than` = 5 days ago, `retain_last` = 1.
# MAGIC
# MAGIC **Never** set `older_than` to "now" in production as this demo does. Running queries may still read the older snapshot, and their files would disappear.

# COMMAND ----------

spark.sql("""CALL lab.system.expire_snapshots(table => 'clean.t', older_than => current_timestamp(), retain_last => 1)""").show(vertical=True)
disk("after expire")

# COMMAND ----------

# MAGIC %md
# MAGIC **Notice** that the number of `metadata.json` files did not go down. Expiry removes data files, manifests and manifest lists. Old table metadata files are handled by a table property.
# MAGIC
# MAGIC ## 3. Limit old metadata files
# MAGIC **Concept.** Every commit writes a new `metadata.json`. By default Iceberg **tracks** the last 100 in the metadata log and deletes none. A stream can create thousands. Set both properties once, when you create the table:
# MAGIC
# MAGIC - `write.metadata.delete-after-commit.enabled = true`
# MAGIC - `write.metadata.previous-versions-max = 20`
# MAGIC
# MAGIC Only files that the metadata log still tracks are deleted. Files that already dropped out of the log are orphans now.

# COMMAND ----------

spark.sql("""ALTER TABLE lab.clean.t SET TBLPROPERTIES (
             'write.metadata.delete-after-commit.enabled' = 'true', 'write.metadata.previous-versions-max' = '3')""")
spark.sql("INSERT INTO lab.clean.t VALUES (1000, 0)")
disk("after the property")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Orphan files
# MAGIC **Concept.** A job that crashes after writing data files and before its commit leaves files that no metadata mentions. `expire_snapshots` cannot find them, because it works from metadata. `remove_orphan_files` **lists the storage** and compares it with the metadata.
# MAGIC
# MAGIC **The danger:** the files of a job that is **still running** look exactly like orphans. That is why the default age limit is **3 days**, and why the procedure refuses an interval under 24 hours. Never use a limit shorter than your longest job.
# MAGIC
# MAGIC Always start with `dry_run => true`.
# MAGIC
# MAGIC **What the code does.** It plants two orphans, one old and one new. Only the old one is listed.

# COMMAND ----------

root = table_dir("lab.clean.t")
sample = glob.glob(f"{root}/data/**/*.parquet", recursive=True)[0]
for name, age_days in (("crashed_last_week", 7), ("job_running_now", 0)):
    path = f"{root}/data/{name}.parquet"
    shutil.copy(sample, path)
    stamp = time.time() - age_days * 86400
    os.utime(path, (stamp, stamp))

spark.sql("CALL lab.system.remove_orphan_files(table => 'clean.t', dry_run => true)").show(truncate=False)
expect_error(lambda: spark.sql("CALL lab.system.remove_orphan_files(table => 'clean.t', older_than => current_timestamp())"))
spark.sql("CALL lab.system.remove_orphan_files(table => 'clean.t')")
print("left in data/:", [f for f in os.listdir(f"{root}/data") if f.endswith(".parquet")])

# COMMAND ----------

# MAGIC %md
# MAGIC **Another danger: paths that differ only in form.** `s3://` and `s3a://`, or two names for the same storage account, can make good files look like orphans. By default the procedure stops with an error on such a mismatch (`prefix_mismatch_mode = ERROR`). Fix it with `equal_schemes` and `equal_authorities`. Do not "solve" it with `DELETE`.
# MAGIC
# MAGIC Two tables must never share one location, for the same reason: each would treat the other's files as orphans.
# MAGIC
# MAGIC ## 5. Rewrite manifests
# MAGIC **Concept.** Fast appends add one manifest per commit. After many commits, the entries of one partition are spread over many manifests, and the partition summaries overlap. Then planning opens many manifests for a query on one partition.
# MAGIC
# MAGIC `rewrite_manifests` groups the entries by partition again. It touches metadata only, so it is cheap.
# MAGIC
# MAGIC Iceberg also merges manifests during writes by itself, once there are 100 (`commit.manifest.min-count-to-merge`).

# COMMAND ----------

spark.sql("CREATE TABLE lab.clean.wide (id BIGINT, day INT) USING iceberg PARTITIONED BY (day)")
for i in range(12):
    spark.range(i * 10, i * 10 + 10, 1, 1).selectExpr("id", "cast(id % 10 as int) AS day").writeTo("lab.clean.wide").append()

one_day = spark.table("lab.clean.wide").where("day = 3")
print("before:", scan_report(one_day))
spark.sql("CALL lab.system.rewrite_manifests('clean.wide')").show()
print("after :", scan_report(one_day))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. The right order
# MAGIC **Concept.** Order matters, because each step makes work for the next one:
# MAGIC
# MAGIC 1. `rewrite_data_files`: creates the good files. The old ones become unused.
# MAGIC 2. `rewrite_position_delete_files`: for v2 merge-on-read tables only.
# MAGIC 3. `rewrite_manifests`: tidy the metadata of the new files.
# MAGIC 4. `expire_snapshots`: now the old files can be deleted.
# MAGIC 5. `remove_orphan_files`: weekly or monthly. It lists all storage, which is slow and costs money.
# MAGIC
# MAGIC | Table type | Compaction | Expiry | Orphans |
# MAGIC |---|---|---|---|
# MAGIC | Streaming | Hourly, recent partitions | Daily | Weekly |
# MAGIC | Daily batch | Daily or weekly | Daily | Monthly |
# MAGIC | Rarely changed | On demand | Weekly | Quarterly |
# MAGIC
# MAGIC ## 7. Retention as a table setting
# MAGIC **Concept.** Put the policy on the table, so that every tool uses the same one:
# MAGIC
# MAGIC - `history.expire.max-snapshot-age-ms`: default 432000000, which is 5 days
# MAGIC - `history.expire.min-snapshots-to-keep`: default 1
# MAGIC
# MAGIC A procedure call without `older_than` then follows these values.

# COMMAND ----------

spark.sql("""ALTER TABLE lab.clean.t SET TBLPROPERTIES (
             'history.expire.max-snapshot-age-ms' = '1', 'history.expire.min-snapshots-to-keep' = '1')""")
spark.sql("CALL lab.system.expire_snapshots(table => 'clean.t')").select("deleted_data_files_count", "deleted_manifest_lists_count").show()
disk("after policy expiry")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Compared with Delta
# MAGIC | Delta | Iceberg |
# MAGIC |---|---|
# MAGIC | `VACUUM` lists storage and deletes unreferenced files past 7 days | `expire_snapshots` works from metadata, without listing |
# MAGIC | The same command also removes leftovers of failed jobs | `remove_orphan_files`, a separate command |
# MAGIC | Log cleanup is automatic (30 days) | `write.metadata.delete-after-commit.enabled`, off by default |
# MAGIC | Predictive optimization on Databricks | You schedule it. For managed Iceberg on Databricks, the platform does it. |
# MAGIC
# MAGIC ## Key points
# MAGIC 1. Expiry works from metadata. Orphan removal works from storage.
# MAGIC 2. The dangerous one is orphan removal, because running jobs look like orphans.
# MAGIC 3. Order: compact, manifests, expire, orphans.
# MAGIC
# MAGIC **Next:** `03_monitoring/01_table_health`
