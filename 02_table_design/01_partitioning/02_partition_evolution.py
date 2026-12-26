# Databricks notebook source
# MAGIC %md
# MAGIC # Partition evolution
# MAGIC **Goal:** change the partitioning of a live table, and know exactly what happens to old data.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC The next cell starts (or reuses) the open-source Iceberg lab on this driver and points `spark` at it. The first run takes a few minutes, later runs take seconds.

# COMMAND ----------

# MAGIC %run ../../00_setup/lab_setup

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Start with monthly partitions
# MAGIC **Concept.** A new table is small, so monthly partitions are enough. Later the volume grows and daily partitions fit better. In a Hive-style table you would have to rewrite everything. In Iceberg it is a metadata change.

# COMMAND ----------

fresh_namespace("evolve")
spark.sql("CREATE TABLE lab.evolve.logs (id BIGINT, ts TIMESTAMP) USING iceberg PARTITIONED BY (months(ts))")

def days_of_logs(start_day, n_days):
    return spark.range(n_days * 24).select("id", F.expr(
        f"TIMESTAMP'{start_day} 00:00:00' + make_dt_interval(0, cast(id as int))").alias("ts"))

days_of_logs("2026-01-01", 59).writeTo("lab.evolve.logs").append()      # January and February
spark.table("lab.evolve.logs.files").select("spec_id", "partition", "record_count").show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Change to daily partitions
# MAGIC **Concept.** `REPLACE PARTITION FIELD` adds a new **partition spec** and makes it the default. Nothing is rewritten: the command only writes a new metadata file. Old files keep their old spec and new files use the new one. Every file remembers its `spec_id`.

# COMMAND ----------

files_before = {r.file_path for r in spark.table("lab.evolve.logs.files").select("file_path").collect()}
spark.sql("ALTER TABLE lab.evolve.logs REPLACE PARTITION FIELD months(ts) WITH days(ts)")
files_after = {r.file_path for r in spark.table("lab.evolve.logs.files").select("file_path").collect()}
print("Files changed by the ALTER:", len(files_before ^ files_after))

days_of_logs("2026-03-01", 5).writeTo("lab.evolve.logs").append()
spark.table("lab.evolve.logs.files").select("spec_id", "partition", "record_count").orderBy("spec_id", "partition").show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. One query, two layouts
# MAGIC **Concept.** Iceberg plans each spec separately (**split planning**). It converts the same filter with the spec of each manifest: a month filter for old files, and a day filter for new files. The user's query does not change.
# MAGIC
# MAGIC **What to look for.** A single day in February reads the whole February file, because the old layout is monthly. A single day in March reads a file with one day of data.

# COMMAND ----------

t = spark.table("lab.evolve.logs")
for day, next_day in (("2026-02-10", "2026-02-11"), ("2026-03-02", "2026-03-03")):
    q = t.where(f"ts >= '{day}' AND ts < '{next_day}'")
    rows_in_files = (spark.table("lab.evolve.logs.files").where(
        F.col("file_path").isin([r[0] for r in q.select("_file").distinct().collect()])).agg(F.sum("record_count")).first()[0])
    print(day, scan_report(q), "| rows in the files read:", rows_in_files, "| rows returned:", q.count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Move old data to the new layout, when it is worth it
# MAGIC **Concept.** Evolution does not improve old data. If queries still read it often, rewrite it with `rewrite_data_files`. That rewrites files into the **current** spec. You can limit it with `where`, so you pay only for the range that matters.
# MAGIC
# MAGIC `rewrite-all` is needed here because the procedure normally skips groups that have too few files.

# COMMAND ----------

spark.sql("""
CALL lab.system.rewrite_data_files(
    table => 'evolve.logs', where => 'ts >= "2026-02-01" AND ts < "2026-03-01"', options => map('rewrite-all', 'true'))
""").show(truncate=False)
spark.table("lab.evolve.logs.files").groupBy("spec_id").agg(F.count("*").alias("files"), F.sum("record_count").alias("rows")).show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Add and remove fields
# MAGIC **Concept.** You can also add a field, name it, or drop it. Dropping a partition field keeps the column and its data.

# COMMAND ----------

spark.sql("ALTER TABLE lab.evolve.logs ADD PARTITION FIELD bucket(4, id) AS id_bucket")
spark.sql("ALTER TABLE lab.evolve.logs DROP PARTITION FIELD id_bucket")
meta_file = spark.table("lab.evolve.logs.metadata_log_entries").orderBy(F.desc("timestamp")).first()["file"]
for spec in json.load(open(meta_file.replace("file:", "")))["partition-specs"]:
    print("spec", spec["spec-id"], [(f["name"], f["transform"]) for f in spec["fields"]])

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. The trap: dynamic overwrite changes meaning
# MAGIC **Concept.** `overwritePartitions()` replaces whole partitions **of the current spec**. If a job reloads "one month" and you change the table to daily partitions, the same job now replaces only the days that are present in the new data. Days that disappeared from the source stay in the table as stale data.
# MAGIC
# MAGIC **The fix:** state the range explicitly with `overwrite(condition)`. It does not depend on partitioning at all.

# COMMAND ----------

reload_march = days_of_logs("2026-03-01", 2)            # the corrected source now has only 2 days of March
reload_march.writeTo("lab.evolve.logs").overwritePartitions()
print("After overwritePartitions, days in March:", t.where("ts >= '2026-03-01'").select(F.to_date("ts")).distinct().count(), "(3 are stale)")

reload_march.writeTo("lab.evolve.logs").overwrite(F.col("ts") >= F.expr("TIMESTAMP'2026-03-01 00:00:00'"))
print("After overwrite(condition), days in March:", t.where("ts >= '2026-03-01'").select(F.to_date("ts")).distinct().count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Key points
# MAGIC 1. Changing the spec is metadata only. Old files keep the old spec.
# MAGIC 2. Each file is planned with the spec it was written with, so queries stay correct.
# MAGIC 3. Old data gets faster only after you rewrite it.
# MAGIC 4. Check every dynamic overwrite job before you change the spec.
# MAGIC
# MAGIC **On Databricks:** the documentation says partition evolution on managed Iceberg tables works through external engines, not Databricks SQL. The same page also shows `ALTER TABLE ... ADD PARTITION FIELD` examples, which are for those engines. On Databricks itself, change the clustering keys instead.
# MAGIC
# MAGIC **Next:** `02_schema/01_schema_evolution`
