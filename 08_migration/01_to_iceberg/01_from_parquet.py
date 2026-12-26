# Databricks notebook source
# MAGIC %md
# MAGIC # Migrate Parquet tables to Iceberg
# MAGIC **Goal:** choose between in-place migration and a rewrite, and try both safely.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC The next cell starts (or reuses) the open-source Iceberg lab on this driver and points `spark` at it. The first run takes a few minutes, later runs take seconds.

# COMMAND ----------

# MAGIC %run ../../00_setup/lab_setup

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. The options
# MAGIC | Method | Copies data? | Changes the source? | Use it for |
# MAGIC |---|---|---|---|
# MAGIC | `snapshot` | No | No | A **test** table on top of the existing files |
# MAGIC | `migrate` | No | **Yes**, replaces the table | Final switch, in place |
# MAGIC | `add_files` | No | No | Adding files or partitions to an existing Iceberg table |
# MAGIC | `CTAS` | Yes | No | When you also want a better layout, or when source files are small or messy |
# MAGIC
# MAGIC **The trade-off.** In place is quick, and keeps every problem of the old layout. A rewrite costs compute once and gives you clean, sorted, full-size files.

# COMMAND ----------

fresh_namespace("mig")
spark.sql("DROP TABLE IF EXISTS spark_catalog.default.legacy_sales")
shutil.rmtree(f"{LAB_DIR}/spark_warehouse/legacy_sales", ignore_errors=True)
spark.sql("""CREATE TABLE spark_catalog.default.legacy_sales USING parquet PARTITIONED BY (region)
             AS SELECT id, id * 0.5 AS amount, cast(id % 3 AS int) AS region FROM range(0, 9000, 1, 3)""")
print("legacy rows:", spark.table("spark_catalog.default.legacy_sales").count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Test with `snapshot`
# MAGIC **Concept.** This creates an Iceberg table whose metadata points to the **original** Parquet files. New writes go to the new table's own location, so the source stays untouched. It is the ideal first step.
# MAGIC
# MAGIC **Warning.** The two tables share files. Never run `expire_snapshots` on the test table with the aim of deleting old files, and do not change the source during the test.

# COMMAND ----------

spark.sql("CALL lab.system.snapshot('spark_catalog.default.legacy_sales', 'mig.sales_test')").show()
spark.sql("DELETE FROM lab.mig.sales_test WHERE region = 0")
print("test table:", spark.table("lab.mig.sales_test").count(), "| source is unchanged:", spark.table("spark_catalog.default.legacy_sales").count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Add existing files to a table
# MAGIC **Concept.** `add_files` registers files in an Iceberg table that you created first. The target can have its own properties, and you can load one partition at a time.
# MAGIC
# MAGIC **Two traps:**
# MAGIC - By default it checks for duplicate files and stops if a file is already registered. Do not turn this off without a reason.
# MAGIC - The files **now belong to Iceberg**. A later expiry can delete them. If another system still reads them, copy the data instead.

# COMMAND ----------

spark.sql("CREATE TABLE lab.mig.sales (id BIGINT, amount DECIMAL(21,1), region INT) USING iceberg PARTITIONED BY (region)")
for region in (0, 1):
    spark.sql(f"""CALL lab.system.add_files(table => 'mig.sales', source_table => 'spark_catalog.default.legacy_sales',
                  partition_filter => map('region', '{region}'))""").show()
print("rows:", spark.table("lab.mig.sales").count())
expect_error(lambda: spark.sql("""CALL lab.system.add_files(table => 'mig.sales', source_table => 'spark_catalog.default.legacy_sales',
                                  partition_filter => map('region', '1'))"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Why old files still work: name mapping
# MAGIC **Concept.** Iceberg reads columns by **ID**, but old Parquet files have no Iceberg IDs. The migration procedures therefore store a **name mapping** in the table property `schema.name-mapping.default`. It says which column name belongs to which ID, for files without IDs.
# MAGIC
# MAGIC So after an in-place migration you can still rename columns safely. Try to explain why before you run the cell.

# COMMAND ----------

spark.sql("ALTER TABLE lab.mig.sales RENAME COLUMN amount TO net_amount")
spark.sql("SHOW TBLPROPERTIES lab.mig.sales").where("key = 'schema.name-mapping.default'").show(truncate=False)
spark.table("lab.mig.sales").orderBy("id").show(3)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Rewrite with CTAS
# MAGIC **Concept.** You read once and write once, and you choose the partitioning, the sort order and the format version. On a very large table, do it in ranges: create the table empty, then append one month at a time. That gives restart points.

# COMMAND ----------

(spark.table("spark_catalog.default.legacy_sales").sort("region", "id")
    .writeTo("lab.mig.sales_rewritten").using("iceberg").partitionedBy(F.col("region")).createOrReplace())
for t in ("sales", "sales_rewritten"):
    f = spark.table(f"lab.mig.{t}.files")
    print(f"{t:16} files={f.count()}  avg bytes={int(f.agg(F.avg('file_size_in_bytes')).first()[0])}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Validate before you switch
# MAGIC **Concept.** Compare more than the row count. Two tables can have the same count and different content. A cheap and strong check compares counts and an order-independent hash per partition.

# COMMAND ----------

def fingerprint(df):
    return (df.groupBy("region").agg(F.count("*").alias("n"),
            F.sum(F.xxhash64("id", F.col("amount").cast("string")).cast("decimal(38,0)")).alias("h")))
a = fingerprint(spark.table("spark_catalog.default.legacy_sales"))
b = fingerprint(spark.table("lab.mig.sales_rewritten"))
print("partitions that differ:", a.exceptAll(b).count() + b.exceptAll(a).count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. The switch, step by step
# MAGIC 1. `snapshot` a copy, and run your real queries on it.
# MAGIC 2. Stop the writers.
# MAGIC 3. Run `migrate`, or a last incremental CTAS load.
# MAGIC 4. Validate counts and hashes.
# MAGIC 5. Point the **writers** to the new table first, then the readers.
# MAGIC 6. Keep the old table read-only for a rollback period.
# MAGIC
# MAGIC `migrate` needs Iceberg to be configured as the **session catalog** (`SparkSessionCatalog`), so this lab does not run it. By default it keeps the original table under a backup name.
# MAGIC
# MAGIC **Next:** `02_between_delta_and_iceberg`
