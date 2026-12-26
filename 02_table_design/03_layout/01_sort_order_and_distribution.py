# Databricks notebook source
# MAGIC %md
# MAGIC # Sort order and write distribution
# MAGIC **Goal:** control how rows are spread across files, which decides both the small-file problem and the quality of pruning.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC The next cell starts (or reuses) the open-source Iceberg lab on this driver and points `spark` at it. The first run takes a few minutes, later runs take seconds.

# COMMAND ----------

# MAGIC %run ../../00_setup/lab_setup

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Distribution modes
# MAGIC **Concept.** Before writing, Spark can shuffle rows so that each task holds rows for few partitions. The table property `write.distribution-mode` controls it:
# MAGIC
# MAGIC | Mode | What Spark does | Result |
# MAGIC |---|---|---|
# MAGIC | `none` | No shuffle | Fast write, but every task may write to every partition: many small files |
# MAGIC | `hash` | Shuffle by partition value | Few files per partition. Default for partitioned tables. |
# MAGIC | `range` | Sample, then shuffle by partition and sort key | Files with narrow ranges. Default when the table has a sort order. |
# MAGIC
# MAGIC **What the code does.** It writes the same data with `none` and `hash`. With 8 input tasks and 10 partitions, `none` creates 80 files.

# COMMAND ----------

fresh_namespace("layout")
source = spark.range(0, 200_000, 1, 8).select(
    F.col("id").alias("order_id"), (F.col("id") % 10).cast("int").alias("store"),
    F.expr("pmod(xxhash64(id), 100000)").alias("customer_id"), F.expr("id * 0.1").alias("amount"))

for mode in ("none", "hash"):
    spark.sql(f"""CREATE TABLE lab.layout.orders_{mode} (order_id BIGINT, store INT, customer_id BIGINT, amount DOUBLE)
                  USING iceberg PARTITIONED BY (store) TBLPROPERTIES ('write.distribution-mode' = '{mode}')""")
    source.writeTo(f"lab.layout.orders_{mode}").append()
    print(mode, "->", spark.table(f"lab.layout.orders_{mode}.files").count(), "files")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. A table sort order
# MAGIC **Concept.** `WRITE ORDERED BY` stores a sort order in the metadata. Spark then sorts **new** data on write, and compaction uses the same order. It does not change existing files, and it does **not** guarantee the order of query results.
# MAGIC
# MAGIC `WRITE LOCALLY ORDERED BY` sorts inside each task only. It is cheaper, but ranges overlap between files.
# MAGIC
# MAGIC **What the code does.** It uses a 128 KB target file size, so that this small table gets several files per partition. Then it compares a customer lookup on unsorted and sorted data.

# COMMAND ----------

for name in ("unsorted", "sorted"):
    spark.sql(f"""CREATE TABLE lab.layout.{name} (order_id BIGINT, store INT, customer_id BIGINT, amount DOUBLE)
                  USING iceberg PARTITIONED BY (truncate(5, store))
                  TBLPROPERTIES ('write.target-file-size-bytes' = '131072', 'write.parquet.row-group-size-bytes' = '65536')""")
spark.sql("ALTER TABLE lab.layout.sorted WRITE ORDERED BY customer_id")

for name in ("unsorted", "sorted"):
    source.writeTo(f"lab.layout.{name}").append()
    total = spark.table(f"lab.layout.{name}.files").count()
    print(f"{name:9}", total, "files |", scan_report(spark.table(f"lab.layout.{name}").where("customer_id = 777")))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. See the ranges
# MAGIC **Concept.** The reason is visible in the metadata. In the unsorted table each file covers almost the full range of `customer_id`. In the sorted table each file covers a small slice.

# COMMAND ----------

for name in ("unsorted", "sorted"):
    print(name)
    (spark.table(f"lab.layout.{name}.files")
        .selectExpr("partition", "readable_metrics.customer_id.lower_bound AS min_customer",
                    "readable_metrics.customer_id.upper_bound AS max_customer", "record_count")
        .orderBy("partition", "min_customer").show(5, truncate=False))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. When you filter on two columns: Z-order
# MAGIC **Concept.** A linear sort on `(a, b)` helps filters on `a` and barely helps filters on `b` alone. **Z-order** mixes the bits of both columns, so each file has a fairly narrow range in both. Every filter gets good pruning, none gets perfect pruning.
# MAGIC
# MAGIC In Iceberg, Z-order is a **compaction strategy** and not a table sort order. New data arrives without it, so you must run it regularly. Iceberg 1.12 also accepts `hilbert(...)`, a similar curve. You cannot combine the two in one call.
# MAGIC
# MAGIC **What the code does.** It rewrites a table twice, first with a linear sort and then with Z-order, and measures filters on each column.

# COMMAND ----------

source.select("customer_id", "order_id", "amount").writeTo("lab.layout.two_dims").using("iceberg") \
    .tableProperty("write.target-file-size-bytes", "131072").tableProperty("write.parquet.row-group-size-bytes", "65536").create()

for label, order in (("linear sort", "customer_id, order_id"), ("z-order", "zorder(customer_id, order_id)")):
    spark.sql(f"""CALL lab.system.rewrite_data_files(table => 'layout.two_dims', strategy => 'sort',
                  sort_order => '{order}', options => map('rewrite-all', 'true', 'target-file-size-bytes', '131072'))""")
    d = spark.table("lab.layout.two_dims")
    n = spark.table("lab.layout.two_dims.files").count()
    print(f"{label:12} {n} files | customer_id filter reads {scan_report(d.where('customer_id BETWEEN 700 AND 720'))['files_read']}"
          f" | order_id filter reads {scan_report(d.where('order_id BETWEEN 5000 AND 5100'))['files_read']}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. File size: why your files are smaller than the target
# MAGIC **Concept.** `write.target-file-size-bytes` is 512 MB by default, but it is an **upper** limit for one task's output. A task cannot write a file larger than the data it holds, and a file cannot span partitions.
# MAGIC
# MAGIC A Spark shuffle partition of 128 MB in memory often becomes a much smaller compressed Parquet file. To get larger files:
# MAGIC 1. Raise `spark.sql.adaptive.advisoryPartitionSizeInBytes`.
# MAGIC 2. Partition more coarsely.
# MAGIC 3. Compact afterwards. This is the normal answer for streaming.
# MAGIC
# MAGIC **Fanout writers.** With distribution `none`, a task normally needs its rows sorted by partition. The option `fanout-enabled = true` keeps one open file per partition instead. This avoids the sort and uses more memory. Use it for streaming with few partitions.

# COMMAND ----------

(source.writeTo("lab.layout.orders_none")
    .option("fanout-enabled", "true").option("distribution-mode", "none").append())
print("Unsorted input was accepted. Files now:", spark.table("lab.layout.orders_none.files").count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Compared with Delta
# MAGIC | Delta on Databricks | Iceberg |
# MAGIC |---|---|
# MAGIC | Liquid clustering: declare keys, layout is maintained incrementally | `WRITE ORDERED BY` for new data, plus scheduled sort compaction |
# MAGIC | `OPTIMIZE ZORDER BY` | `rewrite_data_files` with `zorder(...)` |
# MAGIC | Optimized writes | `write.distribution-mode = hash` or `range` |
# MAGIC | Predictive optimization | None in open source. Your platform or your scheduler must do it. |
# MAGIC
# MAGIC ## Key points
# MAGIC 1. Distribution mode controls the **number** of files. Sort order controls the **usefulness** of statistics.
# MAGIC 2. A sort order affects new writes and compaction, not existing files.
# MAGIC 3. Choose linear sort for one main filter column, and Z-order for two or three equal ones.
# MAGIC
# MAGIC **Next:** `03_writes/01_batch/01_append_and_overwrite`
