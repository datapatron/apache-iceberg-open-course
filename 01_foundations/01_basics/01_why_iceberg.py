# Databricks notebook source
# MAGIC %md
# MAGIC # Why Iceberg exists
# MAGIC **Goal:** see the problem that table formats solve, then see how Iceberg solves it.
# MAGIC
# MAGIC **You will learn**
# MAGIC - Why a folder of Parquet files is not a table
# MAGIC - What Iceberg adds, in one sentence
# MAGIC - How Iceberg maps to the Delta concepts you already know

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC The next cell starts (or reuses) the open-source Iceberg lab on this driver and points `spark` at it. The first run takes a few minutes, later runs take seconds.

# COMMAND ----------

# MAGIC %run ../../00_setup/lab_setup

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. A folder of Parquet files is not a table
# MAGIC **Concept.** Before table formats, the Hive convention was "a table is whatever files are in this folder". That gives you three problems:
# MAGIC
# MAGIC | Problem | Why it happens |
# MAGIC |---|---|
# MAGIC | No atomic change | A job that writes 100 files makes them visible one at a time. A crash leaves half of them. |
# MAGIC | No safe concurrent change | Nothing coordinates two writers, or a writer and a reader. |
# MAGIC | Slow planning | The engine must list directories to find files, which is slow and costly on object storage. |
# MAGIC
# MAGIC **What the code does.** It writes a Parquet folder, then simulates a job that crashes after writing one of its files. Look at the row count: the reader sees the partial output.

# COMMAND ----------

raw_path = f"{LAB_DIR}/raw_orders"
shutil.rmtree(raw_path, ignore_errors=True)

good = spark.range(0, 1000).select(F.col("id").alias("order_id"), F.lit("complete").alias("source_job"))
good.write.parquet(raw_path)

# A second job was meant to add 1000 rows. It crashed after writing 300 of them.
partial = spark.range(1000, 1300).select(F.col("id").alias("order_id"), F.lit("crashed").alias("source_job"))
partial.write.mode("append").parquet(raw_path)

spark.read.parquet(raw_path).groupBy("source_job").count().show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. What Iceberg changes
# MAGIC **Concept.** Iceberg is a **table format**: a specification for metadata that says exactly which files belong to the table at each moment. Parquet is a **file format**: it describes the bytes inside one file. They work at different levels, and Iceberg usually stores its data in Parquet.
# MAGIC
# MAGIC The key idea: **a table is a list of files recorded in metadata, not the contents of a folder.** A write becomes visible only when a new metadata file is published in one atomic step.
# MAGIC
# MAGIC **What the code does.** It creates an Iceberg table, then drops a stray Parquet file into the table's data folder. The row count does not change, because no metadata refers to that file. Such a file is called an **orphan file**.

# COMMAND ----------

fresh_namespace("why")
good.writeTo("lab.why.orders").using("iceberg").create()

# Copy a valid Parquet file into the table's folder without a commit
stray = glob.glob(f"{raw_path}/*.parquet")[0]
shutil.copy(stray, f"{table_dir('lab.why.orders')}/data/stray_file.parquet")

print("Parquet files on disk:", len(glob.glob(f"{table_dir('lab.why.orders')}/data/*.parquet")))
print("Files in the table   :", spark.table("lab.why.orders.files").count())
print("Rows in the table    :", spark.table("lab.why.orders").count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. The features that follow from this
# MAGIC Once the file list lives in versioned metadata, most features are a consequence:
# MAGIC
# MAGIC | Feature | How it follows |
# MAGIC |---|---|
# MAGIC | ACID commits | Publishing one new metadata pointer is atomic |
# MAGIC | Time travel | Old file lists are kept until you expire them |
# MAGIC | Fast planning | File statistics are in metadata, so no directory listing is needed |
# MAGIC | Hidden partitioning | Metadata records how partition values derive from columns |
# MAGIC | Safe schema changes | Columns are tracked by ID, not by name or position |
# MAGIC | Many engines | The spec is public, so Spark, Flink, Trino, Snowflake and others implement it |
# MAGIC
# MAGIC **What the code does.** It makes two more commits, then reads the table as it was before them.

# COMMAND ----------

first = current_snapshot("lab.why.orders")
spark.range(1000, 1500).select(F.col("id").alias("order_id"), F.lit("second").alias("source_job")).writeTo("lab.why.orders").append()
spark.sql("DELETE FROM lab.why.orders WHERE order_id < 200")

print("Now   :", spark.table("lab.why.orders").count())
print("Before:", spark.sql(f"SELECT count(*) FROM lab.why.orders VERSION AS OF {first}").first()[0])
snapshots("lab.why.orders").show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Map from Delta to Iceberg
# MAGIC You know Delta well, so use it as your anchor. The goals are the same. The metadata design is different.
# MAGIC
# MAGIC | Delta | Iceberg | The difference that matters |
# MAGIC |---|---|---|
# MAGIC | `_delta_log` JSON commits | `metadata.json`, one per commit | Delta logs **changes** that a reader replays. An Iceberg metadata file points to a **complete** tree. |
# MAGIC | Checkpoint Parquet | Manifest list and manifests | Iceberg metadata is a tree that can be pruned level by level. |
# MAGIC | Version number | Snapshot ID | Iceberg IDs are random longs. Order comes from the sequence number. |
# MAGIC | Log is on storage | A **catalog** holds the pointer | Iceberg needs a catalog to commit safely. Delta's classic design commits through storage. |
# MAGIC | `partitionBy` with generated columns | Partition transforms | Built into the format, and changeable later. |
# MAGIC | Liquid clustering | Sort order plus compaction | Iceberg records a sort order. Keeping data clustered is your job, or your platform's. |
# MAGIC | `OPTIMIZE` | `rewrite_data_files` | Same purpose |
# MAGIC | `VACUUM` | `expire_snapshots` plus `remove_orphan_files` | Two separate jobs in Iceberg |
# MAGIC | Shallow clone | Branches and tags | Named references inside one table |

# COMMAND ----------

# MAGIC %md
# MAGIC ## Key points
# MAGIC 1. Iceberg is a table format. Parquet is a file format.
# MAGIC 2. A table is the set of files its current metadata lists, not the files in a folder.
# MAGIC 3. Atomic commits, time travel and fast planning all come from that one decision.
# MAGIC
# MAGIC **Try it yourself:** delete `stray_file.parquet` by hand and query again. Then delete a file that *is* listed in `lab.why.orders.files` and query again. Explain the difference.
# MAGIC
# MAGIC **Next:** `02_first_table`
