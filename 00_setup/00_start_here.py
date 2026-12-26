# Databricks notebook source
# MAGIC %md
# MAGIC # Learn Apache Iceberg with PySpark on Databricks
# MAGIC A hands-on course for people who already know Spark and Delta Lake. Every code cell has an explanation above it, and new ideas are compared with Delta.
# MAGIC
# MAGIC **Versions:** Apache Iceberg 1.12.0 and Apache Spark 4.1.4 in the lab. Databricks facts were checked against the official docs in December 2026.
# MAGIC
# MAGIC ## How the lab works
# MAGIC Databricks has its own Iceberg support, and it does not allow the open-source Iceberg JAR on a cluster. Its managed Iceberg tables also leave out features you need for learning and for interviews, such as branches, partition transforms and maintenance procedures.
# MAGIC
# MAGIC So most notebooks start a **small, separate open-source Spark server on the driver** and point `spark` at it. You write normal PySpark in normal Databricks notebooks.
# MAGIC
# MAGIC | Folder | Runs on |
# MAGIC |---|---|
# MAGIC | `01` to `06`, `08`, `09`, `10` | The lab server. Data is on the driver's local disk, and nothing in your workspace is touched. |
# MAGIC | `07_databricks` | Your normal Databricks session. Creates tables in a schema you choose. |
# MAGIC
# MAGIC ## Which compute to use
# MAGIC - **Recommended:** a single-node cluster, access mode **Dedicated**, Databricks Runtime **17.3 LTS** or later, with 16 GB of memory or more.
# MAGIC - The driver needs internet access to PyPI and Maven Central. If Maven Central is blocked, see the configuration cell in `lab_setup`.
# MAGIC - **Serverless and Free Edition:** not tested. They limit internet access and background processes, so the lab may not start there. The notebooks in `07` are made for them.
# MAGIC
# MAGIC In the lab, use Python cells with `spark.sql(...)`. A `%sql` cell goes to Databricks and does not see the lab tables. Use `.show()`, because `display()` is meant for the Databricks session.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check that the lab works
# MAGIC The next cell starts the lab. The first run downloads about 500 MB and takes a few minutes. Later notebooks on the same cluster connect in seconds.

# COMMAND ----------

# MAGIC %run ./lab_setup

# COMMAND ----------

# MAGIC %md
# MAGIC Now create a table, change it and read its history. If you see two snapshots below, everything works.

# COMMAND ----------

fresh_namespace("hello")
spark.sql("CREATE TABLE lab.hello.world (id BIGINT, name STRING) USING iceberg")
spark.sql("INSERT INTO lab.hello.world VALUES (1, 'Iceberg'), (2, 'Delta')")
spark.sql("DELETE FROM lab.hello.world WHERE id = 2")
spark.table("lab.hello.world").show()
snapshots("lab.hello.world").show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Course map
# MAGIC | Folder | Sub-topics | You can then explain |
# MAGIC |---|---|---|
# MAGIC | `01_foundations` | basics, architecture | What a table format is, and the read and commit paths |
# MAGIC | `02_table_design` | partitioning, schema, layout | How to design a table that stays fast |
# MAGIC | `03_writes` | batch, row-level deletes, concurrency, streaming | Copy-on-write or merge-on-read, and what conflicts |
# MAGIC | `04_snapshots` | time travel, branches and tags, change data | Undo, write-audit-publish, incremental reads |
# MAGIC | `05_maintenance` | compaction, cleanup, monitoring | How to keep a table healthy |
# MAGIC | `06_format_versions` | v3, upgrades | What v3 adds, and what v4 plans |
# MAGIC | `07_databricks` | managed Iceberg, interoperability | How Databricks and Iceberg fit together |
# MAGIC | `08_migration` | to Iceberg | How to move existing tables |
# MAGIC | `09_capstone` | project | A complete CDC pipeline |
# MAGIC | `10_interview_questions` | by topic, comparison, scenarios, practice | Your answers, under pressure |
# MAGIC
# MAGIC ## Suggested plans
# MAGIC **Interview soon (about 6 hours):** `01/02_architecture` (all four), `02/01_partitioning`, `03/01_batch/02`, `03/02`, `03/03`, `05/01`, `05/02`, then `10/01_by_topic` and `10/04_practice/01_trap_questions`.
# MAGIC
# MAGIC **Full course:** in folder order. After each topic folder, do its interview notebook in `10/01_by_topic`.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Troubleshooting
# MAGIC | Problem | What to do |
# MAGIC |---|---|
# MAGIC | "The lab server did not start" | Read the log lines in the error. The full log is in `/tmp/iceberg_lab/server.log`. |
# MAGIC | A download fails | Check internet access from the cluster. For JARs, use `JAR_DIR` in `lab_setup`. |
# MAGIC | "Column" or "DataFrame" type errors | You imported `functions` again. Use the `F` and `Window` that the lab defines. |
# MAGIC | A notebook is in a strange state | Run it from the top. `fresh_namespace` drops and recreates its tables. |
# MAGIC | You want your Databricks session back | It is in the variable `dbx_spark`. |
# MAGIC | You want to start over | Restart the cluster. The lab lives in `/tmp` only. |
# MAGIC
# MAGIC ## Main sources
# MAGIC - Apache Iceberg: [spec](https://iceberg.apache.org/spec/), [Spark docs](https://iceberg.apache.org/docs/latest/spark-getting-started/), [procedures](https://iceberg.apache.org/docs/latest/spark-procedures/), [releases](https://iceberg.apache.org/releases/)
# MAGIC - Databricks: [Iceberg overview](https://docs.databricks.com/aws/en/iceberg/), [v3](https://docs.databricks.com/aws/en/iceberg/iceberg-v3), [external access](https://docs.databricks.com/aws/en/external-access/iceberg), [Iceberg reads on Delta](https://docs.databricks.com/aws/en/delta/iceberg-reads), [external JARs](https://kb.databricks.com/en_US/unity-catalog/error-when-attempting-to-run-iceberg-maintenance-operation-using-iceberg-jars-in-databricks-cluster)
