# Databricks notebook source
# MAGIC %md
# MAGIC # Managed Iceberg tables on Databricks
# MAGIC **Goal:** use native Iceberg tables in Unity Catalog, and know how they differ from open-source Iceberg.
# MAGIC
# MAGIC > **This notebook uses your normal Databricks session, not the lab server.** It creates tables in your workspace, in the catalog and schema you choose below.
# MAGIC >
# MAGIC > **Test status:** the code follows the Databricks documentation as of December 2026. It was **not executed** before delivery, because it needs a Unity Catalog workspace. If a cell fails, compare your runtime version with the requirements first.
# MAGIC
# MAGIC ## Requirements
# MAGIC - A workspace with Unity Catalog, and serverless compute available
# MAGIC - Databricks Runtime **16.4 LTS** or above. For format v3: **18 LTS** or above, or current serverless.
# MAGIC - Permission to create tables in one schema
# MAGIC
# MAGIC Status: Unity Catalog managed Iceberg tables became generally available in May 2026.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Choose where to work
# MAGIC **What the code does.** It creates two widgets. Set them to a catalog and a schema where you may create tables. All tables of this notebook start with `iceberg_course_`.

# COMMAND ----------

dbutils.widgets.text("catalog", "main")
dbutils.widgets.text("schema", "default")
NS = f"`{dbutils.widgets.get('catalog')}`.`{dbutils.widgets.get('schema')}`"
print("Working in", NS)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Create a managed Iceberg table
# MAGIC **Concept.** Add `USING ICEBERG`. Without it you get a Delta table. Unity Catalog is the Iceberg catalog, chooses the location and owns the files.
# MAGIC
# MAGIC **The main difference from the lab:** you do not partition with transforms. Databricks does not support `days()`, `bucket()` and other expression transforms on managed tables. You use **liquid clustering** with `CLUSTER BY`.

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {NS}.iceberg_course_orders (
    order_id BIGINT, customer_id BIGINT, amount DECIMAL(10,2), status STRING, order_ts TIMESTAMP)
USING ICEBERG
CLUSTER BY (customer_id)
TBLPROPERTIES ('format-version' = '3')
""")
display(spark.sql(f"DESCRIBE TABLE EXTENDED {NS}.iceberg_course_orders"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Write with PySpark
# MAGIC **Concept.** Append, update, delete and merge work as with Delta. On a new v3 table, deletion vectors are on by default, so row-level changes are merge-on-read.

# COMMAND ----------

from pyspark.sql import functions as F

orders = spark.range(1, 10001).select(
    F.col("id").alias("order_id"), (F.col("id") % 500).alias("customer_id"),
    (F.col("id") * 0.1).cast("decimal(10,2)").alias("amount"), F.lit("NEW").alias("status"),
    F.expr("TIMESTAMP'2026-01-01 00:00:00' + make_dt_interval(0, 0, cast(id as int))").alias("order_ts"))
orders.write.mode("append").saveAsTable(f"{NS}.iceberg_course_orders")

spark.sql(f"UPDATE {NS}.iceberg_course_orders SET status = 'PAID' WHERE customer_id = 42")
spark.sql(f"DELETE FROM {NS}.iceberg_course_orders WHERE order_id = 1")
display(spark.sql(f"SELECT status, count(*) AS n FROM {NS}.iceberg_course_orders GROUP BY status"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. History and time travel
# MAGIC **Concept.** Use the Databricks commands, not Iceberg's metadata tables. `DESCRIBE HISTORY` returns **version numbers**, and `VERSION AS OF` takes such a number. In open-source Iceberg it takes a snapshot ID.
# MAGIC
# MAGIC By default table history is kept for 30 days and removed data files for 7 days, so plan on 7 days of time travel.

# COMMAND ----------

history = spark.sql(f"DESCRIBE HISTORY {NS}.iceberg_course_orders")
display(history.select("version", "timestamp", "operation"))
first_write = history.where("operation LIKE '%WRITE%'").agg(F.min("version")).first()[0]
if first_write is not None:
    print("rows right after the first write:", spark.sql(f"SELECT count(*) FROM {NS}.iceberg_course_orders VERSION AS OF {first_write}").first()[0])

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Maintenance: mostly automatic
# MAGIC **Concept.** With **predictive optimization**, Databricks runs compaction, clustering and snapshot expiry for managed tables. You do not call `rewrite_data_files` or `expire_snapshots`, and external clients are not allowed to run maintenance.
# MAGIC
# MAGIC `OPTIMIZE` is still there if you want it now. After you change the clustering keys, `OPTIMIZE ... FULL` reorganizes existing data.

# COMMAND ----------

display(spark.sql(f"OPTIMIZE {NS}.iceberg_course_orders"))
spark.sql(f"ALTER TABLE {NS}.iceberg_course_orders CLUSTER BY (order_ts)")
display(spark.sql(f"OPTIMIZE {NS}.iceberg_course_orders FULL"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Variant and write defaults
# MAGIC **Concept.** On v3 tables you can use `VARIANT` and a default for new rows. **Initial** defaults are not supported, so a column you add later is NULL for existing rows.

# COMMAND ----------

spark.sql(f"CREATE OR REPLACE TABLE {NS}.iceberg_course_events (id BIGINT, payload VARIANT) USING ICEBERG TBLPROPERTIES ('format-version' = '3')")
spark.sql(f"""INSERT INTO {NS}.iceberg_course_events SELECT 1, parse_json('{{"type": "click", "x": 10}}')""")
display(spark.sql(f"SELECT id, payload:type::string AS type, payload:x::int AS x FROM {NS}.iceberg_course_events"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. What you give up compared with open-source Iceberg
# MAGIC From the Databricks documentation, December 2026:
# MAGIC
# MAGIC | Feature | Open source | Databricks managed Iceberg |
# MAGIC |---|---|---|
# MAGIC | Branches and tags | Yes | No |
# MAGIC | Expression transforms (`days`, `bucket`) | Yes | No, use liquid clustering |
# MAGIC | Partition evolution | Yes | Only from external engines |
# MAGIC | Table sort order on write | Yes | Not applied. Use liquid clustering. |
# MAGIC | Position and equality deletes on v2 | Yes | No. Use v3 with deletion vectors. |
# MAGIC | ORC and Avro data files | Yes | Parquet only |
# MAGIC | Metadata tables | Yes | Not described in the docs. Use `DESCRIBE HISTORY`. |
# MAGIC | `CALL system...` procedures | Yes | Handled by the platform |
# MAGIC
# MAGIC **What you gain:** governance and lineage in Unity Catalog, automatic maintenance, liquid clustering, and row-level concurrency on v3 tables.
# MAGIC
# MAGIC ## 8. When to choose managed Iceberg or Delta on Databricks
# MAGIC - **Delta**: Databricks is the main reader and writer. It supports more Databricks features, such as constraints, generated columns and change data feed.
# MAGIC - **Managed Iceberg**: other engines must also **write** to the table through the Iceberg REST API, or your company requires an open Iceberg catalog.
# MAGIC - **Delta with Iceberg reads** (UniForm): only **reads** from other engines are needed. The next notebook covers it.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 9. Clean up
# MAGIC **What the code does.** It drops the two tables of this notebook. The lines are commented out, so that nothing is deleted when you run all cells.

# COMMAND ----------

# spark.sql(f"DROP TABLE IF EXISTS {NS}.iceberg_course_orders")
# spark.sql(f"DROP TABLE IF EXISTS {NS}.iceberg_course_events")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Sources
# MAGIC - [What is Apache Iceberg in Databricks?](https://docs.databricks.com/aws/en/iceberg/)
# MAGIC - [Use Apache Iceberg v3 features](https://docs.databricks.com/aws/en/iceberg/iceberg-v3)
# MAGIC - [Use liquid clustering for tables](https://docs.databricks.com/aws/en/tables/clustering)
# MAGIC - [Work with table history](https://docs.databricks.com/aws/en/tables/history)
# MAGIC - [Iceberg v3 GA announcement](https://www.databricks.com/blog/unity-catalog-and-next-era-apache-icebergtm)
# MAGIC
# MAGIC **Next:** `02_interoperability/01_delta_with_iceberg_reads`
