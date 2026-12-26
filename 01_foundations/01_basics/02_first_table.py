# Databricks notebook source
# MAGIC %md
# MAGIC # Your first Iceberg table
# MAGIC **Goal:** create, write, update and inspect an Iceberg table with PySpark.
# MAGIC
# MAGIC **You will learn**
# MAGIC - How table names work: catalog, namespace, table
# MAGIC - Three ways to create a table
# MAGIC - Insert, update, delete and merge
# MAGIC - Which properties a new table gets

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC The next cell starts (or reuses) the open-source Iceberg lab on this driver and points `spark` at it. The first run takes a few minutes, later runs take seconds.

# COMMAND ----------

# MAGIC %run ../../00_setup/lab_setup

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Catalog, namespace, table
# MAGIC **Concept.** An Iceberg table is addressed as `catalog.namespace.table`, like Unity Catalog's `catalog.schema.table`. In open-source Spark, a catalog is something you **configure**:
# MAGIC
# MAGIC ```
# MAGIC spark.sql.catalog.lab            = org.apache.iceberg.spark.SparkCatalog
# MAGIC spark.sql.catalog.lab.type       = jdbc        # or rest, hive, glue, hadoop
# MAGIC spark.sql.catalog.lab.uri        = jdbc:sqlite:...
# MAGIC spark.sql.catalog.lab.warehouse  = /tmp/iceberg_lab/warehouse
# MAGIC ```
# MAGIC
# MAGIC The lab setup did this for you. The first line picks the class, and the others are its settings.
# MAGIC
# MAGIC **What the code does.** `fresh_namespace` drops and recreates a namespace, so every notebook can be re-run from the top.

# COMMAND ----------

fresh_namespace("basics")
spark.sql("SHOW NAMESPACES IN lab").show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Create a table with SQL
# MAGIC **Concept.** `USING iceberg` picks the format. `PARTITIONED BY (days(order_ts))` is a **partition transform**: Iceberg derives the partition from the timestamp, so you never add a separate date column.
# MAGIC
# MAGIC `TBLPROPERTIES` sets table behavior. `format-version` picks the spec version. Version 2 is still the default in Iceberg 1.12, and version 3 is covered in folder `06`.

# COMMAND ----------

spark.sql("""
CREATE TABLE lab.basics.orders (
    order_id  BIGINT        NOT NULL COMMENT 'business key',
    customer  STRING,
    amount    DECIMAL(10,2),
    status    STRING,
    order_ts  TIMESTAMP
)
USING iceberg
PARTITIONED BY (days(order_ts))
TBLPROPERTIES ('format-version' = '2')
""")
spark.sql("DESCRIBE TABLE lab.basics.orders").show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Create a table from a DataFrame
# MAGIC **Concept.** `writeTo` is the DataFrameWriterV2 API, and Iceberg recommends it over `df.write`. It has three advantages: columns are matched **by name**, partition transforms are supported, and the overwrite behavior is explicit in the method name.
# MAGIC
# MAGIC | Method | SQL equivalent |
# MAGIC |---|---|
# MAGIC | `.create()` | `CREATE TABLE AS SELECT` |
# MAGIC | `.createOrReplace()` | `CREATE OR REPLACE TABLE AS SELECT` |
# MAGIC | `.append()` | `INSERT INTO` |
# MAGIC | `.overwritePartitions()` | `INSERT OVERWRITE` in dynamic mode |
# MAGIC | `.overwrite(condition)` | Replace exactly the rows that match a condition |

# COMMAND ----------

orders_df = (spark.range(1, 1001)
    .select(
        F.col("id").alias("order_id"),
        F.concat(F.lit("cust_"), (F.col("id") % 50)).alias("customer"),
        (F.col("id") * 1.5).cast("decimal(10,2)").alias("amount"),
        F.when(F.col("id") % 4 == 0, "SHIPPED").otherwise("NEW").alias("status"),
        F.expr("TIMESTAMP'2026-01-01 00:00:00' + make_dt_interval(cast(id % 5 as int))").alias("order_ts")))

orders_df.writeTo("lab.basics.orders").append()

(orders_df.where("status = 'SHIPPED'")
    .writeTo("lab.basics.shipped_orders")
    .using("iceberg")
    .partitionedBy(F.partitioning.days("order_ts"))
    .tableProperty("write.parquet.compression-codec", "zstd")
    .createOrReplace())

print(spark.table("lab.basics.orders").count(), spark.table("lab.basics.shipped_orders").count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Update, delete and merge
# MAGIC **Concept.** Row-level changes use the SQL you know from Delta. Each statement is one atomic commit and creates one **snapshot**.
# MAGIC
# MAGIC **What the code does.** It updates one row, deletes one row, then merges a small batch that holds one existing order and one new order. The PySpark `mergeInto` API needs Spark 4.0 or later. The SQL form works on all supported versions.

# COMMAND ----------

spark.sql("UPDATE lab.basics.orders SET status = 'CANCELLED' WHERE order_id = 10")
spark.sql("DELETE FROM lab.basics.orders WHERE order_id = 11")

changes = (spark.createDataFrame(
        [(10, "cust_10", 99.0, "REOPENED"), (5000, "cust_new", 10.0, "NEW")],
        "order_id BIGINT, customer STRING, amount DOUBLE, status STRING")
    .withColumn("amount", F.col("amount").cast("decimal(10,2)"))
    .withColumn("order_ts", F.expr("TIMESTAMP'2026-01-03 00:00:00'"))
    .alias("s"))

(changes.mergeInto("lab.basics.orders", F.expr("orders.order_id = s.order_id"))
    .whenMatched().updateAll()
    .whenNotMatched().insertAll()
    .merge())

spark.table("lab.basics.orders").where("order_id IN (10, 11, 5000)").show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. The same merge in SQL
# MAGIC **Concept.** SQL `MERGE INTO` is what you will see most often in Iceberg projects. If two source rows match one target row, Iceberg raises an error, as Delta does. Always deduplicate the source first.

# COMMAND ----------

changes.createOrReplaceTempView("order_changes")
spark.sql("""
MERGE INTO lab.basics.orders t
USING (SELECT * FROM order_changes) s
ON t.order_id = s.order_id
WHEN MATCHED AND s.status = 'REOPENED' THEN UPDATE SET t.status = 'REOPENED_TWICE'
WHEN NOT MATCHED THEN INSERT *
""")
spark.table("lab.basics.orders").where("order_id = 10").show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. See what each statement did
# MAGIC **Concept.** Every commit records an `operation`:
# MAGIC
# MAGIC | Operation | Meaning |
# MAGIC |---|---|
# MAGIC | `append` | Only added files |
# MAGIC | `overwrite` | Added and removed data (update, merge, copy-on-write delete) |
# MAGIC | `delete` | Only removed data |
# MAGIC | `replace` | Rewrote files without changing any rows (compaction) |
# MAGIC
# MAGIC `summary` holds counts for each commit, like `operationMetrics` in Delta's `DESCRIBE HISTORY`.

# COMMAND ----------

(spark.table("lab.basics.orders.snapshots").orderBy("committed_at")
    .select("snapshot_id", "operation",
            F.col("summary")["added-data-files"].alias("added_files"),
            F.col("summary")["deleted-data-files"].alias("removed_files"),
            F.col("summary")["total-records"].alias("total_records"))
    .show(truncate=False))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Drop a table
# MAGIC **Concept.** This differs from what you may expect:
# MAGIC - `DROP TABLE t` removes the table from the **catalog**. Since Iceberg 0.14, the files stay.
# MAGIC - `DROP TABLE t PURGE` also deletes the files.
# MAGIC
# MAGIC Unity Catalog managed tables behave differently, because Unity Catalog owns the files and deletes them later.

# COMMAND ----------

folder = table_dir("lab.basics.shipped_orders")
spark.sql("DROP TABLE lab.basics.shipped_orders")
print("Files left after DROP:", len(glob.glob(f"{folder}/data/**/*.parquet", recursive=True)))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Key points
# MAGIC 1. Prefer `writeTo` in PySpark. It matches by name and makes overwrite behavior explicit.
# MAGIC 2. Every write statement is one snapshot.
# MAGIC 3. `DROP TABLE` does not delete files unless you add `PURGE`.
# MAGIC
# MAGIC **Try it yourself:** write a merge that deletes rows when the source has `status = 'DELETE'`, then check the `operation` it recorded.
# MAGIC
# MAGIC **Next:** `02_architecture/01_metadata_tree`
