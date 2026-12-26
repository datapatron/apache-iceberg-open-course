# Databricks notebook source
# MAGIC %md
# MAGIC # External engines and foreign tables
# MAGIC **Goal:** connect other engines to Unity Catalog, and read Iceberg tables that live in other catalogs.
# MAGIC
# MAGIC > **This notebook uses your normal Databricks session.** The code follows the Databricks and PyIceberg documentation as of December 2026 and was **not executed** before delivery. Section 2 needs a token and an administrator's setup, so it runs only when you fill in the widgets.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Two directions
# MAGIC **Concept.** Do not mix these up:
# MAGIC
# MAGIC | Direction | Feature | Access |
# MAGIC |---|---|---|
# MAGIC | Other engines reading or writing Unity Catalog tables | **Iceberg REST catalog** endpoint | Managed Iceberg: read and write. Delta with Iceberg reads: read only. |
# MAGIC | Databricks reading tables in Glue, Snowflake or Hive Metastore | **Foreign tables** through Lakehouse Federation | Read only |
# MAGIC
# MAGIC **Setup for direction 1**, done once by an administrator:
# MAGIC 1. Enable **external data access** on the metastore.
# MAGIC 2. Grant `EXTERNAL USE SCHEMA` on the schema to the user or service principal.
# MAGIC 3. Give the client a token or OAuth credentials.
# MAGIC
# MAGIC **Credential vending.** The client never needs its own cloud keys. Unity Catalog checks the permission and returns **temporary** storage credentials for that table. By default they expire after one hour.

# COMMAND ----------

dbutils.widgets.text("workspace_url", "", "https://<workspace-host>")
dbutils.widgets.text("uc_catalog", "main")
dbutils.widgets.text("uc_table", "default.iceberg_course_orders", "schema.table")
dbutils.widgets.text("secret_scope", "", "Secret scope that holds the token")
dbutils.widgets.text("secret_key", "", "Secret key")
ready = all(dbutils.widgets.get(w) for w in ("workspace_url", "secret_scope", "secret_key"))
print("Connection details complete:", ready)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Read the table with PyIceberg
# MAGIC **Concept.** PyIceberg is a Python library that reads and writes Iceberg **without Spark**. It is the easiest way to prove that a table is really open: this code could run on a laptop.
# MAGIC
# MAGIC It also gives you Iceberg's own view of the table, such as the snapshots.
# MAGIC
# MAGIC **Security.** Keep the token in a secret scope. Never paste it into a notebook.

# COMMAND ----------

if ready:
    import subprocess, sys
    subprocess.run([sys.executable, "-m", "pip", "install", "-q", "pyiceberg[pyarrow]"], check=True)
    from pyiceberg.catalog import load_catalog

    uc = load_catalog("uc", **{
        "type": "rest",
        "uri": dbutils.widgets.get("workspace_url").rstrip("/") + "/api/2.1/unity-catalog/iceberg-rest",
        "warehouse": dbutils.widgets.get("uc_catalog"),
        "token": dbutils.secrets.get(dbutils.widgets.get("secret_scope"), dbutils.widgets.get("secret_key")),
    })
    table = uc.load_table(dbutils.widgets.get("uc_table"))
    print(table.schema())
    print(table.inspect.snapshots().to_pandas()[["committed_at", "snapshot_id", "operation"]])
    print(table.scan(limit=5).to_pandas())
else:
    print("Skipped. Fill in the widgets to run this cell.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. The same connection from open-source Spark
# MAGIC **Concept.** This is how a Spark job on EMR or on your laptop writes to a Unity Catalog managed Iceberg table. Databricks recommends Iceberg client **1.9.2 or later**.
# MAGIC
# MAGIC ```
# MAGIC spark-submit \
# MAGIC   --packages org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0,org.apache.iceberg:iceberg-aws-bundle:1.12.0 \
# MAGIC   --conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions \
# MAGIC   --conf spark.sql.catalog.uc=org.apache.iceberg.spark.SparkCatalog \
# MAGIC   --conf spark.sql.catalog.uc.type=rest \
# MAGIC   --conf spark.sql.catalog.uc.uri=https://<workspace>/api/2.1/unity-catalog/iceberg-rest \
# MAGIC   --conf spark.sql.catalog.uc.warehouse=<uc-catalog> \
# MAGIC   --conf spark.sql.catalog.uc.token=<token> \
# MAGIC   job.py
# MAGIC ```
# MAGIC
# MAGIC **What external clients cannot do on managed tables**
# MAGIC - Run maintenance, such as expiring snapshots or removing orphans. The platform does it.
# MAGIC - Commit **equality deletes**. Row-level changes on v3 must use copy-on-write or deletion vectors. This matters for Flink upsert jobs.
# MAGIC - Create tables with `UUID`, `Fixed` or `TIME` columns.
# MAGIC
# MAGIC ## 4. Foreign Iceberg tables
# MAGIC **Concept.** Lakehouse Federation shows tables of another catalog, such as AWS Glue, Hive Metastore or Snowflake, inside Unity Catalog. The other catalog still owns the table, so access is **read-only**.
# MAGIC
# MAGIC Three limits matter:
# MAGIC - The table can be **stale** until `REFRESH FOREIGN TABLE` runs or the metadata is refreshed on access.
# MAGIC - Time travel works only for snapshots that were **already read** in Databricks.
# MAGIC - Only the `main` branch is visible.
# MAGIC
# MAGIC The next cell shows the statements. They need a connection that an administrator created.

# COMMAND ----------

print("""
-- after an administrator created the connection and the foreign catalog:
SHOW TABLES IN glue_catalog.sales;
SELECT * FROM glue_catalog.sales.orders LIMIT 10;
REFRESH FOREIGN TABLE glue_catalog.sales.orders;
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Choose the right pattern
# MAGIC | Need | Pattern |
# MAGIC |---|---|
# MAGIC | Snowflake or Trino **reads** Databricks data | Delta with Iceberg reads, or managed Iceberg |
# MAGIC | Flink or EMR **writes** to a table that Databricks also uses | Managed Iceberg and the REST catalog |
# MAGIC | Databricks **reads** tables that another team owns in Glue | Foreign tables |
# MAGIC | Two catalogs both want to own one table | **Do not do this.** One table has one catalog. |
# MAGIC
# MAGIC The last row is the most important rule of the topic. The catalog decides commits, so a table with two catalogs has two truths.
# MAGIC
# MAGIC ## Sources
# MAGIC - [Access Databricks tables from Apache Iceberg clients](https://docs.databricks.com/aws/en/external-access/iceberg)
# MAGIC - [Foreign tables](https://docs.databricks.com/aws/en/tables/foreign)
# MAGIC
# MAGIC **Next:** `08_migration/01_to_iceberg/01_from_parquet`
