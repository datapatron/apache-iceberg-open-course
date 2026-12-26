# Databricks notebook source
# MAGIC %md
# MAGIC # Delta tables that Iceberg clients can read (UniForm)
# MAGIC **Goal:** expose a Delta table to Iceberg readers, and know the limits.
# MAGIC
# MAGIC > **This notebook uses your normal Databricks session.** The code follows the Databricks documentation as of December 2026 and was **not executed** before delivery.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. How it works
# MAGIC **Concept.** The data stays in Delta. After a Delta commit, Databricks **also** writes Iceberg metadata that points to the **same Parquet files**. An Iceberg client then reads the table through Unity Catalog's Iceberg REST endpoint. Databricks now calls the feature **Iceberg reads**. The older name is **UniForm**.
# MAGIC
# MAGIC Three facts decide most questions:
# MAGIC 1. It is **read-only** for Iceberg clients. Delta remains the only write path.
# MAGIC 2. Metadata is generated **asynchronously**. An Iceberg reader can be slightly behind, and several fast Delta commits may become one Iceberg snapshot.
# MAGIC 3. No data is copied.

# COMMAND ----------

dbutils.widgets.text("catalog", "main")
dbutils.widgets.text("schema", "default")
NS = f"`{dbutils.widgets.get('catalog')}`.`{dbutils.widgets.get('schema')}`"
TABLE = f"{NS}.iceberg_course_uniform"
print(TABLE)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Create a Delta table with Iceberg reads
# MAGIC **Concept.** Three properties are needed. **Column mapping** is one of them, because Iceberg matches columns by ID and plain Delta matches by name.

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {TABLE} (id BIGINT, name STRING)
TBLPROPERTIES (
  'delta.columnMapping.mode' = 'id',
  'delta.enableIcebergCompatV2' = 'true',
  'delta.universalFormat.enabledFormats' = 'iceberg')
""")
spark.sql(f"INSERT INTO {TABLE} VALUES (1, 'a'), (2, 'b')")
display(spark.sql(f"SELECT * FROM {TABLE}"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Check the Iceberg metadata
# MAGIC **Concept.** `DESCRIBE EXTENDED` has a section about the Iceberg conversion. `converted_delta_version` tells you which Delta version Iceberg readers see. If it stays behind, start a sync by hand with `MSCK REPAIR TABLE ... SYNC METADATA`.

# COMMAND ----------

info = spark.sql(f"DESCRIBE EXTENDED {TABLE}")
display(info.where("lower(col_name) LIKE '%metadata%' OR lower(col_name) LIKE '%converted%' OR lower(col_name) LIKE '%uniform%'"))
spark.sql(f"MSCK REPAIR TABLE {TABLE} SYNC METADATA")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Deletion vectors: v2 or v3 compatibility
# MAGIC **Concept.** Iceberg v2 readers do not know deletion vectors. This gives two modes:
# MAGIC
# MAGIC | Property | Deletion vectors | Who can read |
# MAGIC |---|---|---|
# MAGIC | `delta.enableIcebergCompatV2` | Must be **off** | Iceberg v2 and v3 clients |
# MAGIC | `delta.enableIcebergCompatV3` | Allowed | Iceberg **v3** clients only. Needs Databricks Runtime 18 LTS or above. |
# MAGIC
# MAGIC If an existing table already has deletion vectors, `REORG TABLE ... APPLY (UPGRADE UNIFORM(ICEBERG_COMPAT_VERSION=2))` rewrites the files. On a large table this is expensive, so check first.

# COMMAND ----------

print(f"REORG TABLE {TABLE} APPLY (UPGRADE UNIFORM(ICEBERG_COMPAT_VERSION=2))")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Compare the options
# MAGIC | | Delta with Iceberg reads | Managed Iceberg |
# MAGIC |---|---|---|
# MAGIC | Source of truth | Delta log | Iceberg metadata |
# MAGIC | External Iceberg **reads** | Yes | Yes |
# MAGIC | External Iceberg **writes** | **No** | Yes |
# MAGIC | Freshness for Iceberg readers | Asynchronous | Same commit |
# MAGIC | Delta-only features | Yes, within the compatibility limits | No |
# MAGIC
# MAGIC **Trap question: "Can Snowflake write to my Delta table through UniForm?"** No. UniForm only exposes metadata for reading. If two engines must write, use managed Iceberg.
# MAGIC
# MAGIC **Limits to remember:** `VOID` types are not supported, the table must be accessed by name and not by path, and Delta's change data feed is not visible to Iceberg clients.
# MAGIC
# MAGIC ## Source
# MAGIC - [Read Delta tables with Iceberg clients](https://docs.databricks.com/aws/en/delta/iceberg-reads)
# MAGIC
# MAGIC **Next:** `02_external_engines_and_foreign_tables`
