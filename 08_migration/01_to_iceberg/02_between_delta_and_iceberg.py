# Databricks notebook source
# MAGIC %md
# MAGIC # Between Delta and Iceberg
# MAGIC **Goal:** decide whether to convert at all, and choose the method.
# MAGIC
# MAGIC This notebook is mostly about the decision. The commands need your workspace, so the code cell only prints them. They follow the Databricks docs and were not run while writing this course.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Ask first: do you need to convert?
# MAGIC **Concept.** Both formats store Parquet and differ in metadata. The usual reason to convert is **interoperability**, and there is often a cheaper way:
# MAGIC
# MAGIC | Real need | Cheaper than converting |
# MAGIC |---|---|
# MAGIC | Snowflake or Trino must **read** a Delta table | Turn on Iceberg reads (UniForm). No conversion. |
# MAGIC | Databricks must **read** an Iceberg table in Glue | Foreign table |
# MAGIC | Another engine must **write** too | A real reason: managed Iceberg |
# MAGIC | "Iceberg is the standard now" | Not a reason by itself. A conversion brings risk and no benefit for users. |

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Delta to Iceberg on Databricks
# MAGIC | Method | Copies data | Keeps history | Notes |
# MAGIC |---|---|---|---|
# MAGIC | Iceberg reads (UniForm) | No | Yes, in Delta | Read-only for Iceberg clients |
# MAGIC | CTAS to `USING ICEBERG` | Yes | No | Simple, and you can choose new clustering keys |
# MAGIC
# MAGIC **What is lost with CTAS.** Table history, constraints, generated and identity columns, and change data feed. Streaming jobs need new checkpoints, because a checkpoint belongs to the source table.
# MAGIC
# MAGIC **What the code does.** It prints the statements for a table with that name in your schema. Change the names, then run them in a SQL cell.

# COMMAND ----------

source, target = "main.sales.orders", "main.sales.orders_iceberg"
print(f"""
-- 1. full copy
CREATE TABLE {target} USING ICEBERG CLUSTER BY (customer_id)
TBLPROPERTIES ('format-version' = '3')
AS SELECT * FROM {source};

-- 2. catch up with the changes since the copy (needs change data feed on the source, and the version of step 1)
SELECT * FROM table_changes('{source}', <version_of_step_1 + 1>);

-- 3. validate, then switch the writers, then the readers
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Iceberg to Delta on Databricks
# MAGIC Databricks documents two ways for **Parquet-based** Iceberg tables. Check the current pages for the limits:
# MAGIC
# MAGIC - `CONVERT TO DELTA`: in place, one-time. It writes a Delta log next to the existing files.
# MAGIC - `CLONE`: a shallow or deep clone that you can repeat to pick up new data. A good choice for a gradual migration.
# MAGIC
# MAGIC Tables with merge-on-read delete files are a common obstacle. Compact the table first, so that no delete files remain.
# MAGIC
# MAGIC ## 4. What changes for the team
# MAGIC Changing the format is the easy part. Plan for these:
# MAGIC
# MAGIC | Area | From Delta habit | To Iceberg habit |
# MAGIC |---|---|---|
# MAGIC | Access by path | `delta.\`/path\`` works | Always go through the catalog |
# MAGIC | Maintenance | `OPTIMIZE`, `VACUUM` | Five procedures in the right order, or a managed platform |
# MAGIC | Upserts from streams | Change data feed downstream | Changelog view limits, or row lineage |
# MAGIC | Undo | `RESTORE` | `rollback_to_snapshot` |
# MAGIC | Test on real data | Shallow clone | Branch |
# MAGIC
# MAGIC ## 5. A decision you can defend in an interview
# MAGIC > "I would not convert a Delta table only because Iceberg is popular. If other engines only read, I turn on Iceberg reads. If they must write, I move that table to managed Iceberg with a full copy, catch up with change data feed, validate by hash, and switch writers before readers. The main cost is not the copy. It is every job that depends on Delta-only features."
# MAGIC
# MAGIC ## Sources
# MAGIC - [Migrate data to Delta Lake](https://docs.databricks.com/aws/en/ingestion/data-migration/)
# MAGIC - [Read Delta tables with Iceberg clients](https://docs.databricks.com/aws/en/delta/iceberg-reads)
# MAGIC
# MAGIC **Next:** `09_capstone/01_project/01_cdc_pipeline`
