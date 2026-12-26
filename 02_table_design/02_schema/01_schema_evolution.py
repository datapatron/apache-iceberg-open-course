# Databricks notebook source
# MAGIC %md
# MAGIC # Schema evolution
# MAGIC **Goal:** change columns safely, and explain why column IDs make this work.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC The next cell starts (or reuses) the open-source Iceberg lab on this driver and points `spark` at it. The first run takes a few minutes, later runs take seconds.

# COMMAND ----------

# MAGIC %run ../../00_setup/lab_setup

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Columns are IDs, not names
# MAGIC **Concept.** Iceberg gives every column a permanent integer ID and writes that ID into the Parquet files. A read matches columns **by ID**. The name is only a label.
# MAGIC
# MAGIC This prevents two classic errors of name-based or position-based tables:
# MAGIC - Rename a column, and old data turns to NULL.
# MAGIC - Drop a column and later add one with the same name, and the **old data comes back**.

# COMMAND ----------

fresh_namespace("schema_evo")
spark.sql("CREATE TABLE lab.schema_evo.customers (id INT, name STRING, score FLOAT, address STRUCT<city: STRING, zip: STRING>) USING iceberg")
spark.sql("INSERT INTO lab.schema_evo.customers VALUES (1, 'Asha', 1.5, struct('Pune', '411001')), (2, 'Ben', 2.5, struct('Leeds', 'LS1'))")

def show_ids(table):
    meta_file = spark.table(f"{table}.metadata_log_entries").orderBy(F.desc("timestamp")).first()["file"]
    m = json.load(open(meta_file.replace("file:", "")))
    schema = next(s for s in m["schemas"] if s["schema-id"] == m["current-schema-id"])
    print(f"schema-id {m['current-schema-id']}:", {f["name"]: f["id"] for f in schema["fields"]})

show_ids("lab.schema_evo.customers")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Rename, reorder, add
# MAGIC **Concept.** All of these are metadata-only. No data file is rewritten. Old rows show NULL for the new column.

# COMMAND ----------

spark.sql("ALTER TABLE lab.schema_evo.customers RENAME COLUMN name TO full_name")
spark.sql("ALTER TABLE lab.schema_evo.customers ADD COLUMN email STRING AFTER full_name")
spark.sql("ALTER TABLE lab.schema_evo.customers ADD COLUMN address.country STRING")
show_ids("lab.schema_evo.customers")
spark.table("lab.schema_evo.customers").show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Drop a column, then add the same name
# MAGIC **Concept.** The new `email` gets a **new ID**. The old values keep the old ID, so they cannot reappear.

# COMMAND ----------

spark.sql("UPDATE lab.schema_evo.customers SET email = 'old@example.com'")
spark.sql("ALTER TABLE lab.schema_evo.customers DROP COLUMN email")
spark.sql("ALTER TABLE lab.schema_evo.customers ADD COLUMN email STRING")
show_ids("lab.schema_evo.customers")
spark.table("lab.schema_evo.customers").select("id", "email").show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Change a type
# MAGIC **Concept.** Only **widening** changes are allowed, because old files must stay readable without a rewrite:
# MAGIC
# MAGIC - `int` to `bigint`
# MAGIC - `float` to `double`
# MAGIC - `decimal(P, S)` to a larger P with the same S
# MAGIC
# MAGIC For anything else, add a new column and backfill it, or rewrite the table.

# COMMAND ----------

spark.sql("ALTER TABLE lab.schema_evo.customers ALTER COLUMN id TYPE BIGINT")
spark.sql("ALTER TABLE lab.schema_evo.customers ALTER COLUMN score TYPE DOUBLE")
expect_error(lambda: spark.sql("ALTER TABLE lab.schema_evo.customers ALTER COLUMN id TYPE STRING"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Required columns
# MAGIC **Concept.** You can relax `NOT NULL` to nullable. You cannot tighten a nullable column to `NOT NULL`, because Iceberg does not know whether existing rows hold NULL.

# COMMAND ----------

spark.sql("CREATE TABLE lab.schema_evo.strict (id BIGINT NOT NULL, note STRING) USING iceberg")
expect_error(lambda: spark.sql("ALTER TABLE lab.schema_evo.strict ALTER COLUMN note SET NOT NULL"))
spark.sql("ALTER TABLE lab.schema_evo.strict ALTER COLUMN id DROP NOT NULL")
spark.sql("DESCRIBE lab.schema_evo.strict").show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Evolve the schema during a write
# MAGIC **Concept.** By default an unknown column in the input fails the write, which protects you. To accept new columns you must agree in **two** places:
# MAGIC
# MAGIC 1. The table: `write.spark.accept-any-schema = true`
# MAGIC 2. The write: option `mergeSchema = true`
# MAGIC
# MAGIC Delta needs only the writer's option.

# COMMAND ----------

wider = spark.createDataFrame([(3, "vip")], "id BIGINT, tier STRING")
expect_error(lambda: wider.writeTo("lab.schema_evo.customers").append())

spark.sql("ALTER TABLE lab.schema_evo.customers SET TBLPROPERTIES ('write.spark.accept-any-schema' = 'true')")
wider.writeTo("lab.schema_evo.customers").option("mergeSchema", "true").append()
spark.table("lab.schema_evo.customers").select("id", "full_name", "tier").orderBy("id").show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Schemas and time travel
# MAGIC **Concept.** Which schema do you see when you read an old version?
# MAGIC
# MAGIC | You read by | Schema used |
# MAGIC |---|---|
# MAGIC | Snapshot ID or timestamp | The **snapshot's** schema |
# MAGIC | Tag | The **snapshot's** schema |
# MAGIC | Branch | The table's **current** schema |

# COMMAND ----------

first = spark.table("lab.schema_evo.customers.snapshots").orderBy("committed_at").first()["snapshot_id"]
print("current :", spark.table("lab.schema_evo.customers").columns)
print("snapshot:", spark.sql(f"SELECT * FROM lab.schema_evo.customers VERSION AS OF {first}").columns)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Compared with Delta
# MAGIC Delta matches by name by default. Rename and drop need **column mapping** (`delta.columnMapping.mode`), which adds the same idea of permanent IDs. Iceberg always works this way, so there is nothing to turn on.
# MAGIC
# MAGIC Delta also has `CHECK` constraints and generated columns. Iceberg v3 has neither. Constraints are in the draft v4 spec.
# MAGIC
# MAGIC ## Key points
# MAGIC 1. Reads match by column ID. This is why rename and drop are safe.
# MAGIC 2. Only widening type changes are allowed.
# MAGIC 3. `mergeSchema` needs a table property as well as the write option.
# MAGIC
# MAGIC **Next:** `03_layout/01_sort_order_and_distribution`
