# Databricks notebook source
# MAGIC %md
# MAGIC # Format v3: row lineage, variant and the other new features
# MAGIC **Goal:** know what v3 adds, try the parts that open-source Spark supports today, and know which parts it does not.
# MAGIC
# MAGIC Deletion vectors are also a v3 feature. They have their own notebook in folder `03`.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC The next cell starts (or reuses) the open-source Iceberg lab on this driver and points `spark` at it. The first run takes a few minutes, later runs take seconds.

# COMMAND ----------

# MAGIC %run ../../00_setup/lab_setup

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. What each format version added
# MAGIC | Version | Main additions |
# MAGIC |---|---|
# MAGIC | v1 | Tables on immutable files: snapshots, hidden partitioning, schema evolution |
# MAGIC | v2 | Row-level deletes (position and equality delete files), sequence numbers |
# MAGIC | v3 | Deletion vectors, row lineage, `variant`, default values, geospatial types, nanosecond timestamps, encryption keys, multi-argument transforms |
# MAGIC | v4 | **Draft.** Not adopted yet. See the next notebook. |
# MAGIC
# MAGIC **Library version and format version are different things.** Iceberg 1.12 is a library release. It still creates **v2** tables by default. You ask for v3 with a table property.

# COMMAND ----------

fresh_namespace("v3")
spark.sql("CREATE TABLE lab.v3.default_version (id BIGINT) USING iceberg")
spark.sql("SHOW TBLPROPERTIES lab.v3.default_version").where("key = 'format-version'").show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Row lineage
# MAGIC **Concept.** In v3 every row has two hidden fields:
# MAGIC
# MAGIC | Field | Meaning |
# MAGIC |---|---|
# MAGIC | `_row_id` | A stable ID, kept when the row is updated or compacted |
# MAGIC | `_last_updated_sequence_number` | The commit that last changed the row |
# MAGIC
# MAGIC It is mandatory in v3, so you cannot turn it off. Delta calls the same idea **row tracking**.
# MAGIC
# MAGIC **How it stays cheap.** The IDs are normally not stored. A file has a `first_row_id`, and the row's ID is that number plus its position. The value is written into the file only when a row moves to another file.

# COMMAND ----------

spark.sql("""CREATE TABLE lab.v3.customers (id BIGINT, tier STRING) USING iceberg
             TBLPROPERTIES ('format-version' = '3', 'write.update.mode' = 'merge-on-read', 'write.delete.mode' = 'merge-on-read')""")
spark.sql("INSERT INTO lab.v3.customers SELECT /*+ COALESCE(1) */ id, 'basic' FROM range(1, 6)")
spark.sql("UPDATE lab.v3.customers SET tier = 'gold' WHERE id = 3")
spark.sql("INSERT INTO lab.v3.customers VALUES (6, 'basic')")

def lineage():
    spark.sql("SELECT *, _row_id, _last_updated_sequence_number AS last_seq FROM lab.v3.customers ORDER BY id").show()
lineage()

# COMMAND ----------

# MAGIC %md
# MAGIC Row 3 kept its `_row_id` although it now lives in another file, and its `last_seq` is 2. The IDs are unique but **not** gapless: customer 6 has `_row_id` 6, because the updated file reserved a number. Never use them as a business key.
# MAGIC
# MAGIC ## 3. Lineage survives compaction
# MAGIC **Concept.** Compaction moves every row to a new file but changes no values. So both fields must stay the same. This is what makes them useful: a consumer does not mistake a compaction for a change.

# COMMAND ----------

spark.sql("CALL lab.system.rewrite_data_files(table => 'v3.customers', options => map('rewrite-all', 'true'))")
lineage()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Use lineage for incremental processing
# MAGIC **Concept.** Keep the last sequence number that you processed. Rows with a higher `_last_updated_sequence_number` were inserted or updated since then. This works with merge-on-read tables, where the changelog view fails.
# MAGIC
# MAGIC **Two limits:**
# MAGIC - **Deleted rows do not appear**, because they are gone. Detect them by comparing keys or `_row_id` with the target.
# MAGIC - Rows changed through **equality deletes** get a new `_row_id`, because that writer never read the old row.

# COMMAND ----------

last_processed = spark.table("lab.v3.customers.entries").agg(F.max("sequence_number")).first()[0]
spark.sql("UPDATE lab.v3.customers SET tier = 'silver' WHERE id = 1")
spark.sql("INSERT INTO lab.v3.customers VALUES (7, 'basic')")
spark.sql("DELETE FROM lab.v3.customers WHERE id = 5")
spark.sql(f"""SELECT id, tier, _row_id, _last_updated_sequence_number AS last_seq
              FROM lab.v3.customers WHERE _last_updated_sequence_number > {last_processed} ORDER BY id""").show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Variant: semi-structured data
# MAGIC **Concept.** `VARIANT` stores JSON-like data in a binary form. Compared with a JSON string:
# MAGIC - No text parsing on each read
# MAGIC - Types are kept
# MAGIC - With **shredding**, common fields become real Parquet columns, which allows pruning
# MAGIC
# MAGIC Use `parse_json` to write, and `:` or `variant_get` to read. The syntax matches Databricks.

# COMMAND ----------

spark.sql("CREATE TABLE lab.v3.events (id BIGINT, payload VARIANT) USING iceberg TBLPROPERTIES ('format-version' = '3', 'write.parquet.shred-variants' = 'true')")
spark.sql("""INSERT INTO lab.v3.events
SELECT 1, parse_json('{"type": "click", "pos": {"x": 10, "y": 20}}') UNION ALL
SELECT 2, parse_json('{"type": "buy", "items": [{"sku": "A", "qty": 2}, {"sku": "B", "qty": 1}]}')""")
spark.sql("""SELECT id, payload:type::string AS type, payload:pos.x::int AS x,
                    variant_get(payload, '$.items[0].sku', 'string') AS first_sku FROM lab.v3.events ORDER BY id""").show()
expect_error(lambda: spark.sql("CREATE TABLE lab.v3.too_old (v VARIANT) USING iceberg TBLPROPERTIES ('format-version' = '2')"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Default values: in the spec, not in every engine
# MAGIC **Concept.** v3 defines two defaults per column:
# MAGIC
# MAGIC - `initial-default`: the value that **old rows** show for a column added later. No rewrite is needed.
# MAGIC - `write-default`: the value for **new rows** that do not supply one.
# MAGIC
# MAGIC **The lesson here is about support.** The spec has the feature, but this Spark version cannot set defaults on Iceberg tables. Databricks supports write defaults on managed v3 tables, but not initial defaults. Always separate three questions: is it in the spec, in the library, and in my engine?

# COMMAND ----------

expect_error(lambda: spark.sql("ALTER TABLE lab.v3.customers ADD COLUMN region STRING DEFAULT 'EU'"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Who supports what
# MAGIC | v3 feature | Open-source Spark with Iceberg 1.12 (tested here) | Databricks managed Iceberg (from its docs, December 2026) |
# MAGIC |---|---|---|
# MAGIC | Deletion vectors | Yes | Yes, on by default for new v3 tables |
# MAGIC | Row lineage | Yes | Yes |
# MAGIC | Variant | Yes | Yes |
# MAGIC | Write defaults | Cannot be set from Spark SQL | Yes |
# MAGIC | Initial defaults | Cannot be set from Spark SQL | No |
# MAGIC | Geometry, geography | Not tested here | Yes |
# MAGIC | Nanosecond timestamps, unknown type | Not tested here | No |
# MAGIC | Runtime needed | Format v3 table property | Databricks Runtime 18 LTS or above |
# MAGIC
# MAGIC Check the current docs before you quote this table. It changes often.
# MAGIC
# MAGIC ## Key points
# MAGIC 1. The three v3 features to mention first: deletion vectors, row lineage, variant.
# MAGIC 2. Row lineage finds inserts and updates. It does not list deletes.
# MAGIC 3. Spec support, library support and engine support are three different things.
# MAGIC
# MAGIC **Next:** `02_upgrades/01_upgrade_to_v3_and_v4_outlook`
