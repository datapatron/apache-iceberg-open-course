# Databricks notebook source
# MAGIC %md
# MAGIC # Interview questions: format v3 and Databricks
# MAGIC Each answer is in the next cell. Facts about products are from the official docs, checked in **December 2026**. Check them again before an interview.
# MAGIC
# MAGIC Related notebooks: `06_format_versions`, `07_databricks`

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q1. What is new in Iceberg v3?
# MAGIC *Level: basic. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** Start with three: **deletion vectors**, **row lineage** and the **variant** type.
# MAGIC
# MAGIC Then: column default values, geometry and geography types, nanosecond timestamps, multi-argument transforms, and table encryption keys.
# MAGIC
# MAGIC **Why it matters:** cheaper row-level changes, incremental processing, and semi-structured data. The deletion vector format also brings Iceberg and Delta closer together.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q2. What is row lineage, and what can you not do with it?
# MAGIC *Level: intermediate. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** Each row has a stable `_row_id` and a `_last_updated_sequence_number`. Both survive compaction. So a consumer can ask for "all rows changed since commit 120".
# MAGIC
# MAGIC **Limits:**
# MAGIC - Deleted rows are not listed, because they are gone.
# MAGIC - Rows changed through equality deletes get a new ID.
# MAGIC - The IDs are unique in the table but not gapless, and they are not a business key.
# MAGIC - Snapshots from before the upgrade to v3 have no IDs.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q3. How do you upgrade a table from v2 to v3, and how do you go back?
# MAGIC *Level: intermediate. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** Upgrade: set `format-version` to 3. It changes metadata only. Old position delete files stay valid, and are merged into deletion vectors as writers touch those files.
# MAGIC
# MAGIC Going back: there is **no standard downgrade**. You copy the data to a new v2 table. On Databricks, the docs describe `RESTORE` to an earlier version with a protocol downgrade setting, which gives up the later changes.
# MAGIC
# MAGIC So the real work comes **before**: check that every reader and writer supports v3.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q4. What is a managed Iceberg table on Databricks?
# MAGIC *Level: intermediate. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** A table created with `USING ICEBERG` in Unity Catalog. Unity Catalog is the Iceberg catalog and owns the files. Databricks and external engines can both **read and write** it, the latter through the Iceberg REST endpoint.
# MAGIC
# MAGIC Databricks runs the maintenance through predictive optimization, and layout is managed with liquid clustering.
# MAGIC
# MAGIC **Requirements:** Databricks Runtime 16.4 LTS or above, and 18 LTS for v3. The feature became generally available in May 2026.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q5. Which open-source Iceberg features do you lose on Databricks managed Iceberg?
# MAGIC *Level: intermediate. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** Branches and tags, expression transforms such as `days()` and `bucket()`, table sort orders on write, and position or equality deletes on v2 tables. Partition evolution works only from external engines. Only Parquet is supported.
# MAGIC
# MAGIC In return you get Unity Catalog governance, automatic maintenance and liquid clustering.
# MAGIC
# MAGIC **Decision:** if write-audit-publish with branches is central to the design, this is a real gap. The workaround is a staging table plus a merge.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q6. UniForm or managed Iceberg?
# MAGIC *Level: intermediate. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** **UniForm** (now "Iceberg reads") keeps Delta as the source of truth and also writes Iceberg metadata, asynchronously. Iceberg clients can only read.
# MAGIC
# MAGIC **Managed Iceberg** is a native Iceberg table. External engines can write.
# MAGIC
# MAGIC **Decision:** other engines only read, and the pipeline is Delta: UniForm. Another engine must write: managed Iceberg. The price of the second is losing Delta-only features.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q7. Can you use deletion vectors on a Delta table that Iceberg clients read?
# MAGIC *Level: senior. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** Only with **v3** compatibility (`delta.enableIcebergCompatV3`), and then every Iceberg client must support v3. With `IcebergCompatV2`, deletion vectors must be off, because v2 readers do not know them. They would return deleted rows.
# MAGIC
# MAGIC **Cost:** turning on V2 compatibility on a table that already has deletion vectors needs a `REORG`, which rewrites files.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q8. What is credential vending, and why does it matter?
# MAGIC *Level: senior. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** The engine asks the catalog for a table. The catalog checks the permission and returns **short-lived** storage credentials for that table's location. By default they last one hour on Unity Catalog.
# MAGIC
# MAGIC Without it, every engine needs broad, long-lived access to the bucket. Then anyone with the bucket key can bypass table permissions.
# MAGIC
# MAGIC **Limit:** the credentials cover files, not rows. A client that reads files directly cannot be trusted with row filters or column masks. That needs enforcement in the engine or on the server.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q9. What happens if you install the open-source Iceberg JAR on a Databricks cluster?
# MAGIC *Level: senior. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** Databricks Runtime has its own `iceberg` data source. The JAR registers a second one with the same name, and operations fail with "Multiple sources found for iceberg". Databricks states that external Iceberg JARs are no longer supported.
# MAGIC
# MAGIC **Right way:** managed Iceberg tables, or an external engine for operations that Databricks does not offer.
# MAGIC
# MAGIC (The lab of this course avoids the conflict by running open-source Spark as a **separate process**. That is fine for learning and not a production pattern.)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q10. What do you know about Iceberg v4?
# MAGIC *Level: senior. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** First the status: as of December 2026 it is a **draft** and not adopted. I would not plan production work on it.
# MAGIC
# MAGIC The main direction is cheaper **small commits**. A single root manifest replaces the manifest list and can hold data files directly. The draft also has relative paths, which makes tables movable, puts a data file and its deletion vector into one entry, adds column files and constraints, and forbids new equality deletes.
# MAGIC
# MAGIC **One-sentence story:** v2 made row changes possible, v3 made them cheap to read, v4 aims to make small commits cheap to write.
