# Databricks notebook source
# MAGIC %md
# MAGIC # Upgrade to v3, and what v4 changes
# MAGIC **Goal:** upgrade a table without surprises, and talk about v4 correctly.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC The next cell starts (or reuses) the open-source Iceberg lab on this driver and points `spark` at it. The first run takes a few minutes, later runs take seconds.

# COMMAND ----------

# MAGIC %run ../../00_setup/lab_setup

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Upgrade in place
# MAGIC **Concept.** An upgrade is a metadata change. No data file is rewritten. It is also **one-way**: an engine refuses to go back to v2.

# COMMAND ----------

fresh_namespace("upgrade")
spark.sql("""CREATE TABLE lab.upgrade.t (id BIGINT, v STRING) USING iceberg
             TBLPROPERTIES ('format-version' = '2', 'write.delete.mode' = 'merge-on-read')""")
spark.sql("INSERT INTO lab.upgrade.t SELECT /*+ COALESCE(1) */ id, 'a' FROM range(6)")
spark.sql("DELETE FROM lab.upgrade.t WHERE id = 1")
live_files("lab.upgrade.t").select("kind", "file_format", "record_count").show()

spark.sql("ALTER TABLE lab.upgrade.t SET TBLPROPERTIES ('format-version' = '3')")
expect_error(lambda: spark.sql("ALTER TABLE lab.upgrade.t SET TBLPROPERTIES ('format-version' = '2')"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. What happens to old delete files
# MAGIC **Concept.** Existing v2 position delete files **stay valid**. No new ones may be written. The next time a writer deletes rows in the same data file, it must merge the old positions into a new deletion vector.
# MAGIC
# MAGIC **What the code does.** It deletes a second row. The Parquet delete file disappears from the current snapshot, and one Puffin file with **2** positions replaces it.

# COMMAND ----------

print("right after the upgrade:")
live_files("lab.upgrade.t").select("kind", "file_format", "record_count").show()
spark.sql("DELETE FROM lab.upgrade.t WHERE id = 2")
print("after the next delete:")
live_files("lab.upgrade.t").select("kind", "file_format", "record_count").show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. What happens to row IDs
# MAGIC **Concept.** Snapshots from before the upgrade have no row IDs. IDs are assigned by the **first commit after** the upgrade. Until then `_row_id` is NULL.

# COMMAND ----------

spark.sql("CREATE TABLE lab.upgrade.ids (id BIGINT) USING iceberg")
spark.sql("INSERT INTO lab.upgrade.ids SELECT /*+ COALESCE(1) */ id FROM range(3)")
spark.sql("ALTER TABLE lab.upgrade.ids SET TBLPROPERTIES ('format-version' = '3')")
print("after the upgrade :", [tuple(r) for r in spark.sql("SELECT id, _row_id FROM lab.upgrade.ids ORDER BY id").collect()])
spark.sql("INSERT INTO lab.upgrade.ids VALUES (100)")
print("after next commit :", [tuple(r) for r in spark.sql("SELECT id, _row_id FROM lab.upgrade.ids ORDER BY id").collect()])

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. If you must go back
# MAGIC **Concept.** There is no standard downgrade. You can write the data into a new v2 table and switch readers to it. You lose the history, the row IDs and the v3 types.
# MAGIC
# MAGIC On Databricks, the docs describe a way back for managed tables: `RESTORE` to a version from before the upgrade, with a setting that allows a protocol downgrade. That discards the changes made since.

# COMMAND ----------

spark.table("lab.upgrade.t").writeTo("lab.upgrade.t_v2_copy").using("iceberg").tableProperty("format-version", "2").createOrReplace()
print("rows copied:", spark.table("lab.upgrade.t_v2_copy").count(), "| snapshots in the copy:", spark.table("lab.upgrade.t_v2_copy.snapshots").count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. A checklist before you upgrade
# MAGIC 1. List **every reader and writer** of the table, with versions. One old Trino or Flink job is enough to block you.
# MAGIC 2. Check that each one can read deletion vectors, and that each writer can write v3.
# MAGIC 3. Try it on a copy, with your real jobs.
# MAGIC 4. Tag the last v2 snapshot, so that you can still read it.
# MAGIC 5. Upgrade. Then watch jobs of other teams for a few days.
# MAGIC
# MAGIC **When it is worth it:** many small updates (deletion vectors), semi-structured data (variant), or incremental processing on merge-on-read tables (row lineage). For an append-only table with simple types, v3 gives you little.
# MAGIC
# MAGIC ## 6. The draft v4 spec
# MAGIC **Concept.** As of December 2026 the spec says that v4 is **under active development and not formally adopted**. Do not plan production work on it. The direction is still good to know:
# MAGIC
# MAGIC | Change in the draft | Problem it solves |
# MAGIC |---|---|
# MAGIC | **Adaptive metadata tree**: one root manifest per snapshot replaces the manifest list and can hold data files directly | A small commit today writes several metadata files |
# MAGIC | A data file and its deletion vector share **one entry** | Data and deletes are planned separately today |
# MAGIC | **Relative paths** in metadata | Moving or copying a table means rewriting all paths today |
# MAGIC | New **equality deletes** are forbidden | They push the cost to every reader |
# MAGIC | **Column files** | Updating one column rewrites whole rows today |
# MAGIC | **Constraints** | v3 has none |
# MAGIC | File-system tables (Hadoop catalog style) are removed | Commits by rename are unsafe on object stores |
# MAGIC
# MAGIC **A good interview sentence:** "v2 made row changes possible, v3 made them cheap to read, and the v4 draft makes small commits cheap to write."
# MAGIC
# MAGIC ## 7. Move a table today: absolute paths
# MAGIC **Concept.** Up to v3, metadata holds **absolute** paths. If you copy the folder to another bucket, the copy still points to the old files. The procedure `rewrite_table_path` creates metadata with new paths, and gives you a list of files to copy.
# MAGIC
# MAGIC The demo uses the v2 copy from section 4. On a table that was upgraded from v2 to v3, this procedure failed with an internal error in our test with Iceberg 1.12.0, so test it on your own tables first.

# COMMAND ----------

source_dir = table_dir("lab.upgrade.t_v2_copy")
result = spark.sql(f"""CALL lab.system.rewrite_table_path(table => 'upgrade.t_v2_copy',
    source_prefix => '{source_dir}', target_prefix => 's3://new-bucket/t')""").first()
print("latest metadata:", result["latest_version"])
plan_rows = spark.read.csv(result["file_list_location"])
print("files to copy:", plan_rows.count())
print("example target:", plan_rows.select("_c1").first()[0])

# COMMAND ----------

# MAGIC %md
# MAGIC ## Key points
# MAGIC 1. The upgrade is quick, in place and one-way. The risk is other engines, not the data.
# MAGIC 2. Old position deletes stay valid and are merged into deletion vectors over time.
# MAGIC 3. v4 is a draft. Say so.
# MAGIC
# MAGIC **Next:** `07_databricks/01_managed_iceberg/01_managed_tables`
