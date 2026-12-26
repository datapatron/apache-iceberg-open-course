# Databricks notebook source
# MAGIC %md
# MAGIC # Delete files and deletion vectors
# MAGIC **Goal:** open each kind of delete file, and explain the rule that decides which delete applies to which data.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC The next cell starts (or reuses) the open-source Iceberg lab on this driver and points `spark` at it. The first run takes a few minutes, later runs take seconds.

# COMMAND ----------

# MAGIC %run ../../00_setup/lab_setup

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Three formats
# MAGIC | Format | Stores | Allowed in | Written by |
# MAGIC |---|---|---|---|
# MAGIC | **Position delete file** | (file path, row position) pairs, as Parquet | v2 only. New ones are forbidden in v3. | Spark |
# MAGIC | **Equality delete file** | Column values, such as `id = 5` | v2 and v3. The draft v4 spec forbids new ones. | Flink, and other streaming writers |
# MAGIC | **Deletion vector (DV)** | A compressed bitmap of positions for **one** data file, inside a Puffin file | v3 and later | Spark, Databricks and others |
# MAGIC
# MAGIC **Why equality deletes exist.** A streaming writer knows the key it wants to delete, but finding its position needs a read of the table. An equality delete skips that lookup, so writes are very fast. The cost moves to **every reader**, which must compare values for all older rows in scope.

# COMMAND ----------

fresh_namespace("deletes")
for v in (2, 3):
    (spark.range(0, 1000, 1, 1).selectExpr("id", "id * 2 AS amount")
        .writeTo(f"lab.deletes.t_v{v}").using("iceberg").tableProperty("format-version", str(v))
        .tableProperty("write.delete.mode", "merge-on-read").create())
    spark.sql(f"DELETE FROM lab.deletes.t_v{v} WHERE id IN (3, 7, 500)")
    live_files(f"lab.deletes.t_v{v}").show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Open a v2 position delete file
# MAGIC **Concept.** It is a plain Parquet file with two columns, `file_path` and `pos`. The path is repeated for each row, and a reader must join these rows with the data file.

# COMMAND ----------

delete_file = spark.table("lab.deletes.t_v2.delete_files").first()["file_path"]
(spark.read.parquet(delete_file)
    .select(F.element_at(F.split("file_path", "/"), -1).alias("data_file"), "pos").show(truncate=False))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Open a v3 deletion vector
# MAGIC **Concept.** A DV is a **Roaring bitmap** inside a **Puffin** file. Puffin is Iceberg's small container format for blobs. The manifest entry stores three facts that let a reader fetch exactly one bitmap: `referenced_data_file`, `content_offset` and `content_size_in_bytes`.
# MAGIC
# MAGIC **What the code does.** It reads the metadata, then parses the Puffin footer. The footer is JSON and starts and ends with the magic bytes `PFA1`.

# COMMAND ----------

dv = spark.table("lab.deletes.t_v3.delete_files").first()
print("applies to   :", os.path.basename(dv["referenced_data_file"]))
print("offset, size :", dv["content_offset"], dv["content_size_in_bytes"], "| deleted rows:", dv["record_count"])

raw = open(dv["file_path"].replace("file:", ""), "rb").read()
footer_size = int.from_bytes(raw[-12:-8], "little")
print("magic        :", raw[:4], raw[-4:])
print(json.dumps(json.loads(raw[-12 - footer_size:-12]), indent=1)[:700])

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. At most one deletion vector per data file
# MAGIC **Concept.** This is the main improvement of v3. In v2, the spec allows ten small deletes to leave ten delete files for one data file, and readers must merge them all. In v3 the **writer** must merge the old bitmap with the new positions and write one replacement. Read cost stays bounded.
# MAGIC
# MAGIC **What the code does.** It deletes one row at a time, five times, in both tables.

# COMMAND ----------

for v in (2, 3):
    for i in range(5):
        spark.sql(f"DELETE FROM lab.deletes.t_v{v} WHERE id = {600 + i}")
    d = spark.table(f"lab.deletes.t_v{v}.delete_files")
    print(f"v{v}: {d.count()} delete file(s), {d.agg(F.sum('record_count')).first()[0]} deleted positions,",
          scan_report(spark.table(f"lab.deletes.t_v{v}")))

# COMMAND ----------

# MAGIC %md
# MAGIC **Read this result with care.** Both tables show one delete file. The current Spark writer is polite: for v2 it also replaces the older delete file of the same data file. Nothing in the v2 spec forces that, so other engines and older versions may leave many files. In v3 the rule is part of the **spec**, so every writer must follow it.
# MAGIC
# MAGIC ## 5. Sequence numbers: which delete applies to which data
# MAGIC **Concept.** A delete must affect only rows that existed **before** it. Suppose you delete `id = 5` and later insert `id = 5` again. The new row must survive.
# MAGIC
# MAGIC Iceberg compares **data sequence numbers**, the commit counter:
# MAGIC
# MAGIC | Delete type | Applies when |
# MAGIC |---|---|
# MAGIC | Position delete or DV | data sequence **<=** delete sequence |
# MAGIC | Equality delete | data sequence **<** delete sequence |
# MAGIC
# MAGIC Equality deletes use strict "less than" so that a writer can delete the old version and insert the new version of a key **in one commit**. Position deletes allow equality, so that a writer can remove a row it added in the same commit.

# COMMAND ----------

spark.sql("INSERT INTO lab.deletes.t_v3 VALUES (3, 999)")       # id 3 was deleted earlier
spark.table("lab.deletes.t_v3").where("id = 3").show()
(spark.table("lab.deletes.t_v3.entries").where("status < 2")
    .selectExpr("sequence_number", "CASE data_file.content WHEN 0 THEN 'data' ELSE 'delete' END AS kind", "data_file.record_count")
    .orderBy("sequence_number").show())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Is the data really gone?
# MAGIC **Concept.** After a merge-on-read delete, the row is still in the Parquet file. For a privacy request that is not enough. Three steps are needed:
# MAGIC
# MAGIC 1. **Rewrite** the affected data files, so that no live file holds the row.
# MAGIC 2. **Expire** the older snapshots, so that nothing refers to the old files.
# MAGIC 3. Check that no **branch or tag** still holds an old snapshot.
# MAGIC
# MAGIC **What the code does.** It looks for the deleted ID in the raw Parquet files on disk, before and after the first two steps.

# COMMAND ----------

def on_disk(table, value):
    files = glob.glob(f"{table_dir(table)}/data/**/*.parquet", recursive=True)
    return sum(spark.read.parquet(f).where(f"id = {value}").count() for f in files if "-deletes" not in os.path.basename(f))

print("id 500 in the table:", spark.table("lab.deletes.t_v3").where("id = 500").count(), "| on disk:", on_disk("lab.deletes.t_v3", 500))

spark.sql("""CALL lab.system.rewrite_data_files(table => 'deletes.t_v3', options => map('rewrite-all', 'true'))""")
print("after the rewrite, on disk:", on_disk("lab.deletes.t_v3", 500), "(an old snapshot still needs it)")

spark.sql("CALL lab.system.expire_snapshots(table => 'deletes.t_v3', older_than => current_timestamp(), retain_last => 1)")
print("after expiry, on disk:", on_disk("lab.deletes.t_v3", 500))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Compared with Delta
# MAGIC | | Delta | Iceberg v3 |
# MAGIC |---|---|---|
# MAGIC | Bitmap format | Roaring bitmap | The same, chosen to be compatible |
# MAGIC | Stored in | A `.bin` file next to the data, or inline in the log | A Puffin file |
# MAGIC | Physical removal | `REORG TABLE ... APPLY (PURGE)`, wait, then `VACUUM` | `rewrite_data_files`, then `expire_snapshots` |
# MAGIC
# MAGIC ## Key points
# MAGIC 1. Position deletes say *where*. Equality deletes say *what*. DVs are position deletes in bitmap form.
# MAGIC 2. Equality deletes make writes cheap and reads expensive.
# MAGIC 3. Sequence numbers decide scope: `<=` for positions, `<` for equality.
# MAGIC 4. A delete is physical only after rewrite **and** expiry.
# MAGIC
# MAGIC **Next:** `03_concurrency/01_commits_conflicts_isolation`
