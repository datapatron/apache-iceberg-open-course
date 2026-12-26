# Databricks notebook source
# MAGIC %md
# MAGIC # Interview questions: architecture and read path
# MAGIC Each question has its answer in the **next cell**. Say your answer aloud first, then compare.
# MAGIC
# MAGIC A strong answer has three parts: the **mechanism**, the **trade-off**, and one **example**.
# MAGIC
# MAGIC Related notebooks: `01_foundations`

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q1. What is Apache Iceberg, and how is it different from Parquet?
# MAGIC *Level: basic. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** Iceberg is a **table format**: a specification for metadata that defines which files belong to a table at each version. Parquet is a **file format**: it defines the bytes inside one file. Iceberg tables usually store their data in Parquet.
# MAGIC
# MAGIC **What Iceberg adds:** atomic commits, snapshots and time travel, schema and partition evolution, hidden partitioning, and planning from metadata without listing folders.
# MAGIC
# MAGIC **Weak answer to avoid:** "Iceberg is a faster Parquet." It does not change how data is encoded.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q2. Walk me through the read path of an Iceberg query.
# MAGIC *Level: basic. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** 1. The engine asks the **catalog** for the current metadata file.
# MAGIC 2. It reads `metadata.json` and picks the **snapshot**: the current one, or an older one for time travel.
# MAGIC 3. It reads the snapshot's **manifest list**, and skips manifests by partition summary.
# MAGIC 4. It reads the remaining **manifests**, and skips data files by partition values and column min and max.
# MAGIC 5. It matches **delete files** to the data files.
# MAGIC 6. It reads the **data files**, where Parquet row group statistics skip more.
# MAGIC
# MAGIC **Add this:** steps 1 to 5 read only metadata. There is no directory listing, which matters on object storage.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q3. What is in a snapshot? Is it a copy of the table?
# MAGIC *Level: basic. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** A snapshot is one version of the table: an ID, a parent ID, a timestamp, a summary, and a pointer to one manifest list. Through that list it refers to **all** live files.
# MAGIC
# MAGIC It is **not** a copy. New snapshots reuse the manifests and data files of older ones, and add only what changed. So 100 snapshots of an append-only table cost almost nothing extra in data.
# MAGIC
# MAGIC **Follow-up: when do snapshots cost storage?** When files are rewritten by updates or compaction, because old snapshots keep the old files alive until they expire.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q4. Why does Iceberg have both a manifest list and manifests? Would one level not be enough?
# MAGIC *Level: intermediate. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** The two levels allow pruning and reuse.
# MAGIC
# MAGIC - **Pruning:** the manifest list holds partition ranges per manifest. A query on one day can skip almost all manifests without opening them.
# MAGIC - **Reuse:** a commit writes one new manifest and a new list. The older manifests are not rewritten. With one flat list, each commit would rewrite metadata for every file.
# MAGIC
# MAGIC **Trade-off:** a small commit writes at least a manifest, a manifest list and a metadata file. The draft v4 spec attacks exactly this cost by letting a single root manifest hold data files directly.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q5. What does the catalog do, and why is it required?
# MAGIC *Level: intermediate. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** It maps a table name to the **current metadata file**, and it swaps that pointer **atomically** from the old file to the new one, only if the old one is still current.
# MAGIC
# MAGIC That compare-and-swap is the source of ACID. Without it, two writers could both think that they won, and one commit would be lost.
# MAGIC
# MAGIC **Example:** in a JDBC catalog it is one `UPDATE ... WHERE metadata_location = <old value>`. Zero rows updated means that the commit failed.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q6. Which catalog would you choose for a new platform, and why?
# MAGIC *Level: intermediate. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** A **REST catalog**, for example Unity Catalog, Polaris or Glue's REST endpoint.
# MAGIC
# MAGIC Reasons: every major engine speaks it, so I am not tied to one vendor's client code. The server can handle credential vending and access control centrally, and I can change the backend later without touching the engines.
# MAGIC
# MAGIC **Main drawback:** it is one more critical service. If it is down, nobody can read or commit. I would plan for high availability and backups of its database.
# MAGIC
# MAGIC I would not use the Hadoop catalog: it commits by file rename, which is unsafe on object stores, and the spec has deprecated it.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q7. What happens step by step when Spark commits an append?
# MAGIC *Level: senior. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** 1. Tasks write data files and report file paths and statistics to the driver.
# MAGIC 2. The driver writes a manifest that lists the new files.
# MAGIC 3. It writes a manifest list: existing manifests plus the new one.
# MAGIC 4. It writes a new `metadata.json` with the new snapshot as current.
# MAGIC 5. It asks the catalog to swap the pointer.
# MAGIC 6. If someone else committed first, it reloads the metadata, writes a new manifest list and metadata file, and tries again. The data files and the manifest are **reused**.
# MAGIC
# MAGIC **Detail that shows depth:** the manifest leaves the sequence number empty, and readers inherit it from the manifest list. That is why the manifest can be reused in a retry.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q8. A query filters on a non-partition column and is slow. How can Iceberg help, and when can it not?
# MAGIC *Level: senior. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** It can skip files by **min and max** values in the manifests, but only if each file covers a narrow range. So the data must be **clustered** on that column.
# MAGIC
# MAGIC My steps:
# MAGIC 1. Check the scan metrics: how many files were skipped?
# MAGIC 2. Look at `readable_metrics` in the `files` table. If every file covers the full range, sorting is the fix.
# MAGIC 3. Set a table sort order, and rewrite with `strategy => 'sort'`. For two or three filter columns, use Z-order.
# MAGIC 4. For equality on random values such as UUIDs, add a Parquet **bloom filter**.
# MAGIC
# MAGIC **When it cannot help:** the filter wraps the column in a function that Iceberg cannot translate, or the column is outside the first 100 columns and has no statistics.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q9. The catalog database is lost, but all files in storage are fine. What do you do?
# MAGIC *Level: senior. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** The table state is recoverable, because each `metadata.json` is complete. The catalog held only pointers.
# MAGIC
# MAGIC 1. Stop all writers.
# MAGIC 2. For each table, find the newest metadata file. Check the version number in the name **and** the time inside the file.
# MAGIC 3. Register it with `register_table` in the new catalog.
# MAGIC 4. Validate row counts, then allow writers again.
# MAGIC
# MAGIC **Risk to mention:** the newest file may come from a commit that never succeeded. An unsuccessful writer also leaves a metadata file. Its data is complete, so I would compare with the jobs' logs before I trust the last version.
# MAGIC
# MAGIC **Prevention:** back up the catalog database.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q10. When does Iceberg planning become slow, and what do you do?
# MAGIC *Level: senior. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** Planning time depends on the number of **manifests and entries** that must be read, not on data size. Typical causes:
# MAGIC
# MAGIC - Many small files: compact with `rewrite_data_files`.
# MAGIC - Many small manifests that are not grouped by partition: `rewrite_manifests`.
# MAGIC - Many delete files: compact, or move to v3 deletion vectors.
# MAGIC - Statistics on hundreds of columns: set the metrics mode to `none` for columns that nobody filters on.
# MAGIC - A query without a useful filter: no metadata fix helps here.
# MAGIC
# MAGIC I would confirm the cause in the `manifests` and `files` metadata tables before I change anything.
