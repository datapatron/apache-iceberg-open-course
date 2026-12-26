# Databricks notebook source
# MAGIC %md
# MAGIC # Interview questions: writes, deletes and concurrency
# MAGIC Each answer is in the next cell. Related notebooks: `03_writes`

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q1. What is the difference between copy-on-write and merge-on-read?
# MAGIC *Level: basic. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** - **Copy-on-write** rewrites each data file that contains a changed row. Writes are expensive, reads are fast.
# MAGIC - **Merge-on-read** writes small delete files that mark old rows, plus new files with new rows. Writes are cheap, and readers do extra work until compaction.
# MAGIC
# MAGIC In Iceberg you choose per command: `write.delete.mode`, `write.update.mode`, `write.merge.mode`. The default is copy-on-write.
# MAGIC
# MAGIC **Decision rule:** what share of each file changes per commit? A large share means copy-on-write. A few rows per file, often, means merge-on-read **with compaction**.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q2. What are position deletes, equality deletes and deletion vectors?
# MAGIC *Level: basic. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** - **Position delete:** "row 17 of file A is deleted". Stored as Parquet. v2 only.
# MAGIC - **Equality delete:** "all rows with `id = 5` are deleted". The writer does not need to find the row.
# MAGIC - **Deletion vector:** a bitmap of deleted positions for one data file, stored in a Puffin file. v3 and later. At most one per data file.
# MAGIC
# MAGIC **Trade-off:** equality deletes make the write very cheap, and move the cost to every reader.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q3. Why did v3 replace position delete files with deletion vectors?
# MAGIC *Level: intermediate. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** Three problems of position delete files:
# MAGIC 1. Many small files can pile up for one data file, and a reader must merge them all.
# MAGIC 2. Each one repeats the file path and is stored as Parquet, which is heavy for a list of numbers.
# MAGIC 3. One delete file can cover many data files, so a reader may load entries that it does not need.
# MAGIC
# MAGIC A deletion vector is a compressed bitmap for exactly **one** data file, and the manifest gives its offset and length. The spec requires the writer to merge old deletes, so there is at most one per file. The read cost is therefore bounded.
# MAGIC
# MAGIC **Bonus:** the bitmap format is compatible with Delta's deletion vectors, which helps interoperability.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q4. Explain optimistic concurrency control in Iceberg.
# MAGIC *Level: intermediate. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** A writer takes no lock. It reads the current metadata, does its work, and tries to swap the catalog pointer. If another commit came first, it reloads the metadata and checks whether that commit **conflicts** with its own work.
# MAGIC
# MAGIC - No conflict: rebuild the metadata on top and retry. Data files are reused, so this is cheap.
# MAGIC - Conflict: fail with a `ValidationException`. The whole job must run again.
# MAGIC
# MAGIC **Drawback:** with many writers on the same files, work is wasted. The model fits analytics, where most writers append or touch different partitions.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q5. Two jobs run at the same time: one appends, one updates. Does one of them fail?
# MAGIC *Level: intermediate. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** It depends on the condition and the isolation level, so I would say which case:
# MAGIC
# MAGIC - The append never fails. Appends have no conflicts.
# MAGIC - The update, under the default `serializable` level, fails if the append added a file that **could contain rows matching the update's condition**.
# MAGIC - If the update has a predicate on another partition, there is no conflict.
# MAGIC - Under `snapshot` isolation the update succeeds. It simply did not see the new rows.
# MAGIC
# MAGIC **What I would do:** add the partition to the update's condition. That removes the conflict without weakening the isolation.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q6. How do sequence numbers work with deletes?
# MAGIC *Level: senior. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** Each commit gets the next sequence number, and new files inherit it. A delete applies only to data that is old enough:
# MAGIC
# MAGIC - Position deletes and deletion vectors: data sequence **<=** delete sequence
# MAGIC - Equality deletes: data sequence **<** delete sequence
# MAGIC
# MAGIC The strict version lets a streaming writer delete the old version and insert the new version of a key **in one commit**, without deleting the new row. The non-strict version lets a writer remove a row by position that it added in the same commit.
# MAGIC
# MAGIC **Link to compaction:** a compacted file keeps the starting sequence number. So an equality delete that was committed during the compaction still applies.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q7. Does merge-on-read reduce write conflicts?
# MAGIC *Level: senior. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** Less than people expect. Iceberg checks conflicts at the **file** level. In v3 a data file may have only one deletion vector, so two writers that delete different rows of the same file both want to replace it, and one fails.
# MAGIC
# MAGIC It does help in one way: the job is shorter, so the window for a conflict is smaller.
# MAGIC
# MAGIC **Real solutions:** separate the writers by partition, put one writer in front of the table, or use a platform with row-level conflict resolution. Databricks documents that for managed Iceberg v3 tables.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q8. How do you make a Spark job that writes to Iceberg idempotent?
# MAGIC *Level: senior. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** Pick by the type of load:
# MAGIC 1. **Reload of a range:** `overwrite(condition)`. Running it twice gives the same result.
# MAGIC 2. **Upsert:** `MERGE` on a key, with a timestamp check so that older data cannot win.
# MAGIC 3. **Pure append without a key:** store the batch ID as a **snapshot property** in the same commit, and check for it before writing.
# MAGIC 4. **Streaming append:** Iceberg stores the query and epoch ID in the snapshot summary, so a restarted stream does not commit twice.
# MAGIC
# MAGIC **Weak point to admit for option 3:** the check and the commit are separate steps. It protects against retries, not against two parallel runs.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q9. A MERGE into a 5 TB table takes two hours for 10,000 changed rows. What do you check?
# MAGIC *Level: senior. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** 1. **Search cost.** Does the `ON` clause have a partition or range predicate? With only the key, Spark may scan the whole target. I would derive the partition values from the source and add them.
# MAGIC 2. **Clustering.** Is the target sorted by the merge key? If not, 10,000 random keys touch almost every file.
# MAGIC 3. **Write mode.** With copy-on-write, 10,000 rows spread over 10,000 files rewrite 5 TB. Merge-on-read writes only the deletes and the new rows.
# MAGIC 4. **Source.** Is it deduplicated and small enough to broadcast?
# MAGIC 5. **Delete files.** On a merge-on-read table without compaction, the scan itself is slow.
# MAGIC
# MAGIC I would start with the snapshot summary: `deleted-data-files` against `added-records` shows the write amplification at once.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q10. What is CommitStateUnknownException, and why is it dangerous?
# MAGIC *Level: senior. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** The writer sent the commit to the catalog and got no clear answer, for example because of a network timeout. The commit **may have succeeded**.
# MAGIC
# MAGIC It is dangerous for two reasons. If you clean up the files, you may delete data that is now live. If you retry blindly, you may load the data twice.
# MAGIC
# MAGIC **Right reaction:** keep the files, read the table's latest snapshots, and check for your batch ID in the summary. Only then retry. Orphan cleanup removes leftovers later.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q11. Flink writes upserts to Iceberg and Spark reads are getting slower every day. Why?
# MAGIC *Level: senior. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** Flink writes **equality deletes**, because it does not look up the old row. Each reader must compare every older row in scope with all those delete values. The cost grows with every checkpoint.
# MAGIC
# MAGIC **Fix now:** run `rewrite_data_files` often on active partitions, with a low `delete-file-threshold`.
# MAGIC
# MAGIC **Fix the design:**
# MAGIC - Longer checkpoint intervals, so fewer delete files
# MAGIC - Partition or bucket by key, so that each delete covers less data
# MAGIC - Or: Flink appends to a raw table, and Spark merges into the final table
# MAGIC
# MAGIC **Outlook:** the draft v4 spec forbids new equality deletes, so I would not build a new design on them.
