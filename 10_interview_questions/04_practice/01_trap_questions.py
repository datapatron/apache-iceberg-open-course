# Databricks notebook source
# MAGIC %md
# MAGIC # Trap questions
# MAGIC These questions contain a **false or incomplete premise**. The skill is to correct it in one friendly sentence and then answer the useful version.
# MAGIC
# MAGIC **Pattern:** "That is almost right. In fact ... So the useful question is ..."
# MAGIC
# MAGIC Read the question, find the error, then open the next cell.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q1. Is Iceberg better than Parquet?
# MAGIC *Level: trap. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** **The error:** they are at different levels. Iceberg is a table format and usually **uses** Parquet files.
# MAGIC
# MAGIC **The useful version:** "When is plain Parquet enough?" For files that are written once, read by one job and never changed. As soon as there are updates, several writers, or schema changes, you want a table format.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q2. When you change the partition spec, how long does the rewrite take?
# MAGIC *Level: trap. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** **The error:** nothing is rewritten. It is a metadata change.
# MAGIC
# MAGIC **The useful version:** old files keep the old layout, so old data is not faster. Rewriting it is a separate decision, per range, with `rewrite_data_files`.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q3. Every snapshot is a full copy, so should we keep only a few to save space?
# MAGIC *Level: trap. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** **The error:** snapshots share files. A snapshot adds only new files.
# MAGIC
# MAGIC **The useful version:** what costs space is **rewritten** data. For append-only tables many snapshots are almost free. For tables with heavy merges, retention matters a lot.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q4. We use time travel as our backup. How many days should we keep?
# MAGIC *Level: trap. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** **The error:** time travel is not a backup. The history has the same storage, the same permissions and the same maintenance as the table. `DROP TABLE PURGE`, a wrong cleanup or a lost bucket removes both.
# MAGIC
# MAGIC **The useful version:** keep days of history for quick undo. For backups, copy to another account or region, and turn on bucket versioning.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q5. Merge-on-read is faster, so should we use it for all CDC tables?
# MAGIC *Level: trap. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** **The error:** it is faster for **writes** only. Reads get slower until compaction.
# MAGIC
# MAGIC **The useful version:** use it when few rows per file change often **and** someone owns the compaction. For small tables or rare batches, copy-on-write is simpler.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q6. We deleted the customer's rows this morning. Is the data gone?
# MAGIC *Level: trap. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** **The error:** the rows are not visible, but they can still be in the files. That is true for merge-on-read deletes, and for older snapshots in every mode.
# MAGIC
# MAGIC **The useful version:** delete, rewrite the files, expire the snapshots, check branches and tags, check bucket versioning.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q7. Iceberg locks the table during a commit, so how long do readers wait?
# MAGIC *Level: trap. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** **The error:** readers never wait. They use the snapshot they started with. Writers do not hold a lock while they work either.
# MAGIC
# MAGIC **The useful version:** the only critical moment is the pointer swap in the catalog. Some catalogs, such as Hive Metastore, take a short lock for it.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q8. If two appends run at the same time, which one fails?
# MAGIC *Level: trap. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** **The error:** neither. Appends do not conflict.
# MAGIC
# MAGIC **The useful version:** the slower one rebuilds its metadata and retries, and the data files are reused. With very many writers the retries can run out. Then commit less often, or raise the limit.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q9. Which column do you filter on to use hidden partitions? Is it event_ts_day?
# MAGIC *Level: trap. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** **The error:** `event_ts_day` is an internal partition field and not a column.
# MAGIC
# MAGIC **The useful version:** filter on `event_ts`. Iceberg converts the filter. Avoid functions such as `date_format(event_ts, ...)`, because they turn pruning off.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q10. We upgraded to Iceberg 1.12, so we now have v3 tables, right?
# MAGIC *Level: trap. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** **The error:** the **library** version and the **format** version are different. Iceberg 1.12 still creates v2 tables by default.
# MAGIC
# MAGIC **The useful version:** v3 is a table property that you set per table, after you check that all engines support it.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q11. The v3 upgrade caused problems. How do we switch the table back to v2?
# MAGIC *Level: trap. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** **The error:** there is no standard downgrade.
# MAGIC
# MAGIC **The useful version:** write the current data to a new v2 table and switch to it. Databricks documents a `RESTORE` path for managed tables that gives up later changes. This is why you test on a copy first.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q12. Snowflake should update our Delta table through UniForm. What do we configure?
# MAGIC *Level: trap. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** **The error:** UniForm is read-only for Iceberg clients.
# MAGIC
# MAGIC **The useful version:** if Snowflake must write, use a managed Iceberg table and the REST catalog. If it only needs to read, UniForm is the simplest way.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q13. How do we merge a branch back into main when both have changed?
# MAGIC *Level: trap. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** **The error:** Iceberg has no general merge of branches. `fast_forward` needs `main` to be an ancestor of the branch.
# MAGIC
# MAGIC **The useful version:** keep branches short, and let one process publish. If `main` moved, cherry-pick single appends, or run the load again on a new branch.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q14. We expire snapshots every day. So failed jobs do not leave garbage, correct?
# MAGIC *Level: trap. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** **The error:** expiry works from metadata and never sees files that were not committed.
# MAGIC
# MAGIC **The useful version:** run `remove_orphan_files` weekly or monthly, with an age limit longer than your longest job.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q15. Should we sort the table so that queries return ordered results?
# MAGIC *Level: trap. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** **The error:** a table's sort order affects how files are written. It gives no guarantee for query results. You still need `ORDER BY`.
# MAGIC
# MAGIC **The useful version:** sort so that files have narrow min and max ranges, which lets queries skip files.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q16. Which table format is the best?
# MAGIC *Level: trap. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** **The error:** there is no answer without the workload.
# MAGIC
# MAGIC **The useful version:** name the deciding question, then commit. "Who must **write** to the table? If only Databricks, Delta. If several engines, Iceberg. If the core problem is keyed upserts with incremental pulls, I would test Hudi." Do not stop at "it depends".
