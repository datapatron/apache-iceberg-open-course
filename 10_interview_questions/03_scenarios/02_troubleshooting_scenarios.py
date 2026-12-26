# Databricks notebook source
# MAGIC %md
# MAGIC # Scenario questions: troubleshooting
# MAGIC **How to answer:** say what you **check first** and which result would lead you where. Do not start with a fix.
# MAGIC
# MAGIC Each solution is in the next cell.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q1. Queries on an Iceberg table became five times slower in a month. The data grew by 10%. What do you do?
# MAGIC *Level: senior. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** First I separate **planning** time from **execution** time in the query profile.
# MAGIC
# MAGIC **Planning is slow:** too many manifests or files. Check the count in `manifests` and `files`. Fix with compaction and `rewrite_manifests`.
# MAGIC
# MAGIC **Execution is slow:**
# MAGIC 1. Share of deleted rows and number of delete files. On a merge-on-read table this is my first guess.
# MAGIC 2. Average file size per partition.
# MAGIC 3. Did clustering get lost? Compare min and max ranges in recent files with old ones. A merge without a sort order can destroy it.
# MAGIC 4. Did the query or its filter change? A function around the filter column turns off pruning.
# MAGIC
# MAGIC Then I look at the `snapshots` table: **when** did it start, and which job changed at that time?

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q2. Storage cost for a table is ten times the size of its live data. Find the reason.
# MAGIC *Level: senior. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** 1. Compare live size (`files`) with the size of all snapshots (`all_files`, deduplicated by path).
# MAGIC 2. **`all_files` is large too:** old snapshots hold the data. Is expiry running? Does `refs` show a forgotten branch or tag?
# MAGIC 3. **`all_files` is small, but the bucket is large:** the difference is orphans, or object versions. Run `remove_orphan_files` as a dry run, and check bucket versioning.
# MAGIC 4. Check the write pattern. A copy-on-write merge every 10 minutes that rewrites 100 GB creates 14 TB per day.
# MAGIC
# MAGIC The fix for case 4 is the write mode or the frequency. Shorter retention only hides it.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q3. A pipeline fails several times per day with ValidationException: Found conflicting files. What now?
# MAGIC *Level: senior. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** The message says that another commit added or changed files that match this job's condition.
# MAGIC
# MAGIC 1. Find the other writer. The `snapshots` table shows commits at that time, and the summary has the application ID.
# MAGIC 2. Look at this job's condition. A `MERGE` with only a key in the `ON` clause conflicts with **every** append. Adding the partition usually solves it.
# MAGIC 3. If the other writer is **compaction**, limit it to closed partitions.
# MAGIC 4. If both jobs really need the same partition, run them one after the other in one workflow.
# MAGIC 5. Keep a retry of the **whole** job as a safety net.
# MAGIC
# MAGIC I would increase `commit.retry.num-retries` only for `CommitFailedException`. It does nothing for validation errors.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q4. A job wrote bad data at 02:00. It is now 09:00, and four good jobs have written since. How do you repair?
# MAGIC *Level: senior. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** **Not a plain rollback**, because it would remove the four good commits.
# MAGIC
# MAGIC 1. Protect the evidence: create a tag on the last good snapshot, so that expiry cannot remove it.
# MAGIC 2. Find the damage: compare the versions before and after the bad commit.
# MAGIC 3. Repair forward, on a branch: restore the affected rows with a `MERGE` from the good version, but only where later jobs did not change them.
# MAGIC 4. Check the branch, then publish it.
# MAGIC 5. Tell downstream teams. They may already have used the bad data.
# MAGIC
# MAGIC If the bad commit was a pure **append**, it is easier: find its files or its batch column and delete those rows.
# MAGIC
# MAGIC **Prevention:** write-audit-publish.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q5. After a cleanup job, readers fail with FileNotFoundException. What happened, and how do you recover?
# MAGIC *Level: senior. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** Metadata refers to a file that does not exist. Usual causes:
# MAGIC 1. `remove_orphan_files` with a too short age limit, while a job was writing.
# MAGIC 2. A path mismatch such as `s3://` and `s3a://`, with the mismatch mode set to delete.
# MAGIC 3. Two tables that share one location.
# MAGIC 4. A storage lifecycle rule, or a person who deleted files by hand.
# MAGIC 5. An expiry that was too aggressive, while a long query was running. Then only that query fails, and the table is fine.
# MAGIC
# MAGIC **Recovery, in this order**
# MAGIC 1. Stop all maintenance.
# MAGIC 2. Restore the objects from bucket versioning. This is the best result.
# MAGIC 3. If that is not possible: roll back to a snapshot that does not use the files, or remove the entries of the missing files from the metadata and reload that data from the raw layer.
# MAGIC
# MAGIC **Prevention:** 3 days or more for orphans, one location per table, no lifecycle rules on table paths, and versioning on the bucket.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q6. A stream into Iceberg works, but the driver runs out of memory after some weeks. Why?
# MAGIC *Level: senior. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** Likely the **metadata** grew. Each commit adds a snapshot, and `metadata.json` holds all of them. With a commit every 10 seconds and no expiry, that is 60,000 snapshots per week, and the file is parsed on each commit.
# MAGIC
# MAGIC **Check:** number of snapshots, size of the latest `metadata.json`, number of manifests.
# MAGIC
# MAGIC **Fix:** expire snapshots, in steps if there are very many, and use `stream_results` so that the file list does not go through the driver at once. Turn on `write.metadata.delete-after-commit.enabled`.
# MAGIC
# MAGIC **Fix for good:** commit every minute or slower, and expire daily.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q7. Two engines return different row counts for the same Iceberg table. How do you investigate?
# MAGIC *Level: senior. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** 1. **Same snapshot?** Compare the snapshot ID that each engine used. One may cache metadata, or read a foreign table that was not refreshed. This is the most common cause.
# MAGIC 2. **Same reference?** One may read a branch.
# MAGIC 3. **Delete support.** An engine that ignores equality deletes or deletion vectors returns too many rows. It should fail, but old versions may not. Check the format version and the delete files.
# MAGIC 4. **Different semantics.** Time zones in a timestamp filter, or NULL handling.
# MAGIC 5. **UniForm:** the Iceberg metadata may be behind the Delta version.
# MAGIC
# MAGIC I would count at one fixed snapshot ID in both engines. If the numbers now match, it was freshness. If not, it is delete handling.
