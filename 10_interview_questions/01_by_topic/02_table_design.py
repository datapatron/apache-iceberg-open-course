# Databricks notebook source
# MAGIC %md
# MAGIC # Interview questions: partitioning, schema and layout
# MAGIC Each answer is in the next cell. Related notebooks: `02_table_design`

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q1. What is hidden partitioning?
# MAGIC *Level: basic. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** The table stores the **relationship** between a column and its partition, for example `days(event_ts)`. Writers do not fill a partition column, and readers filter on the real column. Iceberg converts the filter.
# MAGIC
# MAGIC **Why it matters:** in Hive, a user who forgets the extra `event_date` filter scans the whole table, and a writer who computes the date in the wrong time zone puts rows in the wrong place. Both errors are silent. Hidden partitioning removes both.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q2. Which partition transforms exist, and when do you use each?
# MAGIC *Level: basic. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** - `identity`: low-cardinality columns such as country
# MAGIC - `years`, `months`, `days`, `hours`: time data
# MAGIC - `bucket(N, col)`: high-cardinality keys, for lookups and joins
# MAGIC - `truncate(W, col)`: string prefixes or number ranges
# MAGIC
# MAGIC **Limit to mention:** `bucket` is a hash, so it helps equality and `IN` only, never ranges.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q3. You change partitioning from monthly to daily. What happens to existing data?
# MAGIC *Level: intermediate. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** **Nothing is rewritten.** Iceberg adds a new partition spec. Old files keep the monthly spec and new files use the daily one. Each file stores its spec ID, and planning converts the filter once per spec, so results stay correct.
# MAGIC
# MAGIC **Consequence:** queries on old months do not get faster. If they matter, I rewrite that range with `rewrite_data_files` and a `where` clause.
# MAGIC
# MAGIC **Trap:** jobs that use dynamic partition overwrite now replace days instead of months. I would check them before the change.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q4. How does Iceberg make a column rename safe?
# MAGIC *Level: intermediate. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** Every column has a permanent **ID**, and the ID is stored in the data files. Reads match by ID, so the name is only a label.
# MAGIC
# MAGIC For the same reason, dropping `email` and adding a new `email` later does not bring the old values back. The new column has a new ID.
# MAGIC
# MAGIC **Compared with Delta:** plain Delta matches by name. It needs column mapping for the same behavior.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q5. Which type changes are allowed, and why only those?
# MAGIC *Level: intermediate. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** `int` to `bigint`, `float` to `double`, and a larger precision for `decimal` with the same scale. All are **widening**: every old value fits in the new type, so old files can be read without a rewrite.
# MAGIC
# MAGIC For other changes I add a new column, backfill it, move the readers, and drop the old one.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q6. How do you choose a partition scheme for a 10 TB event table that grows by 20 GB per day?
# MAGIC *Level: senior. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** Partition by `days(event_ts)`.
# MAGIC
# MAGIC - 20 GB per day is about 40 files of 512 MB, which is a healthy partition.
# MAGIC - Hourly would give less than 1 GB per partition, and with several writers many small files.
# MAGIC - Most queries on events filter on time, and retention deletes become metadata-only.
# MAGIC
# MAGIC Then I set a **sort order** inside the day on the second most common filter, for example `customer_id`.
# MAGIC
# MAGIC **Main drawback:** a query for one customer over a year still opens 365 partitions. If that is a core query, I would add `bucket(16, customer_id)` only after checking file sizes: 20 GB in 16 buckets is 1.25 GB each, which still works.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q7. Sort order, Z-order or more partitions: how do you decide?
# MAGIC *Level: senior. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** | Need | Choice |
# MAGIC |---|---|
# MAGIC | Skip large ranges on one column, and delete by it | Partition |
# MAGIC | One dominant filter column inside a partition | Linear sort |
# MAGIC | Two or three filter columns of equal weight | Z-order |
# MAGIC | Equality on random IDs | Bucket or bloom filter |
# MAGIC
# MAGIC I start with the coarsest partitioning and add sorting. The reason: a wrong sort order costs one rewrite of files, but too many partitions create small files that hurt every query.
# MAGIC
# MAGIC **Drawback of Z-order:** it is only applied by compaction. New data is not ordered, so it needs a schedule.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q8. Your table has 400,000 files of 2 MB. How did this happen, and how do you fix it for good?
# MAGIC *Level: senior. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** **Causes to check:** a stream that commits every few seconds, too many partitions, or `write.distribution-mode = none`, where each task writes to each partition.
# MAGIC
# MAGIC **Fix now:** `rewrite_data_files` per partition with partial progress, then `rewrite_manifests`, then expire snapshots, because compaction alone does not free storage.
# MAGIC
# MAGIC **Fix for good:** the cause, not the symptom.
# MAGIC 1. Commit less often. One to five minutes instead of seconds.
# MAGIC 2. Use `hash` distribution, so that each partition is written by few tasks.
# MAGIC 3. Make partitions coarser.
# MAGIC 4. Schedule compaction for partitions that are complete.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q9. What is a storage-partitioned join, and what does it need?
# MAGIC *Level: senior. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** If both tables are bucketed on the join key in a compatible way, Spark can join bucket by bucket **without a shuffle**. Iceberg reports its partitioning to Spark through the DataSource V2 API.
# MAGIC
# MAGIC It needs compatible partition transforms on both sides, a join on the partition keys, and Spark settings that are off by default, such as `spark.sql.sources.v2.bucketing.enabled` and Iceberg's `preserve-data-grouping`.
# MAGIC
# MAGIC **Drawback:** the bucket count is a fixed choice. If one key is skewed, its bucket becomes the bottleneck.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q10. Can two versions of a schema exist in one table at the same time?
# MAGIC *Level: senior. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** Yes. Each snapshot records its schema ID. Reading an old snapshot or a tag uses **that** schema, and reading a branch uses the **current** table schema.
# MAGIC
# MAGIC Old data files are not changed. When they are read with a newer schema, missing columns are NULL, dropped columns are ignored, and types are widened on the fly.
