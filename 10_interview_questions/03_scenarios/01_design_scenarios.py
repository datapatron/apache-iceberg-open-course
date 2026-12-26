# Databricks notebook source
# MAGIC %md
# MAGIC # Scenario questions: design
# MAGIC **How to answer in about five minutes**
# MAGIC 1. Ask two or three questions that change the design.
# MAGIC 2. State your assumptions with numbers.
# MAGIC 3. Give the design, from ingestion to maintenance.
# MAGIC 4. Name the main risk and your answer to it.
# MAGIC
# MAGIC Each solution is in the next cell. Other solutions can be right too. What counts is the reasoning.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q1. Design an Iceberg table for clickstream data: 2 billion events per day, analysts query by day and country, data arrives within 5 minutes.
# MAGIC *Level: senior. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** **Assumptions:** about 200 bytes per event compressed, so 400 GB per day.
# MAGIC
# MAGIC **Table**
# MAGIC - `PARTITIONED BY (days(event_ts))`. One day is about 800 files of 512 MB.
# MAGIC - `WRITE ORDERED BY country, event_ts`. Country has few values and skew, so I sort by it and do not partition by it.
# MAGIC - Statistics off for the long payload column.
# MAGIC
# MAGIC **Ingestion**
# MAGIC - A stream with a commit every 2 to 5 minutes, fanout writer on.
# MAGIC
# MAGIC **Maintenance**
# MAGIC - Hourly bin-packing of the current day, for hours that are complete. One sort compaction after the day ends.
# MAGIC - Expire daily, keep 3 days. Orphan cleanup weekly.
# MAGIC - `write.metadata.delete-after-commit.enabled = true`, because there are up to 700 commits per day.
# MAGIC
# MAGIC **Main risk:** late events reopen old partitions and create small files there. I monitor files per partition, and compact only the partitions above a threshold.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q2. Design a CDC pipeline from PostgreSQL into Iceberg: 50 tables, changes visible within 10 minutes, analysts read all day.
# MAGIC *Level: senior. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** **Questions first:** how many changes per table, are deletes hard, does anyone need the history?
# MAGIC
# MAGIC **Design**
# MAGIC 1. Debezium to Kafka. Kafka keeps the order per key.
# MAGIC 2. A stream appends all changes to a **raw** Iceberg table, partitioned by ingestion day. It is append-only, so it can be replayed.
# MAGIC 3. Every 5 to 10 minutes: read new raw rows incrementally, keep the latest change per key by **log position** and not by clock time, and `MERGE` into the current table.
# MAGIC 4. Current table: format v3, merge-on-read, `bucket(N, id)`, sorted by id.
# MAGIC 5. Compact often, for example hourly.
# MAGIC
# MAGIC **Decisions to defend**
# MAGIC - Raw plus merge, and not direct Flink upserts: equality deletes would make analysts' reads slow.
# MAGIC - Merge-on-read: few rows per file change. For small dimension tables I would use copy-on-write, because it is simpler.
# MAGIC
# MAGIC **Main risk:** schema changes at the source. I would allow new nullable columns automatically, and stop with an alert for type changes and drops.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q3. Two teams want to write to one table: Flink adds events and Spark corrects them every hour. How do you prevent conflicts?
# MAGIC *Level: senior. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** Appends never fail. The Spark job is the one at risk: under `serializable`, new events that match its condition make it fail.
# MAGIC
# MAGIC **Design**
# MAGIC 1. Spark corrects only **closed** hours, and says so in the `WHERE` clause. Flink writes to the current hour. The predicate makes the two independent.
# MAGIC 2. Late events break this rule. So I send late events to a separate table, and the Spark job merges them.
# MAGIC 3. Compaction covers closed partitions only, and runs **after** the correction job in the same workflow.
# MAGIC 4. Retry the Spark job on a validation error, from its read step.
# MAGIC
# MAGIC **What I would not do:** switch to `snapshot` isolation as the first answer. It hides the conflict, and a late event could be missed by a correction.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q4. Migrate a 200 TB Hive Parquet table to Iceberg with no more than 15 minutes of write downtime.
# MAGIC *Level: senior. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** **First question:** is the old layout good? If the files are healthy, I migrate in place. If there are millions of small files, I rewrite.
# MAGIC
# MAGIC **In-place plan**
# MAGIC 1. `snapshot` a test table on the same files, and run the real queries on it.
# MAGIC 2. Check the readers: each engine that uses the Hive table must support Iceberg.
# MAGIC 3. Create the Iceberg table, and `add_files` for the old partitions, in batches, while the Hive table is still in use. Old partitions do not change.
# MAGIC 4. Downtime: stop writers, add the last partitions, validate counts and hashes per partition, switch writers, then readers.
# MAGIC 5. Afterwards: rewrite the hot partitions with a better sort order.
# MAGIC
# MAGIC **Main risk:** after `add_files`, both tables own the same files. Iceberg maintenance could delete files that Hive readers still need. So I run **no expiry** until the old table is retired.
# MAGIC
# MAGIC **Rollback:** the Hive table is untouched. New data since the switch must be copied back.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q5. Finance needs month-end numbers that never change, and an auditor may ask for them for 7 years. The table is updated daily.
# MAGIC *Level: senior. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** **Tag** the snapshot at each month end, with `RETAIN 2557 DAYS`. Reports read `VERSION AS OF 'close_2026_01'`. The data is not copied, and normal history still expires after a few days.
# MAGIC
# MAGIC **What I would add**
# MAGIC - A tag can be dropped or replaced by anyone with write access. For a real audit I would also export the month to storage with **object lock**.
# MAGIC - Storage grows, because each tag keeps the files of that month alive. For a table with few changes this is cheap. I would measure it with `all_files`.
# MAGIC - A privacy delete conflicts with 7 years of history. This needs a decision from legal, not from me. Keeping personal data out of the finance table avoids the problem.
# MAGIC
# MAGIC **On Databricks managed Iceberg** there are no tags, so I would write a copy per month.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q6. Design a platform where Databricks, Snowflake and Trino use the same tables.
# MAGIC *Level: senior. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** **Principle:** one catalog owns each table, and all engines go through it.
# MAGIC
# MAGIC **Design**
# MAGIC - Unity Catalog as the owner, with managed Iceberg for tables that several engines **write**, and Delta with Iceberg reads for tables that only Databricks writes.
# MAGIC - Snowflake and Trino connect through the Iceberg REST endpoint, with credential vending. Nobody gets bucket keys.
# MAGIC - Format **v2** at first. I move a table to v3 only when all its engines support it.
# MAGIC
# MAGIC **Agreements between teams**
# MAGIC - Each table has one writing team.
# MAGIC - Only the platform runs maintenance.
# MAGIC - No engine-specific features on shared tables.
# MAGIC
# MAGIC **Main risk:** row filters and masks do not apply automatically in another engine that reads the files itself. I would share a filtered table for sensitive data.
