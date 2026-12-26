# Databricks notebook source
# MAGIC %md
# MAGIC # Hidden partitioning and transforms
# MAGIC **Goal:** partition a table so that readers never need to know about it, and choose a good transform.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC The next cell starts (or reuses) the open-source Iceberg lab on this driver and points `spark` at it. The first run takes a few minutes, later runs take seconds.

# COMMAND ----------

# MAGIC %run ../../00_setup/lab_setup

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. The problem with Hive-style partitions
# MAGIC **Concept.** In Hive-style tables a partition is a separate column, such as `event_date`, that writers must fill in and readers must filter on. Two silent failures follow:
# MAGIC
# MAGIC - A reader filters on `event_ts` and forgets `event_date`. The query is correct but scans everything.
# MAGIC - A writer computes `event_date` in the wrong time zone. The data is now in the wrong partition.
# MAGIC
# MAGIC Iceberg stores the **relationship** instead: "partition = `days(event_ts)`". Writers and readers use only `event_ts`.
# MAGIC
# MAGIC **What the code does.** It creates a table partitioned by day and filters on the timestamp alone. Iceberg converts the timestamp filter into a partition filter, and reads 1 of 30 files.

# COMMAND ----------

fresh_namespace("part")
spark.sql("""
CREATE TABLE lab.part.events (event_id BIGINT, user_id BIGINT, event_ts TIMESTAMP)
USING iceberg PARTITIONED BY (days(event_ts))
""")
events = spark.range(0, 30 * 24 * 60).select(
    F.col("id").alias("event_id"), (F.col("id") % 1000).alias("user_id"),
    F.expr("TIMESTAMP'2026-01-01 00:00:00' + make_dt_interval(0, 0, cast(id as int))").alias("event_ts"))
events.writeTo("lab.part.events").append()

one_day = "event_ts >= '2026-01-10 00:00:00' AND event_ts < '2026-01-11 00:00:00'"
print(scan_report(spark.table("lab.part.events").where(one_day)))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. How the filter becomes a partition filter
# MAGIC **Concept.** This is called **inclusive projection**. If a row matches `event_ts >= X`, then its partition must match `event_ts_day >= day(X)`. So Iceberg can filter partitions safely, then apply the exact filter to the rows.
# MAGIC
# MAGIC The rule for you: filter on the **source column**. Functions are understood in a few cases only. Spark can turn `CAST(event_ts AS DATE) = '2026-01-10'` into a range, and you can also call Iceberg's own transform function. Other expressions, such as `date_format`, disable pruning.

# COMMAND ----------

t = spark.table("lab.part.events")
print("range on event_ts   ", scan_report(t.where(one_day)))
print("cast to date        ", scan_report(t.where("CAST(event_ts AS DATE) = DATE'2026-01-10'")))
print("system.days()       ", scan_report(t.where("lab.system.days(event_ts) = DATE'2026-01-10'")))
print("date_format()       ", scan_report(t.where("date_format(event_ts, 'yyyy-MM-dd') = '2026-01-10'")))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. The transforms
# MAGIC | Transform | Result | Use it for |
# MAGIC |---|---|---|
# MAGIC | `identity` (just the column) | The value itself | Low-cardinality columns, such as `country` |
# MAGIC | `years`, `months`, `days`, `hours` | Time unit | Time-based data |
# MAGIC | `bucket(N, col)` | Hash of the value, modulo N | High-cardinality keys used in joins and lookups |
# MAGIC | `truncate(W, col)` | First W characters, or number rounded down to a multiple of W | Prefixes and numeric ranges |
# MAGIC
# MAGIC **What the code does.** Iceberg exposes the transforms as SQL functions, so you can test one before you commit to it.

# COMMAND ----------

spark.sql("""
SELECT lab.system.days(TIMESTAMP'2026-03-15 10:30:00')   AS days,
       lab.system.hours(TIMESTAMP'2026-03-15 10:30:00')  AS hours_since_1970,
       lab.system.bucket(16, 12345L)                     AS bucket_16,
       lab.system.truncate(3, 'iceberg')                 AS truncate_text,
       lab.system.truncate(100, 12345)                   AS truncate_number
""").show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Combine a time transform with a bucket
# MAGIC **Concept.** `PARTITIONED BY (days(event_ts), bucket(8, user_id))` helps queries that filter on a user **and** a day. A bucket also prunes on equality for a high-cardinality column, which `identity` could not do without creating thousands of partitions.
# MAGIC
# MAGIC **The limit:** a hash has no order. A bucket helps `=` and `IN`, and never helps `>` or `BETWEEN`.

# COMMAND ----------

events.writeTo("lab.part.events_bucketed").using("iceberg").partitionedBy(
    F.partitioning.days("event_ts"), F.partitioning.bucket(8, "user_id")).create()

b = spark.table("lab.part.events_bucketed")
print("files in table   ", spark.table("lab.part.events_bucketed.files").count())
print("day and user     ", scan_report(b.where(one_day + " AND user_id = 42")))
print("user only        ", scan_report(b.where("user_id = 42")))
print("user range       ", scan_report(b.where("user_id BETWEEN 42 AND 43")))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. The cost of too many partitions
# MAGIC **Concept.** A data file can belong to one partition only. So more partitions means more, smaller files. The bucketed table above has 8 times as many files for the same rows. That pays off only when each partition holds a lot of data.
# MAGIC
# MAGIC **A rule of thumb:** choose the coarsest partitioning where a normal partition still holds at least several hundred megabytes, ideally a few full-size files (the default target is 512 MB). Then use **sorting** for finer pruning.

# COMMAND ----------

for name in ("events", "events_bucketed"):
    spark.table(f"lab.part.{name}.files").selectExpr(
        f"'{name}' AS table_name", "count(*) OVER () AS files", "avg(file_size_in_bytes) OVER () AS avg_bytes").distinct().show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Storage-partitioned joins
# MAGIC **Concept.** If two tables are bucketed the same way on the join key, Spark can join bucket 1 with bucket 1 directly and skip the shuffle. This works because Iceberg **reports** its partitioning to Spark. It is off by default.
# MAGIC
# MAGIC **What the code does.** It joins two bucketed tables and counts `Exchange` (shuffle) nodes in the plan, with the feature off and then on.

# COMMAND ----------

events.select("user_id", "event_id").writeTo("lab.part.facts").using("iceberg").partitionedBy(F.partitioning.bucket(8, "user_id")).create()
spark.range(1000).selectExpr("id AS user_id", "concat('user_', id) AS name").writeTo("lab.part.users").using("iceberg").partitionedBy(F.partitioning.bucket(8, "user_id")).create()

spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")        # force a non-broadcast join for the demo
join = "SELECT * FROM lab.part.facts f JOIN lab.part.users u ON f.user_id = u.user_id"
settings = ["spark.sql.sources.v2.bucketing.enabled", "spark.sql.iceberg.planning.preserve-data-grouping",
            "spark.sql.sources.v2.bucketing.pushPartValues.enabled"]
for flag in ("false", "true"):
    for s in settings:
        spark.conf.set(s, flag)
    plan = spark.sql(f"EXPLAIN {join}").first()[0]
    print(f"bucketing={flag:5}  shuffles in plan: {plan.count('Exchange')}")
for s in settings + ["spark.sql.autoBroadcastJoinThreshold"]:
    spark.conf.unset(s)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Compared with Delta
# MAGIC | | Delta | Iceberg |
# MAGIC |---|---|---|
# MAGIC | Derived partition | Generated column that exists in the schema | Transform in metadata, no extra column |
# MAGIC | Bucketing for joins | Not supported for Delta tables | `bucket(N, col)` with storage-partitioned joins |
# MAGIC | Databricks advice | Liquid clustering instead of partitions | On Databricks **managed** Iceberg, also liquid clustering. Expression transforms are not supported there. |
# MAGIC
# MAGIC ## Key points
# MAGIC 1. The table knows how partitions are derived, so readers filter on real columns.
# MAGIC 2. `bucket` helps equality only. Time transforms and `truncate` help ranges.
# MAGIC 3. Partition coarsely, then sort inside partitions.
# MAGIC
# MAGIC **Try it yourself:** partition by `hours(event_ts)` and compare the file count and the average size.
# MAGIC
# MAGIC **Next:** `02_partition_evolution`
