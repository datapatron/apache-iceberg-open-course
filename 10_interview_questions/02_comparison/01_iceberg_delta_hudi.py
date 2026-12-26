# Databricks notebook source
# MAGIC %md
# MAGIC # Interview questions: Iceberg, Delta Lake and Hudi
# MAGIC Each answer is in the next cell. Interviewers want a **decision with a reason**, not a feature list.
# MAGIC
# MAGIC **Be honest about depth.** A good line: "I have production depth in Delta, and design-level knowledge of Iceberg and Hudi."

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q1. Compare the metadata design of the three formats.
# MAGIC *Level: intermediate. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** | | Unit of metadata | How a reader finds the state |
# MAGIC |---|---|---|
# MAGIC | Delta | Ordered log of **changes**, plus checkpoints | Latest checkpoint, then replay newer commits |
# MAGIC | Iceberg | **Tree** of a complete state per snapshot | Catalog pointer, then walk down with pruning |
# MAGIC | Hudi | **Timeline** of actions, with files grouped in file groups | Timeline, then the latest file slice per file group |
# MAGIC
# MAGIC **What follows:** Delta makes small commits cheap. Iceberg makes planning on huge tables cheap. Hudi makes finding a record by key cheap, because each key maps to a file group.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q2. Which one would you choose for a new platform?
# MAGIC *Level: intermediate. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** I ask four things first: which engines read and write, how often rows change, how fresh the data must be, and what the team knows. Then I commit:
# MAGIC
# MAGIC - **Mostly Databricks or Spark: Delta.** Best integration and the least to operate. Drawback: other engines are second class, mainly readers.
# MAGIC - **Several engines share tables: Iceberg.** The widest support and a neutral catalog API. Drawback: outside a managed platform, you own the maintenance.
# MAGIC - **Frequent keyed upserts with incremental pulls: Hudi.** Indexes and built-in table services. Drawback: more concepts to tune, and a smaller ecosystem.
# MAGIC
# MAGIC **If I get no information:** I would choose what the main engine supports natively. The format matters less than good file layout and maintenance.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q3. How does each format handle row-level updates?
# MAGIC *Level: intermediate. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** - **Delta:** copy-on-write, or merge-on-read with deletion vectors.
# MAGIC - **Iceberg:** copy-on-write, or merge-on-read with position deletes (v2) or deletion vectors (v3). Equality deletes from streaming writers.
# MAGIC - **Hudi:** copy-on-write tables, or merge-on-read tables that write changes to **log files** next to a base file. Compaction merges them later.
# MAGIC
# MAGIC **The key difference:** Hudi has an **index** from record key to file group, so an upsert knows where to write. Delta and Iceberg find the file with a join and file statistics.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q4. Compare concurrency control.
# MAGIC *Level: senior. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** - **Delta:** optimistic. Conflicts are checked at file level, or at row level with row-level concurrency on Databricks. The default isolation on Databricks is `WriteSerializable`.
# MAGIC - **Iceberg:** optimistic, with compare-and-swap in the catalog. The default for delete, update and merge is `serializable`. Conflicts are at file level.
# MAGIC - **Hudi:** optimistic control for several writers, plus **non-blocking** concurrency for merge-on-read tables with a bucket index, where writers append to log files and the conflict is resolved later.
# MAGIC
# MAGIC **Avoid this mistake:** "Hudi has no conflicts." Its non-blocking mode has conditions, and does not cover every combination of ingestion and table services.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q5. Compare how you get changed rows out of each format.
# MAGIC *Level: senior. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** | | Mechanism | Main limit |
# MAGIC |---|---|---|
# MAGIC | Delta | Change Data Feed, also as a stream | Must be enabled before the changes |
# MAGIC | Iceberg | Changelog view, or row lineage in v3 | The view does not read delete files. Lineage does not list deletes. |
# MAGIC | Hudi | Incremental queries on the timeline, with a CDC mode | History is limited by the cleaner and archiving |
# MAGIC
# MAGIC For a design where many consumers pull changes, Delta or Hudi is easier today than Iceberg.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q6. Are the formats converging? Does the choice still matter?
# MAGIC *Level: senior. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** They are converging in **storage**: Iceberg v3 and Delta share a compatible deletion vector format, both have row tracking, and both have variant. Tools such as UniForm expose one table in two formats.
# MAGIC
# MAGIC They still differ in **who may write**, in the catalog, and in engine support for new features. So the choice matters less for reading and still matters for writing.
# MAGIC
# MAGIC **My conclusion:** I would put more thought into the **catalog** than into the format, because the catalog controls access, commits and who can join later.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q7. How does clustering compare: liquid clustering, Iceberg sort order and Hudi clustering?
# MAGIC *Level: senior. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** - **Delta liquid clustering:** you declare keys, up to four, and data is clustered incrementally. Keys can change without a full rewrite. It replaces partitioning and Z-order on that table.
# MAGIC - **Iceberg:** a table sort order for new writes, plus sort or Z-order compaction that you schedule. Partitioning and sorting work together.
# MAGIC - **Hudi:** clustering is a table service that rewrites file groups, inline or async.
# MAGIC
# MAGIC **Trap:** "Can I use Z-order on a liquid clustered table?" No, they are not compatible.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q8. Your company uses Delta on Databricks. A new team brings Snowflake. What do you propose?
# MAGIC *Level: senior. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** If Snowflake only **reads**: turn on Iceberg reads for the shared tables and connect Snowflake to Unity Catalog's Iceberg REST endpoint. No copy and no migration. I would tell them about two limits: metadata is written asynchronously, and with v2 compatibility deletion vectors must be off.
# MAGIC
# MAGIC If Snowflake must **write** to the same tables: move only those tables to managed Iceberg.
# MAGIC
# MAGIC I would **not** migrate everything. The cost is not the copy but every job that uses Delta-only features. And each table keeps exactly one owning catalog.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q9. Which statement about these formats do you hear often and disagree with?
# MAGIC *Level: senior. Answer aloud before you read on.*

# COMMAND ----------

# MAGIC %md
# MAGIC **Answer.** "Merge-on-read is better for CDC." It is better for the **writer**. Without compaction, readers pay more with each commit, and in the end the table is slower than copy-on-write. I ask who owns the compaction before I choose it.
# MAGIC
# MAGIC (Prepare one opinion of your own from real experience with Delta, with numbers if you can.)
