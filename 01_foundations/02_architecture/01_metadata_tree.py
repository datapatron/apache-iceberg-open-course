# Databricks notebook source
# MAGIC %md
# MAGIC # The metadata tree
# MAGIC **Goal:** open every file Iceberg writes, by hand. This is the most common interview topic and the basis of everything else.
# MAGIC
# MAGIC ```
# MAGIC catalog            holds one pointer per table
# MAGIC   └── metadata.json        schemas, partition specs, snapshots, properties
# MAGIC         └── snapshot               one version of the table
# MAGIC               └── manifest list          one Avro file per snapshot
# MAGIC                     └── manifest file          Avro, lists data files with statistics
# MAGIC                           └── data file              Parquet
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC The next cell starts (or reuses) the open-source Iceberg lab on this driver and points `spark` at it. The first run takes a few minutes, later runs take seconds.

# COMMAND ----------

# MAGIC %run ../../00_setup/lab_setup

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Build a small table with three commits
# MAGIC **What the code does.** It creates a partitioned table and commits three times. Three commits give a history that is short enough to read in full.

# COMMAND ----------

fresh_namespace("arch")
spark.sql("""
CREATE TABLE lab.arch.events (event_id BIGINT, country STRING, amount DOUBLE, event_ts TIMESTAMP)
USING iceberg PARTITIONED BY (country)
""")

def batch(start, end, country):
    return (spark.range(start, end, 1, 1)
        .select(F.col("id").alias("event_id"), F.lit(country).alias("country"),
                (F.col("id") * 0.5).alias("amount"),
                F.expr("TIMESTAMP'2026-01-01 00:00:00' + make_dt_interval(0, cast(id % 24 as int))").alias("event_ts")))

batch(0, 100, "IN").writeTo("lab.arch.events").append()
batch(100, 200, "US").writeTo("lab.arch.events").append()
batch(200, 300, "IN").writeTo("lab.arch.events").append()

snapshots("lab.arch.events").show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Look at the folder
# MAGIC **Concept.** A table has two folders. `data/` holds Parquet. `metadata/` holds three kinds of file:
# MAGIC
# MAGIC | File name | What it is |
# MAGIC |---|---|
# MAGIC | `00003-<uuid>.metadata.json` | Table metadata. The number increases with each commit. |
# MAGIC | `snap-<snapshot id>-...avro` | Manifest list, one per snapshot |
# MAGIC | `<uuid>-m0.avro` | Manifest file |

# COMMAND ----------

root = table_dir("lab.arch.events")
for path in sorted(glob.glob(f"{root}/**/*", recursive=True)):
    if os.path.isfile(path):
        print(f"{os.path.getsize(path):>7} bytes  {path.replace(root + '/', '')}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Level 1: the catalog pointer
# MAGIC **Concept.** The catalog answers one question: *which metadata file is current?* The lab catalog is a SQLite database, so you can read the pointer with plain Python. Hive Metastore, Glue and REST catalogs store the same fact in their own way.

# COMMAND ----------

import sqlite3
row = sqlite3.connect(CATALOG_DB).execute(
    "SELECT metadata_location, previous_metadata_location FROM iceberg_tables "
    "WHERE table_namespace = 'arch' AND table_name = 'events'").fetchone()
current_metadata = row[0].replace("file:", "")
print("current :", os.path.basename(row[0]))
print("previous:", os.path.basename(row[1]))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Level 2: `metadata.json`
# MAGIC **Concept.** This file is the full definition of the table. Note these fields:
# MAGIC
# MAGIC | Field | Why it matters |
# MAGIC |---|---|
# MAGIC | `schemas`, `current-schema-id` | All schema versions. Each column has a permanent `id`. |
# MAGIC | `partition-specs`, `default-spec-id` | All partition layouts that were ever used |
# MAGIC | `snapshots`, `current-snapshot-id` | Every version that can still be read |
# MAGIC | `refs` | Branches and tags. `main` is a branch. |
# MAGIC | `last-sequence-number` | Commit counter. It decides which deletes apply to which files. |

# COMMAND ----------

meta = json.load(open(current_metadata))
print("Top-level fields:", list(meta.keys()), "\n")
print("Schema  :", json.dumps(meta["schemas"][0]["fields"]), "\n")
print("Spec    :", json.dumps(meta["partition-specs"]), "\n")
print("Refs    :", json.dumps(meta["refs"]), "\n")
print("Last snapshot:", json.dumps(meta["snapshots"][-1], indent=2))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Level 3: the manifest list
# MAGIC **Concept.** Each snapshot has exactly one manifest list. It has one row per manifest, with a **summary of the partition values** inside that manifest (`lower_bound`, `upper_bound`). A query for `country = 'US'` can skip a whole manifest here, without opening it.
# MAGIC
# MAGIC It also shows how Iceberg avoids rewriting metadata: a new snapshot **reuses** the older manifests and adds only its own. Check `added_snapshot_id`: the three manifests come from three different commits.
# MAGIC
# MAGIC **What the code does.** Metadata files are Avro, so a small reader library is installed into its own folder and used to print the raw records.

# COMMAND ----------

sys.path.append(_pip_target("fastavro", f"{LAB_DIR}/fastavro"))
import fastavro

def read_avro(path):
    with open(path.replace("file:", ""), "rb") as f:
        return list(fastavro.reader(f))

manifest_list = read_avro(meta["snapshots"][-1]["manifest-list"])
for m in manifest_list:
    p = m["partitions"][0]
    print(f"{os.path.basename(m['manifest_path'])[-12:]}  added_by={m['added_snapshot_id']}  seq={m['sequence_number']}  "
          f"added_files={m['added_files_count']}  country between {p['lower_bound']} and {p['upper_bound']}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Level 4: a manifest file
# MAGIC **Concept.** A manifest lists data files. Each entry has a `status` and full statistics:
# MAGIC
# MAGIC - `status`: 0 = existing, 1 = added, 2 = deleted
# MAGIC - `partition`: the partition value, stored as **data**. Iceberg never parses it from the folder path.
# MAGIC - `lower_bounds` and `upper_bounds`: minimum and maximum per column, keyed by column **ID**. They are binary encoded.
# MAGIC - `null_value_counts`, `record_count`
# MAGIC
# MAGIC These statistics let the engine skip files, like the `stats` field in a Delta `add` action.

# COMMAND ----------

entry = read_avro(manifest_list[0]["manifest_path"])[0]
print("status:", entry["status"], "| snapshot_id:", entry["snapshot_id"], "| sequence_number:", entry["sequence_number"])
for key in ("file_path", "file_format", "partition", "record_count", "file_size_in_bytes", "null_value_counts"):
    print(f"{key:20}", entry["data_file"][key])

import struct
bounds = lambda kind: {b["key"]: b["value"] for b in entry["data_file"][kind]}
print("event_id (column 1) min, max:",
      struct.unpack("<q", bounds("lower_bounds")[1])[0], struct.unpack("<q", bounds("upper_bounds")[1])[0])

# COMMAND ----------

# MAGIC %md
# MAGIC **Notice** that `sequence_number` is empty in the manifest. This is **inheritance**: a commit number is known only when the commit succeeds. So the manifest leaves it blank, and readers take it from the manifest list. If a commit must be retried, Iceberg rewrites the small manifest list and keeps the manifests.
# MAGIC
# MAGIC ## 7. What one commit writes
# MAGIC **Concept.** You can now describe any write:
# MAGIC
# MAGIC 1. Write data files.
# MAGIC 2. Write a manifest that lists them.
# MAGIC 3. Write a manifest list: the old manifests plus the new one.
# MAGIC 4. Write a new `metadata.json` that contains the new snapshot.
# MAGIC 5. Ask the catalog to move the pointer from the old metadata file to the new one. **Only this step makes the write visible.**
# MAGIC
# MAGIC **What the code does.** It compares the folder before and after one commit, so you can count the new files.

# COMMAND ----------

before = set(glob.glob(f"{root}/**/*", recursive=True))
batch(300, 400, "DE").writeTo("lab.arch.events").append()
for path in sorted(set(glob.glob(f"{root}/**/*", recursive=True)) - before):
    if os.path.isfile(path):
        print("new:", path.replace(root + "/", ""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Compared with Delta
# MAGIC | Question | Delta | Iceberg |
# MAGIC |---|---|---|
# MAGIC | How does a reader find the current state? | Latest checkpoint plus newer JSON commits | Catalog pointer, then one metadata file |
# MAGIC | Where are file statistics? | In `add` actions and checkpoints | In manifests |
# MAGIC | Can planning skip metadata? | Limited, mostly through checkpoint Parquet statistics | Yes, whole manifests are skipped by partition summary |
# MAGIC | What does one small commit cost? | One JSON file | At least three metadata files |
# MAGIC
# MAGIC **The trade-off:** the Iceberg tree makes planning on huge tables cheap, but small frequent commits cost more metadata. The draft v4 spec targets exactly this problem.
# MAGIC
# MAGIC ## Key points
# MAGIC 1. Say the read path without stopping: catalog, metadata file, snapshot, manifest list, manifests, data files.
# MAGIC 2. A snapshot is a complete list of files, but it **shares** manifests and data files with older snapshots. It is not a copy.
# MAGIC 3. The commit is the pointer swap. Everything before it is invisible.
# MAGIC
# MAGIC **Next:** `02_catalogs_and_commits`
