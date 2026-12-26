# Databricks notebook source
# MAGIC %md
# MAGIC # Catalogs and the commit
# MAGIC **Goal:** understand what a catalog does, why Iceberg needs one, and how to choose one.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC The next cell starts (or reuses) the open-source Iceberg lab on this driver and points `spark` at it. The first run takes a few minutes, later runs take seconds.

# COMMAND ----------

# MAGIC %run ../../00_setup/lab_setup

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. What the catalog is responsible for
# MAGIC **Concept.** An Iceberg catalog has two jobs:
# MAGIC
# MAGIC 1. **Find** tables: map `namespace.table` to the current metadata file.
# MAGIC 2. **Commit** safely: change that pointer from A to B **only if it is still A**. This is called compare-and-swap.
# MAGIC
# MAGIC Job 2 is what gives you ACID. If two writers both start from A, one succeeds and the other is told that the pointer moved.
# MAGIC
# MAGIC **What the code does.** It prints the pointer before and after a commit. The number at the start of the file name increases by one.

# COMMAND ----------

import sqlite3
fresh_namespace("cat")
spark.sql("CREATE TABLE lab.cat.accounts (id BIGINT, balance DOUBLE) USING iceberg")

def pointer(table):
    ns, name = table.split(".")[1:]
    return sqlite3.connect(CATALOG_DB).execute(
        "SELECT metadata_location FROM iceberg_tables WHERE table_namespace=? AND table_name=?", (ns, name)).fetchone()[0]

print("before:", os.path.basename(pointer("lab.cat.accounts")))
spark.sql("INSERT INTO lab.cat.accounts VALUES (1, 100.0), (2, 200.0)")
print("after :", os.path.basename(pointer("lab.cat.accounts")))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Do a compare-and-swap by hand
# MAGIC **Concept.** The whole commit protocol is one SQL statement in a database-backed catalog. The `WHERE` clause includes the **old** location. If another writer moved the pointer first, zero rows are updated and the commit fails.
# MAGIC
# MAGIC **What the code does.** It plays a slow writer that read an old pointer. The database is changed only if the pointer still matches, so this writer loses. A real writer would now re-read the metadata and try again.

# COMMAND ----------

stale_pointer = pointer("lab.cat.accounts")                         # the slow writer reads the table here
spark.sql("INSERT INTO lab.cat.accounts VALUES (3, 300.0)")         # a faster writer commits first

db = sqlite3.connect(CATALOG_DB)
updated = db.execute(
    "UPDATE iceberg_tables SET metadata_location = 'my-new-metadata.json' "
    "WHERE table_namespace = 'cat' AND table_name = 'accounts' AND metadata_location = ?", (stale_pointer,)).rowcount
db.rollback()
db.close()
print("Rows updated by the slow writer:", updated, "-> commit rejected, re-read and retry" if updated == 0 else "")
print("Table is intact:", spark.table("lab.cat.accounts").count(), "rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. A catalog without a service: the Hadoop catalog
# MAGIC **Concept.** The `hadoop` catalog type has no database. It finds the current version by file name (`v1.metadata.json`, `v2.metadata.json`) and commits by **renaming** a file.
# MAGIC
# MAGIC It needs an atomic rename that fails if the target exists. Object stores do not offer that in the same way, so two writers can overwrite each other. The spec marks this scheme **deprecated**, calls it unsafe on object stores and local file systems, and removes it in v4. Use it for demos only.
# MAGIC
# MAGIC **What the code does.** The lab has a second catalog called `files` that uses this scheme. Compare the file names with the previous cell.

# COMMAND ----------

spark.sql("DROP TABLE IF EXISTS files.demo.t PURGE")
spark.sql("CREATE TABLE files.demo.t (id BIGINT) USING iceberg")
spark.sql("INSERT INTO files.demo.t VALUES (1)")
folder = f"{LAB_DIR}/warehouse_files/demo/t/metadata"
print([f for f in sorted(os.listdir(folder)) if f.endswith(".json") or f == "version-hint.text"])
print("version-hint.text says:", open(f"{folder}/version-hint.text").read())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Choose a catalog
# MAGIC | Catalog | Where the pointer lives | Use it when |
# MAGIC |---|---|---|
# MAGIC | **REST** | Behind an HTTP API that any vendor can implement | Default choice for new, multi-engine work. Unity Catalog, Apache Polaris, AWS Glue and others expose it. |
# MAGIC | **AWS Glue** | Glue Data Catalog | You are all in on AWS |
# MAGIC | **Hive Metastore** | HMS table property, guarded by a lock | You already run HMS |
# MAGIC | **JDBC** | A relational database | Small self-managed setups, and this lab |
# MAGIC | **Hadoop** | File names | Demos only |
# MAGIC
# MAGIC **Why REST won.** Older catalogs needed Java client code in every engine. REST is a public API, so an engine implements it once. It also moves work to the server: conflict handling, short-lived storage credentials (**credential vending**) and access control.
# MAGIC
# MAGIC **How you configure one.** This is the pattern for any engine that talks to Unity Catalog's Iceberg REST endpoint. It is text only, because it needs your workspace. Folder `07` covers it.
# MAGIC
# MAGIC ```
# MAGIC spark.sql.catalog.uc            = org.apache.iceberg.spark.SparkCatalog
# MAGIC spark.sql.catalog.uc.type       = rest
# MAGIC spark.sql.catalog.uc.uri        = https://<workspace-url>/api/2.1/unity-catalog/iceberg-rest
# MAGIC spark.sql.catalog.uc.warehouse  = <uc-catalog-name>
# MAGIC spark.sql.catalog.uc.token      = <token>
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Move a table between catalogs
# MAGIC **Concept.** All table state is in the metadata files. The catalog holds only a pointer. So you can move a table to another catalog without copying data: **register** its latest metadata file there.
# MAGIC
# MAGIC **Warning.** After registering, never write through both catalogs. Each would move its own pointer, and the table would split into two versions that share files. Cleanup in one could then delete files the other needs.
# MAGIC
# MAGIC **What the code does.** It registers the table from the `files` catalog into the `lab` catalog.

# COMMAND ----------

latest = f"{folder}/v{open(f'{folder}/version-hint.text').read().strip()}.metadata.json"
spark.sql(f"CALL lab.system.register_table(table => 'cat.moved_table', metadata_file => '{latest}')").show()
spark.table("lab.cat.moved_table").show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. If the catalog is lost
# MAGIC **Concept.** Because metadata files are complete, a lost catalog is recoverable: find the newest `metadata.json` for each table and register it. This is a good interview answer, and the reason to back up the catalog database rather than the data.
# MAGIC
# MAGIC **What the code does.** It drops the table from the catalog without `PURGE`, then recovers it from the newest file on disk.

# COMMAND ----------

folder = f"{table_dir('lab.cat.accounts')}/metadata"
spark.sql("DROP TABLE lab.cat.accounts")
newest = max(glob.glob(f"{folder}/*.metadata.json"), key=lambda p: int(os.path.basename(p).split("-")[0]))
spark.sql(f"CALL lab.system.register_table('cat.accounts', '{newest}')").show()
spark.table("lab.cat.accounts").orderBy("id").show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Compared with Delta
# MAGIC Classic Delta commits by creating the next numbered log file, and relies on the storage layer to reject a duplicate. That is why any path with a `_delta_log` folder is a usable table. Iceberg moves this decision to a catalog. The cost is one more service. The gain is that one place can handle commits, permissions and credentials for all engines. Delta is moving the same way with catalog-managed tables.
# MAGIC
# MAGIC ## Key points
# MAGIC 1. The catalog stores a pointer and swaps it atomically. It does not store the table's schema or file list.
# MAGIC 2. The Hadoop catalog is unsafe for concurrent writers on object storage.
# MAGIC 3. Pick REST by default. Name its benefits: one API, credential vending, central access control.
# MAGIC
# MAGIC **Next:** `03_scan_planning`
