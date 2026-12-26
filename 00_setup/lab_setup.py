# Databricks notebook source
# MAGIC %md
# MAGIC # Lab setup (run by every lab notebook through `%run`)
# MAGIC
# MAGIC **You do not need to run this notebook directly.** Lab notebooks call it in their first cell.
# MAGIC
# MAGIC ### Why this exists
# MAGIC Databricks Runtime ships its own `iceberg` data source. Installing the open-source Iceberg JAR on a cluster creates a second
# MAGIC one, and Databricks documents that this fails with `Multiple sources found for iceberg` and that
# MAGIC [external Iceberg JARs are not supported](https://kb.databricks.com/en_US/unity-catalog/error-when-attempting-to-run-iceberg-maintenance-operation-using-iceberg-jars-in-databricks-cluster).
# MAGIC Unity Catalog managed Iceberg tables work well, but they do not offer branches, tags, transform partitioning or the maintenance procedures.
# MAGIC
# MAGIC ### What it does
# MAGIC 1. Downloads open-source Spark and the Iceberg runtime JAR into `/tmp/iceberg_lab` on the driver.
# MAGIC 2. Starts a small, separate Spark server there. It listens on `127.0.0.1` only.
# MAGIC 3. Points the Python variable **`spark`** at that server through Spark Connect. Your original session is kept as **`dbx_spark`**.
# MAGIC 4. Defines `F`, `Window` and a few small helpers.
# MAGIC
# MAGIC The first run downloads about 500 MB. Later runs on the same cluster reuse the running server.
# MAGIC Everything lives on the driver's local disk and disappears when the cluster stops, so no cloud data is touched.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Configuration
# MAGIC Change these only if you need other versions, or if your workspace blocks Maven Central.
# MAGIC In that case upload the two JARs (names are in `_jars()` below) to a Unity Catalog volume and set `JAR_DIR` to that `/Volumes/...` folder.

# COMMAND ----------

import os

SPARK_VERSION   = "4.1.4"
ICEBERG_VERSION = "1.12.0"
LAB_DIR         = os.environ.get("ICEBERG_LAB_DIR", "/tmp/iceberg_lab")
LAB_PORT        = int(os.environ.get("ICEBERG_LAB_PORT", "15099"))
DRIVER_MEMORY   = "3g"
SQLITE_VERSION  = "3.51.3.0"                              # JDBC driver for the lab catalog's database
JAR_DIR         = os.environ.get("ICEBERG_LAB_JARS", "")  # optional: folder with JARs you uploaded

WAREHOUSE  = f"{LAB_DIR}/warehouse"
CATALOG_DB = f"{LAB_DIR}/catalog.db"

# COMMAND ----------

# MAGIC %md
# MAGIC ### Install and start the lab server
# MAGIC The important part is the `conf` dictionary. This is exactly how you register an Iceberg catalog in any open-source Spark:
# MAGIC one `spark.sql.catalog.<name>` entry for the catalog class, plus properties under the same prefix, plus Iceberg's SQL extensions.

# COMMAND ----------

import glob, json, re, shutil, socket, subprocess, sys, time, urllib.request


def _pip_target(package, folder):
    """Install a package into its own folder, so nothing in the notebook environment changes."""
    if not os.path.isdir(folder):
        tmp = folder + ".partial"
        shutil.rmtree(tmp, ignore_errors=True)
        subprocess.run([sys.executable, "-m", "pip", "install", "-q", "--no-deps", "--use-pep517",
                        "--target", tmp, package], check=True)
        os.rename(tmp, folder)
    return folder


def _java_home():
    """Use the driver's Java if it is 17 or 21. Otherwise fetch a private JRE from PyPI."""
    candidates = [os.environ.get("JAVA_HOME")]
    if shutil.which("java"):
        candidates.append(os.path.dirname(os.path.dirname(os.path.realpath(shutil.which("java")))))
    for home in filter(None, candidates):
        try:
            out = subprocess.run([f"{home}/bin/java", "-version"], capture_output=True, text=True).stderr
            if re.search(r'version "(17|21)\.', out):
                return home
        except OSError:
            pass
    home = _pip_target("jdk4py==21.*", f"{LAB_DIR}/jre") + "/jdk4py/java-runtime"
    for exe in glob.glob(f"{home}/bin/*") + glob.glob(f"{home}/lib/jspawnhelper"):
        os.chmod(exe, 0o755)
    return home


def _port_open():
    with socket.socket() as s:
        s.settimeout(1)
        return s.connect_ex(("127.0.0.1", LAB_PORT)) == 0


def _jars():
    """Return the classpath: the Iceberg runtime and the SQLite driver. Download them when missing."""
    runtime = f"iceberg-spark-runtime-{'.'.join(SPARK_VERSION.split('.')[:2])}_2.13"
    wanted = [("org/apache/iceberg", runtime, ICEBERG_VERSION), ("org/xerial", "sqlite-jdbc", SQLITE_VERSION)]
    paths = []
    for group, name, version in wanted:
        file = f"{name}-{version}.jar"
        path = f"{JAR_DIR or LAB_DIR}/{file}"
        if not os.path.exists(path):
            url = f"https://repo1.maven.org/maven2/{group}/{name}/{version}/{file}"
            urllib.request.urlretrieve(url, path + ".partial")
            if os.path.getsize(path + ".partial") < 5_000_000:
                raise RuntimeError(f"Incomplete download from {url}. Run the cell again, or set JAR_DIR.")
            os.rename(path + ".partial", path)
        paths.append(path)
    return ":".join(paths)


def start_lab_server():
    if _port_open():
        return "reused"
    os.makedirs(WAREHOUSE, exist_ok=True)
    spark_home = _pip_target(f"pyspark=={SPARK_VERSION}", f"{LAB_DIR}/spark-{SPARK_VERSION}") + "/pyspark"
    os.makedirs(f"{LAB_DIR}/conf", exist_ok=True)

    conf = {
        "spark.sql.extensions": "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        # Catalog "lab": a real database-backed catalog. The database is a single SQLite file.
        "spark.sql.catalog.lab": "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.lab.type": "jdbc",
        "spark.sql.catalog.lab.uri": f"jdbc:sqlite:{CATALOG_DB}?busy_timeout=20000",
        "spark.sql.catalog.lab.jdbc.schema-version": "V1",
        "spark.sql.catalog.lab.warehouse": WAREHOUSE,
        "spark.sql.catalog.lab.cache-enabled": "false",
        # Catalog "files": a directory-only catalog, used in the catalogs notebook for comparison.
        "spark.sql.catalog.files": "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.files.type": "hadoop",
        "spark.sql.catalog.files.warehouse": f"{LAB_DIR}/warehouse_files",
        "spark.sql.defaultCatalog": "lab",
        "spark.sql.warehouse.dir": f"{LAB_DIR}/spark_warehouse",
        "spark.sql.shuffle.partitions": "4",
        "spark.sql.session.timeZone": "UTC",
        "spark.ui.enabled": "false",
        "spark.connect.grpc.binding.address": "127.0.0.1",
        "spark.connect.grpc.binding.port": str(LAB_PORT),
    }
    cmd = [f"{spark_home}/bin/spark-submit", "--master", "local[4]", "--driver-memory", DRIVER_MEMORY,
           "--driver-class-path", _jars(),
           "--class", "org.apache.spark.sql.connect.service.SparkConnectServer"]
    for key, value in conf.items():
        cmd += ["--conf", f"{key}={value}"]
    cmd.append("spark-internal")

    # A clean environment, so that no Databricks Spark settings leak into the open-source server.
    env = {k: v for k, v in os.environ.items()
           if not k.startswith(("SPARK", "PYSPARK", "DATABRICKS", "HADOOP", "HIVE", "CLASSPATH", "PYTHONPATH"))}
    env.update(JAVA_HOME=_java_home(), SPARK_HOME=spark_home, SPARK_CONF_DIR=f"{LAB_DIR}/conf",
               SPARK_LOCAL_IP="127.0.0.1", SPARK_LOCAL_DIRS=f"{LAB_DIR}/tmp")
    # A trimmed JRE lacks one optional module that Spark's launcher asks for. Build the same command without it.
    java = f"{env['JAVA_HOME']}/bin/java"
    modules = subprocess.run([java, "--list-modules"], capture_output=True, text=True, env=env).stdout
    if "jdk.incubator.vector" not in modules:
        printed = subprocess.run([java, "-cp", f"{spark_home}/jars/*", "org.apache.spark.launcher.Main",
                                  "org.apache.spark.deploy.SparkSubmit", *cmd[1:]],
                                 capture_output=True, text=True, check=True,
                                 env={**env, "SPARK_SCALA_VERSION": "2.13"}).stdout
        cmd = [part.strip() for part in printed.split("\0") if part.strip() and "jdk.incubator.vector" not in part]
    log = open(f"{LAB_DIR}/server.log", "w")
    proc = subprocess.Popen(cmd, env=env, stdout=log, stderr=subprocess.STDOUT, cwd=LAB_DIR, start_new_session=True)
    for _ in range(120):
        if _port_open():
            return "started"
        if proc.poll() is not None:
            break
        time.sleep(1)
    raise RuntimeError("The lab server did not start. Last log lines:\n"
                       + "".join(open(f"{LAB_DIR}/server.log").readlines()[-25:]))


_status = start_lab_server()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Connect, and define the helpers
# MAGIC | Name | What it does |
# MAGIC |---|---|
# MAGIC | `spark` | Session on the lab server (open-source Spark with Iceberg) |
# MAGIC | `dbx_spark` | Your original Databricks session |
# MAGIC | `F`, `Window` | PySpark functions that match the lab session. Do not re-import `F`, because a classic cluster would give you the wrong kind of column. |
# MAGIC | `fresh_namespace(name)` | Drops and recreates `lab.<name>`, so a notebook can be re-run from the top |
# MAGIC | `snapshots(table)` | Lists snapshots in commit order |
# MAGIC | `current_snapshot(table)` | Returns the current snapshot id |
# MAGIC | `live_files(table)` | Lists live data and delete files with sizes |
# MAGIC | `scan_report(df)` | Runs a query and returns what Iceberg planned: manifests and files read, files skipped, delete files applied |
# MAGIC | `table_dir(table)` | Returns the table's folder on the driver's disk |
# MAGIC | `expect_error(fn)` | Runs something that should fail and prints the reason |

# COMMAND ----------

from pyspark.sql.connect.session import SparkSession as _LabSession
from pyspark.sql.connect import functions as F
from pyspark.sql.connect.window import Window

if "dbx_spark" not in globals():
    dbx_spark = globals().get("spark")

spark = _LabSession.builder.remote(f"sc://127.0.0.1:{LAB_PORT}").create()


def table_dir(table):
    """Folder that holds the table's data/ and metadata/ directories."""
    rows = spark.sql(f"DESCRIBE TABLE EXTENDED {table}").where("col_name = 'Location'").collect()
    return rows[0]["data_type"].replace("file:", "")


def fresh_namespace(name):
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS lab.{name}")
    for row in spark.sql(f"SHOW TABLES IN lab.{name}").collect():
        spark.sql(f"DROP TABLE lab.{name}.{row['tableName']} PURGE")
    shutil.rmtree(f"{WAREHOUSE}/{name}", ignore_errors=True)
    spark.sql(f"USE lab.{name}")
    print(f"Using namespace lab.{name}")


def snapshots(table):
    return (spark.table(f"{table}.snapshots").orderBy("committed_at")
            .select("committed_at", "snapshot_id", "parent_id", "operation"))


def current_snapshot(table):
    return spark.sql(f"SELECT snapshot_id FROM {table}.refs WHERE name = 'main'").first()[0]


def live_files(table):
    kind = F.element_at(F.create_map(F.lit(0), F.lit("data"), F.lit(1), F.lit("position deletes"),
                                     F.lit(2), F.lit("equality deletes")), F.col("content"))
    return (spark.table(f"{table}.files")
            .select(kind.alias("kind"), "file_format", "record_count", "file_size_in_bytes",
                    F.element_at(F.split("file_path", "/"), -1).alias("file_name"))
            .orderBy("kind", "file_name"))


def scan_report(df):
    """Run the query and return Iceberg's own scan metrics, summed over all Iceberg scans in the plan."""
    df.collect()
    names = {"scannedDataManifests": "manifests_read", "skippedDataManifests": "manifests_skipped",
             "resultDataFiles": "files_read", "skippedDataFiles": "files_skipped", "resultDeleteFiles": "delete_files"}
    report = dict.fromkeys(names.values(), 0)
    for node in df.executionInfo.metrics._metrics:
        for metric in node.metrics:
            if metric.name in names:
                report[names[metric.name]] += int(metric.value)
    return report


def expect_error(fn):
    try:
        fn()
        print("No error was raised (unexpected).")
    except Exception as e:
        print(f"Failed as expected: {type(e).__name__}\n  {str(e).strip().splitlines()[0][:400]}")


print(f"Lab server {_status}. Spark {spark.version}, Iceberg "
      f"{spark.sql('SELECT lab.system.iceberg_version()').first()[0]}. Default catalog: lab")
