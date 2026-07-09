# -*- coding: utf-8 -*-
"""
Demo: how the Hive metastore (metastore_db) and the warehouse directory
(spark-warehouse) work together.

Run this from C:\\SparkCourse so the paths below line up. Run it more than
once (without changing anything) to see the table persist across sessions -
that's the metastore doing its job.
"""

from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("HiveMetastoreDemo")
    # Where managed table DATA files get written
    .config("spark.sql.warehouse.dir", "file:///C:/SparkCourse/spark-warehouse")
    # Where the metastore (Derby) stores table/database METADATA
    .config(
        "javax.jdo.option.ConnectionURL",
        "jdbc:derby:;databaseName=C:/SparkCourse/metastore_db;create=true",
    )
    .enableHiveSupport()
    .getOrCreate()
)

# 1. Read boo.txt - each line becomes one row in a "value" column
df = spark.read.text("boo.txt")
print("--- boo.txt contents ---")
df.show(truncate=False)

# 2. Create a database (registers an entry in metastore_db)
spark.sql("CREATE DATABASE IF NOT EXISTS demo_db")
spark.sql("USE demo_db")

# 3. Save as a MANAGED table.
#    - metastore_db gets a new row: table "boo_lines" -> schema + location
#    - spark-warehouse/demo_db.db/boo_lines/ gets the actual Parquet files
df.write.mode("overwrite").saveAsTable("boo_lines")

# 4. Prove the metastore knows about it
print("--- databases (from metastore_db) ---")
spark.sql("SHOW DATABASES").show()

print("--- tables in demo_db (from metastore_db) ---")
spark.sql("SHOW TABLES").show()

print("--- table location (points into spark-warehouse) ---")
spark.sql("DESCRIBE FORMATTED boo_lines").show(n=50, truncate=False)

# 5. Query it back with plain SQL - Spark resolves "boo_lines" via the
#    metastore, then reads the actual bytes from spark-warehouse
print("--- SELECT * FROM boo_lines ---")
spark.sql("SELECT * FROM boo_lines").show(truncate=False)

spark.stop()

# After this runs you should see on disk:
#   C:\SparkCourse\metastore_db\            <- metadata (Derby DB files)
#   C:\SparkCourse\spark-warehouse\demo_db.db\boo_lines\*.parquet  <- actual data
#
# Comment out the .write step and re-run: the table is still there because
# it's registered in metastore_db, even in a brand new Python process.
