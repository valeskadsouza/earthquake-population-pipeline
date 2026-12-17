# Databricks notebook source
for s in ["source_files", "source_db", "quake_bronze", "quake_silver", "quake_gold", "quake_ops"]:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS workspace.{s}")
spark.sql("CREATE VOLUME IF NOT EXISTS workspace.source_files.landing")
spark.sql("CREATE VOLUME IF NOT EXISTS workspace.quake_ops.checkpoints")
for folder in ["earthquakes", "test_input"]:
    dbutils.fs.mkdirs(f"/Volumes/workspace/source_files/landing/{folder}")
print("Folders ready")

# COMMAND ----------

from pyspark.sql import functions as F

POP = "workspace.source_db.population_grid"
if spark.catalog.tableExists(POP):
    print(POP, "already exists")
else:
    def u(name):  # repeatable random number 0..1 per grid cell (seed 42)
        return F.pmod(F.hash("cell_id", F.lit(name), F.lit(42)), F.lit(1_000_000)) / 1_000_000.0

    cells = (spark.range(0, 180 * 360)                       # 1-degree grid over the whole world
             .withColumn("lat_bin", (F.floor(F.col("id") / 360) - 90).cast("int"))
             .withColumn("lon_bin", (F.col("id") % 360 - 180).cast("int"))
             .withColumn("cell_id", F.concat_ws("_", "lat_bin", "lon_bin"))
             .withColumn("base", F.when((u("land") < 0.35) & (F.abs("lat_bin") < 72),
                                        F.round(F.pow(F.lit(10.0), 2 + 4.5 * F.pow(u("pop"), 3)))).otherwise(0.0))
             .withColumn("growth", 0.002 + 0.02 * u("growth"))
             .withColumn("urban_share", F.round(0.15 + 0.75 * u("urban"), 3))
             .withColumn("ppb", 3 + 3 * u("bld")))

    years = spark.range(2005, 2027).withColumnRenamed("id", "year")

    (cells.crossJoin(years)
     .withColumn("year", F.col("year").cast("int"))
     .withColumn("population", F.round(F.col("base") * F.pow(1 + F.col("growth"), F.col("year") - 2005)).cast("long"))
     .withColumn("buildings", F.round(F.col("population") / F.col("ppb")).cast("long"))
     .withColumn("source_system", F.lit("synthetic_census_db"))
     .withColumn("updated_at", F.current_timestamp())
     .select("cell_id", "lat_bin", "lon_bin", "year", "population", "urban_share", "buildings",
             "source_system", "updated_at")
     .write.saveAsTable(POP))

print(POP, f"{spark.table(POP).count():,} rows")
display(spark.table(POP).where("population > 0").limit(10))