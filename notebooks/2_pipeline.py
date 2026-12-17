# Databricks notebook source
# MAGIC %md
# MAGIC ####1. Project Configuration

# COMMAND ----------

import datetime
from pyspark.sql import functions as F, Window
from delta.tables import DeltaTable

LANDING = "/Volumes/workspace/source_files/landing/earthquakes"   # Source 1: object store (real)
POP_SOURCE = "workspace.source_db.population_grid"                 # Source 2: database (synthetic)
BRONZE, SILVER, GOLD, OPS = "workspace.quake_bronze", "workspace.quake_silver", "workspace.quake_gold", "workspace.quake_ops"
CHECKPOINTS = "/Volumes/workspace/quake_ops/checkpoints"
MAX_DUPLICATE_RATE, MAX_QUARANTINE_RATE = 0.05, 0.02               # ALERT thresholds

def get_watermark(name):
    spark.sql(f"CREATE TABLE IF NOT EXISTS {OPS}.watermarks (pipeline STRING, last_ts TIMESTAMP)")
    t = spark.sql(f"SELECT max(last_ts) t FROM {OPS}.watermarks WHERE pipeline = '{name}'").first()["t"]
    return t or datetime.datetime(1900, 1, 1)

def set_watermark(name, ts):
    if ts is not None:
        spark.sql(f"""MERGE INTO {OPS}.watermarks t
                      USING (SELECT '{name}' AS pipeline, TIMESTAMP'{ts}' AS last_ts) s ON t.pipeline = s.pipeline
                      WHEN MATCHED THEN UPDATE SET last_ts = s.last_ts WHEN NOT MATCHED THEN INSERT *""")

def log_dq(source, rows_in, duplicates=0, quarantined=0, drift=0, merged=0):
    rate = lambda x: float(x) / rows_in if rows_in else 0.0
    row = [(datetime.datetime.utcnow(), source, int(rows_in), int(duplicates), rate(duplicates),
            int(quarantined), rate(quarantined), int(drift), int(merged))]
    schema = ("run_ts TIMESTAMP, source STRING, rows_in LONG, duplicates LONG, duplicate_rate DOUBLE, "
              "quarantined LONG, quarantine_rate DOUBLE, schema_drift_rows LONG, rows_merged LONG")
    spark.createDataFrame(row, schema).write.mode("append").saveAsTable(f"{OPS}.dq_metrics")
    print(f"[{source}] in={rows_in} duplicates={duplicates} quarantined={quarantined} drift={drift} merged={merged}")

# COMMAND ----------

# MAGIC %md
# MAGIC ####2. Bronze Layer - raw copy of both sources

# COMMAND ----------


(spark.readStream.format("cloudFiles")
 .option("cloudFiles.format", "csv").option("header", "true").option("escape", '"')
 .option("cloudFiles.inferColumnTypes", "false")
 .option("cloudFiles.schemaEvolutionMode", "rescue")
 .option("cloudFiles.schemaLocation", f"{CHECKPOINTS}/earthquakes_bronze_schema")
 .load(LANDING)
 .withColumn("_source_file", F.col("_metadata.file_path"))
 .withColumn("_ingested_at", F.current_timestamp())
 .writeStream.option("checkpointLocation", f"{CHECKPOINTS}/earthquakes_bronze")
 .trigger(availableNow=True)
 .toTable(f"{BRONZE}.earthquakes_raw")
 .awaitTermination())

wm = get_watermark("bronze_population")
new_pop = spark.table(POP_SOURCE).where(F.col("updated_at") > F.lit(wm))
if new_pop.count() > 0:
    (new_pop.withColumn("_source", F.lit(POP_SOURCE)).withColumn("_ingested_at", F.current_timestamp())
     .write.mode("append").option("mergeSchema", "true").saveAsTable(f"{BRONZE}.population_raw"))
    set_watermark("bronze_population", new_pop.agg(F.max("updated_at")).first()[0])

print("Bronze earthquakes:", spark.table(f"{BRONZE}.earthquakes_raw").count())
print("Bronze population:", spark.table(f"{BRONZE}.population_raw").count())

# COMMAND ----------

# MAGIC %md
# MAGIC ####3. Silver - Earthquake dataset (cleaning, validating, removing duplicates)

# COMMAND ----------

def silver_earthquakes():
    target, quarantine = f"{SILVER}.earthquakes", f"{SILVER}.earthquakes_quarantine"
    wm = get_watermark("silver_earthquakes")
    src = spark.table(f"{BRONZE}.earthquakes_raw").where(F.col("_ingested_at") > F.lit(wm))
    if "_rescued_data" not in src.columns:
        src = src.withColumn("_rescued_data", F.lit(None).cast("string"))
    rows_in = src.count()
    if rows_in == 0:
        log_dq("earthquakes", 0)
        return

    aliases = {"id": ["event_id"], "time": ["event_time", "datetime"], "latitude": ["lat"],
               "longitude": ["lon", "lng"], "depth": ["depth_km"], "mag": ["magnitude"],
               "magType": ["mag_type"], "place": ["location"], "type": ["event_type"],
               "status": [], "net": ["network"], "updated": ["updated_at"]}
    def col(name):
        options = [F.col(f"`{name}`")] if name in src.columns else []
        options += [F.get_json_object("_rescued_data", f"$.{a}") for a in [name] + aliases[name]]
        return F.coalesce(*options).cast("string")
    raw = src.select(*[col(c).alias(f"raw_{c}") for c in aliases], "_rescued_data", "_source_file", "_ingested_at")

    typed = raw.selectExpr(   # try_cast: bad values become NULL instead of crashing
        "trim(raw_id) AS event_id", "try_cast(raw_time AS TIMESTAMP) AS event_time",
        "try_cast(raw_latitude AS DOUBLE) AS latitude", "try_cast(raw_longitude AS DOUBLE) AS longitude",
        "try_cast(raw_depth AS DOUBLE) AS depth_km", "try_cast(raw_mag AS DOUBLE) AS magnitude",
        "lower(raw_magType) AS mag_type", "raw_place AS place",
        "coalesce(lower(raw_type), 'earthquake') AS event_type", "raw_status AS status", "raw_net AS network",
        "coalesce(try_cast(raw_updated AS TIMESTAMP), try_cast(raw_time AS TIMESTAMP)) AS updated_ts",
        "_rescued_data IS NOT NULL AS schema_drift", "_source_file", "_ingested_at")

    reason = (F.when(F.col("event_id").isNull() | (F.col("event_id") == ""), "missing_id")
              .when(F.col("event_time").isNull(), "invalid_time")
              .when(F.col("latitude").isNull() | ~F.col("latitude").between(-90, 90), "invalid_latitude")
              .when(F.col("longitude").isNull() | ~F.col("longitude").between(-180, 180), "invalid_longitude")
              .when(F.col("magnitude").isNull() | ~F.col("magnitude").between(-2, 10), "invalid_magnitude"))
    checked = typed.withColumn("dq_reason", reason)
    bad = checked.where("dq_reason IS NOT NULL").withColumn("quarantined_at", F.current_timestamp())

    states = {"CA": "California", "NV": "Nevada", "HI": "Hawaii", "WA": "Washington", "OR": "Oregon",
              "UT": "Utah", "MT": "Montana", "ID": "Idaho", "OK": "Oklahoma", "TX": "Texas",
              "NM": "New Mexico", "AZ": "Arizona", "PR": "Puerto Rico", "AK": "Alaska"}
    state_map = F.create_map(*[F.lit(x) for kv in states.items() for x in kv])
    region = F.trim(F.element_at(F.split("place", ","), -1))
    good = (checked.where("dq_reason IS NULL").drop("dq_reason")
            .withColumn("region", F.coalesce(state_map[region], region, F.lit("Unknown")))
            .withColumn("event_date", F.to_date("event_time"))
            .withColumn("year", F.year("event_time"))
            .withColumn("lat_bin", F.least(F.floor("latitude"), F.lit(89)).cast("int"))
            .withColumn("lon_bin", F.least(F.floor("longitude"), F.lit(179)).cast("int"))
            .withColumn("cell_id", F.concat_ws("_", "lat_bin", "lon_bin")))

    w = Window.partitionBy("event_id").orderBy(F.col("updated_ts").desc_nulls_last(), F.col("_ingested_at").desc())
    dedup = good.withColumn("rn", F.row_number().over(w)).where("rn = 1").drop("rn")
    n_dedup = dedup.count()
    duplicates = good.count() - n_dedup
    if not spark.catalog.tableExists(target):
        dedup.limit(0).write.saveAsTable(target)
    else:
        duplicates += (dedup.alias("s").join(spark.table(target).alias("t"), "event_id")
                       .where("t.updated_ts >= s.updated_ts").count())

    (DeltaTable.forName(spark, target).alias("t").merge(dedup.alias("s"), "t.event_id = s.event_id")
     .whenMatchedUpdateAll(condition="s.updated_ts > t.updated_ts").whenNotMatchedInsertAll().execute())

    n_bad = bad.count()
    if n_bad:
        bad.write.mode("append").option("mergeSchema", "true").saveAsTable(quarantine)
    drift = raw.where("_rescued_data IS NOT NULL").count()
    log_dq("earthquakes", rows_in, duplicates, n_bad, drift, n_dedup)
    set_watermark("silver_earthquakes", src.agg(F.max("_ingested_at")).first()[0])

silver_earthquakes()

# COMMAND ----------

# MAGIC %md
# MAGIC ####4. Silver - Population dataset

# COMMAND ----------

def silver_population():
    target, quarantine = f"{SILVER}.population_grid", f"{SILVER}.population_quarantine"
    wm = get_watermark("silver_population")
    src = spark.table(f"{BRONZE}.population_raw").where(F.col("_ingested_at") > F.lit(wm))
    rows_in = src.count()
    if rows_in == 0:
        log_dq("population", 0)
        return

    typed = src.selectExpr(
        "cast(cell_id AS STRING) AS cell_id", "try_cast(lat_bin AS INT) AS lat_bin",
        "try_cast(lon_bin AS INT) AS lon_bin", "try_cast(year AS INT) AS year",
        "try_cast(population AS BIGINT) AS population", "try_cast(urban_share AS DOUBLE) AS urban_share",
        "try_cast(buildings AS BIGINT) AS buildings", "try_cast(updated_at AS TIMESTAMP) AS updated_at",
        "_ingested_at")
    reason = (F.when(F.col("cell_id").isNull(), "missing_cell_id")
              .when(F.col("year").isNull() | ~F.col("year").between(1900, 2100), "invalid_year")
              .when(F.col("population").isNull() | (F.col("population") < 0), "invalid_population"))
    checked = typed.withColumn("dq_reason", reason)
    good = checked.where("dq_reason IS NULL").drop("dq_reason")
    bad = checked.where("dq_reason IS NOT NULL").withColumn("quarantined_at", F.current_timestamp())

    w = Window.partitionBy("cell_id", "year").orderBy(F.col("updated_at").desc_nulls_last(), F.col("_ingested_at").desc())
    dedup = good.withColumn("rn", F.row_number().over(w)).where("rn = 1").drop("rn")
    n_dedup = dedup.count()
    duplicates = good.count() - n_dedup
    if not spark.catalog.tableExists(target):
        dedup.limit(0).write.saveAsTable(target)
    else:
        duplicates += (dedup.alias("s").join(spark.table(target).alias("t"), ["cell_id", "year"])
                       .where("t.updated_at >= s.updated_at").count())

    (DeltaTable.forName(spark, target).alias("t")
     .merge(dedup.alias("s"), "t.cell_id = s.cell_id AND t.year = s.year")
     .whenMatchedUpdateAll(condition="s.updated_at > t.updated_at").whenNotMatchedInsertAll().execute())

    n_bad = bad.count()
    if n_bad:
        bad.write.mode("append").option("mergeSchema", "true").saveAsTable(quarantine)
    log_dq("population", rows_in, duplicates, n_bad, 0, n_dedup)
    set_watermark("silver_population", src.agg(F.max("_ingested_at")).first()[0])

silver_population()

# COMMAND ----------

# MAGIC %md
# MAGIC ####5. Gold - Business Tables & Data Health

# COMMAND ----------

Q, P = f"{SILVER}.earthquakes", f"{SILVER}.population_grid"

# earthquakes per month
spark.sql(f"""CREATE OR REPLACE TABLE {GOLD}.quake_monthly AS
SELECT date_trunc('MONTH', event_time) AS month, COUNT(*) AS earthquakes,
       SUM(CASE WHEN magnitude >= 4.5 THEN 1 ELSE 0 END) AS strong_earthquakes,
       ROUND(AVG(magnitude), 2) AS avg_magnitude, MAX(magnitude) AS max_magnitude
FROM {Q} WHERE event_type = 'earthquake' GROUP BY 1""")

# earthquakes per region
spark.sql(f"""CREATE OR REPLACE TABLE {GOLD}.quake_by_region AS
SELECT region, COUNT(*) AS earthquakes,
       SUM(CASE WHEN magnitude >= 4.5 THEN 1 ELSE 0 END) AS strong_earthquakes,
       ROUND(AVG(magnitude), 2) AS avg_magnitude, MAX(magnitude) AS max_magnitude
FROM {Q} WHERE event_type = 'earthquake' GROUP BY region""")

# people living in grid cells hit by an M4.5+ quake, per year
spark.sql(f"""CREATE OR REPLACE TABLE {GOLD}.exposure_yearly AS
WITH hits AS (SELECT year, cell_id, COUNT(*) AS strong_earthquakes FROM {Q}
              WHERE event_type = 'earthquake' AND magnitude >= 4.5 GROUP BY year, cell_id)
SELECT h.year, COUNT(*) AS affected_cells, SUM(h.strong_earthquakes) AS strong_earthquakes,
       SUM(coalesce(p.population, 0)) AS exposed_population
FROM hits h LEFT JOIN {P} p ON p.cell_id = h.cell_id AND p.year = h.year GROUP BY h.year""")

# exposed population per region
spark.sql(f"""CREATE OR REPLACE TABLE {GOLD}.exposure_by_region AS
WITH hits AS (SELECT region, year, cell_id, COUNT(*) AS strong_earthquakes FROM {Q}
              WHERE event_type = 'earthquake' AND magnitude >= 4.5 GROUP BY region, year, cell_id)
SELECT h.region, SUM(h.strong_earthquakes) AS strong_earthquakes,
       SUM(coalesce(p.population, 0)) AS exposed_population
FROM hits h LEFT JOIN {P} p ON p.cell_id = h.cell_id AND p.year = h.year GROUP BY h.region""")

# latest quality result per source 
spark.sql(f"""CREATE OR REPLACE VIEW {GOLD}.data_health AS
WITH ranked AS (SELECT *, row_number() OVER (PARTITION BY source ORDER BY run_ts DESC) AS rn
                FROM {OPS}.dq_metrics WHERE rows_in > 0)
SELECT source, run_ts AS last_run_utc, rows_in, duplicates, ROUND(duplicate_rate * 100, 2) AS duplicate_pct,
       quarantined, ROUND(quarantine_rate * 100, 2) AS quarantine_pct, schema_drift_rows,
       CASE WHEN duplicate_rate > {MAX_DUPLICATE_RATE} OR quarantine_rate > {MAX_QUARANTINE_RATE}
                 OR schema_drift_rows > 0 THEN 'ALERT' ELSE 'OK' END AS status
FROM ranked WHERE rn = 1""")

# size and freshness of each source
spark.sql(f"""CREATE OR REPLACE VIEW {GOLD}.data_freshness AS
SELECT 'earthquakes' AS source, COUNT(*) AS total_rows, MAX(event_time) AS newest_record,
       MAX(_ingested_at) AS last_loaded_utc FROM {Q}
UNION ALL
SELECT 'population', COUNT(*), CAST(MAX(updated_at) AS TIMESTAMP), MAX(_ingested_at) FROM {P}""")

display(spark.table(f"{GOLD}.data_health"))