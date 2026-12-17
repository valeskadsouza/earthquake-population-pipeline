# Databricks notebook source
import pandas as pd

BASE = "/Volumes/workspace/source_files/landing"
READY = f"{BASE}/test_ready"
dbutils.fs.mkdirs(READY)
df = pd.read_csv(f"{BASE}/test_input/all_week.csv")

# new real data
df.to_csv(f"{READY}/test_A_new_data.csv", index=False)
# same rows + 30 % repeated -> duplicate ALERT
pd.concat([df, df.sample(frac=0.3, random_state=1)]).to_csv(f"{READY}/test_B_duplicates.csv", index=False)
# schema change: 'mag' renamed to 'magnitude' + a new column
c = df.rename(columns={"mag": "magnitude"})
c["felt_reports"] = 3
c.to_csv(f"{READY}/test_C_schema_change.csv", index=False)
# 10 % impossible latitudes + 10 % broken magnitudes -> quarantine
d = df.copy().astype({"latitude": "object", "mag": "object"})
d.loc[d.sample(frac=0.1, random_state=2).index, "latitude"] = 999
d.loc[d.sample(frac=0.1, random_state=3).index, "mag"] = "not_a_number"
d.to_csv(f"{READY}/test_D_bad_rows.csv", index=False)

display(dbutils.fs.ls(READY))

# COMMAND ----------

TEST = "A"   
names = {"A": "test_A_new_data.csv", "B": "test_B_duplicates.csv",
         "C": "test_C_schema_change.csv", "D": "test_D_bad_rows.csv"}
dbutils.fs.cp(f"{READY}/{names[TEST]}", f"{BASE}/earthquakes/{names[TEST]}")
print("Copied", names[TEST], "- the job starts by itself within about 1 minute")

# COMMAND ----------

TEST = "B"   
names = {"A": "test_A_new_data.csv", "B": "test_B_duplicates.csv",
         "C": "test_C_schema_change.csv", "D": "test_D_bad_rows.csv"}
dbutils.fs.cp(f"{READY}/{names[TEST]}", f"{BASE}/earthquakes/{names[TEST]}")
print("Copied", names[TEST], "- the job starts by itself within about 1 minute")

# COMMAND ----------

TEST = "C"   
names = {"A": "test_A_new_data.csv", "B": "test_B_duplicates.csv",
         "C": "test_C_schema_change.csv", "D": "test_D_bad_rows.csv"}
dbutils.fs.cp(f"{READY}/{names[TEST]}", f"{BASE}/earthquakes/{names[TEST]}")
print("Copied", names[TEST], "- the job starts by itself within about 1 minute")

# COMMAND ----------

TEST = "D"   
names = {"A": "test_A_new_data.csv", "B": "test_B_duplicates.csv",
         "C": "test_C_schema_change.csv", "D": "test_D_bad_rows.csv"}
dbutils.fs.cp(f"{READY}/{names[TEST]}", f"{BASE}/earthquakes/{names[TEST]}")
print("Copied", names[TEST], "- the job starts by itself within about 1 minute")

# COMMAND ----------

spark.sql("""
UPDATE workspace.source_db.population_grid
SET population = CAST(population * 1.10 AS BIGINT), updated_at = current_timestamp()
WHERE year IN (2024, 2025) AND lat_bin BETWEEN 30 AND 45 AND lon_bin BETWEEN 125 AND 145
""")
print("Population updated - now run the job")