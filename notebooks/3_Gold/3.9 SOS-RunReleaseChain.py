# Databricks notebook source
# MAGIC %md
# MAGIC # 3.9 Release chain: every gold and export notebook after 3.21, in order
# MAGIC First, by hand: 3.33 cell 0 and its repair cell (daily device values), then 3.21 (check its list of changed life
# MAGIC numbers). Then run this notebook once (Run all). It runs
# MAGIC the notebooks below one after the other with their default settings and stops at the first error. Each step
# MAGIC prints its start, its duration and a link to its own output. 3.8 (SOSReadings) is run by hand afterwards.

# COMMAND ----------

import datetime, time

STEPS = [
    "3.36 SOS-GoldLayer6ClinicalFlags",          # clinical flags and alerts per lactation (reads LactationWindows)
    "3.34 SOS-GoldLayer4DailyAnimalIdentity",    # which cow each sensor day belongs to (sensor evidence reused)
    "3.37 SOS-GoldLayer7ReproductiveTimeline",   # reproduction per lactation
    "3.39 SOS-GoldLayer9Migration",              # catalog tables to the gold volume
    "3.38 SOS-GoldLayer8GoldMaster",             # one row per sensor id and day with everything joined
    "3.40 SOS-GoldLayer10DailyMilkYield",        # milk recording per cow-day
    "3.5 SOS-GoldExportDatasets",                # SOS24h and SOS2h (the long step)
    "3.6 SOS-GoldExportMilk",                    # MilkDay
    "3.61 SOS-GoldExportClimateHour",            # FarmClimateHour
    "3.62 SOS-GoldExportLyingBouts",             # LyingBout
    "3.63 SOS-GoldExportClinicalEvents",         # ClinicalEvent
    "3.64 SOS-GoldExportReproEvents",            # ReproEvent
    "3.7 SOS-GoldReleaseDocs",                   # licence, known limitations, data dictionary descriptions
    "3.65 SOS-PlausibilityChecks",               # all checks on the finished release
]

# COMMAND ----------

log = []
t_all = time.time()
for step in STEPS:
    t0 = time.time()
    print(f"{datetime.datetime.now():%H:%M}  start  {step}", flush=True)
    try:
        out = dbutils.notebook.run(f"./{step}", 0)     # 0 = no time limit
    except Exception as e:
        print(f"STOPPED at {step} after {(time.time() - t0) / 60:.0f} min:\n{e}")
        raise
    mins = (time.time() - t0) / 60
    log.append((step, mins, out))
    print(f"{datetime.datetime.now():%H:%M}  done   {step}  ({mins:.0f} min)" + (f"\n{out}" if out else ""), flush=True)
print(f"\nAll {len(STEPS)} steps done in {(time.time() - t_all) / 60:.0f} min")

# COMMAND ----------

# Summary: the numbers to send back, from the tables and files the chain wrote
from pyspark.sql import functions as F
G = "/Volumes/senseofsensors_catalog/gold/gold_volume"
lw = spark.read.format("delta").load(f"{G}/LactationWindows")
gm = spark.read.format("delta").load(f"{G}/GoldMaster")
rd = lambda p: spark.read.option("header", True).option("inferSchema", True).csv(p)
print("LactationWindows rows:", lw.count(), "| lactations with a calving:", lw.where("LactationStart IS NOT NULL").count())
print("ReferenceRecordCheck:")
lw.groupBy("ReferenceRecordCheck").count().orderBy("ReferenceRecordCheck").show(truncate=False)
print("GoldMaster rows:", gm.count(), "| without a life number:", gm.where("BestLifeNumberDigits IS NULL").count())
la = rd(f"{G}/SOS24h/*/Lactation.csv")
print("Release: CowDay", rd(f"{G}/SOS24h/*/CowDay.csv").count(), "| Lactation", la.count())
la.groupBy("LactationSource").count().orderBy("LactationSource").show(truncate=False)
print("\n3.65:\n" + log[-1][2])
