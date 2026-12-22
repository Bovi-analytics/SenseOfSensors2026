# Databricks notebook source
# MAGIC %md
# MAGIC # 3.9 Release chain: every gold and export notebook after 3.21, in order
# MAGIC First, by hand: 3.33 cell 0 and its repair cell (daily device values), then 3.21 (check its list of changed life
# MAGIC numbers). Then run this notebook twice: with **Part = A** (Run all), then restart the cluster (3.66 and 3.67 replace
# MAGIC release files that Spark has read) and run it with **Part = B**. It runs the notebooks below one after the other and
# MAGIC stops at the first error. Each step prints its start, its duration and a link to its own output. 3.66 and 3.67 run
# MAGIC with DryRun = No: run them once by hand with DryRun = Yes first when anything upstream has changed. 3.8
# MAGIC (SOSReadings, planned for a later release) is run by hand afterwards.

# COMMAND ----------

import datetime, time

try:
    dbutils.widgets.dropdown("Part", "A", ["A", "B"])
    PART = dbutils.widgets.get("Part")
except NameError:
    PART = "A"

STEPS_A = [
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
    "3.64 SOS-GoldExportReproEvents",            # ReproEvent (3.66 reads it)
    ("3.66 SOS-Corrections", {"DryRun": "No", "ReusePart1": "No"}),   # corrections to GoldMaster and the release files
    ("3.67 SOS-DeviceSummaryLimits", {"DryRun": "No"}),               # device summaries longer than the day
    ("3.68 SOS-LegSensorNotOnCow", {"DryRun": "No"}),                 # leg sensor that was not on the cow
    ("3.69 SOS-WindowCounts", {"DryRun": "No"}),                      # window counts on two-sensor days
    ("3.693 SOS-DeviceSummaryDay", {"DryRun": "No"}),                 # the leg sensor's daily summaries on the local day
    ("3.695 SOS-ImpossibleValues", {"DryRun": "No"}),                 # values that cannot be right
]
STEPS_B = [                                      # after a cluster restart
    "3.40 SOS-GoldLayer10DailyMilkYield",        # milk recording, with the corrected identities
    "3.6 SOS-GoldExportMilk",                    # MilkDay
    "3.63 SOS-GoldExportClinicalEvents",         # ClinicalEvent (identities from GoldMaster)
    "3.64 SOS-GoldExportReproEvents",            # ReproEvent (lactations from the corrected files)
    "3.7 SOS-GoldReleaseDocs",                   # licence, known limitations, data dictionary descriptions
    "3.65 SOS-PlausibilityChecks",               # all checks on the finished release
]
STEPS = STEPS_A if PART == "A" else STEPS_B

# COMMAND ----------

log = []
t_all = time.time()
for step in STEPS:
    step, args = step if isinstance(step, tuple) else (step, {})
    t0 = time.time()
    print(f"{datetime.datetime.now():%H:%M}  start  {step}", flush=True)
    try:
        out = dbutils.notebook.run(f"./{step}", 0, args)     # 0 = no time limit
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
rd = lambda p: spark.read.option("header", True).csv(p)          # as text: guessed types change 18-digit CowIDs
print("LactationWindows rows:", lw.count(), "| lactations with a calving:", lw.where("LactationStart IS NOT NULL").count())
print("ReferenceRecordCheck:")
lw.groupBy("ReferenceRecordCheck").count().orderBy("ReferenceRecordCheck").show(truncate=False)
print("GoldMaster rows:", gm.count(), "| without a life number:", gm.where("BestLifeNumberDigits IS NULL").count())
la = rd(f"{G}/SOS24h/*/Lactation.csv")
print("Release: CowDay", rd(f"{G}/SOS24h/*/CowDay.csv").count(), "| Lactation", la.count())
la.groupBy("LactationSource").count().orderBy("LactationSource").show(truncate=False)
if PART == "B":
    print("\n3.65:\n" + log[-1][2])
