# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
dbutils.widgets.text("Catalog", "senseofsensors_catalog")
dbutils.widgets.text("DatasetDoi", "")      # fill in once Frontiers assigns one
CATALOG = dbutils.widgets.get("Catalog")
DOI     = dbutils.widgets.get("DatasetDoi").strip()
GOLD    = f"/Volumes/{CATALOG}/gold/gold_volume"
REPO    = "https://github.com/Bovi-analytics/SenseOfSensors2026"

from pyspark.sql import functions as F

# COMMAND ----------

HEADER = "Licence, citation and contact"
dataset_cite = (f"SenseOfSensors dataset, https://doi.org/{DOI}" if DOI
                else "SenseOfSensors dataset (Frontiers in Animal Science FAIR² Data Article; DOI added on publication)")
block = [
    HEADER, "-" * len(HEADER),
    "Licence: Creative Commons Attribution 4.0 International (CC BY 4.0), https://creativecommons.org/licenses/by/4.0/",
    "You may share and adapt the data for any purpose, provided you give appropriate credit.",
    "",
    "Please cite:",
    f"  1. {dataset_cite}",
    "  2. Hut PR, Kuiper SEM, Nielen M, Hulsen JHJL, Stassen EN, Hostens MM (2022). Sensor based time budgets in "
    "commercial Dutch dairy herds vary over lactation cycles and within 24 hours. PLOS ONE. "
    "https://doi.org/10.1371/journal.pone.0264392",
    "",
    f"Code, documentation and project page: {REPO}  ·  https://bovi-analytics.github.io/SenseOfSensors2026/",
    f"Questions: open an issue at {REPO}/issues (Bovi-Analytics lab, Cornell University).",
    "Privacy: farm, animal and life-number identifiers are pseudonymised. Do not attempt to re-identify farms or animals.",
    "",
]

def add_block(path):
    txt = dbutils.fs.head(path, 10_000_000)
    if HEADER in txt:                                   # replace an earlier version of the block
        start = txt.index(HEADER)
        end = txt.find("\n\n", txt.find("Privacy:", start))
        txt = txt[:start] + txt[end + 2:] if end != -1 else txt[:start]
    lines = txt.split("\n")
    # put the block right after the title, the "=====" line and the Built/Farms lines
    cut = next((i for i, l in enumerate(lines) if l.strip() == "" and i > 1), 2) + 1
    new = "\n".join(lines[:cut] + block + lines[cut:])
    dbutils.fs.put(path, new, overwrite=True)
    print(f"  {path}: licence block added")

for ds in ["SOS24h", "SOS2h"]:
    add_block(f"{GOLD}/{ds}/ReadMe.txt")

# COMMAND ----------

FILL = {   # Column: (unit, description) — used only where the dictionary is empty; definitions as in the gold notebooks
    "CalvingType": ("code", "Calving ease code from the farm records (3 = difficult, 4 = caesarean; see CalvingTypeLabel)"),
    "CalvingTypeLabel": ("", "Calving ease in words"),
    "Afterbirth": ("code", "Afterbirth (placenta) code from the farm records (2-4 = retained; see AfterbirthLabel)"),
    "AfterbirthLabel": ("", "Afterbirth code in words"),
    "CalfRemoval": ("code", "Calf removal code from the farm records (see CalfRemovalLabel)"),
    "CalfRemovalLabel": ("", "Calf removal code in words"),
    "CalvingDurationHr": ("h", "Duration of calving"),
    "Repro4Uterus": ("code", "Uterus finding at the reproductive check around week 4 after calving"),
    "Repro8Uterus": ("code", "Uterus finding at the reproductive check around week 8 after calving"),
    "Repro4UterusLabel": ("", "Uterus finding around week 4, in words"),
    "Repro8UterusLabel": ("", "Uterus finding around week 8, in words"),
    "SubclinicalKetosis": ("boolean", "BHBA >= 1.2 mmol/L in either blood sample (BHBA1 or BHBA2)"),
    "SubclinicalHypocalcaemia": ("boolean", "Blood calcium < 2.0 mmol/L"),
    "DifficultCalving": ("boolean", "CalvingType 3 (difficult) or 4 (caesarean)"),
    "RetainedPlacenta": ("boolean", "Afterbirth code 2, 3 or 4 (placenta retained)"),
    "BcsChangeDryPeriod": ("score", "BcsEndDryPeriod minus BcsStartDryPeriod; negative = condition lost over the dry period"),
    "InseminationCount": ("count", "Number of inseminations in this lactation"),
    "KeepOpenCount": ("count", "Number of 'keep open' (do not breed) registrations in this lactation"),
    "DaysOpen": ("d", "Days from calving to the last insemination before the next calving; only filled when a next calving followed and the implied gestation (CalvingIntervalDays - DaysOpen) is 255-300 days"),
    "CalvingIntervalDays": ("d", "Days from this calving to the next calving (the first calving more than 250 days later)"),
    "ConceptionAtFirstInsemination": ("boolean", "One insemination in this lactation and a next calving followed; empty when no next calving is recorded"),
    "ReproductiveSuccess": ("boolean", "A next calving is recorded for this lactation"),
    "EarlyFirstInsemination": ("boolean", "First insemination before 50 days in milk"),
    "DailyLegActivity": ("sensor units/d", "Leg activity, daily total"),
    "MaxTHIExternal": ("index", "Highest outdoor temperature-humidity index (THI) of the day"),
    "MinTHIExternal": ("index", "Lowest outdoor THI of the day"),
    "MeanTHIExternal": ("index", "Mean outdoor THI of the day"),
    "HeatStressHoursExternal": ("h", "Hourly readings with outdoor THI > 72"),
    "SevereHeatStressHoursExternal": ("h", "Hourly readings with outdoor THI > 80"),
    "CumulativeHeatLoadExternal": ("THI-h", "Sum of (THI - 72) over hourly readings with outdoor THI > 72"),
    "LyingSummary": ("min/d", "Lying time per day from the leg sensor's own daily summary (device total; compare DailyLyingMin15)"),
    "StandingSummary": ("min/d", "Standing time per day from the leg sensor's own daily summary (device total; compare DailyStandingMin15)"),
    "WalkingSummary": ("min/d", "Walking time per day from the leg sensor's own daily summary (device total; compare DailyWalkingMin15)"),
    "LegActivitySummary": ("sensor units/d", "Leg activity per day from the leg sensor's own daily summary"),
    "HeatStressHoursInternal": ("h", "Hourly readings with indoor THI > 72 (farms with an indoor sensor only)"),
    "SevereHeatStressHoursInternal": ("h", "Hourly readings with indoor THI > 80 (farms with an indoor sensor only)"),
    "CumulativeHeatLoadInternal": ("THI-h", "Sum of (THI - 72) over hourly readings with indoor THI > 72 (farms with an indoor sensor only)"),
    "CycleWeek4": ("d", "Day of the oestrous cycle recorded at the reproductive examination around week 4 after calving (0-21)"),
    "CycleWeek8": ("d", "Day of the oestrous cycle recorded at the reproductive examination around week 8 after calving (0-21)"),
    "HeatEventCount": ("count", "Number of heat (oestrus) events recorded in this lactation"),
    "PregnancyCheckCount": ("count", "Number of pregnancy checks recorded in this lactation"),
    "CalvingSignal": ("code", "Calving signal / detection code 1-6 from the farm records (labels provisional: 1 no signal, 2 tail up, "
                              "3 sensor alert, 4 visual check, 5 farmer observation, 6 other)"),
    "DailyTHIStatusExternal": ("", "Heat-stress class from the day's maximum outdoor THI: <50 NoStress, 50-72 Mild, "
                                   ">72 HeatStress, >80 SevereHeatStress"),
}

def fill_dictionary(path):
    d = spark.read.option("header", True).csv(path).toPandas()
    before = ((d["Unit"].isna()) | (d["Description"].isna())).sum()
    for i, r in d.iterrows():
        unit, desc = FILL.get(r["Column"], (None, None))
        if desc:
            d.at[i, "Description"] = desc
        if unit and (r["Unit"] is None or str(r["Unit"]).strip() in ("", "nan")):
            d.at[i, "Unit"] = unit
    d = d.fillna("")
    tmp = path + "__tmp"
    spark.createDataFrame(d.astype(str)).repartition(1).write.mode("overwrite").option("header", True).csv(tmp)
    part = [f for f in dbutils.fs.ls(tmp) if f.name.startswith("part-")][0]
    dbutils.fs.rm(path)
    dbutils.fs.mv(part.path, path)
    dbutils.fs.rm(tmp, recurse=True)
    still = d[(d["Description"].str.strip() == "")][["File", "Column", "Type"]]
    print(f"  {path}: {before} rows had a gap before; {len(still)} columns still without a description")
    return still

left = []
for ds, name in [("SOS24h", "DataDictionarySOS24h.csv"), ("SOS2h", "DataDictionarySOS2h.csv")]:
    left.append(fill_dictionary(f"{GOLD}/{ds}/{name}").assign(Dataset=ds))

import pandas as pd
left = pd.concat(left)
print("\nColumns still without a description (send this list to add them to FILL):")
print(left.to_string(index=False) if len(left) else "  none")

# COMMAND ----------

d = spark.read.option("header", True).csv("/Volumes/senseofsensors_catalog/gold/gold_volume/SOS24h/Farm_A/CowDay.csv")
display(d.select("EventDay", "DailyLyingMin15", "LyingSummary", "DailyStandingMin15", "StandingSummary")
         .where("LyingSummary is not null").limit(10))

# COMMAND ----------

from pyspark.sql import functions as F
d = spark.read.option("header", True).csv("/Volumes/senseofsensors_catalog/gold/gold_volume/SOS24h/Farm_A/CowDay.csv")
both = (d.select(F.col("DailyLyingMin15").cast("double").alias("lying15"),
                 F.col("LyingSummary").cast("double").alias("summary"))
         .where("lying15 is not null and summary is not null"))
display(both.agg(F.count("*").alias("days_with_both"),
                 F.round(F.expr("percentile(summary, 0.5)"), 1).alias("median_summary"),
                 F.round(F.expr("percentile(lying15, 0.5)"), 1).alias("median_lying15"),
                 F.round(F.expr("percentile(try_divide(summary, lying15), 0.5)"), 3).alias("median_ratio"),
                 F.round(F.corr("summary", "lying15"), 2).alias("correlation")))
display(d.select(F.col("LyingSummary").cast("double").alias("summary"))
         .where("summary is not null")
         .agg(F.count("*").alias("days"), F.min("summary"), F.expr("percentile(summary, 0.5)").alias("median"), F.max("summary")))

# COMMAND ----------

from pyspark.sql import functions as F
cal = spark.table("senseofsensors_catalog.silver.calendardata")
cal.groupBy("ObservationType").agg(F.count("*").alias("events"), F.countDistinct("AnimalIdentifier").alias("cows"),
     F.min("EventDate").alias("first"), F.max("EventDate").alias("last")).orderBy(F.desc("events")).show(truncate=False)
(cal.select("ObservationType", F.explode(F.map_keys("AttributeMap")).alias("field"))
    .groupBy("ObservationType", "field").count().orderBy("ObservationType", F.desc("count")).show(80, truncate=False))

# COMMAND ----------

from pyspark.sql import functions as F
cal = spark.table("senseofsensors_catalog.silver.calendardata")
a = F.col("AttributeMap")
cal.groupBy("ObservationType").agg(
    F.count("*").alias("events"),
    F.sum(F.when(F.trim(a["Deleted datetime"]).isin("", "null") | a["Deleted datetime"].isNull(), 0).otherwise(1)).alias("deleted"),
    F.sum(F.when(F.trim(a["Cycle number"]).isin("", "null") | a["Cycle number"].isNull(), 0).otherwise(1)).alias("with_cycle_nr"),
    F.sum(F.when(F.trim(a["Pregnancy check result"]).isin("", "null") | a["Pregnancy check result"].isNull(), 0).otherwise(1)).alias("with_result")
).orderBy(F.desc("events")).show(truncate=False)
(cal.where(F.col("ObservationType") == "PregnancyCheckEvent")
    .groupBy(a["Pregnancy check result"].alias("result")).count().orderBy(F.desc("count")).show(truncate=False))
(cal.where(F.col("ObservationType") == "CustomEvent").select("ObservationValue").groupBy("ObservationValue").count()
    .orderBy(F.desc("count")).show(20, truncate=False))

# COMMAND ----------

from pyspark.sql import functions as F
cal = spark.table("senseofsensors_catalog.silver.calendardata")
a = F.col("AttributeMap")
c = (cal.withColumn("del", F.to_timestamp(a["Deleted datetime"]))
        .withColumn("day", F.to_date("EventDate")))
d = c.where(F.col("del").isNotNull()).withColumn("lag_days", F.datediff("del", "day"))
# 1. How long after the event was it "deleted"?
d.groupBy("ObservationType").agg(F.count("*").alias("deleted"),
    F.expr("percentile(lag_days, array(0.1, 0.5, 0.9))").alias("days_after_event_p10_p50_p90"),
    F.sum((F.col("lag_days") <= 1).cast("int")).alias("deleted_within_1_day")).show(truncate=False)
# 2. Many records deleted at the same moment = system archiving, not a person correcting
d.groupBy(F.date_trunc("hour", "del").alias("deleted_at")).count().orderBy(F.desc("count")).show(10, truncate=False)
# 3. Deleted insemination with a non-deleted insemination for the same cow on the same day = re-entered correction
ins = c.where(F.col("ObservationType") == "InseminationEvent")
kept = ins.where(F.col("del").isNull()).select("HerdIdentifier", "AnimalIdentifier", "day").distinct().withColumn("rekept", F.lit(1))
(ins.where(F.col("del").isNotNull()).join(kept, ["HerdIdentifier", "AnimalIdentifier", "day"], "left")
    .agg(F.count("*").alias("deleted_inseminations"), F.sum(F.coalesce("rekept", F.lit(0))).alias("same_day_kept_copy_exists")).show())

# COMMAND ----------

OLD_Q = ("Open question: the device daily totals partly suggest timestamps mark the END of each window; "
         "this build treats them as the START (matching gold). See the device comparison in the build log.")
NEW_Q = ("Timestamps are treated as the START of each 15-minute window, as in the original analyses. A comparison with "
         "the device daily totals suggests some may mark the end instead; this would shift a reading by at most "
         "15 minutes between 2-hour blocks and leaves daily totals practically unchanged (see the build log).")
for ds in ["SOS24h", "SOS2h"]:
    p = f"{GOLD}/{ds}/ReadMe.txt"
    t = dbutils.fs.head(p, 10_000_000)
    t = t.replace(OLD_Q, NEW_Q)
    if "ReproEvent (every reproduction event" not in t:
        t = t.replace("Link with CowID", "ReproEvent (every reproduction event; see below). Link with CowID", 1)
    dbutils.fs.put(p, t, overwrite=True)
    print(ds, "open question removed:", OLD_Q not in t, "· ReproEvent listed:", "ReproEvent (every reproduction event" in t)

# COMMAND ----------

p = f"{GOLD}/SOS2h/ReadMe.txt"
lines = dbutils.fs.head(p, 10_000_000).split("\n")
i = next((k for k, l in enumerate(lines) if l.startswith("Per farm:")), None)
if i is not None and "ReproEvent" not in lines[i]:
    lines[i] = lines[i].rstrip() + " ReproEvent (every reproduction event; see below)."
    dbutils.fs.put(p, "\n".join(lines), overwrite=True)
print(lines[i] if i is not None else "No 'Per farm:' line found")