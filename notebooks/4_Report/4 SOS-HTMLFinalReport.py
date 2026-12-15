# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
## CELL 1 — Imports and data loading

from pyspark.sql import functions as F
import json, shutil, os, re

dbutils.widgets.text("RepoUrl", "https://github.com/Bovi-analytics/SenseOfSensors2026")
dbutils.widgets.text("DatasetDoi", "")      # e.g. 10.xxxx/yyyy once the dataset is published
dbutils.widgets.text("BovidaetaUrl", "")    # link to the dataset in bovidaeta, once published
REPO_URL    = dbutils.widgets.get("RepoUrl").strip().rstrip("/")
DATASET_DOI = dbutils.widgets.get("DatasetDoi").strip()
BOVIDAETA_URL = dbutils.widgets.get("BovidaetaUrl").strip()
 
GOLD_VOLUME   = "/Volumes/senseofsensors_catalog/gold/gold_volume"
SILVER_VOLUME = "/Volumes/senseofsensors_catalog/silver/silver_volume"
SILVER_SCHEMA = "senseofsensors_catalog.silver"
 
gm   = spark.read.format("delta").load(f"{GOLD_VOLUME}/GoldMaster")
lw   = spark.read.format("delta").load(f"{GOLD_VOLUME}/LactationWindows")
dbs  = spark.read.format("delta").load(f"{GOLD_VOLUME}/DailyBehaviourSummary")
thi  = spark.read.format("delta").load(f"{GOLD_VOLUME}/DailyTHISummary")
cf   = spark.read.format("delta").load(f"{GOLD_VOLUME}/ClinicalFlags")
rt   = spark.read.format("delta").load(f"{GOLD_VOLUME}/ReproductiveTimeline")
aib  = spark.read.format("delta").load(f"{GOLD_VOLUME}/AnimalIdentityBridge")
rb   = spark.table(f"{SILVER_SCHEMA}.Rulebook")
cal  = spark.table(f"{SILVER_SCHEMA}.calendardata")
 
print("✅ All tables loaded")

# Behaviour for the charts: the six daily time budgets of the release (SOS24h), on complete days only
# (all 96 fifteen-minute readings of that sensor). Gold keeps its own values for the counts and the data-quality panel.
_BEH = ["DailyEatingMin15", "DailyRuminatingMin15", "DailyInactiveMin15", "DailyLyingMin15", "DailyStandingMin15", "DailyWalkingMin15"]
_rel = (spark.read.option("header", True).csv(f"{GOLD_VOLUME}/SOS24h/*/CowDay.csv")
        .select("HerdIdentifier", F.col("CowID").cast("string").alias("_CowID"), F.to_date("EventDay").alias("EventDay"),
                F.col("Eating15minWindows").cast("int").alias("_ew"), F.col("Lying15minWindows").cast("int").alias("_lw"),
                *[F.col(c).cast("double").alias("_r_" + c) for c in _BEH]))
gmb = (gm.withColumn("_CowID", F.coalesce(F.col("BestLifeNumberDigits"), F.col("AnimalIdentifier")).cast("string"))
         .join(_rel, ["HerdIdentifier", "_CowID", "EventDay"], "left"))
for _c in _BEH:
    _ok = "_ew" if _c in ("DailyEatingMin15", "DailyRuminatingMin15", "DailyInactiveMin15") else "_lw"
    gmb = gmb.withColumn(_c, F.when(F.col(_ok) == 96, F.col("_r_" + _c)))
gmb = gmb.drop(*["_r_" + c for c in _BEH], "_ew", "_lw", "_CowID").cache()
print(f"  Behaviour rows from the release on complete days: {gmb.where(F.col('DailyLyingMin15').isNotNull()).count():,}")
print(f"  GoldMaster      : {gm.count():,} rows")
print(f"  LactationWindows: {lw.count():,} rows")
print(f"  DailyBehaviour  : {dbs.count():,} rows")

# COMMAND ----------

## CELL 2a — Pipeline counts
counts = {
    "sensor_bronze":     1_214_421_979,
    "sensor_silver":     1_204_964_611,
    "ref_silver":        spark.read.format("delta").load(f"{SILVER_VOLUME}/ReferenceData").count(),
    "thi_silver":        spark.read.format("delta").load(f"{SILVER_VOLUME}/TemperatureHumidityIndex").count(),
    "calendar_silver":   cal.count(),
    "lactation_windows": lw.count(),
    "identity_bridge":   aib.count(),
    "daily_behaviour":   dbs.count(),
    "daily_thi":         thi.count(),
    "clinical_flags":    cf.count(),
    "repro_timeline":    rt.count(),
    "gold_master":       gm.count(),
    "farms":             8,
    "gold_columns":      len(gm.columns),
}
print(" counts done")

# COMMAND ----------

## CELL 2b — Farm stats
farm_stats = (dbs
    .groupBy("HerdIdentifier")
    .agg(
        F.count("*").alias("AnimalDays"),
        F.countDistinct("AnimalIdentifier").alias("Animals"),
        F.countDistinct("EventDay").alias("Days"),
        F.round(F.avg(F.col("DailyEatingMin15").cast("double")), 1).alias("AvgEating"),
        F.round(F.avg(F.col("DailyLyingMin15").cast("double")), 1).alias("AvgLying"),
        F.round(F.avg(F.col("DailyRuminatingMin15").cast("double")), 1).alias("AvgRuminating"),
        F.round(F.avg(F.col("DailyWalkingMin15").cast("double")), 1).alias("AvgWalking"),
    )
    .orderBy("HerdIdentifier")
    .toPandas())
print(f" farm_stats: {len(farm_stats)} farms")

# COMMAND ----------

## CELL 2c — Flag counts

flag_cols = [c for c in cf.columns if c.startswith("Note") and c != "Notes"]
flag_counts = cf.select(
    *[F.sum(F.when(F.col(fc) == True, 1).otherwise(0)).alias(fc) for fc in flag_cols]
).toPandas().T.reset_index()
flag_counts.columns = ["Flag", "Count"]
flag_counts = flag_counts.sort_values("Count", ascending=False).head(20)
print(f" flag_counts: {len(flag_counts)} flags")

# COMMAND ----------

## CELL 2d — Parity behaviour

parity_beh = (gm
    .where(F.col("Parity").isNotNull() & F.col("DailyEatingMin15").isNotNull())
    .groupBy("Parity")
    .agg(
        F.round(F.avg(F.col("DailyEatingMin15").cast("double")), 1).alias("Eating"),
        F.round(F.avg(F.col("DailyLyingMin15").cast("double")), 1).alias("Lying"),
        F.round(F.avg(F.col("DailyRuminatingMin15").cast("double")), 1).alias("Ruminating"),
        F.round(F.avg(F.col("DailyWalkingMin15").cast("double")), 1).alias("Walking"),
        F.count("*").alias("Rows"),
    )
    .where(F.col("Parity") <= 8)
    .orderBy("Parity")
    .toPandas())
print(f" parity_beh: {len(parity_beh)} parities")

# COMMAND ----------

## CELL 2e — Pre-calving behaviour

precalving = (gmb
    .where(
        F.col("DaysInMilk").between(-21, -1) &
        F.col("SubclinicalHypocalcaemia").isNotNull()
    )
    .groupBy("DaysInMilk", "SubclinicalHypocalcaemia")
    .agg(
        F.round(F.avg(F.col("DailyEatingMin15").cast("double")), 1).alias("Eating"),
        F.round(F.avg(F.col("DailyLyingMin15").cast("double")), 1).alias("Lying"),
        F.round(F.avg(F.col("DailyStandingMin15").cast("double")), 1).alias("Standing"),
        F.round(F.avg(F.col("DailyWalkingMin15").cast("double")), 1).alias("Walking"),
        F.round(F.avg(F.col("DailyRuminatingMin15").cast("double")), 1).alias("Ruminating"),
    )
    .orderBy("DaysInMilk", "SubclinicalHypocalcaemia")
    .toPandas())
print(f" precalving: {len(precalving)} rows")

# COMMAND ----------

## CELL 2f — Clinical rates
# Computed in CELL 2k from the released Lactation.csv (clinical-cohort lactations), so the page
# shows the same numbers as the data people download.

# COMMAND ----------

## CELL 2g — DIM trend

dim_trend = (gmb
    .where(F.col("DaysInMilk").between(0, 100) & F.col("DailyEatingMin15").isNotNull())
    .groupBy("DaysInMilk")
    .agg(
        F.round(F.avg(F.col("DailyEatingMin15").cast("double")), 1).alias("Eating"),
        F.round(F.avg(F.col("DailyLyingMin15").cast("double")), 1).alias("Lying"),
        F.round(F.avg(F.col("DailyRuminatingMin15").cast("double")), 1).alias("Ruminating"),
        F.round(F.avg(F.col("DailyWalkingMin15").cast("double")), 1).alias("Walking"),
        F.round(F.avg(F.col("DailyStandingMin15").cast("double")), 1).alias("Standing"),
    )
    .orderBy("DaysInMilk")
    .toPandas())
print(f" dim_trend: {len(dim_trend)} days")

# COMMAND ----------

## CELL 2h — THI monthly + farm stats

thi_monthly = (thi
    .withColumn("Month", F.month("MeasurementDate"))
    .groupBy("Month")
    .agg(
        F.round(F.avg(F.col("MaxTHIExternal").cast("double")), 2).alias("AvgMaxTHI"),
        F.round(F.avg(F.col("MeanTHIExternal").cast("double")), 2).alias("AvgMeanTHI"),
        F.sum((F.col("HeatStressHoursExternal") > 0).cast("int")).alias("HeatStressDays"),
    )
    .orderBy("Month")
    .toPandas())
 
thi_stats = (thi
    .groupBy("HerdIdentifier")
    .agg(
        F.sum((F.col("HeatStressHoursExternal") > 0).cast("int")).alias("HeatStressDays"),
        F.max(F.col("MaxTHIExternal").cast("double")).alias("MaxTHI"),
        F.round(F.avg(F.col("MeanTHIExternal").cast("double")), 2).alias("MeanTHI"),
    )
    .orderBy("HerdIdentifier")
    .toPandas())
print(f" thi_monthly: {len(thi_monthly)} months")

# COMMAND ----------

## CELL 2i — Remaining stats

repro_stats = (rt
    .groupBy("HerdIdentifier")
    .agg(
        F.round(F.avg(F.col("InseminationCount").cast("double")), 2).alias("AvgInseminations"),
        F.round(F.avg(F.col("DaysOpen").cast("double")), 1).alias("AvgDaysOpen"),
        F.round(F.avg(F.col("CalvingIntervalDays").cast("double")), 1).alias("AvgCalvingInterval"),
        F.sum(F.col("ReproductiveSuccess").cast("int")).alias("ReproSuccessCount"),
        F.count("*").alias("Total"),
    )
    .toPandas())
 
bridge_stats = aib.groupBy("JoinMethod").count().toPandas()
 
total_gm = gm.count()
null_profile = gm.select(
    *[F.round(F.sum(F.col(c).isNull().cast("int")) / F.lit(total_gm) * 100, 1).alias(c)
      for c in ["DailyEatingMin15","DailyLyingMin15","DailyRuminatingMin15",
                "MaxTHIExternal","SubclinicalKetosis","CalciumLevel",
                "InseminationCount","LactationStart","Parity"]]
).toPandas().T.reset_index()
null_profile.columns = ["Column","NullPct"]
 
# Behaviour by farm — per DIM for dynamic farm filter
farm_dim = (gmb
    .where(F.col("DaysInMilk").between(0,60) & F.col("DailyEatingMin15").isNotNull())
    .groupBy("HerdIdentifier","DaysInMilk")
    .agg(
        F.round(F.avg(F.col("DailyEatingMin15").cast("double")),1).alias("Eating"),
        F.round(F.avg(F.col("DailyLyingMin15").cast("double")),1).alias("Lying"),
        F.round(F.avg(F.col("DailyRuminatingMin15").cast("double")),1).alias("Ruminating"),
    )
    .orderBy("HerdIdentifier","DaysInMilk")
    .toPandas())
 
print(f" repro_stats, bridge_stats, null_profile, farm_dim done")

# COMMAND ----------

## CELL 2j — Milk recording (optional: only if gold DailyMilkYield exists)

MILK_PATH = f"{GOLD_VOLUME}/DailyMilkYield"
try:
    milk = spark.read.format("delta").load(MILK_PATH)
    HAS_MILK = milk.limit(1).count() > 0
except Exception:
    HAS_MILK = False

milk_curve, milk_beh, milk_stats = [], [], {}
if HAS_MILK:
    mk_ok = milk.where(F.col("DaysInMilk").between(0, 105) & F.col("DailyMilkKg").isNotNull())
    milk_curve = (mk_ok.groupBy("HerdIdentifier", "DaysInMilk")
                       .agg(F.round(F.avg("DailyMilkKg"), 1).alias("MeanMilkKg"))
                       .orderBy("HerdIdentifier", "DaysInMilk").toPandas())
    both = (mk_ok.where("HasSensorData")
                 .join(gm.select("HerdIdentifier", F.col("BestLifeNumberDigits").alias("LifeNumberDigits"), "EventDay",
                                 "DailyEatingMin15", "DailyRuminatingMin15", "DailyLyingMin15"),
                       ["HerdIdentifier", "LifeNumberDigits", "EventDay"]))
    milk_beh = (both.groupBy("DaysInMilk")
                    .agg(F.round(F.avg("DailyMilkKg"), 1).alias("Milk"),
                         F.round(F.avg(F.col("DailyRuminatingMin15").cast("double")), 1).alias("Ruminating"),
                         F.round(F.avg(F.col("DailyEatingMin15").cast("double")), 1).alias("Eating"),
                         F.count("*").alias("CowDays"))
                    .where("CowDays >= 20").orderBy("DaysInMilk").toPandas())
    allc = (mk_ok.groupBy("DaysInMilk").agg(F.avg("DailyMilkKg").alias("m")).orderBy(F.desc("m")).first())
    s = milk.agg(F.countDistinct("HerdIdentifier").alias("farms"), F.countDistinct("LifeNumberDigits").alias("cows"),
                 F.count("*").alias("days"), F.avg("DailyMilkKg").alias("mean"),
                 F.avg(F.col("HasSensorData").cast("int")).alias("sens"),
                 F.min("EventDay").alias("first"), F.max("EventDay").alias("last")).first()
    milk_stats = {"farms": s["farms"], "cows": s["cows"], "days": s["days"], "mean": round(s["mean"], 1),
                  "sens": round(100 * s["sens"]), "first": str(s["first"])[:4], "last": str(s["last"])[:4],
                  "peak": round(allc["m"], 1), "peak_dim": int(allc["DaysInMilk"])}
    milk_curve, milk_beh = milk_curve.to_dict(orient="records"), milk_beh.fillna(0).to_dict(orient="records")
print(f" milk: {'included — ' + str(milk_stats) if HAS_MILK else 'no DailyMilkYield table, section left out'}")

# COMMAND ----------

## CELL 2k — Release numbers (from the SOS24h export) and every other number shown on the page
from functools import reduce

EXPORT_24H = f"{GOLD_VOLUME}/SOS24h"
def _read_export(name):
    return (spark.read.option("header", True).csv(f"{EXPORT_24H}/*/{name}.csv")
            .withColumn("Farm", F.regexp_extract(F.col("_metadata.file_path"), r"/(Farm_[A-H])/", 1)))

def _filled(c):
    return F.col(c).isNotNull() & (F.col(c) != "")

rel_cd = _read_export("CowDay")
rel_lc = _read_export("Lactation")
_beh_cols = [c for c in rel_cd.columns if c.startswith("Daily")] + ["LyingBouts"]
_has_beh = reduce(lambda a, b: a | b, [_filled(c) for c in _beh_cols])

rel = {
    "cows":        rel_cd.select("Farm", "CowID").distinct().count(),
    "cowdays":     rel_cd.count(),
    "cowdays_beh": rel_cd.where(_has_beh).count(),
    "cowdays_dim": rel_cd.where(_filled("DaysInMilk")).count(),
    "lact":        rel_lc.count(),
    "lact_cohort": rel_lc.where(F.col("LactationSource") == "ClinicalCohort").count(),
}
rel["lact_calendar"] = rel["lact"] - rel["lact_cohort"]
rel["beh_pct"] = round(100 * rel["cowdays_beh"] / rel["cowdays"])
rel["dim_pct"] = round(100 * rel["cowdays_dim"] / rel["cowdays"])

# Clinical rates: share of cohort lactations WITH that measurement (flag empty = not measured)
def _rate(c):
    return F.round(F.sum((F.lower(F.col(c)) == "true").cast("int")) / F.sum(_filled(c).cast("int")) * 100, 1)
_coh = rel_lc.where(F.col("LactationSource") == "ClinicalCohort")
_flags = [("SubclinicalKetosis", "KetosisRate"), ("SubclinicalHypocalcaemia", "HypocalcaemiaRate"),
          ("DifficultCalving", "DifficultRate"), ("RetainedPlacenta", "RetainedRate")]
clinical_rates = (_coh.groupBy("HerdIdentifier")
                      .agg(F.count("*").alias("Total"), *[_rate(c).alias(a) for c, a in _flags])
                      .orderBy("HerdIdentifier").toPandas())
clin = _coh.select(*[_rate(c).alias(a) for c, a in _flags],
                   *[F.sum(_filled(c).cast("int")).alias("n_" + a) for c, a in _flags]).first().asDict()

# Climate facts (outdoor THI; gold thresholds: heat stress THI > 72, severe THI > 80)
_t = thi.select("HerdIdentifier", "MeasurementDate",
                F.col("MaxTHIExternal").cast("double").alias("mx"),
                (F.col("HeatStressHoursExternal") > 0).cast("int").alias("hs"),
                (F.col("SevereHeatStressHoursExternal") > 0).cast("int").alias("sv"),
                F.col("MeanTHIInternal").isNotNull().cast("int").alias("ind"))
_mx = _t.orderBy(F.desc("mx")).first()
_hs = _t.groupBy("HerdIdentifier").agg(F.sum("hs").alias("d")).orderBy(F.desc("d")).first()
_ta = _t.agg(F.sum("sv").alias("sv"), F.avg("ind").alias("ind"),
             F.min("MeasurementDate").alias("first"), F.max("MeasurementDate").alias("last")).first()
thi_fact = {"max": round(_mx["mx"], 1), "max_farm": str(_mx["HerdIdentifier"]).replace("Farm_", "Farm "),
            "hs_days": int(_hs["d"]), "hs_farm": str(_hs["HerdIdentifier"]).replace("Farm_", "Farm "),
            "severe": int(_ta["sv"]), "indoor_pct": round(100 * _ta["ind"]),
            "years": f"{str(_ta['first'])[:4]}–{str(_ta['last'])[:4]}"}

# Reproduction (cohort lactations; one recorded insemination is used as a proxy for conception)
_ins = F.coalesce(F.col("InseminationCount").cast("int"), F.lit(0))
repro_fact = {
    "lact":       _coh.count(),
    "with_event": _coh.where((_ins > 0) | (F.col("PregnancyCheckCount").cast("int") > 0)
                             | (F.col("HeatEventCount").cast("int") > 0)).count(),
}
_dist = (_coh.withColumn("k", F.least(_ins, F.lit(10))).groupBy("k").count().toPandas()
           .set_index("k")["count"].reindex(range(11), fill_value=0))
insem_dist = [int(v) for v in _dist.values]
repro_fact["single"] = insem_dist[1]
repro_fact["inseminated"] = sum(insem_dist[1:])
repro_fact["single_pct"] = round(100 * insem_dist[1] / max(1, repro_fact["inseminated"]))
repro_fact["ten_plus"] = insem_dist[10]

# Reproduction events (ReproEvent, from 3.66): every herd-calendar event, all cows
try:
    _re = _read_export("ReproEvent")
    _ai = _re.where("EventType = 'Insemination'")
    _r = _re.agg(F.count("*").alias("n"), F.countDistinct("Farm", "CowID").alias("cows"),
                 F.min("EventDay").alias("first"), F.max("EventDay").alias("last")).first()
    _med = lambda df, c: int(round(float(df.where(F.col(c).isNotNull() & (F.col(c) != ""))
                                         .select(F.expr(f"percentile(cast({c} as double), 0.5)")).first()[0])))
    repro_ev = {"events": _r["n"], "cows": _r["cows"], "years": f"{str(_r['first'])[:4]}–{str(_r['last'])[:4]}",
                "insem": _ai.count(),
                "dim_first": _med(_ai.where("cast(InseminationNumber as int) = 1"), "DaysInMilk"),
                "interval": _med(_ai, "DaysSincePreviousInsemination")}
    # distributions for the charts (all cows)
    _gap = (_ai.select(F.col("DaysSincePreviousInsemination").cast("int").alias("g"))
               .where("g BETWEEN 1 AND 90").groupBy("g").count().toPandas().set_index("g")["count"]
               .reindex(range(1, 91), fill_value=0))
    ai_gap_dist = [int(v) for v in _gap.values]
    _dfa = (_ai.where("cast(InseminationNumber as int) = 1")
               .select((F.floor(F.col("DaysInMilk").cast("int") / 10) * 10).alias("b"))
               .where("b BETWEEN 0 AND 250").groupBy("b").count().toPandas().set_index("b")["count"]
               .reindex(range(0, 251, 10), fill_value=0))
    dim_first_dist = [int(v) for v in _dfa.values]
    _ipl = (_ai.groupBy("Farm", "CowID", F.coalesce(F.col("LactationStart"), F.col("CalvingDate")).alias("L"))
               .agg(F.count("*").alias("k"))
               .withColumn("k", F.least(F.col("k"), F.lit(10))).groupBy("k").count().toPandas()
               .set_index("k")["count"].reindex(range(1, 11), fill_value=0)) if "CalvingDate" in _ai.columns else None
    insem_dist_all = [0] + [int(v) for v in _ipl.values] if _ipl is not None else []
    repro_ev["lact_with_ai"] = sum(insem_dist_all)
    repro_ev["single_pct"] = round(100 * insem_dist_all[1] / max(1, sum(insem_dist_all))) if insem_dist_all else None
    _g21 = sum(ai_gap_dist[17:24]); _g42 = sum(ai_gap_dist[38:46]); _gall = max(1, sum(ai_gap_dist))
    repro_ev["gap21_pct"], repro_ev["gap42_pct"] = round(100 * _g21 / _gall), round(100 * _g42 / _gall)
    repro_ev["gap_short_pct"] = round(100 * sum(ai_gap_dist[0:4]) / _gall)
except Exception as e:
    print("ReproEvent not found — run 3.66 first:", str(e)[:120])
    repro_ev, ai_gap_dist, dim_first_dist, insem_dist_all = None, [], [], []
print(" repro events:", repro_ev)

# Cows per farm from the release (CowID); the gold count of sensor animal numbers includes reused numbers
_cows = _read_export("CowDay").groupBy("Farm").agg(F.countDistinct("CowID").alias("n")).toPandas()
farm_stats["Animals"] = farm_stats["HerdIdentifier"].map(dict(zip(_cows["Farm"], _cows["n"]))).fillna(0).astype(int)
print(" cows per farm:", dict(zip(farm_stats["HerdIdentifier"], farm_stats["Animals"])))


# Behaviour by parity from the release, complete days only (all 96 readings of that sensor), parity 4 and higher combined
_cd = (_read_export("CowDay")
       .select("Farm", "CowID", F.col("Parity").cast("int").alias("P"),
               *[F.col(c).cast("double").alias(c) for c in ["DailyEatingMin15", "DailyLyingMin15", "DailyRuminatingMin15", "DailyWalkingMin15"]],
               F.col("Eating15minWindows").cast("int").alias("ew"), F.col("Lying15minWindows").cast("int").alias("lw"))
       .where(F.col("P").isNotNull())
       .withColumn("ParityGroup", F.when(F.col("P") >= 4, F.lit("4+")).otherwise(F.col("P").cast("string"))))
parity_beh = (_cd.groupBy("ParityGroup")
              .agg(F.round(F.avg(F.when(F.col("ew") == 96, F.col("DailyEatingMin15"))), 1).alias("Eating"),
                   F.round(F.avg(F.when(F.col("lw") == 96, F.col("DailyLyingMin15"))), 1).alias("Lying"),
                   F.round(F.avg(F.when(F.col("ew") == 96, F.col("DailyRuminatingMin15"))), 1).alias("Ruminating"),
                   F.round(F.avg(F.when(F.col("lw") == 96, F.col("DailyWalkingMin15"))), 1).alias("Walking"),
                   F.countDistinct("Farm", "CowID").alias("Cows"))
              .orderBy("ParityGroup").toPandas().rename(columns={"ParityGroup": "Parity"}))
_p1, _p4 = parity_beh.iloc[0], parity_beh.iloc[-1]
parity_txt = ("On complete days, first-parity cows ate {:+.0f}, lay {:+.0f}, ruminated {:+.0f} and walked {:+.0f} minutes a day "
              "compared with cows in parity 4 and higher.").format(*[_p1[c] - _p4[c] for c in ["Eating", "Lying", "Ruminating", "Walking"]])
print(parity_beh, "\n", parity_txt)

# Identity bridge, lactation windows, glossary, rulebook, GoldMaster coverage
_bt = bridge_stats["count"].sum()
_nomatch = int(bridge_stats.loc[bridge_stats["JoinMethod"] == "NoMatch", "count"].sum())
bridge_fact = {"matched_pct": round(100 * (_bt - _nomatch) / _bt, 1), "nomatch_pct": round(100 * _nomatch / _bt, 1)}
lw_fact = {"n": _coh.count(), "dryoff": _coh.where(F.col("LactationEndSource") == "DryoffEvent").count(),
           "gold_windows": lw.count()}
try:
    n_glossary = spark.table(f"{SILVER_SCHEMA}.TranslationGlossary").count()
except Exception:
    n_glossary = None
n_note_flags = len(flag_cols)
rulebook_counts = [[r["ds"], int(r["n"])] for r in
                   rb.groupBy(F.col("Dataset").alias("ds")).agg(F.count("*").alias("n")).orderBy(F.desc("n")).collect()]
gm_fact = {
    "lact_pct":   round(100 * gm.where(F.col("LactationStart").isNotNull()).count() / total_gm, 1),
    "cohort_pct": round(100 * gm.where(F.col("LactationSource") == "ClinicalCohort").count() / total_gm, 1),
}

# Comparison with van Leerdam et al. (2024): pre-calving behaviour by calcium status (cohort lactations)
def _mean(beh, lo, hi, hypo):
    s_ = precalving[(precalving.DaysInMilk >= lo) & (precalving.DaysInMilk <= hi)
                    & (precalving.SubclinicalHypocalcaemia == hypo)]
    return float(s_[beh].mean())
_e_all = _mean("Eating", -21, -1, False) - _mean("Eating", -21, -1, True)
_e_far = _mean("Eating", -21, -11, False) - _mean("Eating", -21, -11, True)
_e_near = _mean("Eating", -10, -1, False) - _mean("Eating", -10, -1, True)
_w_all = _mean("Walking", -21, -1, False) - _mean("Walking", -21, -1, True)
_s_h, _s_n = _mean("Standing", -5, -1, True), _mean("Standing", -5, -1, False)
findings = [
    ("Normocalcaemic cows eat more before calving", _e_all > 0,
     f"{_e_all:+.1f} min/day eating (normocalcaemic minus hypocalcaemic), days −21 to −1."),
    ("Normocalcaemic cows walk more", _w_all > 0,
     f"{_w_all:+.1f} min/day walking, days −21 to −1."),
    ("Hypocalcaemic cows stand more in the last 5 days", _s_h > _s_n,
     f"Hypocalcaemic {_s_h:.1f} vs normocalcaemic {_s_n:.1f} min/day standing, days −5 to −1."),
    ("The eating gap widens towards calving", _e_near > _e_far,
     f"Gap {_e_far:.1f} min/day in days −21 to −11, {_e_near:.1f} min/day in days −10 to −1."),
]
n_replicated = sum(ok for _, ok, _ in findings)
findings_html = "\n".join(
    f'''        <div class="finding">
          <div class="finding-num">Finding {i}: {"reproduced" if ok else "not reproduced"}</div>
          <div class="finding-title">{t}</div>
          <div class="finding-desc">{d}</div>
        </div>''' for i, (t, ok, d) in enumerate(findings, 1))

# Null-profile table rows (from the computed null_profile)
_reason = {
    "DailyEatingMin15": "No neck-sensor reading that day: neck data start later than leg data on several farms, "
                        "and days on which the neck system sent only zeros (2019-2020) are left empty",
    "DailyRuminatingMin15": "No neck-sensor reading that day (as for eating)",
    "DailyLyingMin15": "No leg-sensor reading that day: no leg data on Farm C in 2020 and Farm E in 2019",
    "MaxTHIExternal": "Climate data start in 2017",
    "SubclinicalKetosis": "Cohort lactations only, where BHBA was measured",
    "CalciumLevel": "Cohort lactations only, where calcium was measured",
    "InseminationCount": "Cohort lactations only; ReproEvent has every insemination for all cows",
    "LactationStart": "Day outside a recorded lactation: before a cow's first recorded calving, or in the dry period "
                      "more than 21 days before the next calving",
    "Parity": "Outside a lactation, or a calendar lactation with no earlier calving recorded to count from; "
              "ReproEvent.FarmLactationNumber gives the farm's own lactation number",
}
def _badge(p):
    return "badge-red" if p > 70 else "badge-amber" if p > 30 else "badge-green"
null_rows_html = "\n".join(
    f'          <tr><td>{r.Column}</td><td><span class="badge {_badge(float(r.NullPct))}">{float(r.NullPct):.0f}%</span></td>'
    f'<td>{_reason.get(r.Column, "")}</td></tr>' for r in null_profile.itertuples())

print(" release:", rel)
print(" clinical:", clin)
print(" climate:", thi_fact)
print(" repro:", repro_fact, insem_dist)
print(" bridge:", bridge_fact, " lactations (release vs gold windows):", lw_fact, " glossary terms:", n_glossary, " note flags:", n_note_flags)
print(" GoldMaster coverage:", gm_fact)
print(f" van Leerdam comparison: {n_replicated} of 4 findings replicated")

# COMMAND ----------

## CELL 2l — Portraits: copy the herd and cow portraits into docs/portraits (optional)
# Run the two portrait notebooks first; they write PNGs to gold_volume/portraits. Here they are converted to
# compressed JPEGs next to the page. The newest file per farm is used.
PORTRAIT_SRC = f"{GOLD_VOLUME}/portraits"
DOCS_DIR = os.path.normpath(os.path.join(os.getcwd(), "..", "..", "docs"))
portraits = {"herd": {}, "cow": {}}
if os.path.isdir(PORTRAIT_SRC) and os.path.isdir(DOCS_DIR):
    from PIL import Image
    out_dir = os.path.join(DOCS_DIR, "portraits")
    os.makedirs(out_dir, exist_ok=True)
    files = sorted(os.listdir(PORTRAIT_SRC), key=lambda f: os.path.getmtime(os.path.join(PORTRAIT_SRC, f)))
    for f in files:
        m_h = re.match(r"HerdPortrait_(Farm_[A-H])\.png$", f)
        m_c = re.match(r"Portrait_(Farm_[A-H])_.+_Lifetime\.png$", f)
        if not (m_h or m_c):
            continue
        kind, farm = ("herd", m_h.group(1)) if m_h else ("cow", m_c.group(1))
        name = f"{kind}_{farm}.jpg"
        im = Image.open(os.path.join(PORTRAIT_SRC, f)).convert("RGB")
        if im.width > 2400:
            im = im.resize((2400, round(im.height * 2400 / im.width)), Image.LANCZOS)
        im.save(os.path.join(out_dir, name), "JPEG", quality=85, optimize=True)
        portraits[kind][farm] = f"portraits/{name}"
    print(f" portraits: {len(portraits['herd'])} herd, {len(portraits['cow'])} cow — written to {out_dir}")
else:
    print(" portraits: none added (no gold_volume/portraits folder, or not running from the Git folder)")

# COMMAND ----------

## CELL 3 — Build JSON

def pdf_to_json(df):
    return df.fillna(0).to_dict(orient="records")
 
data = {
    "counts":         counts,
    "farm_stats":     pdf_to_json(farm_stats),
    "thi_stats":      pdf_to_json(thi_stats),
    "flag_counts":    pdf_to_json(flag_counts),
    "parity_beh":     pdf_to_json(parity_beh),
    "precalving":     pdf_to_json(precalving),
    "repro_stats":    pdf_to_json(repro_stats),
    "clinical_rates": pdf_to_json(clinical_rates),
    "dim_trend":      pdf_to_json(dim_trend),
    "thi_monthly":    pdf_to_json(thi_monthly),
    "bridge_stats":   pdf_to_json(bridge_stats),
    "null_profile":   pdf_to_json(null_profile),
    "farm_dim":       pdf_to_json(farm_dim),
    "milk_curve":     milk_curve,
    "milk_beh":       milk_beh,
    "insem_dist":     insem_dist,
    "ai_gap_dist":    ai_gap_dist,
    "dim_first_dist": dim_first_dist,
    "insem_dist_all": insem_dist_all,
    "rulebook":       rulebook_counts,
}
data_json = json.dumps(data, default=str)
print(f" JSON ready — {len(data_json):,} bytes")

# COMMAND ----------

## CELL 4a — Data & Code and milk sections

doi_html = (f'<a class="btn" href="https://doi.org/{DATASET_DOI}">Dataset DOI</a>' if DATASET_DOI
            else '<span class="pending">Dataset DOI: added on publication</span>')
milk_card_note = (f" Milk recording (MilkDay) is included for {milk_stats['farms']} farms." if HAS_MILK else "")
repro_ev_charts = (f"""
  <div class="grid-2" style="margin-top:1.5rem">
    <div class="card">
      <div class="card-title">Days between consecutive inseminations, all cows (ReproEvent)</div>
      <p style="font-size:0.78rem;color:var(--muted);margin-bottom:0.75rem">
        Of repeat inseminations within 90 days of the previous one, {repro_ev['gap21_pct']}% came after 18 to 24 days and
        {repro_ev['gap42_pct']}% after 39 to 46 days: one and two oestrous cycles of about 21 days.
        {repro_ev['gap_short_pct']}% came within 4 days (repeated services in the same heat).
      </p>
      <div style="position:relative;height:240px"><canvas id="aiGapChart"></canvas></div>
    </div>
    <div class="card">
      <div class="card-title">Days in milk at first insemination, all cows (ReproEvent)</div>
      <p style="font-size:0.78rem;color:var(--muted);margin-bottom:0.75rem">
        Median {repro_ev['dim_first']} days in milk. Lactations and heifer periods with inseminations: {repro_ev['lact_with_ai']:,};
        {repro_ev['single_pct']}% of them had a single insemination.
      </p>
      <div style="position:relative;height:240px"><canvas id="dimFirstChart"></canvas></div>
    </div>
  </div>""" if repro_ev and ai_gap_dist else "")
repro_card = (" A separate file, ReproEvent, lists every insemination, heat, pregnancy check, calving and dry-off."
              if repro_ev else "")
repro_ev_txt = (f" The file ReproEvent lists every event individually, for all cows: {repro_ev['events']:,} events, "
                f"including {repro_ev['insem']:,} inseminations, from {repro_ev['cows']:,} cows ({repro_ev['years']}). "
                f"The first insemination came at a median of {repro_ev['dim_first']} days in milk, and the median "
                f"interval between inseminations was {repro_ev['interval']} days." if repro_ev else "")
milk_hero = (f" Daily milk yield was also recorded on {milk_stats['farms']} of the farms." if HAS_MILK else "")
milk_topic = ", milk yield" if HAS_MILK else ""
n_datasets = 5 if HAS_MILK else 4
gold_tables = 8 if HAS_MILK else 7
milk_bronze = (", MilkYield (Excel workbook, one sheet per farm)" if HAS_MILK else "")
glossary_txt = f"{n_glossary} terms" if n_glossary else "terms reviewed by hand"
lact_ctx_txt = (f"{rel['lact']:,} lactations ({rel['lact_cohort']:,} from the clinical cohort, "
                f"{rel['lact_calendar']:,} from the herd calendar)")
bovidaeta_html = (f'<a class="btn alt" href="{BOVIDAETA_URL}">bovidaeta format</a>' if BOVIDAETA_URL else "")

access_section = f"""
<!-- DATA & CODE -->
<section id="access">
  <div class="section-eyebrow">Data and code</div>
  <div class="section-title">Access to the data, the processing code and the documentation</div>
  <p class="section-desc">
    Two datasets are derived from the gold layer and released with one folder per farm (Farm A to Farm H).
    Farm, animal and life-number identifiers are pseudonymised, and the raw (bronze) data are not shared.
  </p>
  <div class="grid-3">
    <div class="card access-card">
      <h3>SOS24h: daily data</h3>
      <p>One row per cow per day, with daily time budgets for eating, ruminating, inactive, lying, standing
         and walking, the stage of lactation, health and reproduction records, and the daily farm climate.{milk_card_note}{repro_card}</p>
      {doi_html} {bovidaeta_html}
    </div>
    <div class="card access-card">
      <h3>SOS2h: two-hourly data</h3>
      <p>The same cow-days divided into twelve two-hour blocks, aggregated from the 15-minute sensor series,
         with two-hourly farm climate. The daily totals in SOS24h are the sums of these blocks.</p>
      {doi_html} {bovidaeta_html}
    </div>
    <div class="card access-card">
      <h3>Pipeline code</h3>
      <p>The Databricks notebooks that build the bronze, silver and gold layers, the rulebooks in which the
         cleaning rules are declared, and the export that produces SOS24h and SOS2h.</p>
      <a class="btn" href="{REPO_URL}">GitHub repository</a>
      <a class="btn alt" href="{REPO_URL}/tree/main/notebooks">Notebooks</a>
      <a class="btn alt" href="{REPO_URL}#readme">README</a>
    </div>
  </div>
  <div class="licence-row">
    <strong>Licences.</strong> Data: <a href="https://creativecommons.org/licenses/by/4.0/">CC BY 4.0</a>
    (<a href="{REPO_URL}/blob/main/LICENSE-DATA">LICENSE-DATA</a>) · Code: MIT
    (<a href="{REPO_URL}/blob/main/LICENSE-CODE">LICENSE-CODE</a>).
    Users of the data are asked to cite the dataset publication and the original study (Hut et al., 2022).
  </div>
</section>
"""

milk_nav, milk_section = "", ""
if HAS_MILK:
    ms = milk_stats
    milk_nav = '  <a href="#milk">Milk</a>\n'
    milk_section = f"""
<!-- MILK -->
<section id="milk">
  <div class="section-eyebrow">Milk recording</div>
  <div class="section-title">Daily milk yield in early lactation</div>
  <p class="section-desc">
    Daily milk yield was recorded by the milking systems of {ms['farms']} farms during the first 105 days of each
    lactation ({ms['first']} to {ms['last']}). Because the records carry the same pseudonymised cow identifier as the
    sensor data, yield and behaviour can be compared for the same cow on the same day.
  </p>
  <div class="grid-4" style="margin-bottom:1.5rem">
    <div class="stat-card"><div class="stat-label">Cows with milk records</div>
      <div class="stat-value green">{ms['cows']:,}</div><div class="stat-sub">{ms['farms']} farms</div></div>
    <div class="stat-card"><div class="stat-label">Cow-days of milk recording</div>
      <div class="stat-value">{ms['days']:,}</div><div class="stat-sub">One row per cow per day</div></div>
    <div class="stat-card"><div class="stat-label">Peak of the mean lactation curve</div>
      <div class="stat-value amber">{ms['peak']} kg</div><div class="stat-sub">at day {ms['peak_dim']} in milk</div></div>
    <div class="stat-card"><div class="stat-label">With sensor data on the same day</div>
      <div class="stat-value green">{ms['sens']}%</div><div class="stat-sub">of milk cow-days</div></div>
  </div>
  <div class="grid-2">
    <div class="card">
      <div class="card-title">Mean daily milk yield by days in milk, per farm</div>
      <div style="position:relative;height:260px"><canvas id="milkCurveChart"></canvas></div>
    </div>
    <div class="card">
      <div class="card-title">Milk yield, rumination and eating on the same cow-days</div>
      <div style="position:relative;height:260px"><canvas id="milkBehChart"></canvas></div>
    </div>
  </div>
</section>
"""
portraits_nav, portraits_section = "", ""
if portraits["herd"] or portraits["cow"]:
    DEFAULT_FARM = "Farm_F"     # shown first when the page opens
    def _first(d):
        return DEFAULT_FARM if DEFAULT_FARM in d else sorted(d)[0]
    def _opts(d):
        return "".join(f'<option value="{v}"{" selected" if k == _first(d) else ""}>{k.replace("_", " ")}</option>'
                       for k, v in sorted(d.items()))
    def _card(kind, title, text):
        d = portraits[kind]
        if not d:
            return ""
        first = d[_first(d)]
        return f"""
    <div class="card">
      <div class="card-title">{title}</div>
      <div class="controls"><label>Farm:</label>
        <select onchange="document.getElementById('img_{kind}').src=this.value;
                          document.getElementById('lnk_{kind}').href=this.value">{_opts(d)}</select>
        <a id="lnk_{kind}" href="{first}" target="_blank" style="margin-left:auto;font-size:0.8rem;color:var(--green)">Open full size</a>
      </div>
      <p style="font-size:0.78rem;color:var(--muted);margin-bottom:0.75rem">{text}</p>
      <a href="{first}" target="_blank"><img id="img_{kind}" src="{first}" alt="{title}" loading="lazy"
         style="width:100%;border-radius:8px;border:1px solid var(--border);background:#0e1117"></a>
    </div>"""
    portraits_nav = '  <a href="#portraits">Portraits</a>\n'
    portraits_section = f"""
<!-- PORTRAITS -->
<section id="portraits">
  <div class="section-eyebrow">Portraits</div>
  <div class="section-title">A herd and a cow, read from the data</div>
  <p class="section-desc">
    Both portraits are drawn directly from the released files (SOS24h and SOS2h) with Python, using pandas and
    matplotlib. In the colour panels each column is one day and each row a two-hour block of that day; the red,
    green and blue channels carry the minutes spent walking, standing and lying (leg sensor) or eating,
    ruminating and inactive (neck sensor), so that the daily rhythm, and any change in it, appears as a change in
    colour. Daily time budgets, milk yield, calvings, clinical events, stage of lactation and the
    temperature-humidity index are aligned below on the same timeline.
  </p>
  <div style="display:flex;flex-direction:column;gap:1.5rem">
{_card("herd", "The average cow of each herd",
       "Herd means of complete days, the composition of the herd by stage of lactation, calvings and clinical "
       "events per week, and average lactation curves and daily rhythms by parity.")}
{_card("cow", "One cow over her lifetime",
       "For each farm, the cow with the most complete record: her daily rhythm, behaviour compared with the herd "
       "mean (dashed), milk yield, blood values, reproduction and stage of lactation.")}
  </div>
</section>
"""
print(" sections ready")

# COMMAND ----------

## CELL 4 — Generate HTML

html = f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1, viewport-fit=cover">
<title>SenseOfSensors dataset</title>
<script src="https://cdnjs.cloudflare.com/ajax/libs/Chart.js/4.4.0/chart.umd.min.js"></script>
<style>
@import url('https://fonts.googleapis.com/css2?family=Source+Serif+4:ital,wght@0,300;0,400;0,600;0,700;1,400&family=Inter:wght@300;400;500;600&display=swap');
 
:root {{
  --cream:    #faf7f2;
  --warm:     #f5efe6;
  --warm2:    #ede3d4;
  --border:   #d4c5b0;
  --brown:    #5c4a35;
  --brown2:   #8b6f47;
  --green:    #3a6b4a;
  --green2:   #5a9468;
  --green3:   #c8dfc8;
  --amber:    #c17f2a;
  --amber2:   #e8a84a;
  --amber3:   #fdf0d5;
  --red:      #b03a2e;
  --red2:     #e8a09a;
  --text:     #2d2416;
  --muted:    #7a6a57;
  --muted2:   #a89880;
  --white:    #ffffff;
  --shadow:   0 2px 12px rgba(92,74,53,0.10);
  --shadow2:  0 4px 24px rgba(92,74,53,0.14);
}}
 
*, *::before, *::after {{ box-sizing: border-box; margin: 0; padding: 0; }}
html {{ scroll-behavior: smooth; }}
 
body {{
  background: var(--cream);
  color: var(--text);
  font-family: 'Inter', sans-serif;
  font-size: 14px;
  line-height: 1.65;
}}
 
/* ── NAV ─────────────────────────────────────────── */
nav {{
  position: sticky; top: 0; z-index: 200;
  background: rgba(250,247,242,0.96);
  backdrop-filter: blur(8px);
  border-bottom: 1px solid var(--border);
  display: flex; align-items: center;
  padding: 0 2rem; height: 52px; gap: 0.5rem;
}}
.nav-logo {{
  font-family: 'Source Serif 4', serif;
  font-weight: 700; font-size: 1.05rem;
  color: var(--brown); margin-right: 1.5rem;
  white-space: nowrap;
}}
.nav-logo span {{ color: var(--green); }}
nav a {{
  color: var(--muted); text-decoration: none;
  font-size: 0.78rem; font-weight: 500;
  padding: 0.3rem 0.7rem; border-radius: 4px;
  transition: all 0.15s;
}}
nav a:hover {{ background: var(--warm2); color: var(--brown); }}
.nav-spacer {{ flex: 1; }}
.nav-badge {{
  font-size: 0.72rem; padding: 0.2rem 0.6rem;
  background: var(--green3); color: var(--green);
  border-radius: 20px; font-weight: 600;
}}
 
/* ── HERO ────────────────────────────────────────── */
.hero {{
  background: linear-gradient(135deg, var(--brown) 0%, #3d2c1a 60%, var(--green) 100%);
  color: white; padding: 4rem 2rem 3.5rem;
  position: relative; overflow: hidden;
}}
.hero::before {{
  content: '';
  position: absolute; inset: 0;
  background: url("data:image/svg+xml,%3Csvg width='60' height='60' viewBox='0 0 60 60' xmlns='http://www.w3.org/2000/svg'%3E%3Cg fill='none' fill-rule='evenodd'%3E%3Cg fill='%23ffffff' fill-opacity='0.03'%3E%3Cpath d='M36 34v-4h-2v4h-4v2h4v4h2v-4h4v-2h-4zm0-30V0h-2v4h-4v2h4v4h2V6h4V4h-4zM6 34v-4H4v4H0v2h4v4h2v-4h4v-2H6zM6 4V0H4v4H0v2h4v4h2V6h4V4H6z'/%3E%3C/g%3E%3C/g%3E%3C/svg%3E");
}}
.hero-inner {{
  max-width: 1200px; margin: 0 auto;
  display: grid; grid-template-columns: 1.4fr 1fr; gap: 4rem;
  align-items: center; position: relative;
}}
.hero-eyebrow {{
  font-size: 0.72rem; font-weight: 600; letter-spacing: 0.12em;
  text-transform: uppercase; color: var(--amber2);
  margin-bottom: 0.75rem;
}}
.hero-title {{
  font-family: 'Source Serif 4', serif;
  font-size: clamp(2rem, 3.5vw, 3rem);
  font-weight: 700; line-height: 1.15;
  color: white; margin-bottom: 1rem;
}}
.hero-title em {{
  font-style: italic; color: var(--amber2);
}}
.hero-desc {{
  color: rgba(255,255,255,0.75);
  font-size: 0.92rem; max-width: 520px;
  margin-bottom: 1.5rem; line-height: 1.7;
}}
.hero-institutions {{
  display: flex; gap: 1.5rem; flex-wrap: wrap;
  align-items: center; margin-bottom: 1.5rem;
}}
.inst-badge {{
  background: rgba(255,255,255,0.12);
  border: 1px solid rgba(255,255,255,0.2);
  border-radius: 6px; padding: 0.4rem 0.9rem;
  font-size: 0.78rem; font-weight: 600;
  color: rgba(255,255,255,0.9);
}}
.hero-stats {{
  display: grid; grid-template-columns: repeat(2,1fr); gap: 1rem;
}}
.hero-stat {{
  background: rgba(255,255,255,0.1);
  border: 1px solid rgba(255,255,255,0.15);
  border-radius: 10px; padding: 1rem 1.2rem;
}}
.hero-stat-val {{
  font-family: 'Source Serif 4', serif;
  font-size: 1.8rem; font-weight: 700;
  color: var(--amber2); line-height: 1;
}}
.hero-stat-lbl {{
  font-size: 0.75rem; color: rgba(255,255,255,0.6);
  margin-top: 0.3rem;
}}
 
/* ── PIPELINE FLOW ───────────────────────────────── */
.pipeline-flow {{
  display: flex; flex-direction: column; gap: 0.4rem;
}}
.pl-layer {{
  background: rgba(255,255,255,0.08);
  border: 1px solid rgba(255,255,255,0.15);
  border-radius: 8px; padding: 0.9rem 1.2rem;
  display: flex; align-items: center; justify-content: space-between;
  transition: background 0.2s;
}}
.pl-layer:hover {{ background: rgba(255,255,255,0.14); }}
.pl-name {{
  font-weight: 600; font-size: 0.85rem;
  display: flex; align-items: center; gap: 0.5rem;
}}
.pl-dot {{
  width: 10px; height: 10px; border-radius: 50%;
}}
.pl-dot.bronze {{ background: #cd9b5a; }}
.pl-dot.silver {{ background: #c0c0c0; }}
.pl-dot.gold   {{ background: var(--amber2); }}
.pl-count {{ font-size: 0.78rem; color: rgba(255,255,255,0.6); text-align:right; }}
.pl-count strong {{ display:block; color: white; font-size:0.9rem; }}
.pl-arrow {{ text-align:center; color:rgba(255,255,255,0.3); font-size:1rem; margin:-0.1rem 0; }}
 
/* ── LAYOUT ──────────────────────────────────────── */
.page {{ max-width: 1200px; margin: 0 auto; }}
 
section {{
  padding: 3rem 2rem;
  border-top: 1px solid var(--border);
}}
section:first-of-type {{ border-top: none; }}
 
.section-eyebrow {{
  font-size: 0.7rem; font-weight: 600; letter-spacing: 0.12em;
  text-transform: uppercase; color: var(--green);
  margin-bottom: 0.4rem;
}}
.section-title {{
  font-family: 'Source Serif 4', serif;
  font-size: 1.5rem; font-weight: 700;
  color: var(--brown); margin-bottom: 0.4rem;
}}
.section-desc {{
  color: var(--muted); font-size: 0.87rem;
  max-width: 680px; margin-bottom: 2rem; line-height: 1.7;
}}
 
.grid-2 {{ display:grid; grid-template-columns:1fr 1fr; gap:1.5rem; }}
.grid-3 {{ display:grid; grid-template-columns:repeat(3,1fr); gap:1.5rem; }}
.grid-4 {{ display:grid; grid-template-columns:repeat(4,1fr); gap:1rem; }}
 
/* ── CARDS ───────────────────────────────────────── */
.card {{
  background: var(--white);
  border: 1px solid var(--border);
  border-radius: 12px; padding: 1.5rem;
  box-shadow: var(--shadow);
}}
.card-title {{
  font-size: 0.75rem; font-weight: 600;
  color: var(--muted); text-transform: uppercase;
  letter-spacing: 0.06em; margin-bottom: 1rem;
}}
 
/* ── STAT CARDS ──────────────────────────────────── */
.stat-card {{
  background: var(--white);
  border: 1px solid var(--border);
  border-radius: 10px; padding: 1.2rem 1.4rem;
  box-shadow: var(--shadow);
}}
.stat-label {{ font-size: 0.73rem; color: var(--muted); font-weight:500; }}
.stat-value {{
  font-family: 'Source Serif 4', serif;
  font-size: 1.9rem; font-weight: 700;
  color: var(--brown); line-height: 1.15;
  margin-top: 0.2rem;
}}
.stat-value.green {{ color: var(--green); }}
.stat-value.amber {{ color: var(--amber); }}
.stat-value.red   {{ color: var(--red); }}
.stat-sub {{ font-size: 0.72rem; color: var(--muted2); margin-top: 0.2rem; }}
 
/* ── CONTROLS ────────────────────────────────────── */
.controls {{
  display: flex; gap: 0.75rem; flex-wrap: wrap;
  margin-bottom: 1.25rem; align-items: center;
}}
.controls label {{
  font-size: 0.78rem; font-weight: 500; color: var(--muted);
}}
select, .btn-group button {{
  font-family: 'Inter', sans-serif;
  font-size: 0.8rem; font-weight: 500;
  border: 1px solid var(--border);
  border-radius: 6px; padding: 0.4rem 0.8rem;
  background: var(--white); color: var(--brown);
  cursor: pointer; transition: all 0.15s;
}}
select:hover, .btn-group button:hover {{
  border-color: var(--brown2); background: var(--warm);
}}
.btn-group {{ display: flex; gap: 0; border-radius: 6px; overflow: hidden; }}
.btn-group button {{
  border-radius: 0; border-right-width: 0;
}}
.btn-group button:first-child {{ border-radius: 6px 0 0 6px; }}
.btn-group button:last-child  {{ border-radius: 0 6px 6px 0; border-right-width:1px; }}
.btn-group button.active {{
  background: var(--brown); color: white;
  border-color: var(--brown);
}}
 
/* ── TABS ────────────────────────────────────────── */
.tabs {{
  display: flex; gap: 0; border-bottom: 2px solid var(--border);
  margin-bottom: 1.5rem;
}}
.tab {{
  padding: 0.6rem 1.2rem; font-size: 0.82rem; font-weight: 500;
  color: var(--muted); cursor: pointer; border: none;
  background: none; border-bottom: 2px solid transparent;
  margin-bottom: -2px; transition: all 0.15s;
}}
.tab:hover {{ color: var(--brown); }}
.tab.active {{ color: var(--brown); border-bottom-color: var(--green); font-weight: 600; }}
.tab-panel {{ display: none; }}
.tab-panel.active {{ display: block; }}
 
/* ── TABLE ───────────────────────────────────────── */
.data-table {{ width:100%; border-collapse:collapse; font-size:0.82rem; }}
.data-table th {{
  text-align:left; padding:0.6rem 1rem;
  background: var(--warm); color: var(--muted);
  font-weight:600; font-size:0.72rem;
  border-bottom: 1px solid var(--border);
  text-transform:uppercase; letter-spacing:0.05em;
}}
.data-table td {{
  padding: 0.65rem 1rem;
  border-bottom: 1px solid rgba(212,197,176,0.4);
  color: var(--text);
}}
.data-table tr:last-child td {{ border-bottom:none; }}
.data-table tr:hover td {{ background: var(--warm); }}
 
/* ── BADGES ──────────────────────────────────────── */
.badge {{
  display:inline-block; padding:0.18rem 0.55rem;
  border-radius:4px; font-size:0.7rem; font-weight:600;
}}
.badge-green  {{ background:rgba(58,107,74,0.12);  color:var(--green);  }}
.badge-amber  {{ background:rgba(193,127,42,0.12); color:var(--amber);  }}
.badge-red    {{ background:rgba(176,58,46,0.12);  color:var(--red);    }}
.badge-brown  {{ background:rgba(92,74,53,0.12);   color:var(--brown);  }}
 
/* ── FINDING CARDS ───────────────────────────────── */
.finding {{
  border-left: 3px solid var(--green);
  padding: 0.9rem 1.2rem;
  background: rgba(58,107,74,0.05);
  border-radius: 0 8px 8px 0;
  margin-bottom: 0.85rem;
}}
.finding-num {{
  font-size: 0.68rem; font-weight: 700; letter-spacing:0.1em;
  text-transform: uppercase; color: var(--green);
  margin-bottom: 0.2rem;
}}
.finding-title {{ font-weight: 600; color: var(--brown); font-size:0.88rem; }}
.finding-desc  {{ color: var(--muted); font-size:0.82rem; margin-top:0.25rem; line-height:1.6; }}
 
/* ── PAPER CARDS ─────────────────────────────────── */
.paper-card {{
  background: var(--warm);
  border: 1px solid var(--border);
  border-radius: 8px; padding: 1rem 1.2rem;
  margin-bottom: 0.75rem;
}}
.paper-title  {{ font-weight:600; font-size:0.85rem; color:var(--brown); line-height:1.4; }}
.paper-meta   {{ font-size:0.75rem; color:var(--muted); margin-top:0.2rem; font-style:italic; }}
.paper-finding {{ font-size:0.78rem; color:var(--green); margin-top:0.4rem; font-weight:500; }}
 
/* ── CLEANING STEPS ──────────────────────────────── */
.step {{ display:flex; gap:1rem; margin-bottom:1.2rem; }}
.step-num {{
  min-width:28px; height:28px;
  background:var(--green); color:white;
  border-radius:50%; display:flex;
  align-items:center; justify-content:center;
  font-weight:700; font-size:0.8rem; flex-shrink:0;
  margin-top:0.1rem;
}}
.step-title {{ font-weight:600; font-size:0.85rem; color:var(--brown); }}
.step-desc  {{ font-size:0.8rem; color:var(--muted); margin-top:0.15rem; line-height:1.55; }}
 
/* ── PROFILE BARS ────────────────────────────────── */
.null-bar {{ height:5px; background:var(--warm2); border-radius:3px; overflow:hidden; margin-top:3px; }}
.null-fill {{ height:100%; border-radius:3px; transition: width 0.6s ease; }}
.null-fill.low  {{ background: var(--green2); }}
.null-fill.mid  {{ background: var(--amber);  }}
.null-fill.high {{ background: var(--red);    }}
 
/* ── VALIDATED BANNER ────────────────────────────── */
.validated-banner {{
  background: rgba(58,107,74,0.08);
  border: 1px solid rgba(58,107,74,0.25);
  border-radius: 8px; padding: 0.75rem 1rem;
  display: flex; align-items: center; gap: 0.6rem;
  font-size: 0.82rem; color: var(--green);
  font-weight: 500; margin-bottom: 1rem;
}}
 
/* ── FOOTER ──────────────────────────────────────── */
footer {{
  background: var(--brown);
  color: rgba(255,255,255,0.7);
  padding: 2.5rem 2rem; text-align: center;
  font-size: 0.8rem; line-height: 1.7;
}}
footer strong {{ color: white; }}

/* ── DATA & CODE ─────────────────────────────────── */
.access-card h3 {{ font-family:'Source Serif 4',serif; font-size:1.05rem; color:var(--brown); margin-bottom:0.4rem; }}
.access-card p  {{ font-size:0.84rem; color:var(--muted); line-height:1.6; margin-bottom:0.9rem; }}
.access-card a.btn {{ display:inline-block; font-size:0.8rem; font-weight:600; color:var(--white); background:var(--green);
  border-radius:6px; padding:0.45rem 0.9rem; text-decoration:none; margin:0 0.4rem 0.4rem 0; }}
.access-card a.btn.alt {{ background:transparent; color:var(--green); border:1px solid var(--green); }}
.access-card .pending {{ font-size:0.78rem; color:var(--amber); font-weight:600; }}
.licence-row {{ margin-top:1.5rem; font-size:0.84rem; color:var(--muted); line-height:1.7; }}
.licence-row a {{ color:var(--green); }}
nav a {{ white-space: nowrap; }}
@media (max-width: 1280px) {{ .nav-badge {{ display: none; }} }}
 
/* ── RESPONSIVE ──────────────────────────────────── */
@media (max-width: 768px) {{
  .hero-inner {{ grid-template-columns: 1fr; gap: 2rem; }}
  .grid-2, .grid-3, .grid-4 {{ grid-template-columns: 1fr; }}
  .controls, .btn-group {{ flex-wrap: wrap; max-width: 100%; }}
  section {{ padding: 2.5rem 1rem; }}
  section * {{ min-width: 0; }}
  .paper-card {{ overflow-wrap: anywhere; }}
  nav a {{ display: none; }}
}}
</style>
</head>
<body>
 
<!-- NAV -->
<nav>
  <div class="nav-logo">Sense<span>Of</span>Sensors</div>
  <a href="#access">Data &amp; Code</a>
  <a href="#overview">Overview</a>
{portraits_nav}  <a href="#behaviour">Behaviour</a>
  <a href="#clinical">Clinical</a>
  <a href="#heat">Heat Stress</a>
  <a href="#repro">Reproduction</a>
{milk_nav}  <a href="#research">Research</a>
  <a href="#pipeline">Pipeline</a>
  <a href="#profile">Profile</a>
  <div class="nav-spacer"></div>
  <span class="nav-badge">8 farms · 2016–2020</span>
</nav>
 
<!-- HERO -->
<div class="hero">
  <div class="hero-inner page">
    <div>
      <div class="hero-eyebrow">The SenseOfSensors dataset</div>
      <h1 class="hero-title">
        Leg and neck sensor data<br>from <em>eight commercial dairy farms</em>
      </h1>
      <p class="hero-desc">
        Between 2016 and 2020, every cow on eight commercial dairy farms wore a leg and a neck accelerometer.
        The resulting 1.2 billion readings were linked to health, reproduction and climate records.{milk_hero}
        This page describes the open release of these data, covering behaviour, heat stress, transition
        cow health{milk_topic} and reproductive performance.
      </p>
      <div class="hero-institutions">
        <div class="inst-badge">Utrecht University</div>
        <div class="inst-badge">Cornell University</div>
      </div>
      <div class="hero-stats">
        <div class="hero-stat">
          <div class="hero-stat-val">1.2B</div>
          <div class="hero-stat-lbl">Sensor readings</div>
        </div>
        <div class="hero-stat">
          <div class="hero-stat-val">8</div>
          <div class="hero-stat-lbl">Commercial dairy farms</div>
        </div>
        <div class="hero-stat">
          <div class="hero-stat-val">{rel['lact']:,}</div>
          <div class="hero-stat-lbl">Lactations ({rel['lact_cohort']:,} with clinical records)</div>
        </div>
        <div class="hero-stat">
          <div class="hero-stat-val">{counts['gold_columns']}</div>
          <div class="hero-stat-lbl">Columns in the gold table</div>
        </div>
      </div>
    </div>
 
    <div class="pipeline-flow">
      <div style="font-size:0.72rem;font-weight:600;letter-spacing:0.1em;text-transform:uppercase;color:rgba(255,255,255,0.5);margin-bottom:0.5rem">
        Processing layers
      </div>
      <div class="pl-layer">
        <div class="pl-name"><div class="pl-dot bronze"></div>Bronze: raw sensor data</div>
        <div class="pl-count"><strong>{counts['sensor_bronze']:,}</strong>readings</div>
      </div>
      <div class="pl-arrow">↓</div>
      <div class="pl-layer">
        <div class="pl-name"><div class="pl-dot bronze"></div>Bronze: herd calendar</div>
        <div class="pl-count"><strong>85,578</strong>events</div>
      </div>
      <div class="pl-arrow">↓</div>
      <div class="pl-layer">
        <div class="pl-name"><div class="pl-dot silver"></div>Silver: {n_datasets} sources cleaned</div>
        <div class="pl-count"><strong>5 rule tables</strong>cleaning rules stored as data</div>
      </div>
      <div class="pl-arrow">↓</div>
      <div class="pl-layer">
        <div class="pl-name"><div class="pl-dot gold"></div>Gold: {gold_tables} analysis tables</div>
        <div class="pl-count"><strong>{counts['gold_master']:,}</strong>cow-day rows</div>
      </div>
    </div>
  </div>
</div>
 
<div class="page">
{access_section}
<!-- OVERVIEW -->
<section id="overview">
  <div class="section-eyebrow">Overview</div>
  <div class="section-title">Eight farms, five years, six behaviours</div>
  <p class="section-desc">
    The leg sensor records lying, standing and walking, and the neck sensor eating, ruminating and inactive
    time, each as minutes per 15-minute period. The eight herds differ in size, milking system (automatic or
    conventional) and access to pasture (Hut et al., 2021).
  </p>
 
  <div class="grid-4" style="margin-bottom:1.5rem">
    <div class="stat-card">
      <div class="stat-label">Cows in the released data</div>
      <div class="stat-value green">{rel['cows']:,}</div>
      <div class="stat-sub">Across all 8 farms (SOS24h)</div>
    </div>
    <div class="stat-card">
      <div class="stat-label">Cow-days</div>
      <div class="stat-value">{rel['cowdays']/1e6:.2f}M</div>
      <div class="stat-sub">{rel['beh_pct']}% with behaviour values; {rel['dim_pct']}% with lactation context</div>
    </div>
    <div class="stat-card">
      <div class="stat-label">Lactations with clinical records</div>
      <div class="stat-value amber">{rel['lact_cohort']:,}</div>
      <div class="stat-sub">of {rel['lact']:,} lactations in total</div>
    </div>
    <div class="stat-card">
      <div class="stat-label">Calendar events</div>
      <div class="stat-value">{counts['calendar_silver']:,}</div>
      <div class="stat-sub">All herd-calendar records, including births</div>
    </div>
  </div>
 
  <div class="grid-2">
    <div class="card">
      <div class="card-title">Cow-days per farm</div>
      <div id="farmDaysCtrl" class="controls">
        <label>Sort by:</label>
        <div class="btn-group">
          <button class="active" onclick="sortFarmDays('farm')">Farm ID</button>
          <button onclick="sortFarmDays('days')">Cow-days</button>
          <button onclick="sortFarmDays('animals')">Cows</button>
        </div>
      </div>
      <div style="position:relative;height:220px">
        <canvas id="farmDaysChart"></canvas>
      </div>
    </div>
    <div class="card">
      <div class="card-title">Linking sensor animals to clinical records</div>
      <p style="font-size:0.78rem;color:var(--muted);margin-bottom:0.75rem">
        Method by which each sensor animal was matched to the clinical reference data.
        {bridge_fact['matched_pct']}% of sensor animals matched; {bridge_fact['nomatch_pct']}% are herd animals outside the clinical cohort.
      </p>
      <div style="position:relative;height:200px">
        <canvas id="bridgeChart"></canvas>
      </div>
    </div>
  </div>
</section>
 
{portraits_section}
<!-- BEHAVIOUR -->
<section id="behaviour">
  <div class="section-eyebrow">Time budgets</div>
  <div class="section-title">Daily behaviour</div>
  <p class="section-desc">
    Each 15-minute period gives the minutes (0 to 15) spent in each behaviour, and these are summed to daily
    totals. An empty value means that no reading was received for that cow on that day; it does not mean
    that the behaviour was absent.
  </p>
 
  <!-- Tabs for behaviour views -->
  <div class="tabs">
    <button class="tab active" onclick="showBehTab('dim')">By days in milk</button>
    <button class="tab" onclick="showBehTab('parity')">By parity</button>
    <button class="tab" onclick="showBehTab('farm')">By farm</button>
    <button class="tab" onclick="showBehTab('precalv')">Before calving</button>
  </div>
 
  <div id="beh-dim" class="tab-panel active">
    <div class="controls">
      <label>Behaviour:</label>
      <div class="btn-group" id="dimBehBtns">
        <button class="active" onclick="updateDimChart('Eating')">Eating</button>
        <button onclick="updateDimChart('Lying')">Lying</button>
        <button onclick="updateDimChart('Ruminating')">Ruminating</button>
        <button onclick="updateDimChart('Walking')">Walking</button>
        <button onclick="updateDimChart('Standing')">Standing</button>
      </div>
      <label style="margin-left:1rem">Farm:</label>
      <select id="dimFarmSelect" onchange="updateDimChart()">
        <option value="all">All farms</option>
      </select>
    </div>
    <div class="card">
      <div class="card-title" id="dimChartTitle">Mean eating time in the first 100 days in milk (all farms)</div>
      <div style="position:relative;height:300px">
        <canvas id="dimTrendChart"></canvas>
      </div>
    </div>
  </div>
 
  <div id="beh-parity" class="tab-panel">
    <div class="card">
      <div class="card-title">Mean daily minutes by parity</div>
      <p style="font-size:0.78rem;color:var(--muted);margin-bottom:1rem">
        {parity_txt} Parity 4 and higher are combined; bars show means of complete days.
        Select a behaviour in the legend to show or hide it.
      </p>
      <div style="position:relative;height:300px">
        <canvas id="parityChart"></canvas>
      </div>
    </div>
  </div>
 
  <div id="beh-farm" class="tab-panel">
    <div class="card">
      <div class="card-title">Mean daily behaviour per farm</div>
      <div style="position:relative;height:300px">
        <canvas id="farmBehChart"></canvas>
      </div>
    </div>
  </div>
 
  <div id="beh-precalv" class="tab-panel">
    <div class="validated-banner">
      Comparison with van Leerdam et al. (2024): {n_replicated} of the 4 findings are reproduced in these data
    </div>
    <div class="controls">
      <label>Behaviour:</label>
      <div class="btn-group">
        <button class="active" onclick="updatePrecalvChart('Eating')">Eating</button>
        <button onclick="updatePrecalvChart('Standing')">Standing</button>
        <button onclick="updatePrecalvChart('Lying')">Lying</button>
        <button onclick="updatePrecalvChart('Walking')">Walking</button>
        <button onclick="updatePrecalvChart('Ruminating')">Ruminating</button>
      </div>
    </div>
    <div class="grid-2">
      <div class="card">
        <div class="card-title" id="precalvTitle">Eating in the 21 days before calving, by calcium status</div>
        <div style="position:relative;height:260px">
          <canvas id="precalvChart"></canvas>
        </div>
      </div>
      <div class="card">
        <div class="card-title">Findings of van Leerdam et al. (2024) in these data</div>
{findings_html}
      </div>
    </div>
  </div>
</section>
 
<!-- CLINICAL -->
<section id="clinical">
  <div class="section-eyebrow">Transition cow health</div>
  <div class="section-title">Clinical measurements around calving</div>
  <p class="section-desc">
    In the clinical cohort, blood calcium (Ca) and β-hydroxybutyrate (BHBA) were measured after calving, and a
    veterinarian scored body condition and locomotion at the start and end of the dry period (Hut et al., 2021).
    The cohort comprises {rel['lact_cohort']:,} lactations on all eight farms. Each rate below is expressed as a
    percentage of the lactations in which the measurement was taken.
  </p>
 
  <div class="grid-4" style="margin-bottom:1.5rem">
    <div class="stat-card">
      <div class="stat-label">Subclinical ketosis</div>
      <div class="stat-value amber">{clin['KetosisRate']}%</div>
      <div class="stat-sub">BHBA ≥ 1.2 mmol/L at either sample (n = {clin['n_KetosisRate']:,})</div>
    </div>
    <div class="stat-card">
      <div class="stat-label">Subclinical hypocalcaemia</div>
      <div class="stat-value amber">{clin['HypocalcaemiaRate']}%</div>
      <div class="stat-sub">Blood Ca &lt; 2.0 mmol/L (n = {clin['n_HypocalcaemiaRate']:,})</div>
    </div>
    <div class="stat-card">
      <div class="stat-label">Difficult calving</div>
      <div class="stat-value red">{clin['DifficultRate']}%</div>
      <div class="stat-sub">CalvingType 3 (difficult) or 4 (caesarean) (n = {clin['n_DifficultRate']:,})</div>
    </div>
    <div class="stat-card">
      <div class="stat-label">Retained placenta</div>
      <div class="stat-value red">{clin['RetainedRate']}%</div>
      <div class="stat-sub">Afterbirth retained &gt; 8 hours (n = {clin['n_RetainedRate']:,})</div>
    </div>
  </div>
 
  <div class="grid-2" style="margin-bottom:1.5rem">
    <div class="card">
      <div class="card-title">Rates per farm</div>
      <div class="controls">
        <label>Condition:</label>
        <div class="btn-group">
          <button class="active" onclick="updateClinicalChart('Ketosis')">Ketosis</button>
          <button onclick="updateClinicalChart('Hypocalcaemia')">Hypocalcaemia</button>
          <button onclick="updateClinicalChart('Difficult')">Difficult calving</button>
          <button onclick="updateClinicalChart('Retained')">Retained placenta</button>
        </div>
      </div>
      <div style="position:relative;height:220px">
        <canvas id="clinicalChart"></canvas>
      </div>
    </div>
    <div class="card">
      <div class="card-title">Most frequent conditions in the farm notes</div>
      <p style="font-size:0.78rem;color:var(--muted);margin-bottom:0.75rem">
        The farmers' free-text notes, written in Dutch, were translated with a glossary ({glossary_txt}) into {n_note_flags} yes/no condition flags.
      </p>
      <div style="position:relative;height:240px">
        <canvas id="flagChart"></canvas>
      </div>
    </div>
  </div>
</section>
 
<!-- HEAT STRESS -->
<section id="heat">
  <div class="section-eyebrow">Climate</div>
  <div class="section-title">Exposure to heat stress</div>
  <p class="section-desc">
    The temperature-humidity index (THI) is available hourly, outdoors for all farms and indoors for some
    ({thi_fact['years']}). The summaries below use the conventional thresholds of THI &gt; 72 for heat stress and
    THI &gt; 80 for severe heat stress, although in these herds behaviour already changed from a THI of
    about 56 (Hut et al., 2022).
  </p>
 
  <div class="grid-4" style="margin-bottom:1.5rem">
    <div class="stat-card">
      <div class="stat-label">Highest hourly THI</div>
      <div class="stat-value red">{thi_fact['max']}</div>
      <div class="stat-sub">{thi_fact['max_farm']}, outdoors</div>
    </div>
    <div class="stat-card">
      <div class="stat-label">Most heat-stress days on one farm</div>
      <div class="stat-value amber">{thi_fact['hs_days']}</div>
      <div class="stat-sub">{thi_fact['hs_farm']}; days with at least one hour above THI 72</div>
    </div>
    <div class="stat-card">
      <div class="stat-label">Farm-days with severe heat stress</div>
      <div class="stat-value red">{thi_fact['severe']}</div>
      <div class="stat-sub">At least one hour above THI 80, all farms, {thi_fact['years']}</div>
    </div>
    <div class="stat-card">
      <div class="stat-label">Indoor climate records</div>
      <div class="stat-value green">{thi_fact['indoor_pct']}%</div>
      <div class="stat-sub">of farm-days have indoor THI</div>
    </div>
  </div>
 
  <div class="grid-2">
    <div class="card">
      <div class="card-title">Mean THI by month, all farms</div>
      <p style="font-size:0.78rem;color:var(--muted);margin-bottom:0.75rem">
        The dashed line marks THI 72.
      </p>
      <div style="position:relative;height:250px">
        <canvas id="thiMonthChart"></canvas>
      </div>
    </div>
    <div class="card">
      <div class="card-title">Days with heat stress per farm (THI &gt; 72)</div>
      <div style="position:relative;height:250px">
        <canvas id="thiStressChart"></canvas>
      </div>
    </div>
  </div>
</section>
 
{milk_section}
<!-- REPRODUCTION -->
<section id="repro">
  <div class="section-eyebrow">Reproduction</div>
  <div class="section-title">Calving intervals and inseminations</div>
  <p class="section-desc">
    Inseminations, detected heats, pregnancy checks, dry-off and the next calving were taken from the herd
    calendar and assigned to the lactations of the clinical cohort.
    {repro_fact['with_event']:,} of {repro_fact['lact']:,} lactations have reproductive events.{repro_ev_txt}
  </p>
 
  <div class="grid-2">
    <div class="card">
      <div class="card-title">Reproductive performance per farm</div>
      <div class="controls">
        <label>Metric:</label>
        <div class="btn-group">
          <button class="active" onclick="updateReproChart('DaysOpen')">Days open</button>
          <button onclick="updateReproChart('Interval')">Calving interval</button>
          <button onclick="updateReproChart('Inseminations')">Inseminations</button>
        </div>
      </div>
      <div style="position:relative;height:240px">
        <canvas id="reproChart"></canvas>
      </div>
    </div>
    <div class="card">
      <div class="card-title">Number of inseminations per lactation</div>
      <p style="font-size:0.78rem;color:var(--muted);margin-bottom:0.75rem">
        {repro_fact['single']:,} of {repro_fact['inseminated']:,} inseminated lactations ({repro_fact['single_pct']}%)
        had a single recorded insemination; {repro_fact['ten_plus']} had 10 or more.
      </p>
      <div style="position:relative;height:240px">
        <canvas id="insemChart"></canvas>
      </div>
    </div>
  </div>
{repro_ev_charts}
</section>
 
<!-- RESEARCH -->
<section id="research">
  <div class="section-eyebrow">Research</div>
  <div class="section-title">Publications and open questions</div>
  <p class="section-desc">
    The data have been used in the studies listed below. In the gold layer, behaviour, clinical outcomes,
    climate and reproduction are combined in a single table of {counts['gold_columns']} columns, so that questions
    spanning these domains can be addressed without further linkage.
  </p>
 
  <div class="grid-2">
    <div>
      <div style="font-size:0.75rem;font-weight:600;color:var(--muted);text-transform:uppercase;letter-spacing:0.06em;margin-bottom:1rem">Publications based on these data</div>
      <div class="paper-card">
        <div class="paper-title">Sensor based time budgets in commercial Dutch dairy herds vary over lactation cycles and within 24 hours</div>
        <div class="paper-meta">Hut, Kuiper, Nielen, Hulsen, Stassen &amp; Hostens (2022). <em>PLOS ONE</em> 17(2): e0264392. <a style="color:var(--green)" href="https://doi.org/10.1371/journal.pone.0264392">doi:10.1371/journal.pone.0264392</a></div>
        <div class="paper-finding">Time budgets (eating, ruminating, lying, standing, walking) from leg and neck sensors across lactation and the day</div>
      </div>
      <div class="paper-card">
        <div class="paper-title">Heat stress in a temperate climate leads to adapted sensor-based behavioral patterns of dairy cows</div>
        <div class="paper-meta">Hut, Scheurwater, Nielen, van den Broek &amp; Hostens (2022). <em>Journal of Dairy Science</em> 105(8): 6909–6922. <a style="color:var(--green)" href="https://doi.org/10.3168/jds.2021-21756">doi:10.3168/jds.2021-21756</a></div>
        <div class="paper-finding">Behavioural responses to heat stress in a temperate climate</div>
      </div>
      <div class="paper-card">
        <div class="paper-title">Sensor based eating time variables of dairy cows in the transition period related to the time to first service</div>
        <div class="paper-meta">Hut, Mulder, van den Broek, Hulsen, Hooijer, Stassen, van Eerdenburg &amp; Nielen (2019). <em>Preventive Veterinary Medicine</em> 169: 104694. <a style="color:var(--green)" href="https://doi.org/10.1016/j.prevetmed.2019.104694">doi:10.1016/j.prevetmed.2019.104694</a></div>
        <div class="paper-finding">Eating time around calving and its relation to the time to first service</div>
      </div>
      <div class="paper-card">
        <div class="paper-title">A predictive model for hypocalcaemia in dairy cows utilizing behavioural sensor data combined with deep learning</div>
        <div class="paper-meta">van Leerdam, Hut, Liseune, Slavco, Hulsen &amp; Hostens (2024). <em>Computers and Electronics in Agriculture</em> 220: 108877. <a style="color:var(--green)" href="https://doi.org/10.1016/j.compag.2024.108877">doi:10.1016/j.compag.2024.108877</a></div>
        <div class="paper-finding">Predicting (sub)clinical hypocalcaemia from sensor-based behaviour</div>
      </div>
      <div class="paper-card">
        <div class="paper-title">Associations between body condition score, locomotion score, and sensor-based time budgets of dairy cattle during the dry period and early lactation</div>
        <div class="paper-meta">Hut, Hostens, Beijaard, van Eerdenburg, Hulsen, Hooijer, Stassen &amp; Nielen (2021). <em>Journal of Dairy Science</em> 104(4): 4746–4763. <a style="color:var(--green)" href="https://doi.org/10.3168/jds.2020-19200">doi:10.3168/jds.2020-19200</a></div>
        <div class="paper-finding">Lameness and body condition change linked to lower eating time in the dry period and early lactation</div>
      </div>
 
      <div style="font-size:0.75rem;font-weight:600;color:var(--muted);text-transform:uppercase;letter-spacing:0.06em;margin:1.5rem 0 0.75rem">Questions the data could help answer</div>
      <div style="display:flex;flex-wrap:wrap;gap:0.4rem">
        <span class="badge badge-green">Individual behavioural baselines</span>
        <span class="badge badge-green">Early detection of ketosis</span>
        <span class="badge badge-green">Lameness and lying behaviour</span>
        <span class="badge badge-amber">Heat stress and fertility</span>
        <span class="badge badge-amber">Differences between parities</span>
        <span class="badge badge-amber">Generalisation across farms</span>
        <span class="badge badge-brown">Sensor-based welfare assessment</span>
        <span class="badge badge-brown">Risk before calving</span>
      </div>
    </div>
 
    <div>
      <div style="font-size:0.75rem;font-weight:600;color:var(--muted);text-transform:uppercase;letter-spacing:0.06em;margin-bottom:1rem">Contents of the gold table</div>
      <div class="card" style="padding:1rem">
        <table class="data-table">
          <thead><tr><th>Group</th><th>Contents</th></tr></thead>
          <tbody>
            <tr><td>Identity</td><td>Farm, animal and linking keys</td></tr>
            <tr><td>Time</td><td>Days in milk, lactation phase, calving season, parity</td></tr>
            <tr><td>Behaviour (15 min)</td><td>Daily totals of eating, ruminating, inactive, lying, standing and walking</td></tr>
            <tr><td>Behaviour (2 h)</td><td>Daily totals from two-hourly summaries</td></tr>
            <tr><td>Behaviour (device)</td><td>Lying bouts and the device's own daily summaries</td></tr>
            <tr><td>Climate</td><td>Daily THI and hours of heat stress, outdoors and indoors</td></tr>
            <tr><td>Clinical</td><td>Calcium, BHBA, BCS, calving type</td></tr>
            <tr><td>Derived flags</td><td>Subclinical ketosis and hypocalcaemia, difficult calving, retained placenta</td></tr>
            <tr><td>Reproduction</td><td>Inseminations, pregnancy checks, days open, calving interval; every event in ReproEvent</td></tr>
            <tr><td>Farm notes</td><td>Yes/no flags translated from the farmers' notes</td></tr>
          </tbody>
        </table>
      </div>
    </div>
  </div>
</section>
 
<!-- PIPELINE -->
<section id="pipeline">
  <div class="section-eyebrow">Processing</div>
  <div class="section-title">From raw exports to analysis tables</div>
  <p class="section-desc">
    The cleaning rules are declared in five shared metadata tables rather than written into the notebooks,
    so that each rule can be read and changed in one place. In the silver layer, problems are recorded as
    warnings on the affected rows instead of the rows being removed.
  </p>
 
  <div class="grid-3" style="margin-bottom:1.5rem">
    <div class="card">
      <div class="card-title" style="color:#9a7040">Bronze: the source files</div>
      <div class="step">
        <div class="step-num" style="background:#9a7040">1</div>
        <div><div class="step-title">{n_datasets} sources</div>
        <div class="step-desc">ReferenceData (Parquet), SensorData (Parquet, 23 folders), THI (CSV), CalendarData (CSV, 2 batches){milk_bronze}. The files are stored as received and are not modified.</div></div>
      </div>
      <div class="step">
        <div class="step-num" style="background:#9a7040">2</div>
        <div><div class="step-title">Recovered calendar events</div>
        <div class="step-desc">The dry-off and calving events were missing from the original ingestion and were added again from the archived exports; they provide the actual start and end of lactations.</div></div>
      </div>
      <div class="step">
        <div class="step-num" style="background:#9a7040">3</div>
        <div><div class="step-title">Unlabelled reference columns</div>
        <div class="step-desc">The clinical reference data had no column headers, so all 63 columns were identified by position and named.</div></div>
      </div>
    </div>
 
    <div class="card">
      <div class="card-title" style="color:#888">Silver: cleaning</div>
      <div class="step">
        <div class="step-num">1</div>
        <div><div class="step-title">Consistent names</div>
        <div class="step-desc">Column and observation-type names, which mixed conventions in the source, were given one consistent naming style.</div></div>
      </div>
      <div class="step">
        <div class="step-num">2</div>
        <div><div class="step-title">Types and valid ranges</div>
        <div class="step-desc">Dates and numbers were converted to proper types and checked against valid ranges (for example, body condition 1 to 5); values outside a range are flagged rather than deleted.</div></div>
      </div>
      <div class="step">
        <div class="step-num">3</div>
        <div><div class="step-title">Deduplication</div>
        <div class="step-desc">About 9.5 million exact duplicate sensor rows and 36,700 calendar events present in both export batches were removed, as were dates before 2000.</div></div>
      </div>
      <div class="step">
        <div class="step-num">4</div>
        <div><div class="step-title">Translation of the farm notes</div>
        <div class="step-desc">The Dutch notes were translated with a glossary ({glossary_txt}) and turned into {n_note_flags} yes/no condition flags in the gold layer.</div></div>
      </div>
    </div>
 
    <div class="card">
      <div class="card-title" style="color:#c17f2a">Gold: analysis tables</div>
      <div class="step">
        <div class="step-num" style="background:var(--amber)">1</div>
        <div><div class="step-title">Outlier filter</div>
        <div class="step-desc">Readings more than three standard deviations from the mean of their observation type were removed before aggregation, following the original analysis code. Lying-bout records and leg-activity readings are exempt, because their high values are real (long bouts, active periods such as heat). The six daily time budgets are computed from the unfiltered 15-minute readings.</div></div>
      </div>
      <div class="step">
        <div class="step-num" style="background:var(--amber)">2</div>
        <div><div class="step-title">Daily aggregation</div>
        <div class="step-desc">The 1.2 billion readings were aggregated to {counts['gold_master']/1e6:.1f} million cow-days; daily totals above 1,440 minutes were set to missing.</div></div>
      </div>
      <div class="step">
        <div class="step-num" style="background:var(--amber)">3</div>
        <div><div class="step-title">Lactations</div>
        <div class="step-desc">For the clinical cohort, a recorded dry-off date ends {lw_fact['dryoff']:,} of the {lw_fact['n']:,} lactations. Days outside these lactations take their lactation from the calvings in the herd calendar, giving {lact_ctx_txt}. Each lactation starts 21 days before calving.</div></div>
      </div>
      <div class="step">
        <div class="step-num" style="background:var(--amber)">4</div>
        <div><div class="step-title">One table per cow-day</div>
        <div class="step-desc">The gold tables are joined to the daily behaviour rows, which are all kept, and days in milk, lactation phase, calving season and week before calving are added ({counts['gold_columns']} columns).</div></div>
      </div>
    </div>
  </div>
 
  <div class="card">
    <div class="card-title">Columns declared in the rulebook, per source</div>
    <div id="rulebook-bars" style="padding:0.5rem 0"></div>
  </div>
</section>
 
<!-- PROFILE -->
<section id="profile">
  <div class="section-eyebrow">Data quality</div>
  <div class="section-title">Completeness of the gold table</div>
  <p class="section-desc">
    Share of empty values in selected columns of the gold table ({counts['gold_master']:,} rows). Lactation
    information is available for {gm_fact['lact_pct']}% of rows; clinical values and the reproduction summary exist only within
    the lactations of the clinical cohort, which cover {gm_fact['cohort_pct']}% of rows. A row exists for every
    cow-day that appears in any source, and {100 - rel['beh_pct']}% of cow-days in the release have no behaviour reading
    at all, so empty values are expected: an empty value means that nothing was recorded, never zero.
  </p>
 
  <div class="grid-2">
    <div class="card">
      <div class="card-title">Empty values by column</div>
      <div id="null-profile-bars" style="padding:0.25rem 0"></div>
    </div>
    <div class="card">
      <div class="card-title">Why values are missing</div>
      <table class="data-table">
        <thead><tr><th>Column</th><th>Empty</th><th>Reason</th></tr></thead>
        <tbody>
{null_rows_html}
        </tbody>
      </table>
    </div>
  </div>
</section>
 
</div><!-- end .page -->
 
<footer>
  <strong>SenseOfSensors</strong>, an open dataset of sensor-based behaviour in dairy cows<br>
  Utrecht University · Cornell University<br>
  Sensor data 2016–2020 · Pipeline rebuilt 2026 · 8 commercial dairy farms
</footer>
 
<script>
const D = {data_json};
const farmName = h => String(h).replace(/^Farm_/, 'Farm ');
 
// ── Colour palette ────────────────────────────────
const C = {{
  green:  '#3a6b4a', green2: '#5a9468', green3: '#c8dfc8',
  amber:  '#c17f2a', amber2: '#e8a84a', amber3: '#fdf0d5',
  red:    '#b03a2e', red2:   '#e8a09a',
  brown:  '#5c4a35', brown2: '#8b6f47',
  muted:  '#a89880', border: '#d4c5b0',
  farms:  ['#3a6b4a','#c17f2a','#5a9468','#8b6f47','#b03a2e','#e8a84a','#7b9e87','#9a7040'],
}};
 
Chart.defaults.font.family = 'Inter, sans-serif';
Chart.defaults.font.size   = 11;
Chart.defaults.color       = '#7a6a57';
Chart.defaults.borderColor = '#d4c5b0';
 
const chartDefaults = {{
  responsive: true,
  maintainAspectRatio: false,
  plugins: {{
    legend: {{ labels: {{ color: '#7a6a57', padding: 12 }} }},
    tooltip: {{ backgroundColor: '#faf7f2', titleColor: '#2d2416', bodyColor: '#7a6a57',
                borderColor: '#d4c5b0', borderWidth: 1, padding: 10 }}
  }}
}};
 
function mk(id, cfg) {{
  const el = document.getElementById(id);
  if (!el) return null;
  return new Chart(el, cfg);
}}
 
// ── Tab switching ─────────────────────────────────
function showBehTab(name) {{
  document.querySelectorAll('.tab-panel').forEach(p => p.classList.remove('active'));
  document.querySelectorAll('.tab').forEach(t => t.classList.remove('active'));
  document.getElementById('beh-' + name).classList.add('active');
  event.target.classList.add('active');
}}
 
// ── Button group helper ───────────────────────────
function activateBtn(btn) {{
  btn.closest('.btn-group').querySelectorAll('button').forEach(b => b.classList.remove('active'));
  btn.classList.add('active');
}}
 
// ── Farm days chart ───────────────────────────────
let farmDaysChart;
let farmDaysSortMode = 'farm';
const FARM_COLOUR = {{}};
D.farm_stats.forEach((r, i) => FARM_COLOUR[r.HerdIdentifier] = C.farms[i % C.farms.length]);
 
function sortFarmDays(mode) {{
  farmDaysSortMode = mode;
  activateBtn(event.target);
  let data = [...D.farm_stats];
  if (mode === 'days')    data.sort((a,b) => b.AnimalDays - a.AnimalDays);
  if (mode === 'animals') data.sort((a,b) => b.Animals - a.Animals);
  const key = mode === 'animals' ? 'Animals' : 'AnimalDays';
  farmDaysChart.data.labels = data.map(r => farmName(r.HerdIdentifier));
  farmDaysChart.data.datasets[0].data = data.map(r => r[key]);
  farmDaysChart.data.datasets[0].label = mode === 'animals' ? 'Cows' : 'Cow-days';
  farmDaysChart.data.datasets[0].backgroundColor = data.map(r => FARM_COLOUR[r.HerdIdentifier]);
  farmDaysChart.options.scales.y.ticks.callback = mode === 'animals' ? (v => v) : (v => (v/1000).toFixed(0)+'K');
  farmDaysChart.update('active');
}}
 
farmDaysChart = mk('farmDaysChart', {{
  type: 'bar',
  data: {{
    labels: D.farm_stats.map(r => farmName(r.HerdIdentifier)),
    datasets: [{{ label: 'Animal-Days',
      data: D.farm_stats.map(r => r.AnimalDays),
      backgroundColor: C.farms,
      borderWidth: 0, borderRadius: 4,
    }}]
  }},
  options: {{ ...chartDefaults,
    plugins: {{ ...chartDefaults.plugins, legend: {{ display: false }} }},
    scales: {{
      y: {{ grid: {{ color: '#ede3d4' }}, ticks: {{ callback: v => (v/1000).toFixed(0)+'K' }} }},
      x: {{ grid: {{ display: false }} }}
    }}
  }}
}});
 
// ── Bridge chart ──────────────────────────────────
mk('bridgeChart', {{
  type: 'doughnut',
  data: {{
    labels: D.bridge_stats.map(r => r.JoinMethod),
    datasets: [{{ data: D.bridge_stats.map(r => r.count),
      backgroundColor: [C.green, C.amber, C.muted],
      borderColor: '#faf7f2', borderWidth: 3,
    }}]
  }},
  options: {{ ...chartDefaults,
    plugins: {{ ...chartDefaults.plugins,
      legend: {{ position: 'bottom', labels: {{ color: '#7a6a57', padding: 14 }} }},
    }}
  }}
}});
 
// ── DIM trend chart ───────────────────────────────
let dimChart;
let dimBeh = 'Eating';
 
// Populate farm select
const dimSel = document.getElementById('dimFarmSelect');
D.farm_stats.forEach(r => {{
  const o = document.createElement('option');
  o.value = r.HerdIdentifier; o.text = farmName(r.HerdIdentifier);
  dimSel.appendChild(o);
}});
 
function updateDimChart(beh) {{
  if (beh) {{ dimBeh = beh; activateBtn(event.target); }}
  const farm = dimSel.value;
  let chartData;
  if (farm === 'all') {{
    chartData = D.dim_trend;
  }} else {{
    chartData = D.farm_dim.filter(r => String(r.HerdIdentifier) === String(farm));
  }}
  const labels = chartData.map(r => r.DaysInMilk);
  const vals   = chartData.map(r => r[dimBeh] || null);
  const farmLabel = farm === 'all' ? 'all farms' : farmName(farm);
  document.getElementById('dimChartTitle').textContent =
    `Mean ${{dimBeh.toLowerCase()}} time in the first 100 days in milk (${{farmLabel}})`;
  dimChart.data.labels = labels;
  dimChart.data.datasets[0].data = vals;
  dimChart.data.datasets[0].label = dimBeh + ' (min/day)';
  dimChart.update('active');
}}
 
dimChart = mk('dimTrendChart', {{
  type: 'line',
  data: {{
    labels: D.dim_trend.map(r => r.DaysInMilk),
    datasets: [{{ label: 'Eating (min/day)',
      data: D.dim_trend.map(r => r.Eating),
      borderColor: C.green, backgroundColor: C.green + '18',
      fill: true, tension: 0.4, pointRadius: 0, borderWidth: 2.5,
    }}]
  }},
  options: {{ ...chartDefaults,
    plugins: {{ ...chartDefaults.plugins, legend: {{ display: false }} }},
    scales: {{
      x: {{ title: {{ display:true, text:'Days In Milk', color: C.muted }},
             grid: {{ color: '#ede3d4' }} }},
      y: {{ title: {{ display:true, text:'Minutes / day', color: C.muted }},
             grid: {{ color: '#ede3d4' }} }}
    }}
  }}
}});
 
// ── Parity chart ──────────────────────────────────
mk('parityChart', {{
  type: 'bar',
  data: {{
    labels: D.parity_beh.map(r => ['Parity ' + r.Parity, r.Cows + ' cows']),
    datasets: [
      {{ label:'Eating',     data:D.parity_beh.map(r=>r.Eating),
         backgroundColor:C.green+'bb', borderRadius:3, borderWidth:0 }},
      {{ label:'Lying',      data:D.parity_beh.map(r=>r.Lying),
         backgroundColor:C.amber+'bb', borderRadius:3, borderWidth:0 }},
      {{ label:'Ruminating', data:D.parity_beh.map(r=>r.Ruminating),
         backgroundColor:C.brown2+'bb', borderRadius:3, borderWidth:0 }},
      {{ label:'Walking',    data:D.parity_beh.map(r=>r.Walking),
         backgroundColor:C.red+'99', borderRadius:3, borderWidth:0 }},
    ]
  }},
  options: {{ ...chartDefaults,
    scales: {{
      y: {{ grid: {{ color:'#ede3d4' }}, title:{{display:true,text:'Minutes/day',color:C.muted}} }},
      x: {{ grid: {{ display:false }} }}
    }}
  }}
}});
 
// ── Farm behaviour chart ──────────────────────────
mk('farmBehChart', {{
  type: 'bar',
  data: {{
    labels: D.farm_stats.map(r => farmName(r.HerdIdentifier)),
    datasets: [
      {{ label:'Avg Eating',     data:D.farm_stats.map(r=>r.AvgEating),
         backgroundColor:C.green+'bb', borderRadius:3, borderWidth:0 }},
      {{ label:'Avg Lying',      data:D.farm_stats.map(r=>r.AvgLying),
         backgroundColor:C.amber+'bb', borderRadius:3, borderWidth:0 }},
      {{ label:'Avg Ruminating', data:D.farm_stats.map(r=>r.AvgRuminating),
         backgroundColor:C.brown2+'bb', borderRadius:3, borderWidth:0 }},
    ]
  }},
  options: {{ ...chartDefaults,
    scales: {{
      y: {{ grid:{{color:'#ede3d4'}}, title:{{display:true,text:'Minutes/day',color:C.muted}} }},
      x: {{ grid:{{display:false}} }}
    }}
  }}
}});
 
// ── Pre-calving chart ─────────────────────────────
let precalvChart;
let precalvBeh = 'Eating';
 
function updatePrecalvChart(beh) {{
  if (beh) {{ precalvBeh = beh; activateBtn(event.target); }}
  const normo = D.precalving.filter(r => r.SubclinicalHypocalcaemia === false);
  const hypo  = D.precalving.filter(r => r.SubclinicalHypocalcaemia === true);
  document.getElementById('precalvTitle').textContent =
    `${{beh}} in the 21 days before calving, by calcium status`;
  precalvChart.data.labels = normo.map(r => r.DaysInMilk);
  precalvChart.data.datasets[0].data = normo.map(r => r[beh] || null);
  precalvChart.data.datasets[1].data = hypo.map(r => r[beh] || null);
  precalvChart.update('active');
}}
 
const pcNormo = D.precalving.filter(r => r.SubclinicalHypocalcaemia === false);
const pcHypo  = D.precalving.filter(r => r.SubclinicalHypocalcaemia === true);
 
precalvChart = mk('precalvChart', {{
  type: 'line',
  data: {{
    labels: pcNormo.map(r => r.DaysInMilk),
    datasets: [
      {{ label: 'Normocalcaemic (Ca > 2.0)',
         data: pcNormo.map(r => r.Eating),
         borderColor: C.green, backgroundColor: C.green+'15',
         fill: true, tension: 0.4, pointRadius: 3, borderWidth: 2.5 }},
      {{ label: 'Hypocalcaemic (Ca ≤ 2.0)',
         data: pcHypo.map(r => r.Eating),
         borderColor: C.red, backgroundColor: C.red+'15',
         fill: true, tension: 0.4, pointRadius: 3, borderWidth: 2.5 }},
    ]
  }},
  options: {{ ...chartDefaults,
    scales: {{
      x: {{ title:{{display:true,text:'Days In Milk (negative = pre-calving)',color:C.muted}},
             grid:{{color:'#ede3d4'}}, reverse: true }},
      y: {{ title:{{display:true,text:'Minutes / day',color:C.muted}},
             grid:{{color:'#ede3d4'}} }}
    }}
  }}
}});
 
// ── Clinical chart ────────────────────────────────
let clinicalChart;
let clinicalMetric = 'Ketosis';
 
function updateClinicalChart(metric) {{
  clinicalMetric = metric;
  activateBtn(event.target);
  const keyMap = {{
    Ketosis:'KetosisRate', Hypocalcaemia:'HypocalcaemiaRate',
    Difficult:'DifficultRate', Retained:'RetainedRate'
  }};
  const colMap = {{
    Ketosis:C.amber, Hypocalcaemia:C.amber, Difficult:C.red, Retained:C.red
  }};
  const key = keyMap[metric];
  clinicalChart.data.datasets[0].data = D.clinical_rates.map(r => r[key] || 0);
  clinicalChart.data.datasets[0].backgroundColor = colMap[metric] + 'bb';
  clinicalChart.data.datasets[0].borderColor = colMap[metric];
  clinicalChart.data.datasets[0].label = metric + ' rate (%)';
  clinicalChart.update('active');
}}
 
clinicalChart = mk('clinicalChart', {{
  type: 'bar',
  data: {{
    labels: D.clinical_rates.map(r => farmName(r.HerdIdentifier)),
    datasets: [{{ label: 'Ketosis rate (%)',
      data: D.clinical_rates.map(r => r.KetosisRate || 0),
      backgroundColor: C.amber + 'bb', borderColor: C.amber,
      borderWidth: 1, borderRadius: 4,
    }}]
  }},
  options: {{ ...chartDefaults,
    plugins: {{ ...chartDefaults.plugins, legend: {{ display: false }} }},
    scales: {{
      y: {{ grid:{{color:'#ede3d4'}}, title:{{display:true,text:'%',color:C.muted}}, max:60 }},
      x: {{ grid:{{display:false}} }}
    }}
  }}
}});
 
// ── Flag chart ────────────────────────────────────
mk('flagChart', {{
  type: 'bar',
  indexAxis: 'y',
  data: {{
    labels: D.flag_counts.map(r => r.Flag.replace('Note','')),
    datasets: [{{ label: 'Occurrences',
      data: D.flag_counts.map(r => r.Count),
      backgroundColor: C.green + 'aa',
      borderColor: C.green, borderWidth: 1, borderRadius: 3,
    }}]
  }},
  options: {{ ...chartDefaults,
    plugins: {{ ...chartDefaults.plugins, legend: {{ display: false }} }},
    scales: {{
      x: {{ grid:{{color:'#ede3d4'}} }},
      y: {{ grid:{{display:false}}, ticks:{{font:{{size:10}}}} }}
    }}
  }}
}});
 
// ── THI monthly chart ─────────────────────────────
mk('thiMonthChart', {{
  type: 'line',
  data: {{
    labels: ['Jan','Feb','Mar','Apr','May','Jun','Jul','Aug','Sep','Oct','Nov','Dec'],
    datasets: [
      {{ label:'Avg Max THI',  data:D.thi_monthly.map(r=>r.AvgMaxTHI),
         borderColor:C.red, tension:0.4, pointRadius:4, borderWidth:2.5,
         backgroundColor: C.red+'12', fill: true }},
      {{ label:'Avg Mean THI', data:D.thi_monthly.map(r=>r.AvgMeanTHI),
         borderColor:C.amber, tension:0.4, pointRadius:4, borderWidth:2,
         backgroundColor: 'transparent' }},
    ]
  }},
  options: {{ ...chartDefaults,
    scales: {{
      y: {{ grid:{{color:'#ede3d4'}}, min:20,
             title:{{display:true,text:'THI',color:C.muted}} }},
      x: {{ grid:{{display:false}} }}
    }}
  }}
}});
 
// ── THI stress chart ──────────────────────────────
mk('thiStressChart', {{
  type: 'bar',
  data: {{
    labels: D.thi_stats.map(r => farmName(r.HerdIdentifier)),
    datasets: [{{ label: 'Heat Stress Days (THI > 72)',
      data: D.thi_stats.map(r => r.HeatStressDays),
      backgroundColor: C.red + 'bb', borderColor: C.red,
      borderWidth: 1, borderRadius: 4,
    }}]
  }},
  options: {{ ...chartDefaults,
    plugins: {{ ...chartDefaults.plugins, legend:{{display:false}} }},
    scales: {{
      y: {{ grid:{{color:'#ede3d4'}}, title:{{display:true,text:'Days',color:C.muted}} }},
      x: {{ grid:{{display:false}} }}
    }}
  }}
}});
 
// ── Repro chart ───────────────────────────────────
let reproChart;
let reproMetric = 'DaysOpen';
 
function updateReproChart(metric) {{
  reproMetric = metric;
  activateBtn(event.target);
  const keyMap = {{DaysOpen:'AvgDaysOpen', Interval:'AvgCalvingInterval', Inseminations:'AvgInseminations'}};
  const lblMap = {{DaysOpen:'Avg Days Open', Interval:'Avg Calving Interval (days)', Inseminations:'Avg Inseminations'}};
  const key = keyMap[metric];
  reproChart.data.datasets[0].data  = D.repro_stats.map(r => r[key] || 0);
  reproChart.data.datasets[0].label = lblMap[metric];
  reproChart.update('active');
}}
 
reproChart = mk('reproChart', {{
  type: 'bar',
  data: {{
    labels: D.repro_stats.map(r => farmName(r.HerdIdentifier)),
    datasets: [{{ label: 'Avg Days Open',
      data: D.repro_stats.map(r => r.AvgDaysOpen || 0),
      backgroundColor: C.amber + 'bb', borderColor: C.amber,
      borderWidth: 1, borderRadius: 4,
    }}]
  }},
  options: {{ ...chartDefaults,
    plugins: {{ ...chartDefaults.plugins, legend:{{display:false}} }},
    scales: {{
      y: {{ grid:{{color:'#ede3d4'}} }},
      x: {{ grid:{{display:false}} }}
    }}
  }}
}});
 
// ── Insemination chart ────────────────────────────
mk('insemChart', {{
  type: 'bar',
  data: {{
    labels: ['0','1','2','3','4','5','6','7','8','9','10+'],
    datasets: [{{ label: 'Lactations',
      data: D.insem_dist,
      backgroundColor: ['#c8dfc8','#3a6b4a','#5a9468','#8b6f47',
                         '#c17f2a','#e8a84a','#b03a2e','#b03a2e','#b03a2e','#b03a2e','#b03a2e'],
      borderWidth: 0, borderRadius: 4,
    }}]
  }},
  options: {{ ...chartDefaults,
    plugins: {{ ...chartDefaults.plugins, legend:{{display:false}} }},
    scales: {{
      x: {{ title:{{display:true,text:'Inseminations per lactation',color:C.muted}},
             grid:{{display:false}} }},
      y: {{ grid:{{color:'#ede3d4'}} }}
    }}
  }}
}});

// ── ReproEvent charts (all cows) ──────────────────
if (D.ai_gap_dist && D.ai_gap_dist.length && document.getElementById('aiGapChart')) {{
  mk('aiGapChart', {{
    type: 'bar',
    data: {{ labels: D.ai_gap_dist.map((_, i) => String(i + 1)),
      datasets: [{{ label: 'Inseminations', data: D.ai_gap_dist,
        backgroundColor: D.ai_gap_dist.map((_, i) => (i + 1 >= 18 && i + 1 <= 24) || (i + 1 >= 39 && i + 1 <= 46) ? '#3a6b4a' : '#c8dfc8'),
        borderWidth: 0, borderRadius: 2 }}] }},
    options: {{ ...chartDefaults,
      plugins: {{ ...chartDefaults.plugins, legend:{{display:false}} }},
      scales: {{ x: {{ title:{{display:true,text:'Days since the previous insemination',color:C.muted}},
                       grid:{{display:false}}, ticks:{{ autoSkip:true, maxTicksLimit:10 }} }},
                 y: {{ grid:{{color:'#ede3d4'}} }} }} }}
  }});
}}
if (D.dim_first_dist && D.dim_first_dist.length && document.getElementById('dimFirstChart')) {{
  mk('dimFirstChart', {{
    type: 'bar',
    data: {{ labels: D.dim_first_dist.map((_, i) => String(i * 10)),
      datasets: [{{ label: 'Lactations', data: D.dim_first_dist, backgroundColor: '#5a9468', borderWidth: 0, borderRadius: 3 }}] }},
    options: {{ ...chartDefaults,
      plugins: {{ ...chartDefaults.plugins, legend:{{display:false}} }},
      scales: {{ x: {{ title:{{display:true,text:'Days in milk at first insemination (10-day bins)',color:C.muted}}, grid:{{display:false}} }},
                 y: {{ grid:{{color:'#ede3d4'}} }} }} }}
  }});
}}
 
// ── Rulebook bars ─────────────────────────────────
const rbEl = document.getElementById('rulebook-bars');
const rbMax = Math.max(...D.rulebook.map(r => r[1]));
D.rulebook.forEach(([ds,n]) => {{
  const pct = Math.round(n/rbMax*100);
  rbEl.innerHTML += `
  <div style="margin-bottom:1rem;display:flex;align-items:center;gap:1rem">
    <div style="width:200px;font-size:0.82rem;color:var(--text);font-weight:500">${{ds}}</div>
    <div style="flex:1">
      <div style="height:8px;background:var(--warm2);border-radius:4px;overflow:hidden">
        <div style="height:100%;width:${{pct}}%;background:var(--green2);border-radius:4px;transition:width 0.8s ease"></div>
      </div>
    </div>
    <div style="width:60px;text-align:right;font-size:0.8rem;color:var(--muted)">${{n}} cols</div>
  </div>`;
}});
 
// ── Null profile bars ─────────────────────────────
const npEl = document.getElementById('null-profile-bars');
D.null_profile.forEach(r => {{
  const pct = parseFloat(r.NullPct);
  const cls = pct > 70 ? 'high' : pct > 30 ? 'mid' : 'low';
  const color = pct > 70 ? C.red : pct > 30 ? C.amber : C.green;
  npEl.innerHTML += `
  <div style="margin-bottom:1rem">
    <div style="display:flex;justify-content:space-between;margin-bottom:4px">
      <span style="font-size:0.82rem;color:var(--text);font-weight:500">${{r.Column}}</span>
      <span style="font-size:0.78rem;color:var(--muted)">${{pct}}% empty</span>
    </div>
    <div class="null-bar">
      <div class="null-fill ${{cls}}" style="width:${{pct}}%"></div>
    </div>
  </div>`;
}});
 
// ── Animate bars on scroll ────────────────────────
const observer = new IntersectionObserver(entries => {{
  entries.forEach(e => {{
    if (e.isIntersecting) {{
      e.target.querySelectorAll('.null-fill, [style*="width:"]').forEach(el => {{
        el.style.transitionDelay = '0.1s';
      }});
    }}
  }});
}}, {{ threshold: 0.1 }});
 
document.querySelectorAll('section').forEach(s => observer.observe(s));

// ── Milk charts (only when the milk section is present) ──
if (D.milk_curve && D.milk_curve.length) {{
  const dims  = [...new Set(D.milk_curve.map(r => r.DaysInMilk))].sort((a,b) => a-b);
  const farms = [...new Set(D.milk_curve.map(r => r.HerdIdentifier))].sort();
  mk('milkCurveChart', {{
    type: 'line',
    data: {{ labels: dims, datasets: farms.map((f, i) => ({{
      label: farmName(f), borderColor: C.farms[i % C.farms.length], backgroundColor: 'transparent',
      borderWidth: 2, pointRadius: 0, tension: 0.3,
      data: dims.map(d => {{ const r = D.milk_curve.find(x => x.HerdIdentifier === f && x.DaysInMilk === d);
                             return r ? r.MeanMilkKg : null; }}) }})) }},
    options: {{ ...chartDefaults, scales: {{
      y: {{ grid:{{color:'#ede3d4'}}, title:{{display:true,text:'kg milk / day',color:C.muted}} }},
      x: {{ grid:{{display:false}}, title:{{display:true,text:'Days in milk',color:C.muted}}, ticks:{{maxTicksLimit:12}} }} }} }}
  }});
  mk('milkBehChart', {{
    type: 'line',
    data: {{ labels: D.milk_beh.map(r => r.DaysInMilk), datasets: [
      {{ label:'Milk (kg/d)', data:D.milk_beh.map(r => r.Milk), yAxisID:'y', borderColor:C.green,
         backgroundColor:'transparent', borderWidth:2.5, pointRadius:0, tension:0.3 }},
      {{ label:'Ruminating (min/d)', data:D.milk_beh.map(r => r.Ruminating), yAxisID:'y1', borderColor:C.amber,
         backgroundColor:'transparent', borderWidth:2, pointRadius:0, tension:0.3 }},
      {{ label:'Eating (min/d)', data:D.milk_beh.map(r => r.Eating), yAxisID:'y1', borderColor:C.brown2,
         backgroundColor:'transparent', borderWidth:2, pointRadius:0, tension:0.3, borderDash:[5,4] }} ] }},
    options: {{ ...chartDefaults, scales: {{
      y:  {{ position:'left',  grid:{{color:'#ede3d4'}}, title:{{display:true,text:'kg / day',color:C.muted}} }},
      y1: {{ position:'right', grid:{{display:false}},  title:{{display:true,text:'min / day',color:C.muted}} }},
      x:  {{ grid:{{display:false}}, title:{{display:true,text:'Days in milk',color:C.muted}}, ticks:{{maxTicksLimit:12}} }} }} }}
  }});
}}
 
</script>
</body>
</html>"""

# COMMAND ----------


with open('/tmp/SOS_Report.html', 'w', encoding='utf-8') as f:
    f.write(html)
print(f" HTML written — {len(html):,} bytes ({len(html)//1024} KB)")

# 1) Copy in the gold volume (for download / sharing inside Databricks)
shutil.copy('/tmp/SOS_Report.html', f"{GOLD_VOLUME}/SOS_Report.html")
print(f" Copied to: {GOLD_VOLUME}/SOS_Report.html")

# 2) GitHub Pages page: docs/index.html in this repository (when this notebook runs from the Git folder).
#    Commit and push docs/index.html from the Git folder afterwards; nothing is pushed from here.
docs_dir = os.path.normpath(os.path.join(os.getcwd(), "..", "..", "docs"))
if os.path.isdir(docs_dir):
    with open(os.path.join(docs_dir, "index.html"), "w", encoding="utf-8") as f:
        f.write(html)
    print(f" Written to the repository: {docs_dir}/index.html — commit it from the Git folder")
else:
    print(" Not running from the Git folder (no docs/ next to notebooks/): download the gold-volume copy "
          "and save it as docs/index.html in the repository.")
