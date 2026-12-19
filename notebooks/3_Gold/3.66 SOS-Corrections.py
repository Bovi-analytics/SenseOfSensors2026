# Databricks notebook source
# MAGIC %md
# MAGIC # 3.66 Corrections to GoldMaster and the release files
# MAGIC Corrections found in the checks of December 2026. Each one is decided from the data, prints its counts, and stops
# MAGIC the notebook if a result is not as expected.
# MAGIC
# MAGIC 1. **BeforeSensorAge**: a day given to an animal by a rule (not named by her own sensor) when she is younger than
# MAGIC    240 days carries no identity. Animals wear sensors from about 8 months of age (177 animals named by their own
# MAGIC    sensor from 240 days); below that the data is that of the animal that had the cow number before.
# MAGIC    **LactationTooYoung**: a lactation that starts before the animal is 540 days old is not hers (no heifer calves
# MAGIC    that young); its calving was put on her by a rule. Her days lose that lactation, and rule-assigned days also her name.
# MAGIC    Days on which her life number is on two sensor ids are included: the release row follows the sensor 3.5 put first;
# MAGIC    the other sensor id of that day carries no reading (checked) and so has no release row.
# MAGIC    **IdentityWitness**: a day given to a cow by a rule is checked against three witnesses that name the cow on a cow
# MAGIC    number on a day: milk records (MilkRecord), the same cow milked on that number before and after within 90 days
# MAGIC    (MilkRecordsBeforeAndAfter), and the clinical-cohort lactations (ReferenceData; only for days a rule gave to the next
# MAGIC    cow on the number, before her own first calving, and within 305 days of the reference cow's calving: there the
# MAGIC    milk records agree with the reference data on 1,167 of 1,186 days). The day goes to the cow the witness names, with
# MAGIC    her lactation, if she has no other day there that day; if milk names another cow who was elsewhere, the day loses
# MAGIC    its name (MilkRecordAnotherCow).
# MAGIC 2. **EarlyDryoff**: a dry-off fewer than 100 days after calving does not end a lactation (clinical-cohort
# MAGIC    lactations; 3.38 does this for herd-calendar lactations).
# MAGIC 3. **ConflictingCalving**: a herd-calendar calving 100 to 250 days before a clinical-cohort calving of the same cow
# MAGIC    starts a lactation (up to the cohort calving) only if the sensor data shows a calving on that day: rumination on
# MAGIC    the day and the next at most 85% of the days 3 to 7 before. Closer than 100 days it is the same calving recorded
# MAGIC    on another date (Farm C's calendar is often 4 days earlier than the study), not a second calving.
# MAGIC 4. **CowNumberLactation**: a herd-calendar calving whose cow is not known (no life number, no cow found by the cow
# MAGIC    number) starts a lactation for the days without a life number on that cow number.
# MAGIC 5. **TwoDeviceValues**: on days with two different device values for lying, standing or walking, the value is the
# MAGIC    one that makes lying + standing + walking a full day (1,380 to 1,500 min); if that does not decide, the one
# MAGIC    closest to the cow's own values of the 3 days before and after; if there are none, the larger. A choice may never
# MAGIC    make the three more than a day (1,500 min) or one of them more than 1,440 min; if every choice would, it stays empty.
# MAGIC
# MAGIC **Part 1** writes the corrections into GoldMaster. **Part 2** writes them into the release files that 3.5 has
# MAGIC written, so that 3.5 need not run again. It reads ReproEvent and the 2-hour bins of 3.5, so in a full run of the
# MAGIC pipeline it runs after 3.64 (see 3.9); then 3.67, a cluster restart, and 3.40, 3.6, 3.63 and 3.64 again.
# MAGIC
# MAGIC **DryRun = Yes** (the default) computes and checks everything, prints every count, and writes nothing to
# MAGIC GoldMaster or the release files (only its own work tables in `_work`). Run it with **No** only after the dry run.

# COMMAND ----------

import os, shutil, itertools, datetime
import pandas as pd
from pyspark.sql import functions as F, Window as W

CATALOG = "senseofsensors_catalog"
G = f"/Volumes/{CATALOG}/gold/gold_volume"
SILVER = f"/Volumes/{CATALOG}/silver/silver_volume"
GM_PATH = f"{G}/GoldMaster"
AGE_LIMIT = 240          # days of age below which a rule-assigned day is not the animal's
K = ["HerdIdentifier", "AnimalIdentifier", "EventDay"]
LACT_CTX = ["Parity", "LactationStart", "LactationEnd", "LactationLengthDays", "LactationEndSource", "CalvingSeason", "LactationSource"]
DAY_CTX = ["DaysInMilk", "LactationPhase", "PreCalvingWeek"]
LSW = ["LyingSummary", "StandingSummary", "WalkingSummary"]

if "read_delta" not in globals():       # on Databricks; a test sets these itself
    from delta.tables import DeltaTable
    def read_delta(p, version=None):
        r = spark.read.format("delta")
        return (r.option("versionAsOf", version) if version is not None else r).load(p)
    def gm_version():
        return DeltaTable.forPath(spark, GM_PATH).history(1).select("version").first()[0]
    def gm_merge(updates):
        (DeltaTable.forPath(spark, GM_PATH).alias("t")
           .merge(updates.alias("u"), " AND ".join(f"t.{k} = u.{k}" for k in K))
           .whenMatchedUpdateAll().execute())
    def calendar():
        return spark.table(f"{CATALOG}.silver.calendardata")
    def release_csv(ds, name):
        return spark.read.option("header", True).csv(f"{G}/{ds}/*/{name}.csv")
    def save_delta(df, p):
        df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(p)
    def last_commit(p):
        return DeltaTable.forPath(spark, p).history(1).select("timestamp").first()[0]

try:
    dbutils.widgets.dropdown("DryRun", "Yes", ["Yes", "No"])
    DRY_RUN = dbutils.widgets.get("DryRun") == "Yes"
except NameError:
    DRY_RUN = globals().get("DRY_RUN", True)
try:
    dbutils.widgets.dropdown("ReusePart1", "No", ["No", "Yes"])
    REUSE = dbutils.widgets.get("ReusePart1") == "Yes"
except NameError:
    REUSE = globals().get("REUSE", False)
print("DRY RUN: nothing is written to GoldMaster or the release files" if DRY_RUN else "WRITING the corrections")
if REUSE:
    print("ReusePart1 = Yes: the corrections of Part 1 are read from _work/CorrectionsUpdates (saved by the last run)")

spark.conf.set("spark.sql.autoBroadcastJoinThreshold", -1)   # large joins: no broadcast (it ran out of memory, December 2026)
V_BEFORE = gm_version()
gm0 = read_delta(GM_PATH, V_BEFORE)
TYPES = dict(gm0.dtypes)
COLS = gm0.columns
lw = read_delta(f"{G}/LactationWindows")
cal = calendar()
re_ = release_csv("SOS24h", "ReproEvent")
print(f"GoldMaster version {V_BEFORE}: {gm0.count():,} rows")
LACT_FILE_COLS = release_csv("SOS24h", "Lactation").columns
LCOLS = [c for c in LACT_FILE_COLS if c in COLS and c not in K]          # lactation-level columns of GoldMaster
CD_HDR = release_csv("SOS24h", "CowDay").columns
COMP = F.coalesce(F.col("Lying15minWindows"), F.lit(0)) + F.coalesce(F.col("Eating15minWindows"), F.lit(0))   # 3.5's rank
ID_CTX = set(["CowID", "HerdIdentifier", "EventDay", "HasRefData", "JoinMethod", "CowNumberReused", "IdentityConflict",
              "TwoSensorIdsSameDay", "DayRelCalving"] + LACT_CTX + DAY_CTX)
data_cols = [c for c in CD_HDR if c in COLS and c not in ID_CTX]          # the readings of a cow-day in CowDay
# CowDay columns that 3.5 takes from the 2-hour bins, not from GoldMaster (its RECOMPUTED list); on neck "no data"
# days GoldMaster still counts windows that the bins leave empty
BIN_COLS = {"DailyLyingMin15", "DailyStandingMin15", "DailyWalkingMin15", "DailyEatingMin15", "DailyRuminatingMin15",
            "DailyInactiveMin15", "Lying15minWindows", "Eating15minWindows", "DuplicateReadings15min", "DailyEatingMin2hr",
            "DailyRuminatingMin2hr", "DailyInactiveMin2hr", "Eating2hrWindows"}
def nonempty(c):
    return F.col(c).isNotNull() & (F.coalesce(F.col(c).cast("double"), F.lit(1.0)) != 0)
bins = read_delta(f"{G}/_work/Bins2hPerSensorId")
bval = [c for c in bins.columns if c not in K + ["BinStartHour"]]
bins_read = bins.where(" OR ".join(f"({c} IS NOT NULL AND {c} != 0)" for c in bval)).select(*K).distinct().withColumn("_bne", F.lit(True))

def dg(c):
    d = F.regexp_replace(c, r"\D", "")
    return F.when(d != "", d)
LNX = F.coalesce(dg(F.col("AttributeMap").getItem("Life number")), dg(F.col("AttributeMap").getItem("Lifenumber2")))
HERD = F.trim(F.col("HerdIdentifier").cast("string")).alias("HerdIdentifier")

def set_lactation(df, cond, start, end, end_src, parity, source, label):
    """Lactation columns for the rows where cond holds, with the formulas of 3.38."""
    dim = F.datediff("EventDay", start)
    vals = {"LactationStart": start, "LactationEnd": end, "LactationLengthDays": F.datediff(end, start),
            "LactationEndSource": end_src, "Parity": parity, "DaysInMilk": dim,
            "LactationPhase": (F.when(dim < 0, "PreCalving").when(dim <= 21, "EarlyTransition").when(dim <= 60, "EarlyLactation")
                                .when(dim <= 150, "MidLactation").when(dim <= 305, "LateLactation").otherwise("Extended")),
            "PreCalvingWeek": (F.when(dim.between(-7, -1), "Week1Before").when(dim.between(-14, -8), "Week2Before")
                                .when(dim.between(-21, -15), "Week3Before").when(dim.between(-28, -22), "Week4Before")),
            "CalvingSeason": (F.when(F.month(start).isin(12, 1, 2), "Winter").when(F.month(start).isin(3, 4, 5), "Spring")
                                .when(F.month(start).isin(6, 7, 8), "Summer").otherwise("Autumn")),
            "LactationSource": source}
    for c, e in vals.items():
        if c in TYPES:
            df = df.withColumn(c, F.when(cond, e.cast(TYPES[c])).otherwise(F.col(c)))
    return df.withColumn("_fix", F.when(cond, F.concat_ws(",", "_fix", F.lit(label))).otherwise(F.col("_fix")))

def checkpoint(df, name):
    """Saved and read back, so the later steps do not recompute every join above."""
    save_delta(df, f"{G}/_work/Corrections{name}")
    return read_delta(f"{G}/_work/Corrections{name}")

cur = (gm0.withColumn("_ln", F.col("BestLifeNumberDigits").cast("string"))
          .withColumn("_aid", F.col("AnimalIdentifier").cast("string"))
          .withColumn("_fix", F.lit(None).cast("string")))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 1 — 1. BeforeSensorAge

# COMMAND ----------
if not REUSE:

    births = (cal.where(F.col("ObservationType") == "BirthEvent")
                 .select(HERD, LNX.alias("_ln"), F.to_date("EventDate").alias("_b"))
                 .where("_ln IS NOT NULL AND _b IS NOT NULL").groupBy("HerdIdentifier", "_ln").agg(F.min("_b").alias("_birth")))
    calv_ln = (cal.where(F.col("ObservationType") == "CalvingEvent").select(HERD, LNX.alias("_ln"), F.to_date("EventDate").alias("_c"))
                  .unionByName(lw.select(F.trim(F.col("HerdIdentifier").cast("string")).alias("HerdIdentifier"),
                                         F.col("LifeNumberDigits").cast("string").alias("_ln"), F.to_date("LactationStart").alias("_c")))
                  .where("_ln IS NOT NULL AND _c IS NOT NULL"))
    # a birth is used only when the animal has no calving before it or within 540 days after it (as 3.38)
    births = births.join(births.join(calv_ln, ["HerdIdentifier", "_ln"]).where(F.col("_c") < F.date_add("_birth", 540))
                               .select("HerdIdentifier", "_ln").distinct(), ["HerdIdentifier", "_ln"], "left_anti")
    young = (F.col("_ln").isNotNull() & F.col("_birth").isNotNull() & ~F.coalesce(F.col("JoinMethod"), F.lit("")).startswith("SensorLifeNumber")
             & F.datediff("EventDay", "_birth").between(0, AGE_LIMIT - 1))
    # Days on which the animal's life number is on two sensor ids are one merged row in the release (3.5). They are
    # corrected too; Part 2 keeps the release row with the sensor id 3.5 put first and checks that the other carries no reading.
    _two = (cur.where("_ln IS NOT NULL").groupBy("HerdIdentifier", "_ln", "EventDay").count()
               .where("count > 1").select("HerdIdentifier", "_ln", "EventDay", F.lit(True).alias("_twoIds")))
    cur = (cur.join(births, ["HerdIdentifier", "_ln"], "left").join(_two, ["HerdIdentifier", "_ln", "EventDay"], "left")
              .withColumn("_c1all", F.coalesce(young, F.lit(False)))
              .withColumn("_c1", F.col("_c1all")))
    print(f"   of these on a day on which her life number is on two sensor ids: {cur.where('_c1 AND _twoIds').count():,} days")
    r1 = cur.where("_c1").agg(F.count("*").alias("d"), F.countDistinct("HerdIdentifier", "_ln").alias("a"),
                              F.sum(F.col("LactationStart").isNotNull().cast("int")).alias("l")).first()
    print(f"1. Rule-assigned days of animals younger than {AGE_LIMIT} days: {r1['d']:,} on {r1['a']:,} animals; "
          f"of these in a lactation: {r1['l'] or 0:,}")
    # A lactation on such a day cannot be the young animal's: its calving was put on her by the same rule (a calving on
    # the cow number without a life number, December 2026: 63 days, 1 animal). The lactation is cleared with the identity;
    # step 4 then gives these days the lactation of that calving under the cow number, as for any calving without a known cow.
    assert (r1["l"] or 0) <= 500, "more young-animal days in a lactation than expected (63 in December 2026): stop"
    # 1b. A lactation that starts before the animal is 540 days old is not hers. Its days lose the lactation; days that a
    #     rule gave her (not her own sensor) also lose her name. Days on two sensor ids are left as they are.
    rule_day = ~F.coalesce(F.col("JoinMethod"), F.lit("")).startswith("SensorLifeNumber")
    tooyoung = (F.col("_ln").isNotNull() & F.col("_birth").isNotNull() & F.col("LactationStart").isNotNull()
                & (F.datediff("LactationStart", "_birth") < 540) & F.col("_twoIds").isNull())
    cur = cur.withColumn("_c1b", F.coalesce(tooyoung, F.lit(False)))
    r1b = cur.where("_c1b").agg(F.count("*").alias("d"), F.countDistinct("HerdIdentifier", "_ln").alias("a"),
                                F.countDistinct("HerdIdentifier", "_ln", "LactationStart").alias("l"),
                                F.sum((F.col("_c1b") & rule_day & ~F.col("_c1")).cast("int")).alias("r")).first()
    print(f"1b. Days in a lactation that starts before the animal is 540 days old: {r1b['d']:,} on {r1b['a']:,} animals, "
          f"{r1b['l']:,} lactations; of these days given to her by a rule (she also loses her name): {r1b['r'] or 0:,}")
    assert (r1b["a"] or 0) <= 5, "more animals than expected (1 in December 2026): stop"
    cur = (cur.withColumn("_c1lact", F.col("_c1b") & rule_day & ~F.col("_c1"))     # name removed because of the lactation
              .withColumn("_c1", F.col("_c1") | (F.col("_c1b") & rule_day)))
    for c in LACT_CTX + DAY_CTX:
        if c in TYPES:
            cur = cur.withColumn(c, F.when(F.col("_c1") | F.col("_c1b"), F.lit(None).cast(TYPES[c])).otherwise(F.col(c)))
    cur = cur.withColumn("_fix", F.when(F.col("_c1b") & ~F.col("_c1"), F.lit("LactationTooYoung")).otherwise(F.col("_fix")))
    cur = (cur.withColumn("BestLifeNumberDigits", F.when(F.col("_c1"), F.lit(None).cast(TYPES["BestLifeNumberDigits"])).otherwise(F.col("BestLifeNumberDigits")))
              .withColumn("HasRefData", F.when(F.col("_c1"), F.lit(False)).otherwise(F.col("HasRefData")))
              .withColumn("JoinMethod", F.when(F.col("_c1lact"), F.lit("LactationBeforeCalvingAge"))
                                         .when(F.col("_c1"), F.lit("BeforeSensorAge")).otherwise(F.col("JoinMethod")))
              .withColumn("_ln", F.when(F.col("_c1"), F.lit(None).cast("string")).otherwise(F.col("_ln")))
              .withColumn("_fix", F.when(F.col("_c1lact"), F.lit("LactationTooYoung"))
                                   .when(F.col("_c1"), F.lit("BeforeSensorAge")).otherwise(F.col("_fix")))
              .drop("_birth", "_c1", "_c1all", "_twoIds", "_c1b", "_c1lact"))
    cur = checkpoint(cur, "Step1")
    pass

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1c. IdentityWitness

# COMMAND ----------
if not REUSE:

    NEXT_RULES = ["BeforeFirstCalving", "HandoverDayBeforeFirstCalving", "HandoverDayReusedNumberNextCow", "ReusedNumberNextCow"]
    milk = (read_delta(f"{SILVER}/MilkYield").where("EventDay IS NOT NULL AND AnimalIdentifier IS NOT NULL AND LifeNumberDigits IS NOT NULL")
              .select(HERD, F.col("AnimalIdentifier").cast("string").alias("_aid"), F.to_date("EventDay").alias("EventDay"),
                      F.col("LifeNumberDigits").cast("string").alias("_m")).distinct())
    mday = milk.groupBy("HerdIdentifier", "_aid", "EventDay").agg(F.collect_set("_m").alias("_mlns"))
    evd = (cal.where(F.col("ObservationType") != "BirthEvent")
              .select(HERD, F.col("AnimalIdentifier").cast("string").alias("_aid"), F.to_date("EventDate").alias("EventDay"), LNX.alias("_e"))
              .where("_e IS NOT NULL AND _aid IS NOT NULL AND EventDay IS NOT NULL")
              .groupBy("HerdIdentifier", "_aid", "EventDay").agg(F.collect_set("_e").alias("_evs")))
    rule_c = F.col("_ln").isNotNull() & ~F.coalesce(F.col("JoinMethod"), F.lit("")).startswith("SensorLifeNumber")
    nln = cur.where("_ln IS NOT NULL").groupBy("HerdIdentifier", "_ln", "EventDay").agg(F.count("*").alias("_nln"))
    cand = (cur.where(rule_c).select(*K, "_aid", "_ln", "JoinMethod")
               .join(nln, ["HerdIdentifier", "_ln", "EventDay"])
               .join(mday, ["HerdIdentifier", "_aid", "EventDay"], "left")
               .join(evd, ["HerdIdentifier", "_aid", "EventDay"], "left"))
    has_m = F.col("_mlns").isNotNull() & (F.size("_mlns") > 0)
    names_her = (F.coalesce(F.array_contains("_mlns", F.col("_ln")), F.lit(False))
                 | F.coalesce(F.array_contains("_evs", F.col("_ln")), F.lit(False)))
    # (a) milk that day on that cow number names another cow
    cand = (cand.withColumn("_xa", F.when(has_m & ~F.array_contains("_mlns", F.col("_ln")) & (F.size("_mlns") == 1), F.col("_mlns")[0]))
                .withColumn("_losea", has_m & ~F.array_contains("_mlns", F.col("_ln")) & (F.size("_mlns") > 1)).cache())
    # (b) next-cow day without milk: the same other cow milked on that number on the last record before and the first after,
    #     at most 90 days apart, with no record of another cow on that number and no record of her on another number between
    ml1 = mday.where("size(_mlns) = 1").select("HerdIdentifier", "_aid", "EventDay", F.col("_mlns")[0].alias("_m1"))
    q = cand.where(F.col("JoinMethod").isin(NEXT_RULES) & ~has_m).select("HerdIdentifier", "_aid", "EventDay", "_ln")
    wq = W.partitionBy("HerdIdentifier", "_aid").orderBy("EventDay")
    br = (q.withColumn("_m1", F.lit(None).cast("string")).unionByName(ml1.withColumn("_ln", F.lit(None).cast("string")))
           .withColumn("_bm", F.last("_m1", True).over(wq.rowsBetween(W.unboundedPreceding, -1)))
           .withColumn("_bd", F.last(F.when(F.col("_m1").isNotNull(), F.col("EventDay")), True).over(wq.rowsBetween(W.unboundedPreceding, -1)))
           .withColumn("_am", F.first("_m1", True).over(wq.rowsBetween(1, W.unboundedFollowing)))
           .withColumn("_ad", F.first(F.when(F.col("_m1").isNotNull(), F.col("EventDay")), True).over(wq.rowsBetween(1, W.unboundedFollowing)))
           .where("_ln IS NOT NULL AND _bm = _am AND _bm != _ln AND datediff(_ad, _bd) <= 90")
           .select("HerdIdentifier", "_aid", "EventDay", F.col("_bm").alias("_xb"), "_bd", "_ad"))
    sp1 = (br.join(milk.select("HerdIdentifier", "_aid", F.col("EventDay").alias("_d2"), "_m"), ["HerdIdentifier", "_aid"])
             .where("_m != _xb AND _d2 > _bd AND _d2 < _ad").select("HerdIdentifier", "_aid", "EventDay"))
    sp2 = (br.join(milk.select("HerdIdentifier", F.col("_aid").alias("_aid2"), F.col("EventDay").alias("_d2"), F.col("_m").alias("_xb")), ["HerdIdentifier", "_xb"])
             .where("_aid2 != _aid AND _d2 > _bd AND _d2 < _ad").select("HerdIdentifier", "_aid", "EventDay"))
    br = br.join(sp1.unionByName(sp2).distinct(), ["HerdIdentifier", "_aid", "EventDay"], "left_anti").select("HerdIdentifier", "_aid", "EventDay", "_xb")
    # (c) next-cow day before her own first calving: the clinical-cohort data has exactly one other cow lactating on that
    #     cow number, within 305 days of that cow's calving; no milk record or event that day names the animal the rule chose
    first_calv = cur.where("_ln IS NOT NULL AND LactationStart IS NOT NULL").groupBy("HerdIdentifier", "_ln").agg(F.min("LactationStart").alias("_fc"))
    lwr = (lw.select(F.trim(F.col("HerdIdentifier").cast("string")).alias("HerdIdentifier"), F.col("AnimalIdentifier").cast("string").alias("_aid"),
                     F.col("LifeNumberDigits").cast("string").alias("_xr"), F.to_date("LactationStart").alias("_rs"), F.to_date("LactationEnd").alias("_re"))
             .where("_aid IS NOT NULL AND _xr IS NOT NULL AND _rs IS NOT NULL AND _re IS NOT NULL"))
    rc6 = (cand.where(F.col("JoinMethod").isin(NEXT_RULES) & ~names_her)
               .join(first_calv, ["HerdIdentifier", "_ln"], "left").where(F.col("_fc").isNull() | (F.col("EventDay") < F.col("_fc")))
               .join(lwr, ["HerdIdentifier", "_aid"]).where("EventDay BETWEEN _rs AND _re AND _xr != _ln")
               .groupBy("HerdIdentifier", "_aid", "EventDay").agg(F.collect_set("_xr").alias("_xrs"), F.min(F.datediff("EventDay", "_rs")).alias("_dim"))
               .where("size(_xrs) = 1 AND _dim <= 305").select("HerdIdentifier", "_aid", "EventDay", F.col("_xrs")[0].alias("_xc")))
    named = cur.where("_ln IS NOT NULL").select("HerdIdentifier", F.col("_ln").alias("_x"), "EventDay").distinct().withColumn("_xthere", F.lit(True))
    # her life number on two sensor ids that day (one release row): the day can move only if the sensor id 3.5 did not put
    # first has no reading, so that the release row simply follows the sensor id that has the readings
    _ne_any = F.lit(False)
    for c in data_cols:
        _ne_any = _ne_any | nonempty(c)
    two_ok = (cur.where("_ln IS NOT NULL").select(*K, "_ln", COMP.alias("_cmp"), _ne_any.alias("_gne")).join(bins_read, K, "left")
                 .withColumn("_empty", ~F.col("_gne") & F.col("_bne").isNull())
                 .withColumn("_rk", F.row_number().over(W.partitionBy("HerdIdentifier", "_ln", "EventDay").orderBy(F.desc("_cmp"), "AnimalIdentifier")))
                 .groupBy("HerdIdentifier", "_ln", "EventDay")
                 .agg(F.max(F.when(F.col("_rk") == 2, F.col("_empty").cast("int"))).alias("_secondEmpty"), F.count("*").alias("_g")))
    wit = (cand.select(*K, "_aid", "_ln", "_nln", "_xa", "_losea").join(two_ok, ["HerdIdentifier", "_ln", "EventDay"], "left")
               .join(br, ["HerdIdentifier", "_aid", "EventDay"], "left").join(rc6, ["HerdIdentifier", "_aid", "EventDay"], "left")
               .withColumn("_x", F.coalesce("_xa", "_xb", "_xc"))
               .withColumn("_src", F.when(F.col("_xa").isNotNull() | F.col("_losea"), "MilkRecord")
                                    .when(F.col("_xb").isNotNull(), "MilkRecordsBeforeAndAfter").when(F.col("_xc").isNotNull(), "ReferenceData"))
               .where("_src IS NOT NULL")
               .join(named, ["HerdIdentifier", "_x", "EventDay"], "left")
               .withColumn("_tn", F.count("*").over(W.partitionBy("HerdIdentifier", "_x", "EventDay")))
               .withColumn("_wg", F.count("*").over(W.partitionBy("HerdIdentifier", "_ln", "EventDay")))
               .withColumn("Action", F.when((F.col("_nln") > 1) & ((F.col("_g") != 2) | (F.col("_wg") > 1)), "KeptHerLifeNumberOnThreeSensorIdsOrBothNamed")
                                      .when((F.col("_nln") > 1) & (F.coalesce(F.col("_secondEmpty"), F.lit(0)) == 0), "KeptTwoSensorIdsBothWithReadings")
                                      .when(F.col("_losea"), "NameRemovedMilkNamesTwoOtherCows")
                                      .when(F.col("_xthere") & (F.col("_src") == "MilkRecord"), "NameRemovedMilkCowElsewhere")
                                      .when(F.col("_xthere"), "KeptWitnessCowElsewhere")
                                      .when(F.col("_tn") > 1, "KeptTwoDaysWouldGoToOneCow")
                                      .otherwise("MovedToWitnessCow"))
               .cache())
    print("1c. Rule-assigned days for which a witness names another cow:")
    display(wit.groupBy("HerdIdentifier", "_src", "Action").agg(F.count("*").alias("Days"), F.countDistinct("_ln").alias("AnimalsNamedBefore"))
               .withColumnRenamed("_src", "Witness").orderBy("HerdIdentifier", "Witness", "Action"))
    r6 = wit.groupBy("Action").count().collect()
    r6 = {r["Action"]: r["count"] for r in r6}
    print(f"   moved: {r6.get('MovedToWitnessCow', 0):,}; name removed: {r6.get('NameRemovedMilkCowElsewhere', 0) + r6.get('NameRemovedMilkNamesTwoOtherCows', 0):,}; "
          f"kept: {sum(v for k_, v in r6.items() if k_.startswith('Kept')):,}")
    assert r6.get("MovedToWitnessCow", 0) <= 40000, "more days to move than expected (about 27,000 in December 2026): stop"
    assert r6.get("NameRemovedMilkCowElsewhere", 0) + r6.get("NameRemovedMilkNamesTwoOtherCows", 0) <= 100, "more names to remove than expected: stop"
    mv = wit.where("Action = 'MovedToWitnessCow'").select(*K, "_x", "_src")
    lose6 = wit.where("Action LIKE 'NameRemoved%'").select(*K, F.lit(True).alias("_lose6"))
    # the cow's own lactation on that day: the one of her lactations whose window (21 days before calving to its end) holds
    # the day, the nearest calving first; its lactation-level values from her first day in it
    DON = list(dict.fromkeys([c for c in LCOLS + ["RefAnimalIdentifier", "HasRefData"] if c in COLS]))
    donors = (cur.where("_ln IS NOT NULL AND LactationStart IS NOT NULL")
                 .withColumn("_r", F.row_number().over(W.partitionBy("HerdIdentifier", "_ln", "LactationStart").orderBy("EventDay"))).where("_r = 1")
                 .select("HerdIdentifier", F.col("_ln").alias("_x"), F.col("LactationStart").alias("_dS"), F.col("LactationEnd").alias("_dE"),
                         *[F.col(c).alias("_d_" + c) for c in DON]))
    cover = (mv.join(donors, ["HerdIdentifier", "_x"]).where(F.col("EventDay").between(F.date_sub("_dS", 21), F.col("_dE")))
               .withColumn("_r", F.row_number().over(W.partitionBy(*K).orderBy(F.abs(F.datediff("EventDay", "_dS")), F.desc("_dS"))))
               .where("_r = 1").drop("_r", "_x", "_src", "_dE"))
    xhr = cur.where("_ln IS NOT NULL").groupBy("HerdIdentifier", F.col("_ln").alias("_x")).agg(F.max("HasRefData").alias("_xhr"))
    xlw = lwr.select("HerdIdentifier", F.col("_xr").alias("_x")).distinct().withColumn("_xinlw", F.lit(True))
    mvd = mv.join(cover, K, "left").join(xhr, ["HerdIdentifier", "_x"], "left").join(xlw, ["HerdIdentifier", "_x"], "left")
    print(f"   moved days that fall in a lactation of the witness cow: {mvd.where('_dS IS NOT NULL').count():,} of {mvd.count():,}")
    cur = cur.join(mvd, K, "left").join(lose6, K, "left")
    m6, cov6, l6 = F.col("_x").isNotNull(), F.col("_dS").isNotNull(), F.coalesce(F.col("_lose6"), F.lit(False))
    for c in dict.fromkeys(LCOLS + LACT_CTX + DAY_CTX + ["RefAnimalIdentifier"]):
        if c in TYPES:
            cur = cur.withColumn(c, F.when(m6 | l6, F.lit(None).cast(TYPES[c])).otherwise(F.col(c)))
    for c in DON:
        cur = cur.withColumn(c, F.when(cov6, F.col("_d_" + c).cast(TYPES[c])).otherwise(F.col(c)))
    cur = set_lactation(cur, cov6, F.col("LactationStart"), F.col("LactationEnd"), F.col("LactationEndSource"), F.col("Parity"),
                        F.col("LactationSource"), "IdentityWitness")
    cur = (cur.withColumn("HasRefData", F.when(m6 & ~cov6, F.coalesce(F.col("_xhr"), F.col("_xinlw"), F.lit(False)))
                                         .when(l6, F.lit(False)).otherwise(F.col("HasRefData")))
              .withColumn("BestLifeNumberDigits", F.when(m6, F.col("_x").cast(TYPES["BestLifeNumberDigits"]))
                                                   .when(l6, F.lit(None).cast(TYPES["BestLifeNumberDigits"])).otherwise(F.col("BestLifeNumberDigits")))
              .withColumn("_ln", F.when(m6, F.col("_x")).when(l6, F.lit(None).cast("string")).otherwise(F.col("_ln")))
              .withColumn("JoinMethod", F.when(m6, F.col("_src")).when(l6, F.lit("MilkRecordAnotherCow")).otherwise(F.col("JoinMethod")))
              .withColumn("_fix", F.when((m6 & ~cov6) | l6, F.concat_ws(",", "_fix", F.lit("IdentityWitness"))).otherwise(F.col("_fix")))
              .drop("_x", "_src", "_dS", "_xhr", "_xinlw", "_lose6", *["_d_" + c for c in DON]))
    cur = checkpoint(cur, "Step1c")
    pass

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. EarlyDryoff (clinical-cohort lactations)

# COMMAND ----------
if not REUSE:

    starts = cur.where("_ln IS NOT NULL AND LactationStart IS NOT NULL").select("HerdIdentifier", "_ln", F.col("LactationStart").alias("_ns")).distinct()
    dry_ln = (re_.where("EventType = 'DryOff' AND CowID IS NOT NULL")
                 .select("HerdIdentifier", F.col("CowID").alias("_ln"), F.to_date("EventDay").alias("_dry")).distinct())
    short = (cur.where("_ln IS NOT NULL AND LactationEndSource = 'DryoffEvent' AND LactationLengthDays < 100")
                .select("HerdIdentifier", "_ln", F.col("LactationStart").alias("_S"), F.col("LactationEnd").alias("_oldE")).distinct())
    short = (short.join(starts, ["HerdIdentifier", "_ln"], "left")
                  .groupBy("HerdIdentifier", "_ln", "_S", "_oldE").agg(F.min(F.when(F.col("_ns") > F.col("_S"), F.col("_ns"))).alias("_next"))
                  .withColumn("_est", F.least(F.coalesce("_next", F.date_add("_S", 365)), F.date_add("_S", 365)))
                  .join(dry_ln, ["HerdIdentifier", "_ln"], "left")
                  .groupBy("HerdIdentifier", "_ln", "_S", "_oldE", "_next", "_est")
                  .agg(F.min(F.when((F.col("_dry") >= F.date_add("_S", 100)) & (F.col("_dry") <= F.col("_est")), F.col("_dry"))).alias("_d1"))
                  .withColumn("_E", F.coalesce("_d1", "_est"))
                  .withColumn("_Src", F.when(F.col("_d1").isNotNull(), F.lit("DryoffEvent")).otherwise(F.lit("Estimated"))).cache())
    n2 = short.count()
    print(f"2. Lactations ending at a dry-off fewer than 100 days after calving: {n2}")
    assert n2 <= 10, "more short lactations than expected (1 in December 2026): stop"
    ref = (cur.join(short.select("HerdIdentifier", "_ln", F.col("_S").alias("LactationStart")), ["HerdIdentifier", "_ln", "LactationStart"])
              .withColumn("_r", F.row_number().over(W.partitionBy("HerdIdentifier", "_ln", "LactationStart").orderBy("EventDay")))
              .where("_r = 1").select("HerdIdentifier", "_ln", F.col("LactationStart").alias("_S"), *[F.col(c).alias("_ref_" + c) for c in LCOLS]))
    fill2 = (cur.where("_ln IS NOT NULL AND LactationStart IS NULL").select(*K, "_ln")
                .join(short, ["HerdIdentifier", "_ln"])
                .where((F.col("EventDay") > F.col("_oldE")) & (F.col("EventDay") <= F.col("_E"))
                       & (F.col("_next").isNull() | (F.col("EventDay") < F.date_sub("_next", 21))))
                .join(ref, ["HerdIdentifier", "_ln", "_S"])
                .select(*K, F.col("_S").alias("_f2S"), F.col("_E").alias("_f2E"), F.col("_Src").alias("_f2Src"), *[F.col("_ref_" + c) for c in LCOLS]))
    print(f"   cow-days added to these lactations: {fill2.count():,}")
    cur = cur.join(fill2, K, "left")
    f2 = F.col("_f2S").isNotNull()
    for c in LCOLS:
        cur = cur.withColumn(c, F.when(f2, F.col("_ref_" + c)).otherwise(F.col(c)))
    cur = set_lactation(cur, f2, F.col("_f2S"), F.col("_f2E"), F.col("_f2Src"), F.col("Parity"), F.col("LactationSource"), "EarlyDryoff")
    # the days already in these lactations get the new end
    ext = short.select("HerdIdentifier", "_ln", F.col("_S").alias("LactationStart"), F.col("_E").alias("_x2E"), F.col("_Src").alias("_x2Src"))
    cur = cur.join(ext, ["HerdIdentifier", "_ln", "LactationStart"], "left")
    x2 = F.col("_x2E").isNotNull() & ~f2
    cur = (cur.withColumn("LactationEnd", F.when(x2, F.col("_x2E").cast(TYPES["LactationEnd"])).otherwise(F.col("LactationEnd")))
              .withColumn("LactationLengthDays", F.when(x2, F.datediff("_x2E", "LactationStart").cast(TYPES["LactationLengthDays"])).otherwise(F.col("LactationLengthDays")))
              .withColumn("LactationEndSource", F.when(x2, F.col("_x2Src")).otherwise(F.col("LactationEndSource")))
              .withColumn("_fix", F.when(x2, F.concat_ws(",", "_fix", F.lit("EarlyDryoff"))).otherwise(F.col("_fix")))
              .drop("_f2S", "_f2E", "_f2Src", "_x2E", "_x2Src", *["_ref_" + c for c in LCOLS]))
    cur = checkpoint(cur, "Step2")
    pass

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. ConflictingCalving

# COMMAND ----------
if not REUSE:

    coh = (lw.where("LifeNumberDigits IS NOT NULL AND LactationStart IS NOT NULL")
             .select(F.trim(F.col("HerdIdentifier").cast("string")).alias("HerdIdentifier"), F.col("LifeNumberDigits").cast("string").alias("_ln"),
                     F.to_date("LactationStart").alias("_S"), F.col("Parity").cast("int").alias("_cohParity")))
    rc = (re_.where("EventType = 'Calving' AND CowID IS NOT NULL AND coalesce(SameDayDuplicate, 'false') != 'true'")
             .select("HerdIdentifier", F.col("CowID").alias("_ln"), F.to_date("EventDay").alias("_C"),
                     F.col("FarmLactationNumber").cast("int").alias("_cyc")).distinct())
    conf = (rc.join(coh, ["HerdIdentifier", "_ln"]).where(F.datediff("_S", "_C").between(100, 250))
              .join(starts.withColumnRenamed("_ns", "_x"), ["HerdIdentifier", "_ln"], "left")
              .groupBy("HerdIdentifier", "_ln", "_C", "_S", "_cyc", "_cohParity")
              .agg(F.sum((F.abs(F.datediff("_x", "_C")) <= 3).cast("int")).alias("_has")).where("coalesce(_has, 0) = 0").drop("_has"))
    # calving signature in the cow's own rumination: day 0 and 1 against days 3 to 7 before
    rum = cur.where("_ln IS NOT NULL AND DailyRuminatingMin15 IS NOT NULL").select("HerdIdentifier", "_ln", "EventDay", F.col("DailyRuminatingMin15").cast("double").alias("_rum"))
    def signature(df, date_col, name):
        j = df.join(rum, ["HerdIdentifier", "_ln"]).withColumn("_o", F.datediff("EventDay", date_col))
        s = (j.groupBy("HerdIdentifier", "_ln", "_C", "_S")
              .agg(F.avg(F.when(F.col("_o").between(0, 1), F.col("_rum"))).alias("_a"),
                   F.avg(F.when(F.col("_o").between(-7, -3), F.col("_rum"))).alias("_b"),
                   F.sum(F.col("_o").between(-7, -3).cast("int")).alias("_nb")))
        return s.select("HerdIdentifier", "_ln", "_C", "_S", F.when((F.col("_nb") >= 2) & (F.col("_b") > 0), F.round(F.col("_a") / F.col("_b"), 2)).alias(name))
    conf = (conf.join(signature(conf, "_C", "RatioAtCalendarDate"), ["HerdIdentifier", "_ln", "_C", "_S"], "left")
                .join(signature(conf, "_S", "RatioAtCohortDate"), ["HerdIdentifier", "_ln", "_C", "_S"], "left")
                .withColumn("_use", F.coalesce(F.col("RatioAtCalendarDate") <= 0.85, F.lit(False)))
                .join(dry_ln, ["HerdIdentifier", "_ln"], "left")
                .groupBy("HerdIdentifier", "_ln", "_C", "_S", "_cyc", "_cohParity", "RatioAtCalendarDate", "RatioAtCohortDate", "_use")
                .agg(F.min(F.when((F.col("_dry") >= F.date_add("_C", 100)) & (F.col("_dry") <= F.date_sub("_S", 22)), F.col("_dry"))).alias("_d1"))
                .withColumn("_E", F.coalesce("_d1", F.date_sub("_S", 22)))
                .withColumn("_Src", F.when(F.col("_d1").isNotNull(), F.lit("DryoffEvent")).otherwise(F.lit("Estimated")))
                .withColumn("_P", F.coalesce("_cyc", F.col("_cohParity") - 1)).cache())
    print("3. Herd-calendar calvings 100 to 250 days before a clinical-cohort calving of the same cow:")
    display(conf.select("HerdIdentifier", F.col("_C").alias("CalendarCalving"), F.col("_S").alias("CohortCalving"),
                        "RatioAtCalendarDate", "RatioAtCohortDate", F.col("_use").alias("CalvingSignatureAtCalendarDate"))
                .orderBy("HerdIdentifier", "CalendarCalving"))
    assert conf.count() <= 10, "more conflicting calvings than expected (6 in December 2026): stop"
    use3 = conf.where("_use AND _E > _C")
    fill3 = (cur.where("_ln IS NOT NULL AND LactationStart IS NULL").select(*K, "_ln").join(use3, ["HerdIdentifier", "_ln"])
                .where(F.col("EventDay").between(F.date_sub("_C", 21), F.col("_E")))
                .withColumn("_r", F.row_number().over(W.partitionBy(*K).orderBy(F.abs(F.datediff("EventDay", "_C")))))
                .where("_r = 1").select(*K, F.col("_C").alias("_f3S"), F.col("_E").alias("_f3E"), F.col("_Src").alias("_f3Src"), F.col("_P").alias("_f3P")))
    print(f"   cow-days given a lactation from a calendar calving with a calving signature: {fill3.count():,}")
    cur = cur.join(fill3, K, "left")
    cur = (set_lactation(cur, F.col("_f3S").isNotNull(), F.col("_f3S"), F.col("_f3E"), F.col("_f3Src"), F.col("_f3P"),
                         F.lit("HerdCalendarBeforeCohortCalving"), "ConflictingCalving")
              .drop("_f3S", "_f3E", "_f3Src", "_f3P"))
    cur = checkpoint(cur, "Step3")
    pass

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. CowNumberLactation

# COMMAND ----------
if not REUSE:

    ev = (cal.where(F.col("ObservationType").isin("CalvingEvent", "DryoffEvent"))
             .select(HERD, F.col("AnimalIdentifier").cast("string").alias("_aid"), F.to_date("EventDate").alias("D"),
                     "ObservationType", LNX.alias("_eln"), dg(F.col("AttributeMap").getItem("Cycle number")).cast("int").alias("_cyc"))
             .where("D IS NOT NULL AND _aid IS NOT NULL"))
    noln = ev.where("_eln IS NULL")
    lwc = (lw.where("LifeNumberDigits IS NOT NULL AND LactationStart IS NOT NULL")
             .select(F.trim(F.col("HerdIdentifier").cast("string")).alias("HerdIdentifier"), F.col("AnimalIdentifier").cast("string").alias("_aid"),
                     F.to_date("LactationStart").alias("_s"), F.to_date("LactationEnd").alias("_e")))
    found_lw = noln.join(lwc, ["HerdIdentifier", "_aid"]).where("D >= _s AND D <= _e").select("HerdIdentifier", "_aid", "D").distinct()
    found_gm = cur.where("_ln IS NOT NULL").select("HerdIdentifier", "_aid", F.col("EventDay").alias("D")).distinct()   # after step 1
    # the same calving entered with a life number on that cow number within 3 days: the cow is known
    known = (noln.where("ObservationType = 'CalvingEvent'").select("HerdIdentifier", "_aid", "D")
                 .join(ev.where("ObservationType = 'CalvingEvent' AND _eln IS NOT NULL").select("HerdIdentifier", "_aid", F.col("D").alias("_d2")), ["HerdIdentifier", "_aid"])
                 .where(F.abs(F.datediff("D", "_d2")) <= 3).select("HerdIdentifier", "_aid", "D").distinct())
    unk = (noln.join(found_lw, ["HerdIdentifier", "_aid", "D"], "left_anti").join(found_gm, ["HerdIdentifier", "_aid", "D"], "left_anti")
               .join(known, ["HerdIdentifier", "_aid", "D"], "left_anti"))
    u = unk.groupBy("HerdIdentifier", "_aid", "D", "ObservationType").agg(F.max("_cyc").alias("_cyc")).toPandas()
    anyc = ev.where("ObservationType = 'CalvingEvent'").select("HerdIdentifier", "_aid", "D").distinct().toPandas()
    for t in (u, anyc):
        t["D"] = pd.to_datetime(t["D"]).dt.date
    rows, n_left = [], 0
    for (h, a), g in u.sort_values("D").groupby(["HerdIdentifier", "_aid"], sort=False):
        cv = g[g.ObservationType == "CalvingEvent"]
        drys = sorted(g.loc[g["ObservationType"] == "DryoffEvent", "D"])
        kept = []                                   # one calving per 250 days, the later one after a dry-off (as 3.38)
        for _, r in cv.iterrows():
            if not kept or (r["D"] - kept[-1][0]).days > 250:
                kept.append((r["D"], r["_cyc"]))
            else:
                n_left += 1
                if any(kept[-1][0] < x < r["D"] and (r["D"] - x).days <= 120 for x in drys):
                    kept[-1] = (r["D"], r["_cyc"])
        others = sorted(anyc.loc[(anyc["HerdIdentifier"] == h) & (anyc["_aid"] == a), "D"])
        for d, cyc in kept:
            nxt = [x for x in others if (x - d).days > 3]                      # next calving on this cow number
            est = min(nxt[0], d + datetime.timedelta(days=365)) if nxt else d + datetime.timedelta(days=365)
            dry = [x for x in drys if (x - d).days >= 100 and x <= est]
            rows.append((h, a, d, dry[0] if dry else est, "DryoffEvent" if dry else "Estimated", None if cyc is None or pd.isna(cyc) else int(cyc)))
    win = spark.createDataFrame([tuple(r) for r in rows] or [], "HerdIdentifier string, _aid string, _S date, _E date, _Src string, _P int")
    print(f"4. Herd-calendar calvings without a known cow: {len(rows):,} used ({n_left} within 250 days of another left out)")
    fill4 = (cur.where("_ln IS NULL AND LactationStart IS NULL").select(*K, "_aid").join(win, ["HerdIdentifier", "_aid"])
                .where(F.col("EventDay").between(F.date_sub("_S", 21), F.col("_E")))
                .withColumn("_r", F.row_number().over(W.partitionBy(*K).orderBy(F.abs(F.datediff("EventDay", "_S")))))
                .where("_r = 1").select(*K, F.col("_S").alias("_f4S"), F.col("_E").alias("_f4E"), F.col("_Src").alias("_f4Src"), F.col("_P").alias("_f4P")))
    print(f"   cow-days without a life number given a lactation: {fill4.count():,}")
    cur = cur.join(fill4, K, "left")
    cur = (set_lactation(cur, F.col("_f4S").isNotNull(), F.col("_f4S"), F.col("_f4E"), F.col("_f4Src"), F.col("_f4P"),
                         F.lit("HerdCalendarCowNumber"), "CowNumberLactation")
              .drop("_f4S", "_f4E", "_f4Src", "_f4P"))
    cur = checkpoint(cur, "Step4")
    pass

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. TwoDeviceValues

# COMMAND ----------
if not REUSE:

    sd = read_delta(f"{SILVER}/SensorData")
    dv = (sd.where(F.col("ObservationType").isin(LSW) & F.col("ObservationValue").isNotNull())
            .select("HerdIdentifier", F.col("AnimalIdentifier").cast("string").alias("_aid"), F.to_date("EventDate").alias("EventDay"),
                    "ObservationType", F.col("ObservationValue").cast("double").alias("_v")))
    per = dv.groupBy("HerdIdentifier", "_aid", "EventDay").pivot("ObservationType", LSW).agg(F.sort_array(F.collect_set("_v")))
    amb = per.where(" OR ".join(f"coalesce(size({t}), 0) > 1" for t in LSW))
    # the cow's own values (as in GoldMaster, minutes) on the 3 days before and after
    nb = (amb.select("HerdIdentifier", "_aid", F.col("EventDay").alias("_day"))
             .join(cur.select("HerdIdentifier", "_aid", "EventDay", *LSW), ["HerdIdentifier", "_aid"])
             .where(F.abs(F.datediff("EventDay", "_day")).between(1, 3))
             .groupBy("HerdIdentifier", "_aid", "_day")
             .agg(*[F.expr(f"percentile({t}, 0.5)").alias("_nb_" + t) for t in LSW]))
    a = (amb.join(nb.withColumnRenamed("_day", "EventDay"), ["HerdIdentifier", "_aid", "EventDay"], "left")
            .join(cur.select("HerdIdentifier", "_aid", "EventDay", *[F.col(t).alias("_gm_" + t) for t in LSW]), ["HerdIdentifier", "_aid", "EventDay"], "left")
            .toPandas())
    choice, how = [], {"FullDay": 0, "OwnNeighbourDays": 0, "Larger": 0, "Empty": 0}
    for _, r in a.iterrows():
        vals = {t: (list(r[t]) if r[t] is not None else []) for t in LSW}
        mx = max([v for t in LSW for v in vals[t]] or [0])
        tot = sum(max(vals[t]) for t in LSW) if all(vals[t] for t in LSW) else None
        if (tot is not None and abs(tot - 86400) <= 1800) or mx > 1500:            # recorded in seconds (as 3.33)
            vals = {t: [v / 60 for v in vals[t]] for t in LSW}
        amb_t = [t for t in LSW if len(vals[t]) > 1]
        vals = {t: [v for v in vals[t] if v <= 1440] if t in amb_t else vals[t] for t in LSW}   # no value above a day
        pick = {}
        if any(t in amb_t and not vals[t] for t in LSW):
            how["Empty"] += 1                      # every value above a day: stays empty
        elif all(vals[t] for t in LSW):
            combos = [c for c in itertools.product(*[vals[t] for t in LSW]) if sum(c) <= 1500]   # never more than a day
            fits = {c for c in combos if sum(c) >= 1380}
            if len(fits) == 1:
                c = fits.pop()
                pick = {t: c[i] for i, t in enumerate(LSW) if t in amb_t}
                how["FullDay"] += 1
            elif not combos:
                how["Empty"] += 1                  # every choice is more than a day: stays empty
            else:
                def score(c):
                    key = []
                    for i, t in enumerate(LSW):
                        if t in amb_t:
                            m = r["_nb_" + t]
                            key.append(-abs(c[i] - m) if m is not None and not pd.isna(m) else c[i])
                    return tuple(key)
                c = max(combos, key=score)
                pick = {t: c[i] for i, t in enumerate(LSW) if t in amb_t}
                for t in amb_t:
                    m = r["_nb_" + t]
                    how["OwnNeighbourDays" if m is not None and not pd.isna(m) else "Larger"] += 1
        else:
            for t in amb_t:
                m = r["_nb_" + t]
                if m is not None and not pd.isna(m):
                    pick[t] = min(vals[t], key=lambda v: abs(v - m)); how["OwnNeighbourDays"] += 1
                else:
                    pick[t] = max(vals[t]); how["Larger"] += 1
        for t in amb_t:
            assert r["_gm_" + t] is None or pd.isna(r["_gm_" + t]), "GoldMaster has a value on a day with two device values: stop"
        choice.append((r["HerdIdentifier"], r["_aid"], r["EventDay"], *[pick.get(t) for t in LSW]))
    print(f"5. Cow-days with two device values: {len(choice):,}; decided by a full day: {how['FullDay']:,} days; "
          f"by the cow's own days before and after: {how['OwnNeighbourDays']:,} values; the larger: {how['Larger']:,} values; "
          f"left empty (every choice more than a day): {how['Empty']:,} days")
    pick_df = spark.createDataFrame([(h, a_, pd.Timestamp(d).date(), *[None if v is None else float(v) for v in vs]) for h, a_, d, *vs in choice] or [],
                                    "HerdIdentifier string, _aid string, EventDay date, " + ", ".join(f"_p_{t} double" for t in LSW))
    cur = cur.join(pick_df, ["HerdIdentifier", "_aid", "EventDay"], "left")
    f5 = F.lit(False)
    for t in LSW:
        f5 = f5 | F.col("_p_" + t).isNotNull()
        cur = cur.withColumn(t, F.when(F.col(t).isNull() & F.col("_p_" + t).isNotNull(), F.col("_p_" + t).cast(TYPES[t])).otherwise(F.col(t)))
    cur = (cur.withColumn("_fix", F.when(f5, F.concat_ws(",", "_fix", F.lit("TwoDeviceValues"))).otherwise(F.col("_fix")))
              .drop(*["_p_" + t for t in LSW]))
    # Check: no corrected day has lying + standing + walking above a day
    over = cur.where(F.col("_fix").contains("TwoDeviceValues") & (F.col(LSW[0]) + F.col(LSW[1]) + F.col(LSW[2]) > 1500)).count()
    print(f"   corrected days with lying + standing + walking above 1,500 min: {over}")
    assert over == 0, "a corrected day adds up to more than a day: stop"
    pass

# COMMAND ----------

# MAGIC %md
# MAGIC ## Write the corrections into GoldMaster

# COMMAND ----------

UPD_INFO = f"{G}/_work/CorrectionsUpdates_info.txt"
if REUSE:
    # only if they were computed from this same GoldMaster version
    # (a run before December 18, 2026 wrote no version file: then they must be newer than GoldMaster's last change)
    same = (open(UPD_INFO).read().strip() == str(V_BEFORE)) if os.path.exists(UPD_INFO) else \
           (last_commit(f"{G}/_work/CorrectionsUpdates") > last_commit(GM_PATH))
    assert same, f"the saved corrections were not computed from GoldMaster version {V_BEFORE}: run with ReusePart1 = No: stop"
else:
    upd = cur.where(F.coalesce(F.col("_fix"), F.lit("")) != "")
    save_delta(upd.select(*COLS, "_fix"), f"{G}/_work/CorrectionsUpdates")
    with open(UPD_INFO, "w") as fh:
        fh.write(str(V_BEFORE))
upd = read_delta(f"{G}/_work/CorrectionsUpdates")
print("Corrected GoldMaster rows, per correction:")
upd.select(F.explode(F.split("_fix", ",")).alias("Correction")).groupBy("Correction").count().orderBy("Correction").show(truncate=False)
assert upd.groupBy(*K).count().where("count > 1").count() == 0, "a GoldMaster row corrected twice: stop"
if DRY_RUN:
    save_delta(gm0.join(upd.select(*K), K, "left_anti").unionByName(upd.select(*COLS)), f"{G}/_work/CorrectionsGoldMasterDryRun")
    gm1 = read_delta(f"{G}/_work/CorrectionsGoldMasterDryRun")                       # GoldMaster as it would be
    print("DRY RUN: GoldMaster not written (the corrected copy is in _work/CorrectionsGoldMasterDryRun)")
else:
    gm_merge(upd.select(*COLS))
    gm1 = read_delta(GM_PATH)
    print(f"GoldMaster written (version {gm_version()}). To undo: restoreToVersion({V_BEFORE}).")
assert gm1.count() == gm0.count(), "GoldMaster row count changed: stop"
print(f"GoldMaster rows: {gm1.count():,} (unchanged)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 2 — the release files

# COMMAND ----------

def cowid(df):
    return F.coalesce(F.col("BestLifeNumberDigits"), F.col("AnimalIdentifier")).cast("string")
keys = upd.select(*K)
r0 = (gm0.withColumn("_id", cowid(gm0))
         .withColumn("_n0", F.count("*").over(W.partitionBy("HerdIdentifier", "_id", "EventDay")))
         .withColumn("_rk0", F.row_number().over(W.partitionBy("HerdIdentifier", "_id", "EventDay").orderBy(COMP.desc(), F.col("AnimalIdentifier")))))
n1 = gm1.withColumn("_id", cowid(gm1)).groupBy("HerdIdentifier", "_id", "EventDay").agg(F.count("*").alias("_n1"))
moves = (r0.join(keys, K).select(*K, F.col("_id").alias("_old"), "_n0")
           .join(gm1.join(keys, K).select(*K, cowid(gm1).alias("_new")), K))
idc = moves.where("_old != _new")
# a cow-day that gets a new identity must not join a day that already has that identity (two release rows into one)
bad = idc.join(n1.withColumnRenamed("_id", "_new"), ["HerdIdentifier", "_new", "EventDay"]).where("_n1 > 1").count()
assert bad == 0, f"{bad} identity changes onto a cow-day that already has that identity: stop"
# A release row made of two sensor ids (3.5 merges them) follows the sensor id 3.5 put first. A sensor id of that row that
# no longer belongs to it gets no release row of its own: it must carry no reading (in GoldMaster and in the 2-hour bins).
mg = idc.where("_n0 > 1").select("HerdIdentifier", "_old", "EventDay").distinct()
members = (r0.join(mg.withColumnRenamed("_old", "_id"), ["HerdIdentifier", "_id", "EventDay"])
             .select(*K, F.col("_id").alias("_old"), "_rk0").join(gm1.select(*K, cowid(gm1).alias("_new")), K))
carrier = members.where("_rk0 = 1").select("HerdIdentifier", "_old", "EventDay", "_new")
gone = (members.join(carrier.select("HerdIdentifier", "_old", "EventDay", F.col("_new").alias("_cnew")), ["HerdIdentifier", "_old", "EventDay"])
               .where("_new != _cnew").select(*K).cache())
n_gone = gone.count()
rel_cols = [c for c in data_cols if c not in BIN_COLS]                    # the bins are checked below
ne = gm1.join(gone, K).select(*[F.sum(nonempty(c).cast("int")).alias(c) for c in rel_cols]).first().asDict() if rel_cols else {}
ne = {c: v for c, v in ne.items() if v}
ne_b = bins.join(gone, K).where(" OR ".join(f"({c} IS NOT NULL AND {c} != 0)" for c in bval)).count()
print(f"Sensor-day rows of a two-sensor release row that leave it: {n_gone:,}; with a reading in GoldMaster: {ne or 'none'}; "
      f"with a reading in the 2-hour bins: {ne_b:,}")
assert not ne and ne_b == 0, "a sensor-day with readings would lose its release row: stop"
pairs = (moves.join(mg, ["HerdIdentifier", "_old", "EventDay"], "left_anti").select("HerdIdentifier", "_old", F.col("_new").alias("CowID"), "EventDay")
              .unionByName(carrier.select("HerdIdentifier", "_old", F.col("_new").alias("CowID"), "EventDay")).distinct())

# release values of the corrected cow-days, merged over sensor ids exactly as 3.5 does
OUT = ["JoinMethod", "HasRefData"] + LACT_CTX + DAY_CTX + ["DayRelCalving"] + LSW
aff = pairs.select("HerdIdentifier", "CowID", "EventDay").distinct()
g = (gm1.withColumn("CowID", cowid(gm1)).join(aff, ["HerdIdentifier", "CowID", "EventDay"])
        .withColumn("DayRelCalving", F.datediff("EventDay", "LactationStart")))
w = W.partitionBy("HerdIdentifier", "CowID", "EventDay").orderBy(COMP.desc(), F.col("AnimalIdentifier"))
whole = w.rowsBetween(W.unboundedPreceding, W.unboundedFollowing)
rel = (g.select("HerdIdentifier", "CowID", "EventDay", F.row_number().over(w).alias("_rank"),
                (F.count("*").over(W.partitionBy("HerdIdentifier", "CowID", "EventDay")) > 1).cast("string").alias("TwoSensorIdsSameDay"),
                *[F.first(c, ignorenulls=True).over(whole).cast("string").alias(c) for c in OUT])
        .where("_rank = 1").drop("_rank"))
OUT = OUT + ["TwoSensorIdsSameDay"]
tooy = (upd.where("_fix LIKE '%LactationTooYoung%'").select("HerdIdentifier", cowid(upd).alias("CowID"), "EventDay").distinct()
           .withColumn("_lactfree", F.lit(True)))
mp = (pairs
           .join(rel, ["HerdIdentifier", "CowID", "EventDay"])
           .join(tooy, ["HerdIdentifier", "CowID", "EventDay"], "left")
           .withColumn("_lactfree", F.coalesce(F.col("_lactfree"), F.lit(False)).cast("string"))
           .withColumn("EventDay", F.col("EventDay").cast("string")).toPandas().fillna(""))
assert not mp.duplicated(["HerdIdentifier", "_old", "EventDay"]).any(), "a release row with two new values: stop"
print(f"Release cow-days to change: {len(mp):,} (identity changes: {int((mp['_old'] != mp['CowID']).sum()):,})")

# lactations: changed ends, and new lactations (from GoldMaster, one value per column: first non-null by day)
la_file = release_csv("SOS24h", "Lactation").select("HerdIdentifier", "CowID", "LactationStart", "LactationSource")
gl = gm1.withColumn("CowID", cowid(gm1)).where("LactationStart IS NOT NULL")
wl = W.partitionBy("HerdIdentifier", "CowID", "LactationStart").orderBy("EventDay").rowsBetween(W.unboundedPreceding, W.unboundedFollowing)
lact_new = (gl.select("HerdIdentifier", "CowID", "LactationStart", "EventDay",
                      *[F.first(c, ignorenulls=True).over(wl).alias("_" + c) for c in LACT_FILE_COLS if c in COLS and c not in ("HerdIdentifier", "LactationStart")])
              .withColumn("_r", F.row_number().over(W.partitionBy("HerdIdentifier", "CowID", "LactationStart").orderBy("EventDay")))
              .where("_r = 1").drop("_r", "EventDay"))
lact_new = lact_new.select("HerdIdentifier", "CowID", F.col("LactationStart").cast("string").alias("LactationStart"),
                           *[F.col("_" + c).cast("string").alias(c) for c in LACT_FILE_COLS if c in COLS and c not in ("HerdIdentifier", "CowID", "LactationStart")])
lost = la_file.where("LactationSource IN ('ClinicalCohort', 'HerdCalendar')").join(lact_new, ["HerdIdentifier", "CowID", "LactationStart"], "left_anti")
young_ids = upd.where("_fix LIKE '%BeforeSensorAge%' OR _fix LIKE '%LactationTooYoung%'").select("HerdIdentifier", F.col("AnimalIdentifier").alias("_a"), "EventDay") \
               .join(gm0.select("HerdIdentifier", F.col("AnimalIdentifier").alias("_a"), "EventDay", cowid(gm0).alias("CowID")), ["HerdIdentifier", "_a", "EventDay"]) \
               .select("HerdIdentifier", "CowID").distinct()
bad_lost = lost.join(young_ids, ["HerdIdentifier", "CowID"], "left_anti").count()
assert bad_lost == 0, f"{bad_lost} lactations of the Lactation file are no longer in GoldMaster: stop"
lost_pd = lost.select("HerdIdentifier", "CowID", "LactationStart").toPandas()
print(f"Lactations of a young animal removed (their days now carry the lactation under the cow number): {len(lost_pd)}")
added = lact_new.join(la_file.select("HerdIdentifier", "CowID", "LactationStart"), ["HerdIdentifier", "CowID", "LactationStart"], "left_anti")
srcs = {r[0] for r in added.select("LactationSource").distinct().collect()}
assert srcs <= {"HerdCalendarCowNumber", "HerdCalendarBeforeCohortCalving"}, f"unexpected new lactations {srcs}: stop"
changed_lact = (lact_new.join(la_file.select("HerdIdentifier", "CowID", "LactationStart"), ["HerdIdentifier", "CowID", "LactationStart"])
                        .join(upd.withColumn("CowID", cowid(upd)).select("HerdIdentifier", "CowID", F.col("LactationStart").cast("string").alias("LactationStart")).distinct(),
                              ["HerdIdentifier", "CowID", "LactationStart"]))
added_pd = added.toPandas().fillna("")
changed_pd = changed_lact.select("HerdIdentifier", "CowID", "LactationStart", "LactationEnd", "LactationLengthDays", "LactationEndSource").toPandas().fillna("")
print(f"Lactations: {len(added_pd):,} new, {len(changed_pd):,} with a changed end")

# COMMAND ----------

KEEP_CHANGES = {"CowID", "JoinMethod", "HasRefData", "LactationEnd", "LactationLengthDays", "LactationEndSource", "TwoSensorIdsSameDay"}
ON_IDENTITY_CHANGE = set(LACT_CTX + DAY_CTX + ["DayRelCalving"])    # a day that moves to another cow takes her lactation

def patch(path, keycols, mapping, must_all, write, append_rows=None, delete_keys=()):
    """mapping: key (as in the file) -> {column: new value}. A cell may change only from empty, or if it is in KEEP_CHANGES.
    Line by line; lines that are not changed are written back exactly."""
    seen, n, changed, deleted = set(), 0, 0, set()
    targets = {tuple(v.get(c, k[j]) for j, c in enumerate(keycols)): k for k, v in mapping.items()
               if "CowID" in v and v["CowID"] != k[keycols.index("CowID")]}
    clash = []
    out = open(path + ".tmp", "w", newline="") if write else None
    with open(path, newline="") as fh:
        header = fh.readline()
        hdr = header.rstrip("\n").split(",")
        ki = [hdr.index(c) for c in keycols]
        if out:
            out.write(header)
        for line in fh:
            n += 1
            f = line.rstrip("\n").split(",")
            key = tuple(f[i] for i in ki)
            if key in targets:
                clash.append(key)
            if key in delete_keys:
                deleted.add(key)
                continue
            upd_ = mapping.get(key)
            if upd_:
                seen.add(key)
                moved = ("CowID" in upd_ and upd_["CowID"] != key[keycols.index("CowID")]) or str(upd_.get("_lactfree", "")).lower() == "true"
                for c, v in upd_.items():
                    if c not in hdr:
                        continue
                    i = hdr.index(c)
                    if f[i] != v:
                        assert f[i] == "" or c in KEEP_CHANGES or (moved and c in ON_IDENTITY_CHANGE), \
                            f"{path}: {c} would change from {f[i]!r} to {v!r}: stop"
                        assert "," not in v and '"' not in v, f"{path}: value with a comma or quote: stop"
                        f[i] = v
                nl = ",".join(f) + "\n"
                changed += nl != line
                line = nl
            if out:
                out.write(line)
        added_n = 0
        for r in (append_rows or []):
            vals = [str(r.get(c, "")) for c in hdr]
            assert all("," not in v and '"' not in v for v in vals), f"{path}: value with a comma or quote: stop"
            if out:
                out.write(",".join(vals) + "\n")
            added_n += 1
    if out:
        out.close()
    assert not clash, f"{path}: {len(clash)} new CowIDs already used on that day: stop"
    if must_all:
        assert len(seen) == len(mapping), f"{path}: {len(seen)} of {len(mapping)} rows found: stop"
    assert len(deleted) == len(set(delete_keys)), f"{path}: {len(deleted)} of {len(set(delete_keys))} rows to delete found: stop"
    name = path.split("/gold_volume/")[1]
    if not write:
        print(f"  checked {name}: rows {n:,}, matched {len(seen):,} of {len(mapping):,}, to add {added_n:,}, to delete {len(deleted):,}")
        return
    bak = path.replace(G, f"{G}/_work/CorrectionsBackup")
    os.makedirs(os.path.dirname(bak), exist_ok=True)
    shutil.copyfile(path, bak)
    shutil.move(path + ".tmp", path)
    print(f"  {name}: rows {n:,} -> {n + added_n - len(deleted):,}, rows changed {changed:,}, deleted {len(deleted):,}, "
          f"matched {len(seen):,} of {len(mapping):,}")

farms = sorted(set(mp["HerdIdentifier"]) | set(added_pd["HerdIdentifier"]) | set(changed_pd["HerdIdentifier"]) | set(lost_pd["HerdIdentifier"]))
COW2H = ["CowID", "Parity", "LactationStart", "DaysInMilk", "DayRelCalving", "LactationPhase"]
for write in ((False,) if DRY_RUN else (False, True)):
    print("Writing:" if write else "Checking (nothing written yet):")
    for farm in farms:
        m = mp[mp["HerdIdentifier"] == farm]
        day = {(r["HerdIdentifier"], r["_old"], r["EventDay"]): {**{c: r[c] for c in OUT}, "CowID": r["CowID"], "_lactfree": r["_lactfree"]}
               for _, r in m.iterrows()}
        patch(f"{G}/SOS24h/{farm}/CowDay.csv", ["HerdIdentifier", "CowID", "EventDay"], day, True, write)
        patch(f"{G}/SOS2h/{farm}/Cow2h.csv", ["HerdIdentifier", "CowID", "EventDay"],
              {k: {**{c: v[c] for c in COW2H}, "_lactfree": v["_lactfree"]} for k, v in day.items()}, False, write)
        idm = {k: {"CowID": v["CowID"]} for k, v in day.items() if v["CowID"] != k[1]}
        for ds in ("SOS24h", "SOS2h"):
            if idm:
                patch(f"{G}/{ds}/{farm}/LyingBout.csv", ["HerdIdentifier", "CowID", "EventDay"], idm, False, write)
            lm = {(r["HerdIdentifier"], r["CowID"], r["LactationStart"]): {c: r[c] for c in ("LactationEnd", "LactationLengthDays", "LactationEndSource")}
                  for _, r in changed_pd[changed_pd["HerdIdentifier"] == farm].iterrows()}
            rows_add = [r.to_dict() for _, r in added_pd[added_pd["HerdIdentifier"] == farm].iterrows()]
            dels = {(r["HerdIdentifier"], r["CowID"], r["LactationStart"]) for _, r in lost_pd[lost_pd["HerdIdentifier"] == farm].iterrows()}
            patch(f"{G}/{ds}/{farm}/Lactation.csv", ["HerdIdentifier", "CowID", "LactationStart"], lm, True, write, rows_add, dels)
print("DRY RUN finished: every check passed, nothing written." if DRY_RUN else
      "Done. Next: restart the cluster, then run 3.40, 3.6, 3.63 and 3.64, then the check cell.")
