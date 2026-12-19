# Databricks notebook source
# MAGIC %md
# MAGIC # 3.68 Leg sensor not on the cow
# MAGIC On some complete days the leg sensor recorded lying for (nearly) the whole day without moving: the sensor had come
# MAGIC off or lay somewhere else. A cow eats standing, so a day on which lying and eating add up to more than 25 hours
# MAGIC cannot be one cow (1,024 cow-days, December 2026, with normal eating and rumination from the neck sensor); a day with
# MAGIC lying above 20 hours and leg activity below 100 (a normal day: about 3,400) is a sensor that did not move. Sick and
# MAGIC down cows lie long too, but their leg sensor still moves; their days are kept.
# MAGIC
# MAGIC On these cow-days the leg sensor's values are left empty and its window counts set to 0, in CowDay (SOS24h), Cow2h
# MAGIC (SOS2h) and GoldMaster; their lying bouts are removed from LyingBout (both datasets). The neck sensor's values stay.
# MAGIC Where the leg sensor was on a moving cow (leg activity 1,000 or more, mostly on Farm H) only its posture was wrong:
# MAGIC there lying, standing, walking and the lying bouts are emptied, and the leg activity values are kept.
# MAGIC Run after 3.67; in a full run of the pipeline, after 3.67 and before the cluster restart (see 3.9).
# MAGIC
# MAGIC **DryRun = Yes** (the default) prints the counts and writes nothing.

# COMMAND ----------

import os, re, shutil
from pyspark.sql import functions as F

CATALOG = "senseofsensors_catalog"
G = f"/Volumes/{CATALOG}/gold/gold_volume"
GM_PATH = f"{G}/GoldMaster"
K = ["HerdIdentifier", "AnimalIdentifier", "EventDay"]
LEG = re.compile(r"Lying|Standing|Walking|LegActivity|Standup|PostureReadings")     # leg sensor columns
COUNT = {"Lying15minWindows", "PostureReadings15min"}                                   # window counts: set to 0
ACTIVITY = re.compile(r"LegActivity|ActivityReadings")      # kept where the sensor moved (only its posture was wrong)
if "read_delta" not in globals():       # on Databricks; a test sets these itself
    from delta.tables import DeltaTable
    def read_delta(p):
        return spark.read.format("delta").load(p)
    def gm_clear(keys, sets):
        (DeltaTable.forPath(spark, GM_PATH).alias("t")
           .merge(keys.alias("u"), " AND ".join(f"t.{k} = u.{k}" for k in K))
           .whenMatchedUpdate(set=sets).execute())
    def release_csv(ds, name):
        return spark.read.option("header", True).csv(f"{G}/{ds}/*/{name}.csv")
try:
    dbutils.widgets.dropdown("DryRun", "Yes", ["Yes", "No"])
    DRY_RUN = dbutils.widgets.get("DryRun") == "Yes"
except NameError:
    DRY_RUN = globals().get("DRY_RUN", True)
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", -1)
print("DRY RUN: nothing is written" if DRY_RUN else "WRITING")

# COMMAND ----------

cd = release_csv("SOS24h", "CowDay")
n_ = lambda c: F.col(c).cast("double")
leg_full = (n_("Lying15minWindows") == 96) & (n_("DailyLyingMin15") > 1200)
neck_full = (n_("Eating15minWindows") == 96) & n_("DailyEatingMin15").isNotNull()
impossible = neck_full & (n_("DailyLyingMin15") + n_("DailyEatingMin15") > 1500)
still = n_("DailyLegActivity").isNotNull() & (n_("DailyLegActivity") < 100)
bad = (cd.where(leg_full & (impossible | still))
         .select("HerdIdentifier", "CowID", "EventDay",
                 F.when(impossible, "LyingPlusEatingOverADay").otherwise("SensorDidNotMove").alias("Reason"),
                 # on a moving cow = leg activity of 1,000 or more (a normal day: about 3,400; a down cow: about 950);
                 # below that, or no value, the sensor was not on a moving cow and all its values go
                 (~(n_("DailyLegActivity").isNotNull() & (n_("DailyLegActivity") >= 1000))).alias("_still"),
                 n_("DailyLyingMin15").alias("Lying"), n_("DailyEatingMin15").alias("Eating"), n_("DailyLegActivity").alias("LegActivity"))
         .cache())
n = bad.count()
print(f"Cow-days whose leg sensor was not on the cow: {n:,}")
bad.groupBy("HerdIdentifier", "Reason").agg(F.count("*").alias("CowDays"), F.countDistinct("CowID").alias("Cows"),
                                            F.expr("percentile(LegActivity, 0.5)").alias("MedianLegActivity"),
                                            F.expr("percentile(Eating, 0.5)").alias("MedianEating")).orderBy("HerdIdentifier", "Reason").show(40)
assert n <= 3000, "more cow-days than expected (about 1,000 to 1,900 in December 2026): stop"

# COMMAND ----------

# GoldMaster: every sensor id of those cow-days (CowDay merges a cow's sensor ids of one day)
gm = read_delta(GM_PATH)
TYPES = dict(gm.dtypes)
GM_LEG = [c for c in gm.columns if LEG.search(c)]
keys = (gm.withColumn("CowID", F.coalesce("BestLifeNumberDigits", "AnimalIdentifier").cast("string"))
          .withColumn("_d", F.col("EventDay").cast("string"))
          .join(bad.select("HerdIdentifier", "CowID", F.col("EventDay").alias("_d")), ["HerdIdentifier", "CowID", "_d"])
          .select(*K).distinct().cache())
print(f"GoldMaster rows to clear: {keys.count():,}; leg columns: {GM_LEG}")
sets = {c: (F.lit(0).cast(TYPES[c]) if c in COUNT else F.lit(None).cast(TYPES[c])) for c in GM_LEG}
sets_posture = {c: v for c, v in sets.items() if not ACTIVITY.search(c)}       # the sensor moved: keep its activity
moved = (gm.withColumn("CowID", F.coalesce("BestLifeNumberDigits", "AnimalIdentifier").cast("string"))
           .withColumn("_d", F.col("EventDay").cast("string"))
           .join(bad.where("NOT _still").select("HerdIdentifier", "CowID", F.col("EventDay").alias("_d")), ["HerdIdentifier", "CowID", "_d"])
           .select(*K).distinct().cache())
keys_all = keys.join(moved, K, "left_anti").cache()
print(f"   of these, on a moving cow (posture emptied, leg activity kept): {moved.count():,} GoldMaster rows; "
      f"cow-days: {bad.where('NOT _still').count():,}")
bad.where("NOT _still").groupBy("HerdIdentifier").agg(F.count("*").alias("CowDaysKeepingLegActivity"),
     F.min("LegActivity").alias("MinLegActivity"), F.expr("percentile(LegActivity, 0.5)").alias("MedianLegActivity")).orderBy("HerdIdentifier").show()

targets, keep_activity = {}, set()
for r in bad.select("HerdIdentifier", "CowID", "EventDay", "_still").collect():
    targets.setdefault(r["HerdIdentifier"], set()).add((r["CowID"], r["EventDay"]))
    if not r["_still"]:
        keep_activity.add((r["CowID"], r["EventDay"]))

def patch(path, ks, write, delete=False, must_all=True):
    """CowDay/Cow2h: the leg cells of the matching rows emptied (counts 0); LyingBout: the matching rows removed.
    Every other line is written back exactly."""
    seen, changed, removed = set(), 0, 0
    out = open(path + ".tmp", "w", newline="") if write else None
    with open(path, newline="") as fh:
        header = fh.readline(); hdr = header.rstrip("\n").split(",")
        ci, di = hdr.index("CowID"), hdr.index("EventDay")
        li = [i for i, c in enumerate(hdr) if LEG.search(c)]
        li_posture = [i for i in li if not ACTIVITY.search(hdr[i])]
        if out:
            out.write(header)
        for line in fh:
            f = line.rstrip("\n").split(",")
            if (f[ci], f[di]) in ks:
                seen.add((f[ci], f[di]))
                if delete:
                    removed += 1
                    continue
                for i in (li_posture if (f[ci], f[di]) in keep_activity else li):
                    f[i] = "0" if hdr[i] in COUNT else ""
                nl = ",".join(f) + "\n"; changed += nl != line; line = nl
            if out:
                out.write(line)
    if out:
        out.close()
    if must_all:
        assert seen == ks, f"{path}: {len(seen)} of {len(ks)} cow-days found: stop"
    name = path.replace(G + "/", "")
    if write:
        bak = path.replace(G, f"{G}/_work/LegSensorBackup")
        os.makedirs(os.path.dirname(bak), exist_ok=True)
        shutil.copyfile(path, bak)
        shutil.move(path + ".tmp", path)
    print(f"  {name}: {len(seen):,} of {len(ks):,} cow-days found" + (f", {removed:,} bouts removed" if delete else "")
          + (f", {changed:,} rows changed" if write and not delete else "") + ("" if write else " (checked)"))

for write in ((False,) if DRY_RUN else (False, True)):
    print("Writing:" if write else "Checking (nothing written yet):")
    for farm, ks in sorted(targets.items()):
        patch(f"{G}/SOS24h/{farm}/CowDay.csv", ks, write)
        patch(f"{G}/SOS2h/{farm}/Cow2h.csv", ks, write)
        for ds in ("SOS24h", "SOS2h"):
            if os.path.exists(f"{G}/{ds}/{farm}/LyingBout.csv"):
                patch(f"{G}/{ds}/{farm}/LyingBout.csv", ks, write, delete=True, must_all=False)
    if write:
        gm_clear(keys_all, sets)
        gm_clear(moved, sets_posture)
        print("GoldMaster written.")
print("DRY RUN finished: nothing written." if DRY_RUN else "Done. Restart the cluster, then run 3.7, 3.65 and the final check.")
