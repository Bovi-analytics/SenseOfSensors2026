# Databricks notebook source
# MAGIC %md
# MAGIC # 3.67 Device summaries longer than the day they cover
# MAGIC The leg sensor's daily summaries of lying, standing and walking can add up to more than the day. On the weekend of the
# MAGIC autumn clock change (the last Sunday of October; the device day is labelled the Saturday) the device day has 25 hours,
# MAGIC and totals up to 1,515 min are real (134 cow-days, December 2026). On any other day the limit is 1,440 min for one
# MAGIC value and 1,500 min for the three together (as in 3.66, step 5); on the clock-change weekend 1,500 and 1,560 min.
# MAGIC A cow-day over the limit keeps no device summary: its LyingSummary, StandingSummary and WalkingSummary are left empty
# MAGIC in GoldMaster and in CowDay (SOS24h). Nothing else changes. Run after 3.66; in a full run of the pipeline, after 3.5.
# MAGIC
# MAGIC **DryRun = Yes** (the default) prints the cow-days and writes nothing.

# COMMAND ----------

import os, shutil
from pyspark.sql import functions as F

CATALOG = "senseofsensors_catalog"
G = f"/Volumes/{CATALOG}/gold/gold_volume"
GM_PATH = f"{G}/GoldMaster"
K = ["HerdIdentifier", "AnimalIdentifier", "EventDay"]
L = ["LyingSummary", "StandingSummary", "WalkingSummary"]
if "read_delta" not in globals():       # on Databricks; a test sets these itself
    from delta.tables import DeltaTable
    def read_delta(p):
        return spark.read.format("delta").load(p)
    def gm_clear(keys, types):
        (DeltaTable.forPath(spark, GM_PATH).alias("t")
           .merge(keys.alias("u"), " AND ".join(f"t.{k} = u.{k}" for k in K))
           .whenMatchedUpdate(set={c: F.lit(None).cast(types[c]) for c in L}).execute())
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
d = F.to_date("EventDay")
last_sun = F.expr("next_day(date_sub(make_date(year(to_date(EventDay)), 10, 31), 7), 'Sun')")   # last Sunday of October
autumn = (d == last_sun) | (d == F.date_sub(last_sun, 1))
x = (cd.select("HerdIdentifier", "CowID", "EventDay", *[F.col(c).cast("double").alias(c) for c in L])
       .withColumn("_tot", sum(F.coalesce(F.col(c), F.lit(0.0)) for c in L))
       .withColumn("ClockChangeWeekend", autumn)
       .withColumn("_one", F.when(autumn, 1500.0).otherwise(1440.0))
       .withColumn("_all", F.when(autumn, 1560.0).otherwise(1500.0)))
bad = x.where(" OR ".join(f"{c} > _one" for c in L) + " OR _tot > _all").cache()
n = bad.count()
print(f"Cow-days whose device summaries are longer than the day: {n}")
bad.groupBy("HerdIdentifier", "ClockChangeWeekend").count().orderBy("HerdIdentifier").show()
bad.select("HerdIdentifier", "EventDay", "ClockChangeWeekend", *L, F.round("_tot").alias("Total")).orderBy(F.desc("Total")).show(100, truncate=False)
assert n <= 60, "more cow-days than expected (about 11 in December 2026): stop"
ok = x.where("ClockChangeWeekend AND _tot > 1440").count()
print(f"Clock-change cow-days above 1,440 min that are within 25 hours and kept: {ok}")

# COMMAND ----------

# GoldMaster: every sensor id of those cow-days (CowDay merges a cow's sensor ids of one day)
gm = read_delta(GM_PATH)
TYPES = dict(gm.dtypes)
keys = (gm.withColumn("CowID", F.coalesce("BestLifeNumberDigits", "AnimalIdentifier").cast("string"))
          .withColumn("_d", F.col("EventDay").cast("string"))
          .join(bad.select("HerdIdentifier", "CowID", F.col("EventDay").alias("_d")), ["HerdIdentifier", "CowID", "_d"])
          .select(*K).distinct().cache())
print(f"GoldMaster rows to clear: {keys.count()}")
assert keys.select("HerdIdentifier", "EventDay").count() >= n, "a cow-day not found in GoldMaster: stop"

# CowDay files: the three cells of those rows are emptied; every other line is written back exactly
targets = {}
for r in bad.select("HerdIdentifier", "CowID", "EventDay").collect():
    targets.setdefault(r["HerdIdentifier"], set()).add((r["CowID"], r["EventDay"]))
for write in ((False,) if DRY_RUN else (False, True)):
    print("Writing:" if write else "Checking (nothing written yet):")
    for farm, ks in sorted(targets.items()):
        path = f"{G}/SOS24h/{farm}/CowDay.csv"
        seen, changed = set(), 0
        out = open(path + ".tmp", "w", newline="") if write else None
        with open(path, newline="") as fh:
            header = fh.readline(); hdr = header.rstrip("\n").split(",")
            ci, di, li = hdr.index("CowID"), hdr.index("EventDay"), [hdr.index(c) for c in L]
            if out:
                out.write(header)
            for line in fh:
                f = line.rstrip("\n").split(",")
                if (f[ci], f[di]) in ks:
                    seen.add((f[ci], f[di]))
                    for i in li:
                        f[i] = ""
                    nl = ",".join(f) + "\n"; changed += nl != line; line = nl
                if out:
                    out.write(line)
        if out:
            out.close()
        assert seen == ks, f"{path}: {len(seen)} of {len(ks)} rows found: stop"
        if write:
            bak = path.replace(G, f"{G}/_work/DeviceSummaryBackup")
            os.makedirs(os.path.dirname(bak), exist_ok=True)
            shutil.copyfile(path, bak)
            shutil.move(path + ".tmp", path)
        print(f"  {farm}: {len(seen)} of {len(ks)} cow-days found" + (f", {changed} rows changed" if write else ""))
    if write:
        gm_clear(keys, TYPES)
        print("GoldMaster written.")
print("DRY RUN finished: nothing written." if DRY_RUN else "Done. Restart the cluster, then run the final check.")
