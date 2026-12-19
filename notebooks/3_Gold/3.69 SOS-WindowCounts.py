# Databricks notebook source
# MAGIC %md
# MAGIC # 3.69 Window counts on two-sensor days
# MAGIC When one cow has two sensor ids on the same day, 3.5 merges them: each value comes from the first sensor (most
# MAGIC complete first) that has one. The window counts (ActivityReadings15min, PostureReadings15min in Cow2h) are 0 rather
# MAGIC than empty on a sensor without readings, so they came from the first sensor while the minutes came from the second.
# MAGIC Result (December 2026): about 320 cow-days on Farms A, B and D with eating or lying minutes but 0 windows, and
# MAGIC some days with a count that is too low.
# MAGIC
# MAGIC This notebook gives every 2-hour bin of a two-sensor day the window count of the sensor whose minutes it carries
# MAGIC (matched on the minute value in the saved 2-hour bins per sensor id), and corrects Eating15minWindows and
# MAGIC Lying15minWindows in CowDay by the same difference. Minutes, GoldMaster (one row per sensor id, already right) and
# MAGIC every other column stay as they are. Run after 3.68; in a full run of the pipeline, after 3.68 and before the
# MAGIC cluster restart (see 3.9).
# MAGIC
# MAGIC **DryRun = Yes** (the default) prints the counts and writes nothing.

# COMMAND ----------

import os, shutil
from pyspark.sql import functions as F

CATALOG = "senseofsensors_catalog"
G = globals().get("G_OVERRIDE", f"/Volumes/{CATALOG}/gold/gold_volume")
GM_PATH = f"{G}/GoldMaster"
BINS_PATH = f"{G}/_work/Bins2hPerSensorId"
PAIRS = {"ActivityReadings15min": ("EatingMin", "Eating15minWindows"),     # bin count: (its minutes, CowDay count)
         "PostureReadings15min": ("LyingMin", "Lying15minWindows")}
TOL = 0.01                                                                   # minutes in the files are rounded
if "read_delta" not in globals():
    def read_delta(p):
        return spark.read.format("delta").load(p)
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

n_ = lambda c: F.col(c).cast("double")
cd = release_csv("SOS24h", "CowDay")
two = (cd.where(F.lower(F.col("TwoSensorIdsSameDay")) == "true")
         .select("HerdIdentifier", "CowID", F.col("EventDay").alias("_d")).distinct().cache())
print(f"Two-sensor cow-days in the release: {two.count():,}")

# the sensor ids of each two-sensor cow-day (GoldMaster after 3.66: one row per sensor id)
gm = read_delta(GM_PATH)
sensors = (gm.select("HerdIdentifier", "AnimalIdentifier", "EventDay",
                     F.coalesce("BestLifeNumberDigits", "AnimalIdentifier").cast("string").alias("CowID"),
                     F.col("EventDay").cast("string").alias("_d"))
             .join(two, ["HerdIdentifier", "CowID", "_d"]))
per = (read_delta(BINS_PATH).join(sensors, ["HerdIdentifier", "AnimalIdentifier", "EventDay"])
         .select("HerdIdentifier", "CowID", "_d", F.col("BinStartHour").cast("int").alias("h"), "AnimalIdentifier",
                 *[F.col(m).cast("double").alias(f"s_{m}") for m, _ in PAIRS.values()],
                 *[F.col(c).cast("double").alias(f"s_{c}") for c in PAIRS]))
c2 = (release_csv("SOS2h", "Cow2h")
        .select("HerdIdentifier", "CowID", F.col("EventDay").alias("_d"), F.col("BinStartHour").cast("int").alias("h"),
                *[n_(m).alias(m) for m, _ in PAIRS.values()], *[n_(c).alias(c) for c in PAIRS])
        .join(two, ["HerdIdentifier", "CowID", "_d"]))
j = c2.join(per, ["HerdIdentifier", "CowID", "_d", "h"], "left")
aggs = []
for c, (m, _) in PAIRS.items():
    hit = F.col(m).isNotNull() & (F.abs(F.col(f"s_{m}") - F.col(m)) < TOL)
    aggs += [F.max(F.when(hit, F.col(f"s_{c}"))).alias(f"new_{c}"), F.min(F.when(hit, F.col(f"s_{c}"))).alias(f"min_{c}"),
             F.first(m, ignorenulls=True).alias(m), F.first(c, ignorenulls=True).alias(c)]
b = j.groupBy("HerdIdentifier", "CowID", "_d", "h").agg(*aggs).cache()

print("2-hour bins of two-sensor days, per count: minutes without a matching sensor (expected 0), "
      "sensors that agree on the minutes but not on the count, and bins whose count changes")
for c, (m, _) in PAIRS.items():
    r = b.agg(F.sum((F.col(m).isNotNull() & F.col(f"new_{c}").isNull()).cast("int")).alias("nomatch"),
              F.sum((F.col(f"new_{c}") != F.col(f"min_{c}")).cast("int")).alias("ambiguous"),
              F.sum((F.col(f"new_{c}") != F.coalesce(F.col(c), F.lit(0))).cast("int")).alias("change"),
              F.max(f"new_{c}").alias("maxnew")).first()
    print(f"  {c:22s} no matching sensor {r['nomatch'] or 0:,}; sensors disagree on the count {r['ambiguous'] or 0:,} "
          f"(the larger is taken); bins changed {r['change'] or 0:,}")
    assert (r["nomatch"] or 0) == 0, f"{c}: minutes that no sensor of the cow-day gave: stop"
    assert (r["maxnew"] or 0) <= 8, f"{c}: more than 8 windows in a 2-hour bin: stop"

chg = (b.where(" OR ".join(f"(new_{c} IS NOT NULL AND new_{c} != coalesce({c}, 0))" for c in PAIRS))
        .select("HerdIdentifier", "CowID", "_d", "h",
                *[F.when(F.col(f"new_{c}").isNotNull(), F.col(f"new_{c}") - F.coalesce(F.col(c), F.lit(0))).otherwise(0).alias(f"d_{c}")
                  for c in PAIRS],
                *[F.col(f"new_{c}") for c in PAIRS]).cache())
day = chg.groupBy("HerdIdentifier", "CowID", "_d").agg(*[F.sum(f"d_{c}").alias(f"d_{c}") for c in PAIRS]).cache()
print(f"Bins changed: {chg.count():,}; cow-days changed: {day.count():,}")
(day.groupBy("HerdIdentifier").agg(F.count("*").alias("CowDays"),
     *[F.sum((F.col(f"d_{c}") != 0).cast("int")).alias(f"{PAIRS[c][1]}Changed") for c in PAIRS],
     *[F.min(f"d_{c}").alias(f"Min_d{PAIRS[c][1]}") for c in PAIRS]).orderBy("HerdIdentifier").show())
assert day.count() <= 2000, "more cow-days than expected (about 600 in December 2026): stop"

# CowDay: old count + difference; must stay within 0..96. Then the days that become complete are checked against
# the 3.68 rule (a leg sensor not on the cow) and the lying + eating limit, so nothing slips past the earlier checks.
cdx = (cd.select("HerdIdentifier", "CowID", F.col("EventDay").alias("_d"), *[n_(PAIRS[c][1]).alias(PAIRS[c][1]) for c in PAIRS],
                 n_("DailyLyingMin15").alias("Lying"), n_("DailyEatingMin15").alias("Eating"), n_("DailyLegActivity").alias("LegActivity"))
         .join(day, ["HerdIdentifier", "CowID", "_d"]))
for c in PAIRS:
    cdx = cdx.withColumn(f"n_{PAIRS[c][1]}", F.coalesce(F.col(PAIRS[c][1]), F.lit(0)) + F.col(f"d_{c}"))
bad = cdx.where(" OR ".join(f"n_{PAIRS[c][1]} < 0 OR n_{PAIRS[c][1]} > 96" for c in PAIRS)).count()
assert bad == 0, f"{bad} cow-days with a window count outside 0 to 96: stop"
full = (F.col("n_Lying15minWindows") == 96) & (F.col("n_Eating15minWindows") == 96)
r = cdx.agg(F.sum(full.cast("int")).alias("full"),
            F.sum((full & (F.col("Lying") + F.col("Eating") > 1500)).cast("int")).alias("over"),
            F.sum(((F.col("n_Lying15minWindows") == 96) & (F.col("Lying") > 1200) & (F.col("LegActivity") < 100)).cast("int")).alias("still")).first()
print(f"Changed cow-days that become complete on both sensors: {r['full'] or 0:,}; of these, lying + eating above 25 h: "
      f"{r['over'] or 0:,}; leg sensor that did not move (3.68 rule): {r['still'] or 0:,}")

# COMMAND ----------

NEW2H = {(x["HerdIdentifier"], x["CowID"], x["_d"], x["h"]): {c: x[f"new_{c}"] for c in PAIRS} for x in chg.collect()}
DAYD = {(x["HerdIdentifier"], x["CowID"], x["_d"]): {PAIRS[c][1]: x[f"d_{c}"] for c in PAIRS} for x in day.collect()}

def fmt(v, like):
    return f"{float(v)}" if "." in like else str(int(round(v)))

def patch(path, farm, two_hour, write):
    """Only the count cells of the listed rows change; every other line is written back exactly."""
    want = {k[1:] for k in (NEW2H if two_hour else DAYD) if k[0] == farm}
    seen, changed = set(), 0
    out = open(path + ".tmp", "w", newline="") if write else None
    with open(path, newline="") as fh:
        header = fh.readline(); hdr = header.rstrip("\n").split(",")
        ci, di = hdr.index("CowID"), hdr.index("EventDay")
        hi = hdr.index("BinStartHour") if two_hour else None
        if out:
            out.write(header)
        for line in fh:
            f = line.rstrip("\n").split(",")
            k = (f[ci], f[di], int(float(f[hi]))) if two_hour else (f[ci], f[di])
            if k in want:
                seen.add(k)
                if two_hour:
                    for c, v in NEW2H[(farm,) + k].items():
                        if v is not None:
                            f[hdr.index(c)] = fmt(v, f[hdr.index(c)])
                else:
                    for c, dv in DAYD[(farm,) + k].items():
                        old = float(f[hdr.index(c)]) if f[hdr.index(c)] else 0.0
                        f[hdr.index(c)] = fmt(old + dv, f[hdr.index(c)])
                nl = ",".join(f) + "\n"; changed += nl != line; line = nl
            if out:
                out.write(line)
    if out:
        out.close()
    assert seen == want, f"{path}: {len(seen)} of {len(want)} rows found: stop"
    if write:
        bak = path.replace(G, f"{G}/_work/WindowCountBackup")
        os.makedirs(os.path.dirname(bak), exist_ok=True)
        shutil.copyfile(path, bak)
        shutil.move(path + ".tmp", path)
    print(f"  {path.replace(G + '/', '')}: {len(seen):,} rows found" + (f", {changed:,} changed" if write else " (checked)"))

farms = sorted({k[0] for k in DAYD})
for write in ((False,) if DRY_RUN else (False, True)):
    print("Writing:" if write else "Checking (nothing written yet):")
    for farm in farms:
        patch(f"{G}/SOS2h/{farm}/Cow2h.csv", farm, True, write)
        patch(f"{G}/SOS24h/{farm}/CowDay.csv", farm, False, write)
print("DRY RUN finished: nothing written." if DRY_RUN else "Done. Restart the cluster, then run 3.7, 3.65 and the final check.")
