# Databricks notebook source
# MAGIC %md
# MAGIC # 3.693 The leg sensor's own daily summaries on the right day
# MAGIC The sensor system stamps its daily lying, standing, walking, leg activity and stand-up values at midnight local time,
# MAGIC which is 22:00 or 23:00 UTC of the evening before. 3.33 takes the UTC date of that stamp, so these five values were
# MAGIC one day too early on every farm and in every year (found in December 2026: they agree with the 15-minute data of the
# MAGIC next day, correlation 0.96 to 0.99, against 0.75 to 0.78 for the same day). The neck sensor's daily values and the
# MAGIC lying-bout summaries are stamped at 00:00 UTC and are right.
# MAGIC
# MAGIC This notebook rebuilds LyingSummary, StandingSummary, WalkingSummary, LegActivitySummary and StandupCount in CowDay
# MAGIC (SOS24h) from the silver readings, with the local date, and with the same rules as before: seconds converted to
# MAGIC minutes (3.33), the chosen value where the device gave two (3.66), nothing longer than the day (3.67), nothing from a
# MAGIC leg sensor that was not on the cow (3.68). It first rebuilds the columns with the old date and stops unless they equal
# MAGIC the released values, which proves the rules are the same. All other columns stay exactly as they are.
# MAGIC
# MAGIC If 3.695 was run before, its changes to CowDay are undone first (from its own backup), because it compared some of
# MAGIC these values with the wrong day; **run 3.695 again afterwards**. GoldMaster keeps the UTC label. Run after 3.69 and
# MAGIC before 3.695. **DryRun = Yes** (the default) writes nothing.

# COMMAND ----------

import csv, datetime as dt, io, os, shutil
from pyspark.sql import functions as F, Window as W

G = globals().get("G_OVERRIDE", "/Volumes/senseofsensors_catalog/gold/gold_volume")
SILVER = "/Volumes/senseofsensors_catalog/silver/silver_volume"
try:
    dbutils.widgets.dropdown("DryRun", "Yes", ["Yes", "No"])
    DRY_RUN = dbutils.widgets.get("DryRun") == "Yes"
except NameError:
    DRY_RUN = globals().get("DRY_RUN", True)
if "read_delta" not in globals():
    def read_delta(p):
        return spark.read.format("delta").load(p)
FARMS = sorted(d for d in os.listdir(f"{G}/SOS24h") if d.startswith("Farm_"))
assert len(FARMS) == globals().get("N_FARMS", 8), f"{len(FARMS)} farm folders"
spark.conf.set("spark.sql.session.timeZone", "UTC")
STAMP = dt.datetime.now().strftime("%Y%m%d_%H%M%S")
print("DRY RUN: nothing is written" if DRY_RUN else "WRITING")
LSW = ["LyingSummary", "StandingSummary", "WalkingSummary"]
COLS = LSW + ["LegActivitySummary", "StandupCount"]
TYPE = {"LyingSummary": "LyingSummary", "StandingSummary": "StandingSummary", "WalkingSummary": "WalkingSummary",
        "LegActivitySummary": "LegActivitySummary", "StandupSummary": "StandupCount"}
K = ["HerdIdentifier", "CowID", "EventDay"]
num = lambda c: F.expr(f"try_cast(`{c}` as double)")

# COMMAND ----------

# The CowDay files to start from: as they were before 3.695, if 3.695 has run
def differs_only_by_emptied(cur, bak):
    """Number of changed rows if cur is bak with some cells emptied (counts set to 0); otherwise None."""
    n = 0
    with open(cur, newline="", encoding="utf-8") as a, open(bak, newline="", encoding="utf-8") as b:
        for x, y in zip(a, b):
            if x != y:
                p, q = next(csv.reader([x.rstrip("\r\n")])), next(csv.reader([y.rstrip("\r\n")]))
                if len(p) != len(q) or any(u != v and u not in ("", "0") for u, v in zip(p, q)):
                    return None
                n += 1
        if a.readline() or b.readline():
            return None
    return n

START = {farm: f"{G}/SOS24h/{farm}/CowDay.csv" for farm in FARMS}
B = f"{G}/_work/ImpossibleValuesBackup"
for s in sorted(os.listdir(B)) if os.path.isdir(B) else []:
    old = {farm: f"{B}/{s}/SOS24h/{farm}/CowDay.csv" for farm in FARMS}
    have = [farm for farm in FARMS if os.path.exists(old[farm])]
    if not have:
        continue
    n = {farm: differs_only_by_emptied(START[farm], old[farm]) for farm in have}
    if all(v is not None for v in n.values()) and sum(n.values()) <= 8000:
        for farm in have:
            START[farm] = old[farm]
        print(f"3.695 has run: its changes to {sum(n.values()):,} cow-days in CowDay are undone first (backup {s})")
        break
else:
    print("CowDay is used as it is (3.695 has not run on it, or this correction was already made)")

base = None
for farm in FARMS:
    x = spark.read.option("header", True).csv(START[farm])
    x = x.select(*K, *[num(c).alias("r_" + c) for c in COLS], num("DailyLegActivity").alias("legact"), num("Lying15minWindows").alias("lw"))
    base = x if base is None else base.unionByName(x)
base = base.cache()
print(f"CowDay rows: {base.count():,}")

# COMMAND ----------

# The five daily values per sensor id and stamp, with the rules of 3.33 and 3.66
gm = (read_delta(f"{G}/GoldMaster")
        .select("HerdIdentifier", F.col("AnimalIdentifier").cast("string").alias("aid"), F.to_date("EventDay").alias("d"),
                F.coalesce("BestLifeNumberDigits", "AnimalIdentifier").cast("string").alias("CowID"),
                (F.coalesce("Lying15minWindows", F.lit(0)) + F.coalesce("Eating15minWindows", F.lit(0))).alias("full"),
                *[F.col(c).cast("double").alias("g_" + c) for c in LSW]).cache())
sd = (read_delta(f"{SILVER}/SensorData").where(F.col("ObservationType").isin(list(TYPE)) & F.col("HerdIdentifier").isin(FARMS))
        .select("HerdIdentifier", F.col("AnimalIdentifier").cast("string").alias("aid"), "EventDate", "ObservationType",
                F.col("ObservationValue").cast("double").alias("v")))
hours = {r[0]: r[1] for r in sd.groupBy(F.date_format("EventDate", "HH:mm")).count().collect()}
print("Stamps (UTC):", hours)
assert set(hours) <= {"22:00", "23:00"}, "a summary that is not stamped at local midnight: stop"
sd = (sd.withColumn("utc", F.to_date("EventDate")).withColumn("d", F.to_date(F.from_utc_timestamp("EventDate", "Europe/Amsterdam"))))
bad = sd.where("d != date_add(utc, 1)").count()
print(f"Stamps whose local date is not the day after the UTC date (expected 0): {bad:,}")
assert bad == 0
per = (sd.groupBy("HerdIdentifier", "aid", "utc").pivot("ObservationType", list(TYPE)).agg(F.min("v").alias("mn"), F.max("v").alias("mx")))
tot = sum(F.col(f"{t}_mx") for t in LSW)
sec = (F.abs(tot - 86400) <= 1800) | (F.greatest(*[F.col(f"{t}_mx") for t in LSW]) > 1500)
per = per.withColumn("sec", F.coalesce(sec, F.lit(False))).join(
    gm.select("HerdIdentifier", "aid", F.col("d").alias("utc"), *["g_" + c for c in LSW]), ["HerdIdentifier", "aid", "utc"], "left")
for t, c in TYPE.items():
    one = F.when(F.col(f"{t}_mn") == F.col(f"{t}_mx"), F.col(f"{t}_mx"))
    if c in LSW:                                       # two different values: the one 3.66 chose is in GoldMaster
        one = F.when(F.col("sec"), one / 60).otherwise(one)
        one = F.when(F.col(f"{t}_mn") != F.col(f"{t}_mx"), F.col("g_" + c)).otherwise(one)
    per = per.withColumn("v_" + c, one)
per = per.select("HerdIdentifier", "aid", "utc", *["v_" + c for c in COLS]).cache()
print(f"Sensor-days with a device summary: {per.count():,}")

# cow-days on which 3.68 emptied the leg sensor: the 2-hour bins still hold posture readings, CowDay does not
bins = (read_delta(f"{G}/_work/Bins2hPerSensorId").groupBy("HerdIdentifier", F.col("AnimalIdentifier").cast("string").alias("aid"), F.to_date("EventDay").alias("d"))
          .agg(F.sum(F.col("PostureReadings15min").cast("double")).alias("p")).where("p > 0"))
off = (bins.join(gm.select("HerdIdentifier", "aid", "d", "CowID"), ["HerdIdentifier", "aid", "d"])
           .groupBy("HerdIdentifier", "CowID", F.col("d").cast("string").alias("EventDay")).agg(F.lit(True).alias("off"))
           .join(base.where("coalesce(lw, 0) = 0").select(*K, "legact"), K)
           .select(*K, "off", F.col("legact").isNotNull().alias("moving")).cache())
n_off = off.count()
print(f"Cow-days whose leg sensor was not on the cow (3.68; 1,591 in December 2026): {n_off:,}")
assert n_off <= globals().get("MAX_OFF", 2200) and n_off >= globals().get("MIN_OFF", 1300), "not the days of 3.68: stop"

def cowdays(shift):
    """The five values per cow-day; shift = days added to the UTC date (0: as released before, 1: the local day)."""
    x = per.withColumn("d", F.date_add("utc", shift)).join(gm.select("HerdIdentifier", "aid", "d", "CowID", "full"), ["HerdIdentifier", "aid", "d"])
    w = (W.partitionBy("HerdIdentifier", "CowID", "d").orderBy(F.col("full").desc(), "aid").rowsBetween(W.unboundedPreceding, W.unboundedFollowing))
    x = (x.select("HerdIdentifier", "CowID", "d", *[F.first("v_" + c, ignorenulls=True).over(w).alias("n_" + c) for c in COLS]).distinct()
           .withColumn("EventDay", F.col("d").cast("string")))
    last = F.expr("next_day(date_sub(make_date(year(d), 10, 31), 7), 'Sun')")          # the 25-hour day and, as in 3.67, the day before
    aut = (F.col("d") == last) | (F.col("d") == F.date_sub(last, 1))
    s = sum(F.coalesce(F.col("n_" + c), F.lit(0.0)) for c in LSW)
    over = (F.greatest(*[F.coalesce(F.col("n_" + c), F.lit(0.0)) for c in LSW]) > F.when(aut, 1500.0).otherwise(1440.0)) | (s > F.when(aut, 1560.0).otherwise(1500.0))
    x = x.withColumn("over", over)
    for c in LSW:
        x = x.withColumn("n_" + c, F.when(~F.col("over"), F.col("n_" + c)))
    x = base.join(x.drop("d"), K, "left").join(off, K, "left")
    for c in COLS:
        gone = F.col("off").isNotNull() & (~F.col("moving") if c == "LegActivitySummary" else F.lit(True))
        x = x.withColumn("n_" + c, F.when(~F.coalesce(gone, F.lit(False)), F.col("n_" + c)))
    return x.cache()

# COMMAND ----------

# Proof of the rules: the released values must come out when the old date is used
def compare(x):
    diff = lambda c: ~((F.col("n_" + c).isNull() & F.col("r_" + c).isNull()) | F.coalesce(F.abs(F.col("n_" + c) - F.col("r_" + c)) < 0.01, F.lit(False)))
    r = x.agg(*[F.sum(diff(c).cast("int")).alias(c) for c in COLS], *[F.count("r_" + c).alias("r" + c) for c in COLS], *[F.count("n_" + c).alias("n" + c) for c in COLS]).first()
    return {c: (r[c] or 0, r["r" + c], r["n" + c]) for c in COLS}
x0, x1 = cowdays(0), cowdays(1)
r0, r1 = compare(x0), compare(x1)
print("\nCells that differ from the CowDay files (files hold / rebuilt)")
print(f"  {'column':20s}{'with the old date':>40s}{'with the local date':>40s}")
for c in COLS:
    print(f"  {c:20s}{f'{r0[c][0]:,} ({r0[c][1]:,} / {r0[c][2]:,})':>40s}{f'{r1[c][0]:,} ({r1[c][1]:,} / {r1[c][2]:,})':>40s}")
part = lambda r: max(v[0] / max(v[1], 1) for v in r.values())
if part(r1) < 0.001:
    print("The files already have the local date: nothing to correct.")
    DONE = True
else:
    DONE = False
    assert part(r0) < globals().get("MAX_DIFF", 0.001), "the rebuilt values are not the released ones (more than 0.1% differ): stop, nothing written"
    print("The rules are the same as before: with the old date the released values come out.")

# Which day fits the 15-minute data?
cd15 = None
for farm in FARMS:
    y = spark.read.option("header", True).csv(START[farm]).select(*K, num("DailyLyingMin15").alias("b_LyingSummary"), num("DailyStandingMin15").alias("b_StandingSummary"),
            num("DailyWalkingMin15").alias("b_WalkingSummary"), num("DailyLegActivity").alias("b_LegActivitySummary"), num("NrLyingBouts").alias("b_StandupCount"), num("Lying15minWindows").alias("_w"))
    cd15 = y if cd15 is None else cd15.unionByName(y)
cd15 = cd15.where("_w = 96").cache()
def fit(x):
    y = x.join(cd15, K)
    r = y.agg(*[F.corr("n_" + c, "b_" + c).alias(c) for c in COLS], *[F.expr(f"percentile_approx(abs(n_{c} - b_{c}), 0.5)").alias("m" + c) for c in COLS]).first()
    return {c: (r[c] or 0, r["m" + c] or 0) for c in COLS}
f0, f1 = fit(x0), fit(x1)
print("\nAgreement with the 15-minute data of the same day, complete days (correlation, median difference; stand-ups against the number of lying bouts)")
for c in COLS:
    print(f"  {c:20s} old date {f0[c][0]:.3f} ({f0[c][1]:,.1f})    local date {f1[c][0]:.3f} ({f1[c][1]:,.1f})")
if not DONE:
    assert all(f1[c][0] > f0[c][0] for c in COLS), "the local date does not fit better: stop"
lost = per.withColumn("d", F.date_add("utc", 1)).join(gm.select("HerdIdentifier", "aid", "d"), ["HerdIdentifier", "aid", "d"], "left_anti").count()
print(f"Sensor-days whose local day has no row for that sensor in the data (the day after its last day; not released): {lost:,}")

# COMMAND ----------

def cells(line):
    return next(csv.reader([line])) if '"' in line else line.split(",")

def to_line(f):
    b = io.StringIO(); csv.writer(b, lineterminator="").writerow(f)
    return b.getvalue()

def write_farm(farm, write):
    new = {(r["CowID"], r["EventDay"]): [r["n_" + c] for c in COLS] for r in
           x1.where((F.col("HerdIdentifier") == farm) & F.coalesce(*[F.col("n_" + c) for c in COLS]).isNotNull()).select("CowID", "EventDay", *["n_" + c for c in COLS]).collect()}
    path = f"{G}/SOS24h/{farm}/CowDay.csv"
    out = open(path + ".tmp", "w", newline="", encoding="utf-8") if write else None
    rows = changed = found = 0
    with open(START[farm], newline="", encoding="utf-8") as fh:
        head = fh.readline(); hdr = cells(head.rstrip("\r\n")); pos = [hdr.index(c) for c in COLS]; ci, di = hdr.index("CowID"), hdr.index("EventDay")
        if out:
            out.write(head)
        for line in fh:
            body = line.rstrip("\r\n"); f = cells(body); rows += 1
            assert len(f) == len(hdr), f"{farm}: a row with {len(f)} fields: stop"
            v = new.get((f[ci], f[di])); found += v is not None
            g = list(f)
            for i, p in enumerate(pos):
                a = None if v is None else v[i]
                if a is None:
                    g[p] = ""
                elif f[p] == "" or abs(float(f[p]) - a) >= 0.01:
                    g[p] = str(float(a))
            if g != f:
                changed += 1; line = to_line(g) + line[len(body):]
            if out:
                out.write(line)
    assert found == len(new), f"{farm}: {found} of {len(new)} cow-days found: stop"
    if out:
        out.close()
        bak = path.replace(G, f"{G}/_work/DeviceSummaryDayBackup/{STAMP}")
        os.makedirs(os.path.dirname(bak), exist_ok=True)
        shutil.copyfile(path, bak)
        shutil.move(path + ".tmp", path)
    print(f"  {farm}: {rows:,} rows, {len(new):,} with a device summary, {changed:,} rows " + ("changed" if write else "to change"))

if not DONE:
    for write in ((False,) if DRY_RUN else (False, True)):
        print("\nWriting:" if write else "\nChecking, nothing written yet:")
        for farm in FARMS:
            write_farm(farm, write)
    if not DRY_RUN:
        p = f"{G}/_work/ImpossibleValuesCowDays.csv"        # 3.695 makes this list again
        if os.path.exists(p):
            shutil.move(p, p.replace(".csv", f"_before_{STAMP}.csv"))
print("\nDRY RUN finished: nothing written." if DRY_RUN else "\nDone. Restart the cluster, then run 3.695 (DryRun = No), restart again, and run 3.7 and 3.65.")
