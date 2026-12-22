# Databricks notebook source
# MAGIC %md
# MAGIC # 3.695 Values that cannot be right
# MAGIC The rulebooks remove impossible clinical and climate numbers, but dates are only marked and sensor values have no
# MAGIC limits in silver. This notebook empties the values in the release that cannot be right. Emptied = no reading, never 0;
# MAGIC only counts of readings become 0. No row, cow or lactation is removed, and nothing is replaced by a guess.
# MAGIC
# MAGIC 1. **Lactation**: examination, sampling, scoring and expected calving dates that cannot belong to the lactation
# MAGIC    (for example 1900, 2028, or a sample before the calving). The measured values stay; ReferenceRecordCheck names
# MAGIC    each date (DateRemoved...). Where the calving date itself was corrected (CalvingDateDayMonthSwapped), the days in
# MAGIC    milk of a removed sample date were counted from the wrong date and are emptied too.
# MAGIC 2. **Climate**: hours in which the Farm B barn logger was stuck (humidity 0.988%, temperature frozen for days) and
# MAGIC    the last readings of the Farm G barn logger before it failed (rising to 46 degrees). FarmClimateDay and
# MAGIC    FarmClimate2h are recalculated for those days.
# MAGIC 3. **Leg sensor**: stand-ups above 200 a day (mostly 1,440: one every minute), or 0 while two or more lying bouts are
# MAGIC    counted; leg activity above 50,000 (two sensors on Farm G) and leg activity 0 for a whole day; standing and
# MAGIC    walking both 0 all day without a lying reading.
# MAGIC 4. **Lying bouts longer than 24 hours** keep their length only where the 2-hour lying minutes confirm it.
# MAGIC 5. **Neck sensor**: a bout, or a time between bouts, longer than 24 hours is kept only where the days before confirm
# MAGIC    it. A neck sensor that reports 0 eating and 0 ruminating on three or more complete days in a row while the leg
# MAGIC    sensor shows a cow walking about: that sensor was not on the cow. Other days with little eating and ruminating
# MAGIC    are kept: sick and dying cows look like that.
# MAGIC
# MAGIC Kept on purpose: leg activity up to 35,000 (cows walking 6 hours or more), ruminating above 1,000 min, 100 to 200
# MAGIC stand-ups, high BHBA. Changes only the release files; bronze, silver and GoldMaster stay as they are. Run after 3.693,
# MAGIC then restart the cluster and run 3.7 and 3.65. **DryRun = Yes** (the default) prints the changes and writes nothing.

# COMMAND ----------

import csv, datetime as dt, io, math, os, shutil
from collections import Counter, defaultdict
from datetime import date
from pyspark.sql import functions as F

G = globals().get("G_OVERRIDE", "/Volumes/senseofsensors_catalog/gold/gold_volume")
FARMS = sorted(d for d in os.listdir(f"{G}/SOS24h") if d.startswith("Farm_"))
assert len(FARMS) == globals().get("N_FARMS", 8), f"{len(FARMS)} farm folders"
try:
    dbutils.widgets.dropdown("DryRun", "Yes", ["Yes", "No"])
    DRY_RUN = dbutils.widgets.get("DryRun") == "Yes"
except NameError:
    DRY_RUN = globals().get("DRY_RUN", True)
print("DRY RUN: nothing is written" if DRY_RUN else "WRITING")
STAMP = dt.datetime.now().strftime("%Y%m%d_%H%M%S")
DAY = dt.timedelta(days=1)
D = date.fromisoformat
csv_ = lambda ds, n: spark.read.option("header", True).csv(f"{G}/{ds}/*/{n}.csv")
num = lambda c: F.expr(f"try_cast(`{c}` as double)")
fl = lambda v: float(v) if v not in ("", None) else None

def cells(line):
    return next(csv.reader([line]))

def to_line(f):
    b = io.StringIO()
    csv.writer(b, lineterminator="").writerow(f)
    return b.getvalue()

CHANGED = {}                                          # path: (rows, cells) changed
def patch(path, change, write):
    """change(row as dict) returns the new cells of a row, or nothing. Every other line is written back exactly."""
    rows = n = 0
    out = open(path + ".tmp", "w", newline="", encoding="utf-8") if write else None
    with open(path, newline="", encoding="utf-8") as fh:
        head = fh.readline(); hdr = cells(head.rstrip("\r\n").lstrip("\ufeff")); pos = {c: i for i, c in enumerate(hdr)}
        if out:
            out.write(head)
        for line in fh:
            body = line.rstrip("\r\n")
            f = cells(body) if '"' in body else body.split(",")
            assert len(f) == len(hdr), f"{path}: a row with {len(f)} instead of {len(hdr)} fields: stop"
            new = {c: v for c, v in (change(f, pos) or {}).items() if f[pos[c]] != v}
            if new:
                for c, v in new.items():
                    f[pos[c]] = v
                rows += 1; n += len(new)
                line = to_line(f) + line[len(body):]
            if out:
                out.write(line)
    if out:
        out.close()
        if rows:
            bak = path.replace(G, f"{G}/_work/ImpossibleValuesBackup/{STAMP}")
            os.makedirs(os.path.dirname(bak), exist_ok=True)
            shutil.copyfile(path, bak)
            shutil.move(path + ".tmp", path)
        else:
            os.remove(path + ".tmp")
    CHANGED[path.replace(G + "/", "")] = (rows, n)

# COMMAND ----------

# 1. Dates in Lactation
# Days after LactationStart in which the date can belong to its event
WINDOW = {"ExpectedCalvingDate": (-200, 200), "DryStartScoreDate": (-400, 0), "DryEndScoreDate": (-200, 42),
          "CalciumDate": (0, 60), "BHBA1Date": (0, 60), "BHBA2Date": (0, 60),
          "ReproExam4Date": (0, 120), "ReproExam8Date": (0, 200),
          "MPRSamplingDate": (0, 200), "KetosisAttention2MPRDate": (0, 200)}
YEARS = (2014, 2021)                       # for rows without a calving date
DIM = {"CalciumDate": "DimCalcium", "BHBA1Date": "DimBhba1", "BHBA2Date": "DimBhba2"}

def wrong_dates(row):
    start = date.fromisoformat(row["LactationStart"][:10]) if row["LactationStart"] else None
    out = []
    for c, (lo, hi) in WINDOW.items():
        if not row[c]:
            continue
        x = date.fromisoformat(row[c][:10])
        ok = lo <= (x - start).days <= hi if start else YEARS[0] <= x.year <= YEARS[1]
        if not ok:
            out.append((c, (x - start).days if start else None))
    return out


date_count, dim_count = Counter(), 0
def lactation(f, pos):
    row = {c: f[i] for c, i in pos.items()}
    bad = wrong_dates(row)
    if not bad:
        return None
    check = [x for x in row["ReferenceRecordCheck"].split(";") if x]
    new = {}
    for c, k in bad:
        new[c] = ""
        if c in DIM and row[DIM[c]] and "CalvingDateDayMonthSwapped" in check:
            new[DIM[c]] = ""
    new["ReferenceRecordCheck"] = ";".join(check + [f"DateRemoved{c}" for c, _ in bad if f"DateRemoved{c}" not in check])
    return new

for farm in FARMS:
    a, b = (open(f"{G}/{ds}/{farm}/Lactation.csv", "rb").read() for ds in ("SOS24h", "SOS2h"))
    assert a == b, f"{farm}: Lactation.csv differs between SOS24h and SOS2h: stop"
    with open(f"{G}/SOS24h/{farm}/Lactation.csv", newline="", encoding="utf-8") as fh:
        for row in csv.DictReader(fh):
            bad = wrong_dates(row)
            date_count.update(c for c, _ in bad)
            dim_count += sum(1 for c, _ in bad if c in DIM and row[DIM[c]] and "CalvingDateDayMonthSwapped" in row["ReferenceRecordCheck"])
print(f"1. Dates: {sum(date_count.values())} emptied {dict(date_count)}; days-in-milk values emptied with them: {dim_count}")
assert sum(date_count.values()) <= 60, "more dates than expected (35 in December 2026): stop"

# COMMAND ----------

# 2. Barn climate
FAILING = {"Farm_G": [("2017-08-05 13:00:00", "2017-08-05 15:05:00"), ("2017-09-17 06:15:00", "2017-09-17 07:10:00"),
                      ("2018-09-15 19:30:00", "2018-09-15 21:00:00")]}      # the logger climbs to 46 degrees, then stops
INDOOR = ["TempInternalCelsius", "HumidityInternalPct", "THIInternal", "THIInternalStatus"]
def bad_hour(farm, r):
    if not any(r[c] for c in INDOOR):
        return None
    if fl(r["HumidityInternalPct"]) is not None and fl(r["HumidityInternalPct"]) < 5:
        return "logger stuck"
    if any(a <= r["MeasurementDatetimeUTC"][:19] <= b for a, b in FAILING.get(farm, [])):
        return "logger failing"

def status(v):
    return "" if v is None else "SevereHeatStress" if v > 80 else "HeatStress" if v > 72 else "Mild" if v >= 50 else "NoStress"

def day_summary(rs):
    t = [fl(r["THIInternal"]) for r in rs if r["THIInternal"]]
    if not t:
        return {c: None for c in DAYC}
    return dict(zip(DAYC, (max(t), min(t), round(sum(t) / len(t), 2), sum(x > 72 for x in t), sum(x > 80 for x in t),
                           round(sum(x - 72 for x in t if x > 72), 2))))

def bin_summary(rs):
    v = {c: [fl(r[c]) for r in rs if r[c]] for c in INDOOR[:3]}
    m = lambda x: sum(x) / len(x) if x else None
    return dict(zip(BINC, (m(v["THIInternal"]), max(v["THIInternal"], default=None), m(v["TempInternalCelsius"]), m(v["HumidityInternalPct"]))))

DAYC = ["MaxTHIInternal", "MinTHIInternal", "MeanTHIInternal", "HeatStressHoursInternal", "SevereHeatStressHoursInternal",
        "CumulativeHeatLoadInternal"]
BINC = ["MeanTHIInternal", "MaxTHIInternal", "MeanTempInternalCelsius", "MeanHumidityInternalPct"]
near = lambda a, b: (a is None) == (b is None) and (a is None or abs(a - b) <= 0.011)
day_new, bin_new, clim_count = {}, {}, Counter()
for farm in FARMS:
    with open(f"{G}/SOS24h/{farm}/FarmClimateHour.csv", newline="", encoding="utf-8") as fh:
        rows = list(csv.DictReader(fh))
    hit = {}
    for i, r in enumerate(rows):
        why = bad_hour(farm, r)
        if why:
            hit[i] = why; clim_count[(farm, why)] += 1
    if not hit:
        continue
    days = {rows[i]["DateUTC"] for i in hit}
    by_day, by_bin = defaultdict(list), defaultdict(list)
    for i, r in enumerate(rows):
        if r["DateUTC"] in days:
            by_day[r["DateUTC"]].append(i); by_bin[(r["DateUTC"], int(r["HourUTC"]) // 2 * 2)].append(i)
    # the file must first be reproduced from the hourly readings; only then are the new values used
    for name, ds, groups, fn, key in (("FarmClimateDay", "SOS24h", by_day, day_summary, lambda r: r["EventDay"]),
                                      ("FarmClimate2h", "SOS2h", by_bin, bin_summary, lambda r: (r["EventDay"], int(float(r["BinStartHour"]))))):
        with open(f"{G}/{ds}/{farm}/{name}.csv", newline="", encoding="utf-8") as fh:
            have = {key(r): r for r in csv.DictReader(fh)}
        for k, idx in groups.items():
            if not any(i in hit for i in idx):
                continue
            was, now = fn([rows[i] for i in idx]), fn([rows[i] for i in idx if i not in hit])
            assert k in have, f"{name} {farm} {k}: not in the file: stop"
            cur = {c: fl(have[k][c]) for c in was}
            assert all(near(cur[c], was[c]) for c in was) or all(near(cur[c], now[c]) for c in now), \
                f"{name} {farm} {k}: cannot be reproduced from the hourly readings: stop {cur} {was}"
            txt = {c: "" if v is None else str(v) for c, v in now.items()}
            if name == "FarmClimateDay":
                txt["DailyTHIStatusInternal"] = status(now["MaxTHIInternal"])
                day_new[(farm, k)] = txt
            else:
                bin_new[(farm,) + k] = txt
print(f"2. Barn climate readings emptied: { {f'{a} {b}': n for (a, b), n in clim_count.items()} }; "
      f"days recalculated: {len(day_new)}; 2-hour bins: {len(bin_new)}")
assert sum(clim_count.values()) <= 700, "more readings than expected (about 540 in December 2026): stop"

# COMMAND ----------

# 3 to 5. Sensors
LYLEN = ["MeanLyingBoutLength", "MedianLyingBoutLength", "MaxLyingBoutLength", "MinLyingBoutLength", "LyingBoutLowerQuartile", "LyingBoutUpperQuartile"]
GAPS = {"MeanEatingInterBoutLength": "DailyEatingMin15", "MeanRuminatingInterBoutLength": "DailyRuminatingMin15",
        "MeanInactiveInterBoutLength": "DailyInactiveMin15"}
NUMC = ["StandupCount", "NrLyingBouts", "DailyLegActivity", "LegActivitySummary", "DailyLyingMin15", "DailyStandingMin15", "DailyWalkingMin15",
        "LyingSummary", "StandingSummary", "WalkingSummary", "Lying15minWindows", "Eating15minWindows", "DailyEatingMin15",
        "DailyRuminatingMin15", "DailyInactiveMin15", "MeanInactiveBoutLength", *LYLEN, *GAPS]
K = ["HerdIdentifier", "CowID", "EventDay"]
cd = csv_("SOS24h", "CowDay").select(*K, *[num(c).alias(c) for c in NUMC]).cache()
c = F.col
nn0 = lambda x: F.coalesce(c(x), F.lit(0.0))
RULE = {
 "stand-ups above 200": c("StandupCount") > 200,
 "stand-ups 0 while two or more lying bouts are counted": (c("StandupCount") == 0) & (c("NrLyingBouts") >= 2),
 "leg activity above 50,000": F.greatest(nn0("DailyLegActivity"), nn0("LegActivitySummary")) > 50000,
 "leg activity 0 for the whole day (15-minute readings)": nn0("Lying15minWindows").isin(0, 96) & (c("DailyLegActivity") == 0),
 "leg activity 0 for the whole day (device summary)": nn0("Lying15minWindows").isin(0, 96) & (c("LegActivitySummary") == 0),
 "standing and walking 0 all day, no lying reading": c("DailyLyingMin15").isNull() & (nn0("DailyStandingMin15") + nn0("DailyWalkingMin15") == 0)
                                     & F.coalesce("DailyStandingMin15", "DailyWalkingMin15").isNotNull(),
 "device standing and walking 0, no lying value": c("LyingSummary").isNull() & (nn0("StandingSummary") + nn0("WalkingSummary") == 0)
                                     & F.coalesce("StandingSummary", "WalkingSummary").isNotNull(),
}
CELLS = {"stand-ups above 200": ["StandupCount"], "stand-ups 0 while two or more lying bouts are counted": ["StandupCount"],
         "leg activity above 50,000": ["DailyLegActivity", "LegActivitySummary"], "leg activity 0 for the whole day (15-minute readings)": ["DailyLegActivity"],
         "leg activity 0 for the whole day (device summary)": ["LegActivitySummary"],
         "standing and walking 0 all day, no lying reading": ["DailyStandingMin15", "DailyWalkingMin15"],
         "device standing and walking 0, no lying value": ["StandingSummary", "WalkingSummary"]}
edit = defaultdict(set)                                # (farm, cow, day): columns of CowDay to empty
stat = defaultdict(Counter)
def mark(why, r, cols):
    edit[(r["HerdIdentifier"], r["CowID"], r["EventDay"])].update(cols); stat[why][r["HerdIdentifier"]] += 1
no_posture = set()                                     # cow-days whose 2-hour standing and walking zeros go too
for why, cond in RULE.items():
    for r in cd.where(cond).select(*K).collect():
        mark(why, r, CELLS[why])
        if why.startswith("standing and walking 0"):
            no_posture.add((r["HerdIdentifier"], r["CowID"], r["EventDay"]))

q = (cd.where(c("DailyLyingMin15").isNull() & (nn0("DailyStandingMin15") + nn0("DailyWalkingMin15") > 0))
       .groupBy("HerdIdentifier", F.substring("EventDay", 1, 4).alias("Year"))
       .agg(F.count(F.lit(1)).alias("Days"), F.expr("percentile(DailyStandingMin15, 0.5)").alias("MedianStanding"),
            F.expr("percentile(DailyWalkingMin15, 0.5)").alias("MedianWalking"), F.count("LyingSummary").alias("WithDeviceLying"))
       .orderBy("HerdIdentifier", "Year").collect())
print("3. Kept: days with standing or walking but no 15-minute lying (farm, year, days, median standing, median walking, days with the device's own lying total)")
for r in q:
    print("     ", *r)

# earlier days of the same cows, to confirm bouts and gaps longer than 24 hours
long_ = cd.where(" OR ".join(f"{x} > 1440" for x in ["MeanInactiveBoutLength", *GAPS])).select(*K, "MeanInactiveBoutLength", *GAPS).cache()
past = (cd.select("HerdIdentifier", "CowID", c("EventDay").alias("_p"), "Eating15minWindows", *GAPS.values())
          .join(long_.select("HerdIdentifier", "CowID", "EventDay").distinct(), ["HerdIdentifier", "CowID"])
          .where(F.datediff(F.to_date("EventDay"), F.to_date("_p")).between(0, 60))
          .select("HerdIdentifier", "CowID", "_p", "Eating15minWindows", *GAPS.values()).distinct().collect())
P = {(r["HerdIdentifier"], r["CowID"], r["_p"]): r for r in past}
def back(r, i):
    return P.get((r["HerdIdentifier"], r["CowID"], str(D(r["EventDay"]) - i * DAY)))
whole = lambda p: p is not None and p["Eating15minWindows"] == 96
for r in long_.collect():
    L = r["MeanInactiveBoutLength"]
    if L is not None and L > 1440:
        k = math.ceil(L / 1440)
        ok = k <= 60 and all(whole(back(r, i)) for i in range(1, k + 1)) and \
             sum((back(r, i) or {"DailyInactiveMin15": 0})["DailyInactiveMin15"] or 0 for i in range(0, k + 1)) >= L - 60
        if ok:
            stat["kept: inactive bout longer than 24 h, confirmed"][r["HerdIdentifier"]] += 1
        else:
            mark("inactive bout longer than 24 h, not confirmed", r, ["MeanInactiveBoutLength"])
    for g_, m in GAPS.items():
        L = r[g_]
        if L is None or L <= 1440:
            continue
        k = max(1, math.floor(L / 1440) - 1)           # whole days that lie inside the gap
        ok = k <= 60 and all(whole(back(r, i)) for i in range(1, k + 1)) and \
             (L <= 2880 or all((back(r, i)[m] or 0) <= 15 for i in range(1, k + 1)))
        if ok:
            stat[f"kept: {g_} longer than 24 h, confirmed"][r["HerdIdentifier"]] += 1
        else:
            mark(f"{g_} longer than 24 h: missing data, not a gap between bouts", r, [g_])

# a neck sensor that is not on the cow: three or more complete days in a row with 0 eating and 0 ruminating on a walking cow
off = {(r[0], r[1], r[2]) for r in cd.where((c("Eating15minWindows") == 96) & (nn0("DailyEatingMin15") + nn0("DailyRuminatingMin15") == 0)
       & (c("DailyInactiveMin15") >= 1430) & (c("DailyLegActivity") >= 1000)).select(*K).collect()}
neck_off = set()
for k in off:
    i = 0
    while (k[0], k[1], str(D(k[2]) - (i + 1) * DAY)) in off: i += 1
    j = 0
    while (k[0], k[1], str(D(k[2]) + (j + 1) * DAY)) in off: j += 1
    if i + j + 1 >= 3:
        neck_off.add(k); stat["neck sensor not on the cow (all neck values)"][k[0]] += 1
stat["kept: such days on their own or two in a row"].update(k[0] for k in off - neck_off)

# COMMAND ----------

# 4. Lying bouts longer than 24 hours against the 2-hour lying minutes
lb = (csv_("SOS24h", "LyingBout").where(num("BoutLengthMin") > 1440).select("HerdIdentifier", "CowID", "BoutStart", num("BoutLengthMin").alias("L")).collect())
cases = [("bout", r["HerdIdentifier"], r["CowID"], str(r["BoutStart"]), D(str(r["BoutStart"])[:10]), r["L"]) for r in lb]
cases += [("day", r["HerdIdentifier"], r["CowID"], r["EventDay"], D(r["EventDay"]), max(r[x] or 0 for x in LYLEN))
          for r in cd.where(" OR ".join(f"{x} > 1440" for x in LYLEN)).select(*K, *LYLEN).collect()]
span = lambda kind, L: range(0 if kind == "bout" else -(int(min(L, 28800) // 1440) + 1), int(min(L, 28800) // 1440) + 2)
want = sorted({(farm, cow, str(d + j * DAY)) for kind, farm, cow, _, d, L in cases for j in span(kind, L)})
bins = {}
if want:
    w = spark.createDataFrame(want, K)
    bins = {(r[0], r[1], r[2], int(r[3])): (r[4], r[5]) for r in csv_("SOS2h", "Cow2h").join(F.broadcast(w), K)
            .select(*K, num("BinStartHour"), num("LyingMin"), num("PostureReadings15min")).collect()}
bout_edit = set()
for kind, farm, cow, key, d, L in cases:
    run = best = 0
    for j in span(kind, L):
        for h in range(0, 24, 2):
            v = bins.get((farm, cow, str(d + j * DAY), h))
            run = run + 1 if v and v[0] is not None and v[0] >= 105 and (v[1] or 0) >= 7 else 0
            best = max(best, run)
    if best * 120 >= L - 240:
        stat[f"kept: lying {kind} longer than 24 h, confirmed"][farm] += 1
    elif kind == "bout":
        bout_edit.add((farm, cow, key)); stat["lying bout longer than 24 h, not confirmed: length emptied"][farm] += 1
    else:
        edit[(farm, cow, key)].update(LYLEN); stat["daily lying-bout lengths above 24 h, not confirmed"][farm] += 1

print("\n3 to 5. Cow-days (or bouts) per rule and farm")
for why in sorted(stat, key=lambda w: (w.startswith("kept"), w)):
    print(f"  {sum(stat[why].values()):>8,}  {why}  {dict(sorted(stat[why].items()))}")
LIMIT = {"stand-ups above 200": 150, "leg activity above 50,000": 30, "neck sensor not on the cow (all neck values)": 150,
         "lying bout longer than 24 h, not confirmed: length emptied": 300, "daily lying-bout lengths above 24 h, not confirmed": 250}
for why, m in LIMIT.items():
    assert sum(stat[why].values()) <= m, f"{why}: more than expected: stop"
sd = cd.where(c("EventDay").isNotNull()).count()
print(f"  cow-days with at least one value emptied: {len(set(edit) | neck_off):,} of {sd:,}")

# COMMAND ----------

NECK = lambda col: any(x in col for x in ("Eating", "Ruminating", "Inactive"))
def cowday(f, pos):
    k = (f[pos["HerdIdentifier"]], f[pos["CowID"]], f[pos["EventDay"]])
    new = {x: "" for x in edit[k]} if k in edit else {}
    if k in neck_off:
        new.update({x: ("0" if x.endswith("Windows") else "") for x in pos if NECK(x)})
    return new

def cow2h(f, pos):
    k = (f[pos["HerdIdentifier"]], f[pos["CowID"]], f[pos["EventDay"]])
    new = {}
    if k in no_posture:
        new.update({"StandingMin": "", "WalkingMin": ""})
    if k in neck_off:
        new.update({x: "" for x in pos if NECK(x)}); new["ActivityReadings15min"] = "0"
    return new

def bout(f, pos):
    if (f[pos["HerdIdentifier"]], f[pos["CowID"]], f[pos["BoutStart"]]) in bout_edit:
        return {"BoutLengthMin": "", "BoutLengthAsRecorded": ""}

def chour(f, pos):
    if bad_hour(f[pos["HerdIdentifier"]], {x: f[pos[x]] for x in [*INDOOR, "MeasurementDatetimeUTC"]}):
        return {x: "" for x in INDOOR}
cday = lambda f, pos: day_new.get((f[pos["HerdIdentifier"]], f[pos["EventDay"]]))
cbin = lambda f, pos: bin_new.get((f[pos["HerdIdentifier"]], f[pos["EventDay"]], int(float(f[pos["BinStartHour"]]))))

# derived files first and the files the rules are read from last, so that a run that stopped half-way can be repeated
FILES = [("SOS2h", "Cow2h", cow2h), ("SOS2h", "FarmClimate2h", cbin), ("SOS24h", "FarmClimateDay", cday), ("SOS2h", "LyingBout", bout),
         ("SOS24h", "LyingBout", bout), ("SOS2h", "FarmClimateHour", chour), ("SOS24h", "FarmClimateHour", chour),
         ("SOS24h", "CowDay", cowday), ("SOS2h", "Lactation", lactation), ("SOS24h", "Lactation", lactation)]
for ds, name, _ in FILES:
    assert all(os.path.exists(f"{G}/{ds}/{farm}/{name}.csv") for farm in FARMS), f"{ds} {name}: a farm file is missing: stop"
for write in ((False,) if DRY_RUN else (False, True)):
    CHANGED.clear()
    for ds, name, fn in FILES:
        for farm in FARMS:
            patch(f"{G}/{ds}/{farm}/{name}.csv", fn, write)
    print("\nWritten:" if write else "\nChecked, nothing written yet:")
    tot = defaultdict(lambda: [0, 0])
    for p, (r, n) in CHANGED.items():
        x = tot[p.split("/")[0] + " " + p.split("/")[-1]]; x[0] += r; x[1] += n
    for t, (r, n) in tot.items():
        print(f"  {t:28s} rows changed {r:>10,}   cells changed {n:>10,}")
    assert tot["SOS24h CowDay.csv"][0] == len(set(edit) | neck_off), "CowDay: not every cow-day was found: stop"
    assert tot["SOS24h LyingBout.csv"][0] == tot["SOS2h LyingBout.csv"][0] == len(bout_edit), "LyingBout: not every bout was found: stop"
    assert tot["SOS24h Lactation.csv"] == tot["SOS2h Lactation.csv"]
    assert tot["SOS24h FarmClimateHour.csv"] == tot["SOS2h FarmClimateHour.csv"]

if not DRY_RUN and edit:                               # 3.65 leaves these cow-days out of its recalculation from the raw readings
    p = f"{G}/_work/ImpossibleValuesCowDays.csv"
    old = set()
    if os.path.exists(p):
        with open(p, newline="") as fh:
            old = {tuple(r) for r in list(csv.reader(fh))[1:]}
    with open(p, "w", newline="") as fh:
        w = csv.writer(fh); w.writerow(K); w.writerows(sorted(old | set(edit) | neck_off))
print("\nDRY RUN finished: nothing written." if DRY_RUN else "\nDone. Restart the cluster, then run 3.7 and 3.65.")
