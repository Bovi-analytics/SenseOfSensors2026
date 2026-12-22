# SenseOfSensors data pipeline

**Institutions:** Utrecht University · Cornell University  
**Domain:** Precision dairy farming analytics  
**Data period:** sensor data 2016–2020; milk recording 2015–2018 (re-hosted 2026)  
**Scale:** ~1.2 billion leg- and neck-sensor readings from 8 commercial dairy farms, plus daily milk recording

**Project page:** <https://bovi-analytics.github.io/SenseOfSensors2026/>  
**Data licence:** [CC BY 4.0](LICENSE-DATA) · **Code licence:** [MIT](LICENSE-CODE)

---

## Project overview

SenseOfSensors is a research data pipeline for precision dairy farming. It turns raw farm-management
exports, leg- and neck-sensor readings and milk recording into analysis-ready data, using the medallion architecture
(Bronze → Silver → Gold) on Databricks with Unity Catalog.

The data underpins published research on cow behaviour, heat stress adaptation, ketosis detection,
lameness and reproductive outcomes. Key findings include:

- Cows show heat-stress behavioural changes from as low as THI 56 (well below the previously accepted threshold of 72)
- Reduced eating time in weeks 3–4 before calving is linked to delayed rebreeding
- First-calving cows adapt more dramatically than older cows when entering the milking herd
- Clear links between lameness, lying time and body condition loss

---

## Released datasets

Two datasets are exported from the gold layer, each with one folder per farm (`Farm_A` … `Farm_H`):

| Dataset | Grain | Files per farm |
|---|---|---|
| **SOS24h** | one row per cow per day | `CowDay.csv`, `Lactation.csv`, `FarmClimateDay.csv`, `FarmClimateHour.csv`, `ReproEvent.csv`, `LyingBout.csv`, `ClinicalEvent.csv` |
| **SOS2h** | one row per cow per day per 2-hour bin (12 per day) | `Cow2h.csv`, `Lactation.csv`, `FarmClimate2h.csv`, `FarmClimateHour.csv`, `ReproEvent.csv`, `LyingBout.csv`, `ClinicalEvent.csv` |

A third dataset, **SOSReadings**, with every sensor reading as recorded in silver (one row per reading, about
1.2 billion rows, Parquet, one folder per farm partitioned by `ObservationType`), is planned for a later release.
SOS24h and SOS2h are sums of these readings; all three use the same `CowID` and day boundaries (UTC).

SOS24h also has `MilkDay.csv` for the farms with milk recording: one row per cow per day (days 0–105 of each
lactation) with daily milk yield and, where measured, fat and protein. It links to `CowDay` on `CowID` + `EventDay`.

`ReproEvent.csv` (both datasets) lists every event in the herd calendar for all cows, one row per event:
inseminations, heats, pregnancy checks, calvings, dry-offs, keep-open registrations, the animals' own births and
farm-defined custom events (2012–2020).
Each event carries the lactation it falls in, days since calving, the insemination number within the lactation
and the farm's own lactation number. Events archived by the farm software are kept; those archived within one
day of entry are flagged `RemovedWithin1Day`; the archiving time itself is `ArchivedDateTime`.

`LyingBout.csv` (both datasets) lists every lying bout recorded by the leg sensor, with its start (UTC) and length.
`FarmClimateHour.csv` (both datasets) holds every hourly climate reading (temperature, humidity and THI, outdoors and
indoors where measured), with the logger's local time and the time in UTC.

`Lactation.csv` holds every clinical record of the reference data except identifiers and free text: calving,
blood values with their sampling dates, body condition and locomotion at dry-off, calving and the examinations
around weeks 4 and 8, uterus and ovary findings, farm-alert dates and type codes, and MPR ketosis checks.
The Dutch free-text notes and farm alerts are not released as text (they can contain names). They were read in full and
converted by documented rules (notebook 3.36) into `Note…` columns: yes/no flags for conditions, treatments, calving
details and outcome, and values such as afterbirth expulsion time, calf weight and the clock times of calving signs.
The routine week-1/week-2 metritis and ketosis visit entries are counted separately (`NoteRoutineVisitEntries`) and are
not diagnoses; calf deaths are kept apart from cow deaths. `ClinicalEvent.csv` (both datasets) lists every dated farm
alert with the conditions, treatments and outcome read from it.

Each dataset has a `ReadMe.txt` (notes and build log) and a data dictionary
(`DataDictionarySOS24h.csv`, `DataDictionarySOS2h.csv`). The 15-minute daily totals in SOS24h are the sums
of the 2-hour bins in SOS2h, so the two datasets always agree.

The data files are not stored in this repository. They are released in two places:

## Get the data

| Where | What | Status |
|---|---|---|
| **bovidaeta** (Bovi-Analytics open data format) | SOS24h as `bovidaeta_catalog.senseofsensors_gold_sos24h`; SOS2h as `bovidaeta_catalog.senseofsensors_gold_sos2h` | Published (December 2026); contact Bovi-Analytics for access |
| **Frontiers in Animal Science** (FAIR² Data Article) | SOS24h with a peer-reviewed data article and DOI | In preparation; the DOI is added here on publication |

**Notes on the bovidaeta version**
- Daily farm climate (THI, temperature, humidity, heat-stress hours) is not yet included: the format has no
  farm-level record. It is complete in the SOS24h / SOS2h files and will be added when the format supports it.
- Twin births are two Calving events (one per calf). Stillborn status and calving type are recorded for both
  calves, because the source does not say which calf they refer to.
- Blood calcium and BHBA are LabMeasurement events; health conditions (including those from the farm notes)
  are Diagnosis events. A few farm notes that only repeat another event (for example "calved") are not converted.
- Milk recording exists for 3 farms only (days 0–105 of each lactation, 2015–2018). It is in the SOS24h table only.
- Calvings are converted once per cow per day; the release has 5,945 lactations and bovidaeta 5,941 Calving events.
- Pregnancy checks are converted without their result; the result codes are in ReproEvent.
- Parity is not stored in bovidaeta; it is derived from the recorded calvings and can be lower than the
  recorded parity for cows that calved before the data begin. Use `Parity` in Lactation.csv for the recorded value.
- Body condition and locomotion scores from the start of the dry period become events only when the dry-off
  date is known; all scores are in Lactation.csv.

---

## Privacy and anonymisation

- **Bronze (raw) data is never shared.** It contains the original farm IDs, animal IDs and national life numbers.
- From silver onwards every dataset is anonymised: farm IDs are replaced by `Farm_A` … `Farm_H`, animal and
  life-number identifiers are pseudonymised with a secret key, and free-text fields that can contain
  identifiers are dropped.
- The anonymisation helper and its keys are kept in a private part of the Databricks workspace and are
  **not** part of this repository. The silver cleaning notebooks call it with `%run`; that call only works
  inside the project workspace.
- No passwords, tokens, keys or salts are stored in this repository.

---

## Repository structure

```
notebooks/
├── 1_Bronze/
│   ├── 1.1 SOS-BronzeLayer.py                          Raw ingestion of all source files (read-only afterwards)
│   ├── 1.2 SOS-DataProfile.py                          Profiling reports of the raw data (kept private)
│   └── 1.4 SOS-MilkYieldBronze.py                      Read-only check of the uploaded milk workbook
│
├── 2_Silver/
│   ├── 2.11 SOS-RefDataRulebookSilverLayer.py          ReferenceData rulebook (metadata tables)
│   ├── 2.12 SOS-RefDataCleaningConstraintsSilverLayer.py  ReferenceData cleaning → silver
│   ├── 2.21 SOS-THIDataRulebookSilverLayer.py          THI rulebook
│   ├── 2.22 SOS-THIDataCleaningConstraintSilverLayer.py   THI cleaning → silver
│   ├── 2.31 SOS-SensorDataRulebookSilverLayer.py       SensorData rulebook
│   ├── 2.32 SOS-SensorDataCleaningConstraintSilverLayer.py  SensorData cleaning → silver (~1.2B rows)
│   ├── 2.41 SOS-CalendarDataRulebookSilverLayer.py     CalendarData rulebook
│   ├── 2.42 SOS-CalendarDataSilverLayer.py             CalendarData cleaning → silver
│   ├── 2.5  SOS-RulebookCleaningDownloaded.py          Export all metadata tables to one Excel workbook
│   ├── 2.61 SOS-MilkYieldRulebookSilverLayer.py        MilkYield rulebook
│   └── 2.62 SOS-MilkYieldSilverLayer.py                MilkYield cleaning → silver (farm matched by life numbers)
│
├── 3_Gold/
│   ├── 3.1  SOS-GoldLayerInitialAnalysis.py            Checks across the silver datasets
│   ├── 3.21 SOS-GoldLayer1LactationWindow.ipynb        Gold 1: LactationWindows (all non-identifying reference columns)
│   ├── 3.22 SOS-GoldLayer2AnimalIdentityBridge.py      Gold 2: AnimalIdentityBridge
│   ├── 3.33 SOS-GoldLayer3DailyBehaviorSummary.ipynb   Gold 3: DailyBehaviourSummary
│   ├── 3.34 SOS-GoldLayer4DailyAnimalIdentity.ipynb       Gold 4: DailyAnimalIdentity
│   ├── 3.35 SOS-GoldLayer5DailyTHISummary.ipynb          Gold 5: DailyTHISummary
│   ├── 3.36 SOS-GoldLayer6ClinicalFlags.ipynb          Gold 6: ClinicalFlags
│   ├── 3.37 SOS-GoldLayer7ReproductiveTimeline.ipynb   Gold 7: ReproductiveTimeline
│   ├── 3.38 SOS-GoldLayer8GoldMaster.ipynb             Gold 8: GoldMaster
│   ├── 3.39 SOS-GoldLayer9Migration.ipynb               Copy gold tables to the gold volume
│   ├── 3.40 SOS-GoldLayer10DailyMilkYield.py           Gold 10: DailyMilkYield
│   ├── 3.41 SOS-GoldLayer9Validation1.py               Replicates published findings as a validation
│   ├── 3.5  SOS-GoldExportDatasets.ipynb               Builds the released SOS24h and SOS2h datasets
│   ├── 3.6  SOS-GoldExportMilk.py                      Adds MilkDay files to SOS24h (no full rebuild)
│   ├── 3.61 SOS-GoldExportClimateHour.ipynb            Adds FarmClimateHour files to SOS24h and SOS2h
│   ├── 3.62 SOS-GoldExportLyingBouts.ipynb             Adds LyingBout files to SOS24h and SOS2h
│   ├── 3.63 SOS-GoldExportClinicalEvents.ipynb         Adds ClinicalEvent files to SOS24h and SOS2h
│   ├── 3.64 SOS-GoldExportReproEvents.ipynb            Adds ReproEvent files to SOS24h and SOS2h
│   ├── 3.65 SOS-PlausibilityChecks.ipynb               Plausibility, completeness and pre-push checks on the release
│   ├── 3.7  SOS-GoldReleaseDocs.ipynb                  Licence, known limitations and data dictionary descriptions
│   ├── 3.8  SOS-GoldExportReadings.ipynb               Builds SOSReadings: every sensor reading (several hours)
│   └── 3.9  SOS-RunReleaseChain.py                     Runs 3.36 to 3.65 in order after 3.21, stops at the first error
│
└── 4_Report/
    ├── 4.1 SOS-HerdPortraits.ipynb                     Herd portraits, one per farm
    ├── 4.2 SOS-CowPortraits.ipynb                      Cow portraits, one cow per farm
    └── 4.3 SOS-HTMLFinalReport.ipynb                   Builds the project page (writes docs/index.html)

docs/          GitHub Pages site (project report + links to data and code)
LICENSE-CODE   MIT licence for the code
LICENSE-DATA   CC BY 4.0 licence for the data
CITATION.cff   How to cite (GitHub "Cite this repository")
```

The notebooks are Databricks notebooks (`.ipynb`, or `.py` source files in which Databricks shows the cells). Import them
into a Databricks workspace, or open them as plain Python to read them.

---

## Architecture

### Storage

| Layer | Location | Format |
|---|---|---|
| Bronze | `/Volumes/senseofsensors_catalog/bronze/bronze_volume/` | Parquet (ReferenceData, SensorData), CSV (THI, CalendarData) |
| Silver | `/Volumes/senseofsensors_catalog/silver/silver_volume/` | Delta (SensorData, THI, ReferenceData) |
| Silver metadata | `senseofsensors_catalog.silver.*` | Managed Delta tables |
| Gold | `/Volumes/senseofsensors_catalog/gold/gold_volume/` | Delta tables; `SOS24h/` and `SOS2h/` exports (CSV) |

### Medallion layers

**Bronze**: Raw data, read-only. Never modified. Always available as the source of truth.

**Silver**: Cleaned, standardised, typed and anonymised. Every row is kept where possible; problems become
warnings in a `Warnings` array column, and rows are dropped only when clearly corrupt (e.g. dates before 2000).
No data is silently discarded.

**Gold**: Analysis-ready joins, aggregations and derived research variables, saved as Delta tables and
exported as the SOS24h and SOS2h datasets.

---

## Source datasets

### 1. ReferenceData

Clinical and management data collected at calving for each cow-lactation record.

| Property | Value |
|---|---|
| Source format | Parquet (1 file, 63 positionally-named columns) |
| Bronze rows | ~1,669 |
| Silver rows | ~1,640 (ghost rows removed) |
| Dedup key | HerdIdentifier + AnimalIdentifier + LifeNumber |

**Column groups:** Identity, DryPeriod, Calving, Calcium, Ketosis (BHBA), ReproWeek4, ReproWeek8, Attention (1–4), MPR

**Key cleaning decisions:**
- `CalvingDurationHr`: decimal hours; values with clock-time patterns above 6 h flagged `SuspectedClockTime` but kept
- `BcsStartDryPeriod`: values above 5 capped at 5.0 (farm scale is 1–5)
- `CycleWeek8`: free-text pregnancy phrases moved to `ClinicalObservationsOverflow`; numeric part kept
- `IndividualAttention1–4`: free text; converted in gold by the rules of 3.36 (flags per lactation, dated events)
- Non-numeric values in typed columns are moved to `ClinicalObservationsOverflow` as `"SourceColumn:value; …"`

### 2. TemperatureHumidityIndex (THI)

Hourly indoor and outdoor temperature, humidity and THI for each farm.

| Property | Value |
|---|---|
| Source format | CSV (semicolon-delimited, decimal comma) |
| Bronze rows | 345,869 |
| Dedup key | HerdIdentifier + MeasurementDatetime |

Derived in silver: `MeasurementDate`, `MeasurementHour`, `THIExternalStatus`, `THIInternalStatus`
(NoStress < 50 · Mild 50–72 · HeatStress 72–80 · SevereHeatStress > 80).

**THI formula (Ravagnolo):** `THI = (1.8×T + 32) − (0.55 − 0.0055×RH) × (1.8×T − 26)`

**Coverage:** 2017-01-01 to 2020-11-03 for all 8 farms. Internal columns are null for external-only farms (~52% of rows).

### 3. SensorData

Leg- and neck-sensor readings for all animals on all farms (each cow wore one of each).

| Property | Value |
|---|---|
| Source format | Parquet (23 sub-folders, one per ObservationType) |
| Bronze rows | 1,214,421,979 |
| Silver rows | 1,204,964,611 |
| Partition | By `ObservationType` (35 partitions) |
| Dedup key | HerdIdentifier + AnimalIdentifier + EventDate + ObservationType + ObservationValue |

Time-budget measurements (eating, ruminating, inactive, lying, standing, walking) at 15-minute, 2-hour and
daily resolution, plus bout statistics and leg-activity counts. `ObservationType` names are normalised to
PascalCase; `AttributeMap` keys are normalised to PascalCase and kept as a map in silver.

### 4. CalendarData

Farm management events from the herd management system: calving, dry-off, insemination, heat, pregnancy checks.

| Property | Value |
|---|---|
| Source format | CSV (two overlapping batches) |
| Bronze rows | 85,578 (before dedup across batches) |
| Silver rows | 48,814 |
| Dedup key | HerdIdentifier + AnimalIdentifier + EventDate + ObservationType |

Dates before 2000 are dropped as corrupt; `DryoffEvent` dates replace estimated lactation ends in Gold 1.
**Coverage:** 2012–2020 across all 8 farms.

### 5. MilkYield

Daily milk recording from the farms' milking systems: one workbook with one sheet per farm.

| Property | Value |
|---|---|
| Source format | Excel workbook (one sheet per farm), uploaded unchanged to `bronze_volume/MilkYield/` |
| Bronze rows | ~126,000 (3 farms) |
| Coverage | 2015–2018; days 0–105 of each lactation |
| Columns | cow number, life number, lactation number, calving date, previous dry-off date, date, days in milk, daily milk (kg), fat %, protein % |

**Key cleaning decisions:**
- Sheet names are farm names and are never stored. Each sheet is matched to a farm by the share of its cows' (hashed)
  life numbers found on that farm in the other datasets; the notebook stops if the match is weak or ambiguous.
- Some cow-days are stored twice with near-identical yields. These are repeated records, not two milkings (their mean
  matches the neighbouring days, their sum does not): flagged in silver, averaged in gold.
- 0 kg milk is kept in silver with a warning and treated as missing in gold; fat/protein of 0 % means not measured.
- `Dry off date` always falls before the calving date, so it is the dry-off ending the previous lactation
  (`PreviousDryOffDate`, with `DryPeriodDays`).

---

## Shared metadata tables (rules as data)

Five Delta tables in `senseofsensors_catalog.silver` declare the cleaning logic, so it can be audited and
changed without touching pipeline code. Each has a `Dataset` column.

| Table | Purpose |
|---|---|
| `Rulebook` | One row per column: source name, target name, type, range, strategy |
| `CleaningConstraints` | Cross-field checks, dedup keys, blank tokens, date formats |
| `CodeMappings` | Code → English label (e.g. CalvingType 1 = Normal) |
| `TranslationGlossary` | Farm-note term → English translation + condition-flag column |
| `UnitConversionLookup` | Unit conversions (mmol/L ↔ mg/dL) |

---

## Gold tables

| Gold | Table | Grain | Purpose |
|---|---|---|---|
| 1 | LactationWindows | cow-lactation | Lactation start/end (actual dry-off dates where available), clinical and composite flags |
| 2 | AnimalIdentityBridge | sensor animal | Links sensor animals to ReferenceData; resolves life-number formats |
| 3 | DailyBehaviourSummary | animal-day | 1.2B sensor rows pivoted to daily time budgets; 3-SD outlier filter (lying bouts and leg activity exempt); lying bouts counted per day; days > 1440 min nulled; eating, ruminating and inactive bouts per day |
| 4 | DailyAnimalIdentity | animal-day | Handles reused cow numbers and sensors moved between cows; where one cow is under two cow numbers on a day (SharedLifeNumberDay) the export merges the rows; two different animals with one life number are resolved by the sensor's own reading |
| 5 | DailyTHISummary | farm-day | Daily THI range, heat-stress hours and cumulative heat load |
| 6 | ClinicalFlags | cow-lactation | Flags and values from the farm notes and alerts (rules in 3.36); also ClinicalEvents (one row per alert) |
| 7 | ReproductiveTimeline | cow-lactation | Insemination, heat, pregnancy check, dry-off; next calving (first calving > 250 days after the lactation start); days open (last insemination before the next calving, gestation 255–300 days) |
| 8 | GoldMaster | animal-day | All of the above joined with left joins; ~2.5M rows, 170 columns |
| 10 | DailyMilkYield | cow-day | Daily milk, fat and protein; repeated records averaged; linked to GoldMaster by life number |

**LactationPhase values:** PreCalving (< 0 DIM), EarlyTransition (0–21), EarlyLactation (22–60),
MidLactation (61–150), LateLactation (151–305), Extended (> 305).

---

## Running order

```
1.1  Bronze ingestion
2.11 → 2.12   ReferenceData rulebook, then cleaning
2.21 → 2.22   THI rulebook, then cleaning
2.31 → 2.32   SensorData rulebook, then cleaning (heavy)
2.41 → 2.42   CalendarData rulebook, then cleaning
2.5           Metadata export to Excel (any time after the rulebooks)
1.4 → 2.61 → 2.62   MilkYield check, rulebook, cleaning (after ReferenceData silver)
3.34 cells 1–2  Sensor identity evidence from silver SensorData (once, several hours; 3.21 reads it)
3.21, 3.22    Gold 1 and 2 (needed by the later gold tables)
3.33 – 3.37   Gold 3–7 (3.33 is heavy, several hours; 3.36 after 3.21; 3.34 in full after 3.21 and 3.33,
              reusing the saved sensor evidence unless RebuildEvidence = Yes)
3.39          Copy gold tables to the gold volume (before 3.38, which reads them from the volume)
3.38          Gold 8: GoldMaster
3.41          Validation against published findings
3.40          Gold 10: DailyMilkYield (after GoldMaster; re-run after every 3.38)
3.5           Export SOS24h and SOS2h
3.6           Add MilkDay files to SOS24h (re-run after every 3.5)
3.61, 3.62    Add FarmClimateHour and LyingBout files (after 3.5)
3.63          Add ClinicalEvent files (after 3.5)
3.64          Add ReproEvent files to SOS24h and SOS2h (after 3.6)
3.66          Corrections to GoldMaster and the release files (after 3.64; DryRun = Yes first)
3.67          Device summaries longer than the day left empty (after 3.66)
3.68          Leg values left empty on days the leg sensor was not on the cow (after 3.67)
3.69          Window counts on two-sensor days taken from the sensor that gave the minutes (after 3.68)
3.693         The leg sensor's own daily summaries on the farm's local day (after 3.69; DryRun = Yes first)
3.695         Values that cannot be right left empty (after 3.693; DryRun = Yes first); then restart
              the cluster and run 3.40, 3.6, 3.63 and 3.64 again
3.7           Release documentation: licence, known limitations, data dictionary (after every export)
3.65          Plausibility, completeness and pre-push checks (after 3.7, which completes the data dictionary)
3.8           SOSReadings, every sensor reading (planned for a later release; several hours; after 3.65)
3.9           Part A runs 3.36, 3.34, 3.37, 3.39, 3.38, 3.40, 3.5, 3.6, 3.61 to 3.64, 3.66 to 3.695; after a
              cluster restart Part B runs 3.40, 3.6, 3.63, 3.64, 3.7 and 3.65 (after 3.33 and 3.21; the 3.33
              repair cell recalculates only the device's daily values)
4.1, 4.2      Herd and cow portraits
4.3           Project page (docs/index.html)
```

---

## Conventions

- **Naming:** PascalCase for all column, folder and metadata names; units in names where useful
  (`TempExternalCelsius`, `DailyEatingMin15`); acronyms in capitals (`MPR`, `DIM`, `BHBA`, `THI`).
- **Dates:** date-only values use Spark `date`, date-times use `timestamp`; silver writes `yyyy-MM-dd`.
- **Warnings:** every silver row has `Warnings: array<string>` and `WarningCount: int`, formatted
  `WarningType:ColumnName (action taken)`.
- **Nulls:** null means no data; never zero unless the cow genuinely had zero activity.
- **Bronze is read-only.** No notebook writes to the bronze volume.

---

## Data quality notes

- **THI coverage gap:** THI starts 2017-01-01; sensor data starts 2016-01-01, so 2016 sensor days have no THI.
- **Sensor reassignment:** when a cow leaves the herd her leg sensor is given to another cow. Dry-off dates
  bound the lactations; sensor-only animals (no ReferenceData) are kept and flagged `HasRefData = false`.
- **Animal identity:** 31.7% of sensor animals (1,629 of 5,143) have no ReferenceData record; they were in the
  herd during the sensor period but outside the clinical study cohort (2016–2018 calvings).
- **Placeholder animal:** one farm uses a placeholder animal record with parity 9999; it is kept with a null
  life number and excluded from animal-level analysis.
- **Daily device values:** about 0.1–0.2% of cow-days have two different values of the same daily device summary
  at the same time; these days are left empty. Until v1.1 these columns were wrongly almost empty (the value of another
  observation type was taken); v1.1 corrects this.
- **Split 2-hour neck records:** on many farm-days in 2016–2019 (farms B–H) each 2-hour neck window is stored as two
  records with the same time that together make up the window; the daily 2-hour totals equal the 15-minute totals.
- **Climate:** outdoor climate comes from a nearby weather station; Farms A and E, and Farms B and H, share a station
  (97% identical daily values). From mid-2017 the indoor logger adds a temperature-only row every half hour, so a day
  has up to 48 climate rows (up to 96 on Farms F and G from June to September 2017); THI is available once per hour, so heat-stress hours are not double-counted.
- **Foreign-registered cow:** one animal has a different country prefix in its life number than all other
  cows and does not match the ReferenceData entries.

---
## Version history

**v1.1 (19 December 2026)**
- Lying bouts: now the number of bouts per day (previously the first recorded value of the day).
- Leg activity and lying bouts are exempt from the 3-SD outlier filter, which had removed real high values.
- Calving interval: the next calving is the first calving more than 250 days after the lactation start, with no
  upper limit (previously limited to 60 days after the recorded lactation end).
- Days open: the last insemination before the next calving, kept only when the implied gestation is 255–300 days.
- Neck-sensor days on which the system sent only zeros (55,933 cow-days, four farms, 2019–2020) are now empty.
- New file ReproEvent with every event of the herd calendar for all cows, including births, custom events and
  the archiving time.
- New files LyingBout (every lying bout) and FarmClimateHour (every hourly climate reading).
- Farm notes and alerts: read in full and converted by new rules. In v1.0 the flags came from a 94-term
  list: the routine week-1/2 metritis and ketosis visit entries were counted as metritis (505 lactations; now only
  metritis that was found, graded or treated counts) and ketosis, dead calves as dead cows, and spelling variants, medicines and calving
  details were missed. New columns cover treatments, calving details, calf sex, weight and presentation, afterbirth
  expulsion time and calving-sign times; new file ClinicalEvent holds every dated alert.
- Lactations are now built per cow by life number. Farms gave the number of a cow that left to a new heifer
  (80 cow numbers, 166 lactations); the old rule ended a lactation at the next calving under the same cow number,
  which could be another cow's, and matched dry-offs and herd-calendar events the same way (3.21, 3.36, 3.37).
- Where the reference data gave a calving another life number than the herd-calendar calving (within 3 days), or
  none, and the sensors on that cow number confirm the herd-calendar one, the herd-calendar life number is used
  (ReferenceRecordCheck LifeNumberFromHerdCalendar); where that herd-calendar calving has no life number, the one
  life number the sensors on that cow number report around the calving is used (LifeNumberFromSensors). Without
  that confirmation the reference value stays and is flagged (LifeNumberDiffersFromHerdCalendar), as it is when the
  new life number belongs to another cohort calving less than 250 days away. These cows had lost their dry-off,
  inseminations and sensor days.
- One cow-day is one row with all of its data. On about 30,000 days one cow was under two cow numbers, mostly with
  her data split between them (leg sensor under one, neck sensor under the other; Farms D and G most). Until now the
  export kept the more complete row and lost the other sensor's values; the rows are now merged, each value from
  the row that has it, also in the 2-hour bins (3.5). Where the two rows held different rumination or lying
  minutes they were two animals: a direct sensor reading of the life number decides, otherwise neither keeps it (3.34).
  LyingBout now takes the bouts of such a day from the same sensor id as CowDay.LyingBouts (3.62), and SOSReadings
  keeps the readings of both ids, flagging the less complete one (FromSecondSensorId, 3.8); both had left out the
  second id.
- The device's daily values (daily totals, lying, standing and walking summaries, bout summaries) are no longer cut by
  gold's 3-standard-deviation filter. It removed real values that cluster around calving (low rumination, many eating
  and lying bouts; 3 to 9 times more often in the 10 days around calving than otherwise). Lying, standing and walking
  recorded in seconds (about 8,000 cow-days, mostly August 2016 to February 2017 on six farms; the three add up to
  86,400 instead of 1,440, or one exceeds 1,500) are converted to minutes; the filter had removed most of them (3.33).
- Cow2h 2-hour sensor bins hold the record that starts at the bin's start, the larger copy when it is stored twice.
  Checked against the 15-minute totals of the same 2 hours: right in 100% of complete bins; adding the copies (the old
  rule) gave bins above 120 min (3.5).
- CowDay's three 2-hour daily totals (DailyEatingMin2hr and the others) and Eating2hrWindows are now taken from the
  SOS2h bins with every reading, as the 15-minute totals already were. Gold's 3-standard-deviation filter had left out
  normal 2-hour values above about 100 min, so CowDay and Cow2h disagreed on 6.6% of days (3.5).
- JoinMethod values are in PascalCase and every value is explained in the data dictionary (3.34, 3.5).
- The released ReadMe files have a section on known limitations of the data (3.7).
- ReproEvent keeps every calendar record but flags the same event entered twice on one day (SameDayDuplicate) and
  numbers inseminations by the rules of the Lactation file: same-day duplicates, inseminations after the lactation's
  end, before 21 days after calving and repeats within 3 days are not counted (InseminationNotCounted). The cow is found by "Life number", else
  "Lifenumber2", as in 3.37; events with neither (mostly Farms F and H) are given the cow that had the cow number on
  that day: the cohort lactation of that cow number (as in 3.37), else the sensor identity (3.64).
- One cohort calving date had day and month the wrong way round (3 January read for 1 March 2017; herd calendar,
  dry-off, last insemination and sensors all give 1 March). Such dates are corrected when the herd calendar has the
  calving on the swapped date only (ReferenceRecordCheck CalvingDateDayMonthSwapped, 3.21).
- A cow's identity ends when she leaves: after a recorded death, cull, euthanasia or sale (farm alerts) the sensor
  system kept writing zero-value records under her cow number and life number until April 2019, and some days held
  another animal's data. Those days keep their values but no longer carry her identity (JoinMethod AfterRecordedExit;
  the identity runs on while her own data continues after the alert date). Herd-calendar lactations end at their
  first dry-off; taking the latest joined two lactations where a calving is missing from the calendar (3.38).
- Reproduction: duplicate herd-calendar rows (same cow, event and date) are counted once, inseminations before
  21 days in milk (5, recording errors) are left out, and repeat inseminations within 3 days count as one service (3.37).
- Cows enrolled in the dry period without a calving date in the reference data are kept: the dry-period values
  are added to the same calving where it was recorded twice, the calving is taken from the herd calendar where
  it is there, and cows that did not calve in the study (left the herd, died, aborted) are in the Lactation file
  without a LactationStart. Every cohort lactation is in the Lactation file, also without sensor data.
- Farm-alert dates and types are empty where the alert has no text (alert 4 on three farms held only 0/1 with
  impossible dates).
- Lactation: all reference columns except identifiers and free text (week 4 and week 8 examinations, sampling and
  scoring dates, calving time, farm-alert dates and types, MPR ketosis checks), 34 columns more.
- CowDay: eating, ruminating and inactive bouts per day (number, mean length, mean time between bouts).
- SOSReadings, with every sensor reading, is prepared for a later release (3.8).
- Device daily summary columns (lying-bout lengths, stand-ups, daily summaries) were almost empty in v1.0
  because of an error in how the daily value was picked; they are now filled.
- bovidaeta: duplicate calving events removed (one calving per cow per day).
- Herd-calendar calvings and dry-offs recorded without a life number (about 200 calvings, mostly Farms F and H) now
  start and end lactations: the cow is the one that had the cow number on that day, as in ReproEvent. Before, these
  calvings were in ReproEvent but their lactations were missing, and the cows' sensor days had no DIM (3.38).
- Of two herd-calendar calvings of one cow less than 250 days apart, each is compared with the last calving kept, not
  with a record that was itself left out (which had pushed out real calvings), and the later one is kept when the cow
  was dried off between them (3.38).
- Days before an animal's birth recorded in the herd calendar carry no life number (JoinMethod BeforeRecordedBirth);
  nearly all were empty placeholder days; 357 days on 5 animals held another animal's data (3.38).
- ReproEvent reads the Lactation and CowDay files as text and checks that it reads every row; reading them with
  guessed column types had linked the events of three corrected cows to their old lactations (3.64).
- Identities given by a rule were checked against the milk records and the clinical-cohort data (3.66). Where a milk
  record on the cow number that day names another cow, where that cow was milked on the number before and after
  (within 90 days), or, for days a rule gave to the next cow before her first calving, where the clinical-cohort data
  has another cow lactating on that number, the day goes to that cow with her lactation (JoinMethod MilkRecord,
  MilkRecordsBeforeAndAfter, ReferenceData; 20,104 cow-days). Milk records agree with the clinical-cohort data on
  1,167 of 1,186 such days. About 55,000 next-cow days have no record either way and keep the rule's cow.
- Animals younger than 240 days wear no sensor: days a rule gave them carry no life number (BeforeSensorAge, 2,143
  days). A lactation that starts before the animal is 540 days old is not hers (LactationBeforeCalvingAge; 2
  lactations removed). Their days, and every herd-calendar calving without a known cow, carry a lactation under the
  cow number (LactationSource HerdCalendarCowNumber; 9,190 cow-days, 61 lactations) (3.66).
- A dry-off fewer than 100 days after calving no longer ends a lactation (387 cow-days). A herd-calendar calving 100
  to 250 days before a cohort calving of the same cow starts a lactation only with a calving in the rumination data;
  none of the six has one (3.66).
- Lying, standing or walking recorded twice with different values on one cow-day (2,917 cow-days, previously empty):
  the value that makes the three a full day, otherwise the one closest to the cow's own days before and after,
  otherwise the larger; never more than a day. 11 cow-days whose three summaries add up to more than the day (up to
  1,832 min) are left empty; on the autumn clock-change weekend the device day has 25 hours and is kept (3.66, 3.67).
- Leg sensor not on the cow: on complete days where lying and eating add up to more than 25 hours (a cow eats
  standing), or lying exceeds 20 hours with leg activity below 100 (a sensor that did not move), the leg values are
  left empty, the leg window counts set to 0 and the lying bouts removed; where the sensor was on a moving cow (leg
  activity 1,000 or more; 105 cow-days), the posture contradicted the activity and the eating time and is emptied, and the
  leg activity is kept. Long lying by sick or down cows, whose leg sensor still
  moves, is kept (3.68: 1,591 cow-days).
- On 149 cow-days lying (leg sensor) and eating (neck sensor) together exceed the day by 1 to 3 hours: one of the
  two sensors over-read. Both values are released as recorded (select with DailyLyingMin15 + DailyEatingMin15 > 1,500).
- On days when one cow had two sensor ids, 3.5 took the window counts from the first sensor and the minutes from the
  second where the first had no reading, so 320 cow-days on Farms A, B and D had eating or lying minutes but 0 windows. 3.69 gives each
  2-hour bin the count of the sensor whose minutes it carries, and corrects Eating15minWindows and Lying15minWindows
  in CowDay by the same difference. DuplicateReadings15min on these days still counts the first sensor only.
- The reference data rulebook marks wrong dates but keeps them. 3.695 empties 35 examination, sampling and scoring dates in
  Lactation that cannot be right (for example the year 1900 or 2028, or a blood sample dated before the calving). The
  measured values are kept and ReferenceRecordCheck names each date (DateRemoved...). No date is corrected to a guess.
  End-of-dry-period scores dated 8 to 36 days after the calving (42 lactations) are kept, as are farm alert dates
  before the calving, which belong to an earlier lactation (see ClinicalEvent).
- Silver has limits for clinical and climate numbers but not for sensor values, so 3.695 also empties sensor values that
  cannot be right, on 4,757 of 2,500,715 cow-days: impossible stand-up counts, leg activity above 50,000 or 0 for a whole
  day, bouts and times between bouts longer than 24 hours that the days before do not confirm, and neck sensors that were
  not on the cow. 539 barn climate readings of failing loggers (Farms B and G) are emptied too. No row is removed and an
  empty value means no reading, not zero. Unusual values that can be real (sick cows, cows in heat) are kept.
- The leg sensor's own daily summaries (LyingSummary, StandingSummary, WalkingSummary, LegActivitySummary, StandupCount)
  are stamped at local midnight, 22:00 or 23:00 UTC of the evening before. 3.33 took the UTC date, one day too early; 3.693
  puts them on the local day. GoldMaster keeps the UTC label. The neck sensor's daily values and the lying-bout summaries
  are stamped at 00:00 UTC and were right.
- Lying time, leg activity and lying bouts exist from 31 July 2016 to 3 November 2020 only. Before and after that the
  source holds standing and walking but no lying (about 148,000 cow-days, all farms).
- BHBA on Farm F is about twice that of the other farms (median 1.8 against about 1.0 mmol/L), so most of its
  measured lactations meet the subclinical ketosis threshold. Values as recorded in the source; interpret with care, and
  do not compare ketosis rates on Farm F with the other farms.
- From January 2019 a fixed group of neck sensors on Farms C, D, F and G sent 0 for eating, rumination and inactive
  time in every 15-minute window of the day (55,932 sensor-days, 39,766 of them on Farm D). These days are released with
  empty neck values; the leg values of the same days are kept.

**v1.0 (1 December 2026)**: first release.

---

## How to cite

The data are licensed under CC BY 4.0, which requires credit to the source. Please cite:

1. the dataset publication (reference and DOI added on publication),
2. the original SenseOfSensors study: Hut et al. (2022), PLOS ONE,
3. this repository (GitHub's "Cite this repository" button uses [CITATION.cff](CITATION.cff)).

## Acknowledgements

The SenseOfSensors dataset was made available for open science with the agreement of the project partners: Peter R. Hut, Elsbeth Stassen, Mirjam Nielen, Gerrit Koop, Jan Hulsen and Arnold Harbers. Pipeline and release: Lipika Mallikarjuna and Miel Hostens (Bovi-Analytics lab, Cornell University).

---

## Licences

- **Code** (notebooks and scripts): [MIT](LICENSE-CODE)
- **Data** (SOS24h, SOS2h, data dictionaries, report figures): [CC BY 4.0](LICENSE-DATA)

---

## Contact

Bovi-analytics, SenseOfSensors research project, Cornell University.
Please open a GitHub issue for questions about the code or data.
