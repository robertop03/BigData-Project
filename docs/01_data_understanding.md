# NYC Mobility Analysis — Data Understanding

**Course:** Big Data (81932), University of Bologna — A.Y. 2026/27  
**Project:** NYC Mobility Analysis  
**Companion notebook:** [`src/main/python/01_data_understanding.ipynb`](../src/main/python/01_data_understanding.ipynb)  
**Phase:** Initial data exploration and quality assessment, before sampling and job implementation  
**Data examined:** NYC TLC High Volume For-Hire Vehicle (HVFHV) trips, January 2024, and the TLC taxi-zone lookup table

## 1. Purpose and scope

This notebook is the first step of the **NYC Mobility Analysis** project. Its role is to understand the structure, size, coverage, and quality of the source data **before** implementing the distributed Spark pipeline. Specifically, it establishes whether the fields needed for the approved analysis are available, whether geographic identifiers can be resolved, and which exceptional records require explicit handling.

The project studies two complementary phenomena:

1. **Passenger-flow imbalance:** differences between the number of pickups and drop-offs across geographic zones and time intervals.
2. **Origin–destination route behavior:** trip volumes and travel-time variability across routes and periods.

These analyses will later be combined through joins and further aggregations, then implemented in **baseline** and **optimized** Scala/Spark versions that must return exactly the same results.

**Scope limitation:** the completed checks documented below describe **January 2024 only**. Their results must not be generalized automatically to all 2023–2024 monthly files. The January file is used here for initial profiling; the final debugging sample must be **at most 10 MB**, and the full dataset must meet the **at least 5 GB** course requirement.

## 2. Data sources and environment

### 2.1 Source files

| Source                                 | Local path in Dev Container                              | Role                                                                                         |
| -------------------------------------- | -------------------------------------------------------- | -------------------------------------------------------------------------------------------- |
| HVFHV trips, January 2024 (`.parquet`) | `/workspace/datasets/raw/fhvhv_tripdata_2024-01.parquet` | Individual trip records, including time, origin, destination, and measured duration/distance |
| Taxi-zone lookup (`.csv`)              | `/workspace/datasets/lookup/taxi_zone_lookup.csv`        | Maps numeric location identifiers to geographic names and boroughs                           |

Official source: [NYC Taxi and Limousine Commission — Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page).

The trip data is distributed in **Apache Parquet**, a column-oriented binary format well suited to large analytical datasets: Spark can read the columns needed for a query and potentially reduce unnecessary input I/O. The zone lookup is a much smaller **CSV** reference table. These different formats do not prevent joining them in Spark.

### 2.2 Spark execution environment — notebook section 1

The notebook imports `SparkSession` and `pyspark.sql.functions`, then creates a session named `NYC Mobility - Data Understanding` with `master("local[2]")`.

**What it does:** initializes the Spark DataFrame API and assigns two local execution threads for notebook exploration.

**Why:** a Spark session is needed to read Parquet/CSV files and perform distributed-style transformations and actions. The local configuration is convenient for early inspection; it **does not represent** the AWS deployment configuration or a meaningful performance benchmark of the final job.

The startup messages about Java incubator modules and the default Log4j level were **warnings, not fatal errors**: subsequent reads and computations succeeded.

### 2.3 Dataset loading — notebook section 2

The trip file is read with `spark.read.parquet(...)`. The geographic lookup is read with the Spark CSV reader, using `header=True` and `inferSchema=True`.

**Why:** Parquet stores an embedded schema, while the CSV needs its first row interpreted as column headers and its types inferred. Using absolute `/workspace/...` paths avoids ambiguity about the notebook's current working directory inside Docker.

The resulting DataFrames are named `trips` and `zones`. Reading them establishes reusable logical inputs for later checks; Spark evaluates most computations lazily when actions are triggered.

## 3. Notebook steps and findings

### 3.1 Schema inspection and first records — notebook section 3

**Operations:**

- `trips.printSchema()` inspects all available field names and Spark data types.
- `trips.count()` gives the number of records (this operation was also repeated in the size section; it need not be repeated in a streamlined final notebook).
- `trips.select(...).show(10, truncate=False)` displays the six fields most relevant to the job.
- `zones.printSchema()` and `zones.show(10, truncate=False)` inspect the geographic reference table.

**Why:** identifying column names and types at the start prevents incorrect assumptions during joins and grouping. Displaying a small set of actual records confirms the interpretation of timestamps, numeric zone IDs, durations, and distances without collecting the whole dataset to the driver.

**Observed trip schema:** 24 columns. The key fields have these Spark types:

| Field              | Spark type      | Analytical role                          |
| ------------------ | --------------- | ---------------------------------------- |
| `pickup_datetime`  | `timestamp_ntz` | Time bucket and pickup timestamp         |
| `dropoff_datetime` | `timestamp_ntz` | Drop-off timestamp and chronology checks |
| `PULocationID`     | `integer`       | Origin-zone key                          |
| `DOLocationID`     | `integer`       | Destination-zone key                     |
| `trip_time`        | `long`          | Trip duration, in seconds                |
| `trip_miles`       | `double`        | Trip distance, in miles                  |

The remaining fields describe additional operational and payment aspects of the trips; they are not all required by the approved main job. Notably, `timestamp_ntz` represents a timestamp **without an embedded time zone**. Consistent timestamp interpretation will matter when constructing hourly and monthly groupings.

**Observed lookup schema:** `LocationID: integer`, `Borough: string`, `Zone: string`, `service_zone: string`.

The intended join maps `trips.PULocationID` or `trips.DOLocationID` to `zones.LocationID`. Because a trip has both an origin and a destination, the lookup may need to be joined twice with distinct aliases when enriching both sides.

### 3.2 Dataset size and temporal coverage — notebook section 4

**Operations:** `count`, `len(trips.columns)`, minimum/maximum `pickup_datetime`, and count of zone-lookup records.

| Measurement         |         Observed result |
| ------------------- | ----------------------: |
| HVFHV trip records  |          **19,663,930** |
| Trip columns        |                  **24** |
| Earliest pickup     | **2024-01-01 00:00:00** |
| Latest pickup       | **2024-01-31 23:59:59** |
| Rows in zone lookup |                 **265** |

**Why:** the record count quantifies the working scale; the temporal range verifies that this input covers the expected January pickup dates; and the reference-table count gives an initial sense of geographic cardinality.

**Interpretation:** January alone contains approximately 19.7 million rows, enough to expose realistic aggregation and join challenges. However, **row count is not file size**: the final check that the combined 2023–2024 input exceeds 5 GB still has to be performed on actual files. Also, 265 lookup **rows** is not yet proof that every `LocationID` appears exactly once; uniqueness should be checked separately before relying on one-to-one lookup joins.

### 3.3 Missing values and invalid basic measurements — notebook section 5

**Operations:** for each of the six selected fields, sum the Boolean indicator `isNull()`. In a separate aggregation, count rows meeting three potentially invalid conditions:

- `trip_time <= 0`;
- `trip_miles <= 0`;
- `dropoff_datetime < pickup_datetime`.

**Why:** null keys would undermine joins, null timestamps would prevent time bucketing, and non-positive numerical measurements or chronologically inverted trips could bias the computed indicators. This step makes the cleaning policy **evidence-based** rather than arbitrary.

| Quality check                    |       Observed result |
| -------------------------------- | --------------------: |
| Nulls in the six selected fields | **0 for every field** |
| Non-positive `trip_time`         |         **2 records** |
| Non-positive `trip_miles`        |     **3,286 records** |
| Drop-off earlier than pickup     |         **0 records** |

Non-positive distances represent approximately **0.0167%** of the January trips. The null check applies **only to the six selected fields**, not all 24 columns. These three anomaly counts are not necessarily disjoint: in fact, the two zero-duration records also have zero distance.

### 3.4 Inspecting anomalous trips — notebook section 6

**Operations:** filter trips with `trip_time <= 0` and separately filter trips with `trip_miles <= 0`, then show relevant columns for inspection.

**Observed behavior:**

- The **two** non-positive-duration rows both show `trip_time = 0`, `trip_miles = 0`, matching pickup/drop-off timestamps, and the same origin and destination zone.
- The first **20** non-positive-distance rows shown all have `trip_miles = 0` but typically have **positive** durations; these displayed examples have matching origin/destination zone IDs.

**Why:** a count indicates how frequent anomalies are, but inspecting actual rows helps determine whether different anomaly types need different handling. A zero-distance trip is not automatically a duplicate or an impossible trip: the distance may be inaccurately reported, and an origin/destination zone covers an area rather than a single point.

**Interpretation:** the two zero-duration trips cannot contribute meaningful travel-time statistics. By contrast, a trip with a positive duration and zero recorded distance may still contribute to **pickup/drop-off counts** and potentially to **duration statistics**, subject to the agreed validity rules. The first 20 displayed examples are **not** sufficient to characterize all 3,286 anomalous-distance records, which motivates section 3.6.

### 3.5 Geographic identifier coverage — notebook section 7

**Operations:** construct distinct identifiers from origin and destination zones using `select`, `union`, and `distinct`; compare them with the distinct `LocationID` values in the zone lookup using a **left anti join**.

**Why:** a left anti join returns the IDs present in trip records that have **no matching** reference-table ID. Such mismatches would require a missing-zone policy and might result in dropped records if an inner join were used later.

**Observed result:** **no unknown location IDs** were returned for January 2024.

**Interpretation:** the zone lookup **covers all distinct origin and destination identifiers used by the January trip file**. This check does not establish the lookup's key uniqueness, the geographic validity of any special codes, or the corresponding result for all later/earlier months.

### 3.6 Detailed zero-distance diagnostics — notebook section 8

**Operations:** filter `trip_miles <= 0`, then compute conditional counts according to whether the pickup and drop-off IDs match, whether the recorded trip duration is positive, and whether the distance is negative.

| Diagnostic within non-positive-distance trips | Observed count | Share of 3,286 |
| --------------------------------------------- | -------------: | -------------: |
| All non-positive-distance trips               |      **3,286** |       **100%** |
| Same pickup and drop-off zone                 |      **3,219** |     **97.96%** |
| Different pickup and drop-off zone            |         **67** |      **2.04%** |
| Positive duration                             |      **3,284** |     **99.94%** |
| Negative distance                             |          **0** |         **0%** |

**Why:** this distinguishes likely within-zone reporting cases from cases where the numeric distance conflicts with distinct recorded origin/destination zones. It also verifies that the `<= 0` category consists of **zero**, not negative, distances in January 2024.

**Interpretation:** most zero-distance records have the same zone at both ends, but **67** are associated with distinct zones and merit attention. This does **not** prove the cause of the discrepancy: distance could be missing or encoded as zero, or other recording problems might exist. The diagnostic supports a conservative policy that preserves otherwise usable records for flow counts while excluding zero-distance values from distance-based calculations.

## 4. Proposed cleaning policy — notebook section 9

The next logical operation is to create separate filtered DataFrames rather than permanently overwrite the raw source. This keeps the original observations reproducible and makes each downstream metric's eligibility rules explicit.

| Analytical view        | Proposed conditions                                                                      | Intended use                                                |
| ---------------------- | ---------------------------------------------------------------------------------------- | ----------------------------------------------------------- |
| `valid_trips`          | `trip_time > 0`, `dropoff_datetime >= pickup_datetime`, non-null origin/destination keys | Departure and arrival counts; duration-based route analysis |
| `distance_valid_trips` | All `valid_trips` conditions **and** `trip_miles > 0`                                    | Distance and distance-derived statistics                    |

**Why these rules?**

- A strictly positive `trip_time` is necessary for interpretable duration statistics; the two January zero-duration records are excluded.
- A non-decreasing time sequence protects against reversed timestamps. (No such reversal was observed in January.)
- Non-null location keys are necessary for matching trips to zones. The January sample has no nulls among these two fields, and the distinct IDs were all covered by the lookup.
- Requiring a positive distance **only for distance-specific measures** avoids deleting otherwise usable trips from counts or duration analyses.

The originally proposed implementation is:

```python
valid_trips = trips.filter(
    (F.col("trip_time") > 0)
    & (F.col("dropoff_datetime") >= F.col("pickup_datetime"))
    & F.col("PULocationID").isNotNull()
    & F.col("DOLocationID").isNotNull()
)

distance_valid_trips = valid_trips.filter(F.col("trip_miles") > 0)
```

**Expected counts (inferred from the previous diagnostics, not yet confirmed by a shared output of this cell):**

- `valid_trips`: **19,663,928** = 19,663,930 − 2;
- `distance_valid_trips`: **19,660,644** = 19,663,930 − 3,286.

The notebook copy supplied for this documentation ends after the initial quality checks. Sections 3.4–3.6 are grounded in the **subsequent notebook screenshots shared in the conversation**. The execution output of the proposed cleaning step has **not** been provided, so these two counts must remain marked as expected until checked in the up-to-date notebook.

**Important consistency rule:** the baseline and optimized Scala applications must apply **the same semantic filters**. Faster execution must not change which records contribute to a metric.

## 5. Conclusions from the January 2024 profiling

1. The source is readable in the supplied local Spark/Dev Container setup, and the main mobility fields have suitable data types.
2. January 2024 comprises **19,663,930 trips** and covers the full calendar month's **pickup** timestamps.
3. None of the six fields selected for the principal analysis has null values in January.
4. There are **2 zero-duration** trips and **3,286 zero-distance** trips; there are no negative distances and no inverted pickup/drop-off timestamps under the checked definitions.
5. Of the zero-distance trips, **3,219** have matching origin/destination zone IDs and **67** have different IDs.
6. Every observed January origin/destination zone ID has a matching key in the lookup table.
7. A **metric-specific cleaning strategy** is preferable to dropping all rows with any distance anomaly, because departure/arrival counts and distance statistics have different validity requirements.

**What has _not_ been established:** the sizes and schemas of all 2023–2024 files, lookup-key uniqueness, unusual duration outliers, systematic differences between `trip_time` and timestamp-derived durations, data-quality behavior in other months, and whether the full source exceeds 5 GB. These require separate checks.

## 6. Next steps and reproducibility

The following activities are planned **after** initial profiling; they are not claimed as completed here.

1. **Validate the full source inventory.** Enumerate all intended 2023–2024 files; record exact byte sizes and total size; compare schemas and critical field types across months.
2. **Validate additional data assumptions.** Check whether `zones.LocationID` is unique, examine duration distributions/outliers, and identify exceptional geographic codes before finalizing filters.
3. **Create a representative, reproducible debugging sample (≤10 MB).** Include observations from multiple months and the lookup CSV; record the deterministic selection procedure, seed, resulting row counts, measured file sizes, and temporal/geographic coverage.
4. **Separate raw and derived data.** Preserve the original source in the raw area (excluded from Git), commit only the approved compact sample and notebook code, and document each transformation.
5. **Define the exact analytical indicators.** Specify the time bucket, pickup/arrival semantics, denominator conventions, minimum counts for robust route statistics, and handling of in-zone trips.
6. **Implement equivalent Spark jobs in Scala.** Use the same cleaning policy and output schema for baseline and optimized implementations. Inspect the **physical plan** to verify the minimum required **two non-sort shuffle operations** instead of assuming that logical joins and groupings always imply a fixed number.
7. **Evaluate and interpret.** On the AWS cluster, compare timings, shuffle read/write, spills, and stage/task behavior; analyze the mobility indicators with visualizations and explain their meaning and limitations.

### Reproducibility notes

- Notebook runtime: PySpark in the course's Dev Container; the initial session uses `local[2]`.
- Trip and lookup paths are **absolute within `/workspace`** and must be updated if the checkout is mounted elsewhere.
- Observed counts above come from **January 2024**, not the planned 2023–2024 combination.
- Distinct metadata queries and `count`/`show` are Spark actions and may re-read the data; avoid duplicate full scans when refining the notebook.
- The original large Parquet source should **not** be pushed to GitHub. The full dataset will be managed separately in S3 for AWS deployment.
- The final source code should make data-quality decisions transparent and testable, rather than embedding unexplained filters.

## 7. References

- NYC Taxi and Limousine Commission, [TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page) (official dataset source).
- Course slides, **BigData 1 Introduction**, _Big Data lifecycle: Acquisition and Extraction / Cleaning, error handling_ (pp. 20–22).
- Course slides, **BigData 3 Storage**, _File formats / Row-oriented vs Column-oriented / Apache Parquet_ (particularly slides 50–54).
- Course slides, **BigData Lab 101 Spark basics**, _Spark architecture, SparkSession and lazy evaluation_ (lab material).
- Course slides, **BigData Lab 102 Spark opt**, _Partitioning and Shuffling_ (lab material).
- Source notebook: `src/main/python/01_data_understanding.ipynb` and its recorded January outputs, plus additional executed-cell screenshots supplied during development.
