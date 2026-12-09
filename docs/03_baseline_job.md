# NYC Mobility Analysis — Baseline RDD Implementation

**Course:** Big Data (81932), University of Bologna — A.Y. 2026/27  
**Project:** NYC Mobility Analysis  
**Companion notebook:** [`src/main/python/03_baseline_job.ipynb`](../src/main/python/03_baseline_job.ipynb)  
**Previous phase:** [Dataset Validation and Sample Preparation](02_sample_preparation.md)  
**Language:** English | [Italiano](03_baseline_job_IT.md)  
**Status:** Work in progress — cells 1–10 documented and executed locally; the baseline is not yet complete.

## 1. Purpose and scope

This notebook develops the non-optimized (baseline) version of the Spark job approved for the project. Its purpose is to establish a correct, straightforward reference implementation against which the optimized version can be compared. Both versions must produce exactly the same analytical results, as required by the course project instructions.

The first ten cells implement RDD input preparation, pickup and dropoff flow analysis by geographic zone and time period, and origin–destination route statistics. They validate global flow conservation and route statistics. The integration of mobility indicators and subsequent processing are outside the scope of this revision.

Unlike the previous notebooks, which primarily use DataFrames to inspect and prepare structured Parquet data, this notebook uses RDD transformations for the main computation. A DataFrame is still used at the input boundary to read Parquet and select the required columns. This approach retains the benefits of the columnar format while making the distributed computation, key-value aggregations and joins explicit, in line with Labs 101 and 102.

## 2. Inputs and execution environment

| Input | Path | Purpose |
|---|---|---|
| Trip sample (Parquet) | `datasets/sample/trips/` | HVFHV trip records |
| Geographic lookup (CSV) | `datasets/sample/taxi_zone_lookup.csv` | Mapping of location IDs to boroughs and taxi zones |

The sample contains 153,410 trips from January and July of 2023 and 2024, with 24 columns, stored in 12 Parquet files. The entire sample directory measured 6.77 MB in the previous phase, including the lookup and auxiliary files. It satisfies the 10 MB limit for local development. The planned full input consists of 24 monthly files with a reported combined size of 11.6 GB; the baseline results presented here refer only to the sample.

The notebook runs with PySpark in the Docker Dev Container, using `/workspace` as the repository mount point. The observed Spark version is 4.2.0 and the master is `local[2]`.

## 3. Notebook steps and findings

### 3.1 Part 1 — Setup and Data Preparation

#### 3.1.1 Spark Initialization — Cell 1

**What:** the cell imports `SparkSession`, creates or retrieves a session and accesses its underlying `SparkContext`:

```python
spark = (
    SparkSession.builder
    .master("local[2]")
    .appName("NYC Mobility - Baseline Job")
    .getOrCreate()
)
sc = spark.sparkContext
```

**Why:** `SparkSession` provides the Parquet reader, whereas `SparkContext` is used directly to load the geographic CSV as an RDD in cell 3. No separate context or SQL functions alias is necessary. Local mode allows development without submitting the application to a remote cluster. The setting `local[2]` provides two local worker threads for task execution; it does not mean that two physical cluster workers are running or that every RDD has two partitions.

**Observed result:** the SparkContext display reports version `v4.2.0`, master `local[2]` and the expected application name. Java/module and Log4j warnings are present but do not prevent successful execution. This local configuration should be held constant in equivalent baseline and optimized debugging runs.

#### 3.1.2 Dataset Loading and RDD Conversion — Cell 2

**What:** the cell reads the sample directory with `spark.read.parquet(TRIPS_PATH)`, projects six columns and converts the resulting DataFrame to an RDD through `.rdd`.

| Selected field | Meaning |
|---|---|
| `pickup_datetime` | Pickup timestamp |
| `dropoff_datetime` | Dropoff timestamp |
| `PULocationID` | Origin taxi-zone ID |
| `DOLocationID` | Destination taxi-zone ID |
| `trip_time` | Recorded trip duration in seconds |
| `trip_miles` | Recorded distance in miles |

**Why:** projecting only the necessary fields before conversion reduces the amount of data that must be read and represented as RDD records. Parquet supports column pruning, which is particularly useful for analytical workloads (BigData 3 Storage, slides 51–59). Duration and distance are retained for subsequent analysis; distance is not used to compute the flow counts in cells 5–8.

`trips_rdd` contains Python `Row` objects, whose fields can be accessed by name. `count()` returns the number of records, `getNumPartitions()` reports the RDD partition count, and `take(5)` retrieves a small preview without collecting the entire RDD to the driver.

**Observed results:**

| Metric | Value |
|---|---:|
| Trip records | 153,410 |
| Selected columns | 6 |
| Initial RDD partitions | 2 |

For example, the first displayed record starts on 2023-07-01 at 00:35:21 in zone 213 and ends at 00:52:44 in zone 78, with `trip_time=1043` seconds and `trip_miles=3.13`. The 12 physical Parquet files have been read as two input partitions in this execution; file count and partition count are distinct concepts.

#### 3.1.3 Geographic Lookup Loading — Cell 3

**What:** the cell uses `sc.textFile(ZONES_PATH)` to create `zones_raw_rdd`. It parses each partition with `csv.reader`, filters out the header and empty rows, and maps each record to a key-value pair:

```text
(LocationID, (Borough, Zone, ServiceZone))
```

The ID is converted to an integer. The output RDD is named `zones_rdd`.

**Why:** a key-value RDD supports subsequent geographic joins on `LocationID`. Using a CSV parser rather than a simple comma split handles quoted fields correctly for the line-based CSV used here. The lookup also supplies the set of recognized location IDs for the cleaning step. This applies the key-value RDD and transformation concepts covered in Lab 101 (slides 24–28).

**Observed result:** 265 lookup records were loaded. Examples from the preview:

| ID | Borough | Zone | Service zone |
|---:|---|---|---|
| 1 | EWR | Newark Airport | EWR |
| 2 | Queens | Jamaica Bay | Boro Zone |
| 3 | Bronx | Allerton/Pelham Gardens | Boro Zone |
| 4 | Manhattan | Alphabet City | Yellow Zone |
| 5 | Staten Island | Arden Heights | Boro Zone |

The count alone does not establish key uniqueness. Before geographic enrichment, verify that each lookup ID has only one record to prevent joins from multiplying results. Recognized IDs are not necessarily all ordinary NYC geographic zones; special lookup categories may require separate interpretation.

#### 3.1.4 Data Cleaning and Validation — Cell 4

**What:** `valid_zone_ids = set(zones_rdd.keys().collect())` collects the small lookup ID set on the driver. The predicate `is_valid_trip(trip)` is then applied through `trips_rdd.filter(is_valid_trip)` to create `valid_trips_rdd`.

A trip is retained if:

- Both pickup and dropoff timestamps are non-null.
- `trip_time` is non-null and strictly positive.
- The dropoff timestamp is not earlier than the pickup timestamp.
- Both location IDs belong to `valid_zone_ids`.

**Why:** these rules follow the initial data-quality decisions documented in the Data Understanding phase and ensure that each retained record can contribute a departure and an arrival. The lookup is small enough to collect safely; collecting the complete trip dataset would not be appropriate. The Python set is captured by the filter function, not explicitly broadcast using `sc.broadcast()`.

Zero-distance trips are not automatically discarded, because distance is not required for counting flows. The current predicate does not validate mileage, check duplicate trip records, impose an upper duration threshold or compare `trip_time` with the exact difference between timestamps. These are limitations rather than checks that have already passed.

**Observed results:**

| Metric | Value |
|---|---:|
| Original trips (`total_trips`) | 153,410 |
| Valid trips (`valid_trips`) | 153,410 |
| Removed trips | 0 |

All sampled records satisfy the implemented predicate. This does not imply that every original monthly file is free of invalid records. The same cleaning semantics must be used by both implementations.

### 3.2 Part 2 — Zone Mobility Flow Analysis

#### 3.2.1 Pickup Flow Aggregation — Cell 5

**What:** `mobility_key(timestamp, location_id)` constructs a composite key:

```python
(timestamp.year, timestamp.month, timestamp.hour, location_id)
```

Each valid trip is mapped to `(mobility_key(trip.pickup_datetime, trip.PULocationID), 1)` in `pickup_pairs_rdd`. The pickup counts are calculated as follows:

```python
pickup_flows_rdd = (
    pickup_pairs_rdd.groupByKey()
    .mapValues(lambda values: sum(values))
)
```

**Why:** the key groups departures by zone, year, month and hour of the day. `map()` constructs the pairs, `groupByKey()` gathers values belonging to the same key, and `mapValues()` sums them while keeping the key. This is a straightforward baseline aggregation and is a candidate for replacement with `reduceByKey()` in the optimized implementation. The latter supports partial aggregation before the shuffle (Lab 101, slides 33–34).

The key intentionally does not contain the day of the month. For example, hour `0` in July 2023 means the 00:00–01:00 interval across all days in that month, not just July 1. Counts are monthly totals for each hour-of-day category, not average daily counts.

**Observed result:** 20,923 distinct pickup groups. The preview includes `((2023, 7, 0, 230), 23)`, meaning 23 sampled departures from zone 230 between midnight and 01:00 across July 2023.

#### 3.2.2 Dropoff Flow Aggregation — Cell 6

**What:** the same aggregation pattern is applied to `(mobility_key(trip.dropoff_datetime, trip.DOLocationID), 1)`, producing `dropoff_pairs_rdd` and `dropoff_flows_rdd`.

**Why:** arrivals must be assigned to their own timestamp and destination, not to the pickup interval or origin. A trip that starts at 08:50 and ends at 09:15 contributes to the 08:00 pickup group and the 09:00 dropoff group. The same principle applies at month or year boundaries. Dropoff groups need not be restricted to the four pickup months represented in the sample.

**Observed result:** 21,034 distinct dropoff groups, 111 more than pickup groups. For example, `((2023, 7, 0, 78), 9)` represents nine sampled arrivals in zone 78 between midnight and 01:00 across July 2023.

A different number of groups does not imply that there are more arrivals than departures overall: it reflects how events are distributed across distinct keys.

#### 3.2.3 Mobility Imbalance Analysis — Cell 7

**What:** `pickup_flows_rdd.fullOuterJoin(dropoff_flows_rdd)` creates `mobility_flows_rdd`. The `calculate_imbalance()` function replaces missing counts (`None`) with zero and computes `net_flow = dropoffs - pickups`. The resulting `mobility_imbalance_rdd` has this structure:

```text
((year, month, hour, location_id), (pickups, dropoffs, net_flow))
```

**Why:** a full outer join preserves keys that appear on either side, including zones and periods with observed departures only or arrivals only. An inner join would discard such groups and hide relevant imbalances. Outer joins are covered in Lab 101, slide 36.

| Net flow | Interpretation within the sample |
|---|---|
| Positive | More arrivals than departures |
| Negative | More departures than arrivals |
| Zero | Equal counts |

**Observed result:** 22,727 distinct mobility groups. The ten records displayed by the notebook are:

| Year | Month | Hour | Zone ID | Pickups | Dropoffs | Net flow |
|---:|---:|---:|---:|---:|---:|---:|
| 2023 | 7 | 0 | 230 | 23 | 17 | -6 |
| 2023 | 7 | 0 | 208 | 4 | 6 | +2 |
| 2023 | 7 | 0 | 98 | 4 | 1 | -3 |
| 2023 | 7 | 0 | 188 | 14 | 20 | +6 |
| 2023 | 7 | 0 | 140 | 7 | 6 | -1 |
| 2023 | 7 | 0 | 72 | 7 | 5 | -2 |
| 2023 | 7 | 0 | 158 | 10 | 9 | -1 |
| 2023 | 7 | 0 | 18 | 6 | 7 | +1 |
| 2023 | 7 | 0 | 116 | 7 | 11 | +4 |
| 2023 | 7 | 0 | 150 | 3 | 3 | 0 |

Zone 230 has a net outflow of six observed trips, while zone 188 has a net inflow of six. Zone 150 is balanced for this key. The preview is generated with `take(10)`, so it is neither a ranking nor a statistically representative selection of zones.

The group counts also allow the following derived calculation (not a separate notebook output):

| Key membership | Calculation | Groups |
|---|---|---:|
| Both pickup and dropoff | 20,923 + 21,034 - 22,727 | 19,230 |
| Pickup only | 20,923 - 19,230 | 1,693 |
| Dropoff only | 21,034 - 19,230 | 1,804 |
| Either side | 19,230 + 1,693 + 1,804 | 22,727 |

Because each aggregation produces one record per key, these set calculations apply directly. An inner join would have retained only 19,230 keys, losing 3,497 groups (about 15.4% of the union). This quantifies why the full outer join is analytically necessary.

#### 3.2.4 Mobility Flow Validation — Cell 8

**What:** the cell calculates `total_pickups` and `total_dropoffs` using `.values().sum()`. It extracts and sums the third component of each imbalance tuple to obtain `total_net_flow`. Three assertions compare the totals with `valid_trips` and zero.

**Why:** every retained trip must produce exactly one pickup and one dropoff. If `P(k)` and `D(k)` are the counts for a temporal-geographic key `k`, global conservation requires:

```text
sum_k P(k) = sum_k D(k) = N_valid
sum_k (D(k) - P(k)) = 0
```

**Observed results:**

| Check | Result | Status |
|---|---:|---|
| Valid trips | 153,410 | Reference |
| Total pickups | 153,410 | Passed |
| Total dropoffs | 153,410 | Passed |
| Total net flow | 0 | Passed |

The cell prints `Mobility flow validation completed successfully.` All three assertions passed. A globally balanced result is a conservation identity, not proof that each zone is balanced. These checks are necessary but do not independently verify every individual key or count; later comparison of the baseline and optimized outputs must be performed by key and value, not only by totals.

### 3.3 Part 3 — Origin-Destination Analysis

#### 3.3.1 Origin-Destination Aggregation — Cell 9

**What:** the cell maps each valid trip into a pair whose key combines the existing `mobility_key()` for pickup and dropoff, and whose value is `trip_time` in seconds:

```text
((origin_key, destination_key), trip_time)
```

Each endpoint key has the form `(year, month, hour, location_id)`. The RDD `route_pairs_rdd` is aggregated using `groupByKey().mapValues(calculate_route_statistics)`. The function iterates over the durations for a group, computing the count, sum, minimum and maximum. The resulting `route_stats_rdd` has this structure:

```text
((origin_key, destination_key), (count, total_duration, min_duration, max_duration))
```

**Why:** retaining both temporal-geographic keys makes it possible to join each endpoint to the zone mobility indicators calculated in cell 7. A group represents a route and its two hour-of-day categories, not an individual calendar day or a unique geographic route. The integer count and duration sum are retained instead of an average to support exact comparisons and weighted aggregation in later stages. The mean is `total_duration / count`.

**Observed results:** 136,621 distinct route groups from 153,410 valid trips, corresponding to approximately 1.123 trips per group. Selected examples from the actual output:

| Origin key | Destination key | Count | Total (s) | Min (s) | Max (s) | Mean (s) |
|---|---|---:|---:|---:|---:|---:|
| `(2023, 7, 0, 151)` | `(2023, 7, 0, 75)` | 1 | 799 | 799 | 799 | 799 |
| `(2023, 7, 0, 208)` | `(2023, 7, 1, 183)` | 1 | 492 | 492 | 492 | 492 |
| `(2023, 7, 0, 157)` | `(2023, 7, 0, 37)` | 2 | 1161 | 485 | 676 | 580.5 |
| `(2023, 7, 0, 188)` | `(2023, 7, 0, 76)` | 3 | 3751 | 1066 | 1355 | 1250.33 |
| `(2023, 7, 0, 223)` | `(2023, 7, 0, 223)` | 1 | 202 | 202 | 202 | 202 |

The second example crosses an hour boundary; the last is a trip within the same taxi zone, not necessarily a zero-distance trip. The group from zone 188 to zone 76 contains three sampled trips with a mean recorded duration of approximately 20.84 minutes. The preview is not a ranking.

**Derived interpretation:** if N = 153,410 trips and G = 136,621 nonempty groups, there are N − G = 16,789 trips beyond the first trip of each group. Consequently, at most 16,789 groups can contain multiple trips, and at least 2G − N = 119,832 groups (87.71%) contain exactly one trip. This is a lower bound, not a measured singleton count. The high cardinality is consistent with the fine-grained key and the small sampling fraction. It limits the reliability of group-level comparisons and may reduce the benefit of partial aggregation in this sample; performance on the full dataset must be measured, not inferred from these counts.

#### 3.3.2 Route Statistics Validation — Cell 10

**What:** the cell sums the aggregated trip counts, compares the original and aggregated duration sums, and counts groups violating the following conditions: `count > 0`, `0 < min_duration <= max_duration`, and `count * min_duration <= total_duration <= count * max_duration`. Three assertions require matching trip and duration totals and zero invalid groups.

**Observed results:**

| Check | Result | Status |
|---|---:|---|
| Valid trips | 153,410 | Reference |
| Aggregated route trips | 153,410 | Passed |
| Original total duration (s) | 174,940,270 | Reference |
| Aggregated total duration (s) | 174,940,270 | Passed |
| Invalid route groups | 0 | Passed |

The cell prints `Route statistics validation completed successfully.` All three assertions passed. The derived overall mean is 174,940,270 / 153,410 = approximately 1,140.34 seconds (19.01 minutes). This is a trip-weighted mean over the sample, not the unweighted mean of route means, nor a confirmed estimate for all NYC trips in 2023–2024. The checks establish global conservation and internal bounds, but do not independently verify every key or the equality of the eventual baseline and optimized outputs.

### 3.4 Part 4 — Mobility Indicators Integration

*Planned — not yet implemented.*

### 3.5 Part 5 — Results and Execution Analysis

*Planned — not yet implemented.*

## 4. Distributed computation and optimization considerations

The logical dependencies of the implemented flow and route pipelines are:

```text
Parquet -> select -> RDD -> filter -> valid_trips_rdd
                                    |-- map(pickup key)  -> groupByKey -> mapValues(sum) --+
                                    |-- map(dropoff key) -> groupByKey -> mapValues(sum) --+
                                                                                         |
                                                                              fullOuterJoin
                                                                                         |
                                                                              mapValues(imbalance)

valid_trips_rdd -> map(route key) -> groupByKey -> mapValues(route statistics)
```

The three `groupByKey()` aggregations (pickup, dropoff and route) are expected to introduce independent non-sort shuffle dependencies because their inputs are newly keyed RDDs. `map()` and `mapValues()` do not themselves require redistribution. The outer join may reuse compatible partitioners; it must not automatically be counted as an additional shuffle. Lab 102 (slides 57–63) explains these dependencies and their network, disk and serialization costs.

This is a logical explanation, not a measured physical DAG. The screenshots do not establish shuffle counts, read/write volumes or stage-level costs. These must be checked in Spark UI / History Server and the RDD lineage (`toDebugString()`) when the complete job is executed. The baseline uses no explicit caching or broadcast in cells 1–10. Repeated diagnostic actions (`count()`, `take()`, `sum()`) can trigger extra computations, although Spark may reuse available shuffle outputs. Their displayed cell times are not controlled end-to-end benchmark measurements.

Candidate optimizations for the later implementation include map-side partial aggregation using `reduceByKey()` or `aggregateByKey()`, avoiding unnecessary joins or redistributions, and selective persistence when an intermediate result is reused. These are proposals, not measured improvements. The final performance comparison must use identical input, cleaning rules, indicator definitions and output boundaries under comparable resource configurations.


