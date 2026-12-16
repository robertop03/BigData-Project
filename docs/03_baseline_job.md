# NYC Mobility Analysis — Baseline RDD Implementation

**Course:** Big Data (81932), University of Bologna — A.Y. 2026/27  
**Companion notebook:** [`03_baseline_job.ipynb`](../src/main/python/03_baseline_job.ipynb)  
**Previous phase:** [Sample Preparation](02_sample_preparation.md)  
**Language:** English | [Italiano](ita/03_baseline_job_IT.md)  
**Status:** Baseline completed locally and on AWS; exact sample and full-output validation passed (15 December 2026).

## 1. Purpose and scope

The baseline is the reference implementation of the approved job. It analyzes trip flows by zone, origin–destination statistics and borough-level mobility indicators. The [exam project instructions](../readmes/project.md) require at least two non-sort shuffles and exactly equivalent results from the baseline and optimized versions. Parquet is read through the DataFrame API; the analytical pipeline uses RDDs.

## 2. Inputs and environment

| Input | Repository-relative path |
|---|---|
| Trip sample | `datasets/sample/trips/` |
| Geographic lookup | `datasets/sample/taxi_zone_lookup.csv` |

The sample contains 153,410 trips from January and July of 2023 and 2024 (6.77 MB overall). The 2024 records are used only for development and sample validation; the full benchmark covers January–December 2023 (5.82 GB). The local Dev Container mounts the repository at `/workspace`. All results below refer to the sample, not the full dataset. See [Data Understanding](01_data_understanding.md) and [Sample Preparation](02_sample_preparation.md) for the source, cleaning policy and sampling method.

## 3. Implementation and results

### 3.1 Part 1 — Setup and Data Preparation (cells 1–4)

- **Cell 1:** initializes `SparkSession` and `SparkContext` with `local[4]` (four local task threads, not four cluster workers).
- **Cell 2:** reads Parquet and projects five attributes before converting to `trips_rdd`: `pickup_datetime`, `dropoff_datetime`, `PULocationID`, `DOLocationID`, `trip_time`. The unused `trip_miles` has been removed. The count is stored in `total_trips` and reused in cell 4. Result: 153,410 records and four input partitions.
- **Cell 3:** reads the CSV with `sc.textFile()` and `mapPartitions()` using `csv.reader`. `zones_rdd` contains `(LocationID, (Borough, Zone, ServiceZone))`. The 265 IDs are collected into a list and a set; an assertion verifies uniqueness before the joins. No distributed `distinct()` is needed for this check.
- **Cell 4:** applies `filter(is_valid_trip)` using the same cleaning rules as Data Understanding: non-null timestamps and duration, positive duration, dropoff not before pickup, both IDs in the lookup. An assertion requires a non-empty valid subset. All 153,410 sampled trips pass; zero are removed. Distance, duplicates, maximum duration and exact timestamp-duration agreement are not filtering criteria.

### 3.2 Part 2 — Zone Mobility Flow Analysis (cells 5–8)

**Cells 5–6:** `mobility_key()` creates `(year, month, hour, location_id)`. Each valid trip emits a pickup pair using its departure timestamp and origin, and a dropoff pair using its arrival timestamp and destination, in separate RDDs. Both counts are computed with `groupByKey().mapValues(sum)` (equivalently, summing the grouped values with a lambda). The day is intentionally omitted: counts cover a given hour of day across the month, not an individual date or a daily average.

**Cell 7:** `fullOuterJoin()` combines the counts while retaining pickup-only and dropoff-only keys. Missing counts become zero, and `mapValues(calculate_imbalance)` produces `mobility_imbalance_rdd`:

```text
((year, month, hour, location_id), (pickups, dropoffs, net_flow))
net_flow = dropoffs - pickups
```

A positive value means more arrivals than departures; a negative value means the reverse. Example: `((2023, 7, 0, 230), (23, 17, -6))` represents a negative balance of six sampled trips.

**Cell 8:** `summarize_flow()` maps each group to seven counters. A single `fold()` sums them element by element, replacing separate group counts and global sums. Assertions check conservation and reject groups with negative counts, zero combined volume or inconsistent net flow.

| Validation metric | Result |
|---|---:|
| Pickup groups | 20,923 |
| Dropoff groups | 21,034 |
| Mobility groups | 22,727 |
| Total pickups / dropoffs | 153,410 each |
| Total net flow | 0 |
| Invalid mobility groups | 0 |

The union contains 1,693 pickup-only and 1,804 dropoff-only keys; an inner join would lose these 3,497 groups. All assertions passed.

### 3.3 Part 3 — Origin-Destination Analysis (cells 9–10)

**Cell 9:** `route_pairs_rdd` associates each pair of endpoint mobility keys with its recorded duration. `groupByKey().mapValues(calculate_route_statistics)` builds `route_stats_rdd`:

```text
((origin_key, destination_key),
 (count, total_duration, min_duration, max_duration))
```

Both endpoints retain their own month and hour, allowing trips across temporal boundaries. The mean is derived as `total_duration / count`, rather than averaging averages. For example, the July 2023 route from zone 188 to zone 76 at hour 0 has `(3, 3751, 1066, 1355)`, corresponding to a mean duration of 20.84 minutes.

**Cell 10:** the original, explicit validation is retained for readability. Separate `sum()` actions compare trip counts and duration totals; a `filter().count()` checks each group satisfies `count > 0`, `0 < min_duration <= max_duration` and `count * min_duration <= total_duration <= count * max_duration`.

**Result:** 153,410 aggregated trips, 174,940,270 seconds of duration both before and after aggregation, and zero invalid groups. All assertions passed. The number of route groups (136,621) is reported in cell 14.

### 3.4 Part 4 — Mobility Indicators Integration (cells 11–13)

**Cell 11:** routes are re-keyed first by origin and then by destination mobility key. Two inner joins attach the corresponding zone indicators. The original route key is restored in `route_mobility_rdd`:

```text
((origin_key, destination_key), (stats, origin_flow, destination_flow))
```

The flows describe all observed trips in the endpoint zone and time category, not just trips on the particular route. The explicit intermediate count is retained: 136,621 integrated groups.

**Cell 12:** two joins on the endpoint location IDs attach geographic metadata. Lookup uniqueness has already been checked in cell 3. `enriched_routes_rdd` has the structure:

```text
((origin_key, destination_key),
 ((stats, origin_flow, destination_flow), origin_geo, destination_geo))
```

**Cell 13:** `create_borough_pair()` groups routes by departure period and origin/destination borough. `groupByKey().mapValues(calculate_borough_statistics)` creates `final_mobility_rdd`:

```text
((year, month, hour, origin_borough, destination_borough),
 (total_count, total_duration, min_duration, max_duration,
  weighted_origin_net_flow, weighted_destination_net_flow))
```

Counts and durations are summed, global minima/maxima are retained, and each endpoint net flow is weighted by its route trip count. For each group:

```text
mean_duration = total_duration / total_count
mean_origin_net_flow = weighted_origin_net_flow / total_count
mean_destination_net_flow = weighted_destination_net_flow / total_count
```

The weighted indicators describe the balance of the zones associated with the trips, not the overall borough balance or vehicle availability. Destination flow refers to the arrival period even though the final key uses departure time. Integer numerators preserve exact aggregation.

Example from the output: January 2023, hour 23, Manhattan → Manhattan: 484 trips, 373,843 seconds, mean duration 12.87 minutes, weighted mean origin/destination net flows −5.44 and −1.12. These sample observations are descriptive, not causal findings.

### 3.5 Part 5 — Results and Execution Analysis (cells 14–17)

**Cell 14:** `summarize_statistics()` is defined here, independently of cell 10. A `map()` and `fold()` summarize each of the four RDDs. Assertions check total conservation, valid duration bounds and unchanged route cardinality across joins.

| RDD | Groups | Trips | Duration (s) | Invalid |
|---|---:|---:|---:|---:|
| Route statistics | 136,621 | 153,410 | 174,940,270 | 0 |
| Integrated routes | 136,621 | 153,410 | 174,940,270 | 0 |
| Enriched routes | 136,621 | 153,410 | 174,940,270 | 0 |
| Final mobility | 2,535 | 153,410 | 174,940,270 | 0 |

All assertions passed. The observed categories are the five NYC boroughs, EWR (Newark Airport, ID 1) and N/A (Outside of NYC, ID 265). ID 264 is labeled Unknown in the lookup and is not among the observed final categories. Special categories remain included but should be distinguished in the analysis.

**Cell 15:** `json.dumps()` and `saveAsTextFile()` export JSON Lines without collecting the full RDD on the driver. Each export is labeled with a job group, cleared afterwards through `setLocalProperty()`. The latest saved output confirms successful exports to `outputs/baseline/sample_20261215_102811_265080/`:

| Output | Expected records from validated RDDs |
|---|---:|
| `zone_mobility` | 22,727 |
| `enriched_routes` | 136,621 |
| `final_mobility` | 2,535 |

**Cell 16:** prints the full `toDebugString()` lineage and execution summary in the notebook. Eight distinct non-sort shuffle dependencies were observed:

| ShuffledRDD ID | Operation | Cell |
|---:|---|---:|
| 18 | Pickup aggregation | 5 |
| 23 | Dropoff aggregation | 6 |
| 33 | OD aggregation | 9 |
| 45 | Origin mobility join | 11 |
| 52 | Destination mobility join | 11 |
| 61 | Origin geographic join | 12 |
| 68 | Destination geographic join | 12 |
| 73 | Final aggregation | 13 |

The `fullOuterJoin()` introduces no additional shuffle in this run (`PartitionerAwareUnionRDD[28]`), consistent with compatible partitioners (Lab 102, slides 58–61). Input, mobility and route statistics have four partitions; integrated routes have twelve (from the lineage), and enriched and final RDDs have sixteen. The application ID is `local-1797330465699`; Spark UI was available at `http://localhost:4040`. IDs are run-specific, and the final lineage excludes unrelated diagnostic actions.

**Cell 17:** `spark.stop()` completed successfully. All 17 code cells have consecutive execution counts (1–17) and saved outputs, with no error output.

## 4. Technical considerations and next steps

The pipeline retains four `groupByKey()` aggregations and four distributed joins that cause shuffles. There is no explicit persistence or broadcast in the baseline. Candidate optimizations include partial aggregation, combining pickup/dropoff aggregation, compatible partitioners, broadcasting the small geographic lookup and selective persistence (Labs 101–102). The implemented strategy and structural effects are described in [Optimized Job](04_optimized_job.md); the measured effects are reported in [Performance Analysis](06_performance_analysis.md).

The revised notebook reduces diagnostic actions without changing the analytical computation. Internal validation confirms totals and bounds. An independent comparison of the three 15 December exports also confirms exact equality of all 161,883 key-value pairs against the optimized version; see [Results Validation](05_results_validation.md).

The eight lineage dependencies are not timing measurements. The full 2023 Scala baseline and optimized applications have now completed on the same `m4.xlarge` cluster with the same submitted resource settings. The distributed [results validation](05_results_validation.md) confirms exact equality of all three full outputs. The [AWS histories](06_performance_analysis.md) show a baseline application duration of 1,737.326 s versus 1,038.710 s for optimized (1.67× speedup). The [mobility analysis](07_mobility_analysis.md) interprets the validated outputs. The local Spark UI snapshot is not the history of the AWS run.
