# NYC Mobility Analysis — Baseline RDD Implementation

**Course:** Big Data (81932), University of Bologna — A.Y. 2026/27  
**Companion notebook:** [`03_baseline_job.ipynb`](../src/main/python/03_baseline_job.ipynb)  
**Previous phase:** [Sample Preparation](02_sample_preparation.md)  
**Language:** English | [Italiano](ita/03_baseline_job_IT.md)  
**Status:** Baseline completed locally and on AWS. The latest local run passed internal validation; prior exact sample and full-output comparisons passed (16 December 2026).

## 1. Purpose and scope

The baseline is the reference implementation of the approved job. It analyzes trip flows by zone, origin–destination statistics and borough-level mobility indicators. The [exam project instructions](../readmes/project.md) require at least two non-sort shuffles and exactly equivalent results from the baseline and optimized versions. Parquet is read through the DataFrame API; the analytical pipeline uses RDDs.

## 2. Inputs and environment

| Input | Repository-relative path |
|---|---|
| Trip sample | `datasets/sample/trips/` |
| Geographic lookup | `datasets/sample/taxi_zone_lookup.csv` |

The sample contains 75,631 trips from January and July of 2023 (3.17 MB overall). The full benchmark covers January–December 2023 (5.82 GB). The local Dev Container mounts the repository at `/workspace`. All results below refer to the sample, not the full dataset. See [Data Understanding](01_data_understanding.md) and [Sample Preparation](02_sample_preparation.md) for the source, cleaning policy and sampling method.

## 3. Implementation and results

### 3.1 Setup and Data Preparation (cells 1–2)

- **Cell 1:** initializes Spark with `local[1]` (one local task thread), reads Parquet and projects five attributes (`pickup_datetime`, `dropoff_datetime`, `PULocationID`, `DOLocationID`, `trip_time`) before converting to an RDD. Loads the CSV lookup with `sc.textFile()` and `mapPartitions(csv.reader)`. The 265 geographic IDs are collected and validated as non-empty and unique. Result: 75,631 trips, one input partition.
- **Cell 2:** `filter(is_valid_trip)` applies the Data Understanding cleaning rules: non-null timestamps and duration, positive duration, dropoff not before pickup, and both IDs in the lookup. All 75,631 sampled trips pass; zero are removed. Distance, duplicates, maximum duration and exact timestamp-duration agreement are not filtering criteria.

### 3.2 Zone Mobility Flow Analysis (cell 3)

**Cell 3:** `mobility_key()` creates `(year, month, hour, location_id)`. Each valid trip emits a pickup pair using its departure timestamp and origin, and a dropoff pair using its arrival timestamp and destination, in separate RDDs. Both counts are computed with `groupByKey().mapValues(sum)` (equivalently, summing the grouped values with a lambda). The day is intentionally omitted: counts cover a given hour of day across the month, not an individual date or a daily average.

`fullOuterJoin()` combines the counts while retaining pickup-only and dropoff-only keys. Missing counts become zero, and `mapValues(calculate_imbalance)` produces `mobility_imbalance_rdd`:

```text
((year, month, hour, location_id), (pickups, dropoffs, net_flow))
net_flow = dropoffs - pickups
```

A positive value means more arrivals than departures; a negative value means the reverse. 

**Validation (cell 8):** `summarize_flow()` maps each group to seven counters. A single `fold()` sums them element by element, replacing separate group counts and global sums. Assertions check conservation and reject groups with negative counts, zero combined volume or inconsistent net flow.

| Validation metric | Result |
|---|---:|
| Pickup groups | 10,417 |
| Dropoff groups | 10,483 |
| Mobility groups | 11,343 |
| Total pickups / dropoffs | 75,631 each |
| Total net flow | 0 |
| Invalid mobility groups | 0 |

The union contains 860 pickup-only and 926 dropoff-only keys; an inner join would lose these 1,786 groups. All assertions passed.

### 3.3 Origin-Destination Analysis (cell 4)

**Cell 4:** `route_pairs_rdd` associates each pair of endpoint mobility keys with its recorded duration. `groupByKey().mapValues(calculate_route_statistics)` builds `route_stats_rdd`:

```text
((origin_key, destination_key),
 (count, total_duration, min_duration, max_duration))
```

Both endpoints retain their own month and hour, allowing trips across temporal boundaries. The mean is derived as `total_duration / count`, rather than averaging averages.

**Validation (cell 8):** the shared `summarize_statistics()` function verifies trip counts, duration totals and each group’s duration bounds (`count > 0`, `0 < min_duration <= max_duration`, and `count * min_duration <= total_duration <= count * max_duration`) in a single fold per RDD.

**Result:** 75,631 aggregated trips, 85,625,811 seconds of duration both before and after aggregation, and zero invalid groups. All assertions passed. The number of route groups (67,469) is reported in cell 8.

### 3.4 Mobility Integration, Geographic Enrichment and Borough Aggregation (cells 5–7)

**Cell 5:** routes are re-keyed first by origin and then by destination mobility key. Two inner joins attach the corresponding zone indicators. The original route key is restored in `route_mobility_rdd`:

```text
((origin_key, destination_key), (stats, origin_flow, destination_flow))
```

The flows describe all observed trips in the endpoint zone and time category, not just trips on the particular route. Cell 8 confirms 67,469 integrated groups.

**Cell 6:** two joins on the endpoint location IDs attach geographic metadata. Lookup uniqueness has already been checked in cell 1. `enriched_routes_rdd` has the structure:

```text
((origin_key, destination_key),
 ((stats, origin_flow, destination_flow), origin_geo, destination_geo))
```

**Cell 7:** `create_borough_pair()` groups routes by departure period and origin/destination borough. `groupByKey().mapValues(calculate_borough_statistics)` creates `final_mobility_rdd`:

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

### 3.5 Results and Execution Analysis (cells 8–11)

**Cell 8:** `summarize_flow()` and `summarize_statistics()` validate flows and statistics. A shared `add_counters()` combines counters element by element with `fold()` for each RDD. Assertions check total conservation, valid duration bounds and unchanged route cardinality across joins.

| RDD | Groups | Trips | Duration (s) | Invalid |
|---|---:|---:|---:|---:|
| Route statistics | 67,469 | 75,631 | 85,625,811 | 0 |
| Integrated routes | 67,469 | 75,631 | 85,625,811 | 0 |
| Enriched routes | 67,469 | 75,631 | 85,625,811 | 0 |
| Final mobility | 1,276 | 75,631 | 85,625,811 | 0 |

All assertions passed in the latest run. Geographic categories are analyzed separately in the mobility analysis notebook.

**Cell 9:** `json.dumps()` and `saveAsTextFile()` export JSON Lines without collecting the full RDD on the driver. Each export is labeled with a job group, cleared afterwards through `setLocalProperty()`. The latest saved output confirms successful exports to `outputs/baseline/sample_20261216_135215_394096/`:

| Output | Expected records from validated RDDs |
|---|---:|
| `zone_mobility` | 11,343 |
| `enriched_routes` | 67,469 |
| `final_mobility` | 1,276 |

**Cell 10:** prints the full `toDebugString()` lineage and execution summary in the notebook. Eight distinct non-sort shuffle dependencies were observed:

| ShuffledRDD ID | Operation | Cell |
|---:|---|---:|
| 15 | Pickup aggregation | 3 |
| 19 | Dropoff aggregation | 3 |
| 26 | OD aggregation | 4 |
| 33 | Origin mobility join | 5 |
| 40 | Destination mobility join | 5 |
| 47 | Origin geographic join | 6 |
| 54 | Destination geographic join | 6 |
| 58 | Final aggregation | 7 |

The `fullOuterJoin()` introduces no additional shuffle in this run (`PartitionerAwareUnionRDD[23]`), consistent with compatible partitioners (Lab 102, slides 58–61). Input, mobility and route statistics have one partition; integrated routes have three, and enriched and final RDDs have five. The application ID is `local-1797429119539`; Spark UI was available at `http://localhost:4040`. IDs are run-specific, and the final lineage excludes unrelated diagnostic actions.

**Cell 11:** `spark.stop()` completed successfully. All 11 code cells have consecutive execution counts (1–11), with no errors; transformation-only cells need not print outputs.

## 4. Technical considerations and next steps

The pipeline retains four `groupByKey()` aggregations and four distributed joins that cause shuffles. There is no explicit persistence or broadcast in the baseline. Candidate optimizations include partial aggregation, combining pickup/dropoff aggregation, compatible partitioners, broadcasting the small geographic lookup and selective persistence (Labs 101–102). The implemented strategy and structural effects are described in [Optimized Job](04_optimized_job.md); the measured effects are reported in [Performance Analysis](06_performance_analysis.md).

The notebook consolidates diagnostic actions without changing the analytical computation. Internal validation confirms the same totals and bounds as before, and the final lineage still has eight distinct shuffle dependencies. The previous exact comparison of 80,088 key-value pairs against the optimized version passed; the latest local exports should be compared by rerunning [Results Validation](05_results_validation.md). The AWS Scala executables and recorded benchmark results are unchanged.

The eight lineage dependencies are not timing measurements. The full 2023 Scala baseline and optimized applications have now completed on the same `m4.xlarge` cluster with the same submitted resource settings. The distributed [results validation](05_results_validation.md) confirms exact equality of all three full outputs. The [AWS histories](06_performance_analysis.md) show a baseline application duration of 1,737.326 s versus 1,038.710 s for optimized (1.67× speedup). The [mobility analysis](07_mobility_analysis.md) interprets the validated outputs. The local Spark UI snapshot is not the history of the AWS run.
