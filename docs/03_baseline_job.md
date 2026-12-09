# NYC Mobility Analysis — Baseline RDD Implementation

**Course:** Big Data (81932), University of Bologna — A.Y. 2026/27  
**Project:** NYC Mobility Analysis  
**Companion notebook:** [`src/main/python/03_baseline_job.ipynb`](../src/main/python/03_baseline_job.ipynb)  
**Previous phases:** [Data Understanding](01_data_understanding.md) · [Sample Preparation](02_sample_preparation.md)  
**Language:** English | [Italiano](03_baseline_job_IT.md)  
**Status:** Baseline on the sample completed and validated locally (cells 1–17). Optimized comparison and AWS benchmarks remain pending.

## 1. Purpose and scope

The baseline is the reference implementation of the approved Spark job. It analyzes zone flows, route statistics and borough-level mobility indicators. The future optimized version must produce exactly the same results. Parquet is read through the DataFrame API, while the analytical computation uses RDDs.

## 2. Inputs and execution environment

| Input | Repository-relative path |
|---|---|
| Trip sample | `datasets/sample/trips/` |
| Geographic lookup | `datasets/sample/taxi_zone_lookup.csv` |

Environment: PySpark 4.2.0, Docker Dev Container, repository mounted at `/workspace`, master `local[2]`. The sample contains 153,410 trips from January and July of 2023 and 2024 (6.77 MB overall). See the previous phases for data sources, verification of the 11.6 GB dataset, normalization and sampling. All results in this document refer to the sample.

## 3. Notebook steps and findings

### 3.1 Part 1 — Setup and Data Preparation

#### 3.1.1 Spark Initialization — Cell 1

`SparkSession` handles Parquet reading; `SparkContext` (`sc`) is used for the lookup RDD. `local[2]` permits two concurrent local tasks, not two physical workers. The session started successfully despite Java/Log4j warnings. Both implementations should be tested under comparable configurations.

#### 3.1.2 Dataset Loading and RDD Conversion — Cell 2

`pickup_datetime`, `dropoff_datetime`, `PULocationID`, `DOLocationID`, `trip_time` and `trip_miles` are selected before conversion through `.rdd` into `trips_rdd`. Projection limits the fields read and transferred to RDD processing. Distance is retained but is not used in the baseline indicators.

**Result:** 153,410 records, 6 selected columns and 2 initial partitions, compared with 12 physical Parquet files.

#### 3.1.3 Geographic Lookup Loading — Cell 3

`sc.textFile()` and `mapPartitions()` with `csv.reader` read the CSV, excluding the header and empty rows. `zones_rdd` contains 265 records in the form:

```text
(LocationID, (Borough, Zone, ServiceZone))
```

The integer key supports geographic joins. Key uniqueness is checked in cell 12.

#### 3.1.4 Data Cleaning and Validation — Cell 4

`valid_trips_rdd` is obtained through `filter(is_valid_trip)`: non-null, chronologically ordered timestamps, positive recorded duration and IDs present in the lookup. Only the small ID set is collected to the driver with `collect()`, without explicit broadcast.

**Result:** 153,410 original trips, 153,410 valid trips, 0 removed. These rules follow the [cleaning policy](01_data_understanding.md), adding lookup membership. Duplicate records, upper duration limits, exact agreement between recorded duration and timestamps, and distance are not checked. Zero-distance trips remain eligible for these indicators.

### 3.2 Part 2 — Zone Mobility Flow Analysis

#### 3.2.1 Pickup Flow Aggregation — Cell 5

`mobility_key()` constructs the key `(year, month, hour, location_id)`. Each trip produces a `(pickup_key, 1)` pair, aggregated with `groupByKey().mapValues(lambda values: sum(values))` into `pickup_flows_rdd`.

**Result:** 20,923 groups. `((2023, 7, 0, 230), 23)` means 23 sampled departures from zone 230 between midnight and 01:00 across July 2023. The key omits the day: counts are monthly totals by hour-of-day category, not daily averages.

#### 3.2.2 Dropoff Flow Aggregation — Cell 6

The same aggregation produces `dropoff_flows_rdd`, using arrival timestamp and destination zone. A trip can contribute to different hours, months or years for pickup and dropoff.

**Result:** 21,034 groups, 111 more than pickup groups. The difference concerns distinct keys, not total events.

#### 3.2.3 Mobility Imbalance Analysis — Cell 7

`fullOuterJoin()` also preserves keys present in only one RDD. Missing counts become zero and `net_flow = dropoffs - pickups` is computed:

```text
((year, month, hour, location_id), (pickups, dropoffs, net_flow))
```

**Result:** 22,727 groups in `mobility_imbalance_rdd`. The cardinalities imply 19,230 common keys, 1,693 pickup-only keys and 1,804 dropoff-only keys; an inner join would exclude 3,497 groups (15.4%).

| Sample examples: July 2023, hour 0 | Pickups | Dropoffs | Net flow |
|---|---:|---:|---:|
| Zone 230 | 23 | 17 | -6 |
| Zone 188 | 14 | 20 | +6 |
| Zone 150 | 3 | 3 | 0 |

A positive value means more arrivals, a negative value more departures, and zero equal counts. It does not measure vehicle availability.

#### 3.2.4 Mobility Flow Validation — Cell 8

| Check | Result |
|---|---:|
| Valid trips | 153,410 |
| Total pickups | 153,410 |
| Total dropoffs | 153,410 |
| Global net flow | 0 |

All assertions passed: each trip contributes one departure and one arrival. Zero global net flow does not imply balance within individual zones.

### 3.3 Part 3 — Origin-Destination Analysis

#### 3.3.1 Origin-Destination Aggregation — Cell 9

Each trip is associated with its origin and destination temporal-geographic keys. `groupByKey()` and `mapValues(calculate_route_statistics)` produce `route_stats_rdd`:

```text
((origin_key, destination_key),
 (count, total_duration, min_duration, max_duration))
```

Durations are in seconds. Keeping both keys enables subsequent joins; retaining integer counts and sums avoids averaging averages and supports exact comparison.

**Result:** 136,621 groups, approximately 1.123 trips per group. Actual examples from July 2023:

| Origin (zone, hour) | Destination (zone, hour) | Trips | Total (s) | Min (s) | Max (s) |
|---|---|---:|---:|---:|---:|
| 208, 0 | 183, 1 | 1 | 492 | 492 | 492 |
| 188, 0 | 76, 0 | 3 | 3751 | 1066 | 1355 |
| 223, 0 | 223, 0 | 1 | 202 | 202 | 202 |

The first example crosses an hour boundary; the second has a mean duration of 20.84 minutes; the third stays within one zone. This is not a ranking. At least 119,832 groups (87.71%) contain one trip: a lower bound derived from `2 × 136,621 − 153,410`, not a measured count. Fine-grained keys and the small sample limit route-level inference and may reduce the benefit of local preaggregation.

#### 3.3.2 Route Statistics Validation — Cell 10

| Check | Original | Aggregated |
|---|---:|---:|
| Trips | 153,410 | 153,410 |
| Total duration (s) | 174,940,270 | 174,940,270 |

Invalid groups: 0. All three assertions passed, checking conservation of trips and durations and consistency of counts and bounds (`count > 0`, `0 < min <= max`, `count * min <= total <= count * max`). The overall sample mean duration is 1,140.34 s, or 19.01 minutes.

### 3.4 Part 4 — Mobility Indicators Integration

#### 3.4.1 Route and Mobility Flow Join — Cell 11

`route_stats_rdd` is re-keyed by origin, joined to `mobility_imbalance_rdd` with `join()`, then re-keyed by destination and joined to the same RDD again. An inner join is appropriate because both endpoints originate from the same valid trips and must have matching indicators. The original route key is restored in `route_mobility_rdd`:

```text
((origin_key, destination_key), (route_stats, origin_flow, destination_flow))
```

**Result:** 136,621 groups, unchanged after the joins. Actual example:

```text
(((2023, 7, 0, 158), (2023, 7, 0, 186)),
 ((1, 875, 875, 875), (10, 9, -1), (13, 9, -4)))
```

One 875 s trip connects zones 158 and 186 in the 00:00–01:00 interval of July 2023. Their net flows are -1 and -4: both have more departures than arrivals. Flows refer to all trips in the corresponding zone group, not only to the route under consideration. Preservation of cardinality and totals is checked in cell 14.

#### 3.4.2 Geographic Enrichment — Cell 12

Lookup ID uniqueness is checked using `count()` and `keys().distinct().count()` (assertion passed). Two joins on `LocationID` add the borough, zone name and service zone of both endpoints. `enriched_routes_rdd` retains the route key:

```text
((origin_key, destination_key),
 ((route_stats, origin_flow, destination_flow), origin_geo, destination_geo))
```

**Result:** 136,621 groups. The first record describes a trip from Two Bridges/Seward Park (zone 232, Manhattan) to Flatiron (zone 90, Manhattan), departing in hour 17 and arriving in hour 18 of July 2023. It lasts 1,432 s (23.87 min); net flows are +3 and +15. Geographic information makes the statistics interpretable without changing their definitions. Special categories such as EWR or IDs with nonstandard geography (e.g., 265) remain included and require separate consideration.

#### 3.4.3 Final Aggregation — Cell 13

Enriched routes are aggregated through `groupByKey().mapValues(calculate_borough_statistics)` into `final_mobility_rdd`. The departure period defines the groups; the arrival period remains available in the detailed route RDD.

```text
((year, month, hour, origin_borough, destination_borough),
 (total_count, total_duration, min_duration, max_duration,
  weighted_origin_net_flow, weighted_destination_net_flow))
```

For each route group `i`, containing `n_i` trips, the algorithm sums counts and durations, derives extrema, and accumulates `n_i * origin_net_flow_i` and `n_i * destination_net_flow_i`. Means are calculated after aggregation:

```text
mean_duration = total_duration / total_count
mean_origin_net_flow = weighted_origin_net_flow / total_count
mean_destination_net_flow = weighted_destination_net_flow / total_count
```

The two weighted means describe the net flows of zones associated with trips, not the overall net flow of the boroughs. Directly summing route-level net flows would repeatedly count zones. Destination net flow refers to each route's own arrival interval, even though the final key uses departure time. Integer numerators preserve exact, mergeable statistics.

**Result:** 2,535 final groups compared with 136,621 detailed groups (98.14% fewer groups, not trips). Actual example:

```text
((2023, 1, 23, 'Manhattan', 'Manhattan'),
 (484, 373843, 140, 6073, -2632, -540))
```

In the January 2023 sample, 484 trips within Manhattan start between 23:00 and midnight. Their mean duration is 12.87 min (min 2.33; max 101.22). The weighted mean net flows are -5.44 at origin and -1.12 at destination.

A comparison from the output for the same departure period (July 2024, hour 22–23):

| Indicator | Manhattan → Manhattan | Brooklyn → Manhattan |
|---|---:|---:|
| Trips | 569 | 71 |
| Mean duration (min) | 14.58 | 27.97 |
| Weighted mean origin net flow | -5.01 | -0.70 |
| Weighted mean destination net flow | -1.41 | -1.80 |

In the sample, the second category has nearly twice the mean duration. This descriptive comparison does not establish congestion, causality or a general relationship between imbalance and duration. Raw net flows also depend on observed volumes; comparisons across periods require attention to temporal coverage. `take(10)` previews are not rankings.

### 3.5 Part 5 — Results and Execution Analysis

#### 3.5.1 Final Validation — Cell 14

`summarize_statistics()` uses `map()` and `fold()` to obtain the group count, trip count, total duration and invalid-group count with one action per RDD. All assertions passed:

| RDD | Groups | Trips | Total duration (s) | Invalid groups |
|---|---:|---:|---:|---:|
| `route_stats_rdd` | 136,621 | 153,410 | 174,940,270 | 0 |
| `route_mobility_rdd` | 136,621 | 153,410 | 174,940,270 | 0 |
| `enriched_routes_rdd` | 136,621 | 153,410 | 174,940,270 | 0 |
| `final_mobility_rdd` | 2,535 | 153,410 | 174,940,270 | 0 |

The joins preserve cardinality and totals; the final aggregation reduces the group count without changing the totals. Observed categories are Bronx, Brooklyn, Manhattan, Queens, Staten Island, EWR (Newark Airport) and N/A (unidentified geography). The last two remain included but must be distinguished from the five boroughs in the analysis. Global checks do not replace exact output comparison.

#### 3.5.2 Result Export — Cell 15

`json.dumps()` and `saveAsTextFile()` export RDDs as JSON Lines in separate directories for each run (`outputs/baseline/sample_<run_id>/`), without collecting the data on the driver (Lab 101, slide 40). The three outputs are `zone_mobility` (22,727 records), `enriched_routes` (136,621) and `final_mobility` (2,535), with expected cardinalities taken from the validated RDDs. Record order and the number of `part-*` files are not equality criteria. Generated outputs can be excluded from Git using `/outputs/`.

The first export reached the end of the loop, but `sc.clearJobGroup()` caused an `AttributeError`. The correction uses `sc.setLocalProperty(..., None)` for `spark.jobGroup.id`, `spark.job.description` and `spark.job.interruptOnCancel`. The Spark UI confirms completion of all three export jobs (37–39). The corrected cell completed successfully and the exported files were read back successfully, as confirmed by the project author.

#### 3.5.3 RDD Lineage and Shuffle Inspection — Cell 16

`toDebugString()` displays the dependencies of `final_mobility_rdd`. Counting distinct `ShuffledRDD` IDs identifies **8 non-sort shuffle dependencies**:

| ID | Operation | Cell |
|---:|---|---:|
| 20 | Pickup aggregation | 5 |
| 26 | Dropoff aggregation | 6 |
| 40 | Origin-destination aggregation | 9 |
| 53 | Origin mobility join | 11 |
| 60 | Destination mobility join | 11 |
| 75 | Origin geographic join | 12 |
| 82 | Destination geographic join | 12 |
| 88 | Final aggregation | 13 |

The cell 7 `fullOuterJoin()` adds no shuffle: the lineage shows `PartitionerAwareUnionRDD[32]`, consistent with reuse of the aggregation partitioners. IDs are execution-specific; the diagnostic `distinct()` is outside the final lineage. The requirement of at least two non-sort shuffles is supported by the job structure; actual volumes will be checked using stage metrics.

Observed configuration: `local[2]`, default parallelism 2; 2 partitions for input, mobility imbalance and route statistics, 10 for enriched routes and final mobility. Automatic join parallelism increases the partition count, not the available cores.

**Spark UI (9 December 2026).** The file `NYC Mobility - Baseline Job - Spark Jobs.pdf`, pages 1–3, shows 40 completed jobs (FIFO). Page 1 reports:

| Export job | ID | UI duration | Executed stages | Skipped stages | Successful tasks |
|---|---:|---:|---:|---:|---:|
| `zone_mobility` | 37 | 0.3 s | 1 | 2 | 2/2 |
| `enriched_routes` | 38 | 1 s | 1 | 7 | 10/10 |
| `final_mobility` | 39 | 0.4 s | 1 | 8 | 10/10 |

Skipped stages are consistent with reuse of shuffle outputs produced by earlier actions, even without explicit caching. These timings cover only export jobs with previously computed dependencies, not end-to-end execution. The Jobs page does not report Shuffle Read/Write or spill and is not a Spark History event log.

#### 3.5.4 Stop Spark Session — Cell 17

`spark.stop()` was executed successfully after capturing the Spark UI, closing the application and releasing its resources (confirmed by the project author).

## 4. Distributed computation and optimization considerations

The eight dependencies observed in cell 16 arise from four aggregations and four joins, not artificial shuffles. Techniques from Lab 102 (slides 53–63, 77–81) to evaluate in the optimized version are partial aggregation with `reduceByKey()`/`aggregateByKey()`, partitioner reuse, broadcasting the geographic lookup (265 records), selective persistence and partition-count configuration. The analytical baseline pipeline uses no explicit caching or broadcast.

The PySpark baseline on the sample is the functional reference. Exact key-value comparison of all three outputs with the optimized version remains necessary, followed by benchmarking the two Scala applications on the full dataset under comparable conditions, using Spark History and stage metrics (durations, shuffle read/write, spill). Mobility analysis on the full dataset is a later phase; sample results do not establish causal relationships.
