# NYC Mobility Analysis — Optimized RDD Implementation

**Course:** Big Data (81932), University of Bologna — A.Y. 2026/27  
**Companion notebook:** [`04_optimized_job.ipynb`](../src/main/python/04_optimized_job.ipynb)  
**Previous phase:** [Baseline Job](03_baseline_job.md)  
**Language:** English | [Italiano](ita/04_optimized_job_IT.md)  
**Status:** Implemented; the latest local aggregate validation passed. Prior exact sample and full-output equivalence and AWS performance evaluation completed (16 December 2026).

## 1. Purpose and scope

The optimized implementation preserves the baseline's cleaning rules, analytical keys, indicators and output structures while reducing shuffle dependencies, limiting recomputation and controlling partitioning. The [exam project instructions](../readmes/project.md) require exactly equivalent results and a performance evaluation of both Scala implementations on AWS.

This document focuses on implementation differences. Indicator definitions, input quality and sampling decisions are described in [Baseline Job](03_baseline_job.md), [Data Understanding](01_data_understanding.md) and [Sample Preparation](02_sample_preparation.md).

## 2. Inputs and environment

Both jobs use the same 75,631-trip sample (January and July 2023, 3.17 MB including lookup and auxiliary files), the 265-record geographic lookup and five trip attributes. This development sample is separate from the full benchmark, which covers January–December 2023 (5.82 GB). The local Dev Container runs Spark 4.2.0 with `local[1]`. `NUM_PARTITIONS = sc.defaultParallelism * 2` configures two partitions for optimized keyed operations (two per execution thread), following the rule of thumb in Lab 102, slide 50. This is an initial development configuration, not an experimentally proven optimum.

## 3. Implementation and results

### 3.1 Setup and Data Preparation (cells 1–2)

Cell 1 retains the baseline input projection and geographic ID uniqueness check, adding the partition configuration and `StorageLevel` import. Cell 2 persists `valid_trips_rdd` with `MEMORY_AND_DISK` after applying the unchanged cleaning predicate. Its `count()` materializes the RDD; all 75,631 trips pass.

Persistence allows the filtered records to be reused by flow aggregation, route aggregation and validation without repeating their upstream transformations while cached partitions remain available. The storage level supports disk storage when memory is insufficient. Persistence itself is lazy and has a resource cost (Lab 102, slides 77–79).

### 3.2 Zone Mobility Flow Analysis (cell 3)

Cell 3 replaces separate pickup/dropoff aggregations and `fullOuterJoin()` with one `flatMap()` and `reduceByKey(merge_flows, numPartitions=NUM_PARTITIONS)`. Each trip produces two events using its respective endpoint timestamp and location:

```text
(pickup_key, (1, 0))
(dropoff_key, (0, 1))
```

The merge function sums both components. Associativity and commutativity enable map-side aggregation, retaining keys with only pickups or only dropoffs without an outer join. The temporal key remains `(year, month, hour, location_id)` (hour of day across the month). See Lab 101, slides 30, 33–34.

The same cell uses `mapValues()` to derive `(pickups, dropoffs, dropoffs - pickups)` while preserving the partitioner. The resulting `mobility_imbalance_rdd` is persisted with `MEMORY_AND_DISK` because it is reused for validation, two mobility joins and export. Cell 8 applies the same `fold()` validation as the baseline, and cell 10 inspects the flow lineage.

| Metric | Baseline | Optimized |
|---|---:|---:|
| Pickup groups | 10,417 | 10,417 |
| Dropoff groups | 10,483 | 10,483 |
| Mobility groups | 11,343 | 11,343 |
| Pickups / dropoffs | 75,631 each | 75,631 each |
| Global net flow | 0 | 0 |
| Invalid mobility groups | 0 | 0 |
| Flow shuffle dependencies | 2 | 1 |

### 3.3 Origin-Destination Analysis (cell 4)

Cell 4 replaces `groupByKey()` with `reduceByKey(merge_route_statistics, ...)`. Each trip initializes `(1, duration, duration, duration)` for its original OD key. The merge sums counts and durations and combines minima/maxima. Partial statistics can be computed before shuffling, rather than retaining individual durations. The output structure `(count, total_duration, min_duration, max_duration)` is unchanged.

This replacement retains one shuffle. On the sample, 75,631 trips form 67,469 groups (1.12 trips per group on average), so aggregation opportunities are limited and the larger intermediate tuples may offset savings. Shuffle volume must be measured, not assumed to decrease.

Cell 8 consolidates the same count, duration and bounds checks as the baseline in the shared summary function. Both duration totals equal 85,625,811 seconds, trip conservation holds and no invalid route groups are found.

### 3.4 Mobility Integration, Geographic Enrichment and Borough Aggregation (cells 5–7)

**Cell 5 — Controlled partitioning.** Two distributed joins still attach origin and destination mobility indicators. Both specify `numPartitions=NUM_PARTITIONS`; the output has two partitions rather than the baseline's three. `mapValues()` preserves the flow partitioner, but route re-keying with `map()` does not preserve the previous partitioner. The observed lineage contains two join shuffles; equal partition counts alone do not eliminate redistribution (Lab 102, slides 57–63). The larger mobility RDD is not collected for broadcasting.

**Cell 6 — Broadcast geographic enrichment.** `zones_rdd.collectAsMap()` gathers only the 265 unique lookup records. `sc.broadcast()` distributes this read-only dictionary, and `enrich_route()` retrieves both endpoint descriptions locally through `.value`. This replaces two distributed joins with a single `map()` transformation, removing two shuffle dependencies while preserving the nested output structure. All retained endpoint IDs belong to the lookup, so direct dictionary access is appropriate. Broadcast still entails data distribution, but no route shuffle (Lab 102, slides 81–82).

**Cell 7 — Partial borough aggregation.** The baseline's `create_borough_pair()` semantics are retained. `reduceByKey(merge_borough_statistics, ...)` sums trip counts, duration totals and both trip-count-weighted net-flow numerators, while retaining duration extrema. The departure-based borough key and all six value components are unchanged. With 67,469 enriched groups aggregated into 1,276 final groups (52.88 input records per group on average), this stage offers greater potential for partial aggregation than OD aggregation, subject to key distribution across partitions.

### 3.5 Results and Execution Analysis (cells 8–11)

**Cell 8:** the same validation code as the baseline checks flow conservation, trip and duration totals, duration bounds and join cardinality. All checks pass:

| RDD | Groups | Trips | Duration (s) | Invalid |
|---|---:|---:|---:|---:|
| Route statistics | 67,469 | 75,631 | 85,625,811 | 0 |
| Integrated routes | 67,469 | 75,631 | 85,625,811 | 0 |
| Enriched routes | 67,469 | 75,631 | 85,625,811 | 0 |
| Final mobility | 1,276 | 75,631 | 85,625,811 | 0 |

Geographic categories are analyzed separately in the mobility analysis notebook.

**Cell 9:** distributed JSON Lines exports retain the baseline format: `zone_mobility` (11,343 records), `enriched_routes` (67,469) and `final_mobility` (1,276). The saved output confirms the path `outputs/optimized/sample_20261216_140909_775852/`, and the code uses `optimized_export_` job groups. The corresponding baseline run is `outputs/baseline/sample_20261216_135215_394096/`. Both latest local applications passed aggregate validation; rerun notebook 05 to compare these exact exports.

**Cell 10:** prints the full lineage and partition summary; see Section 4.

**Cell 11:** `unpersist()` releases the two persisted RDDs, `zones_broadcast.destroy()` releases the broadcast, and `spark.stop()` terminates the application. The saved output confirms successful cleanup and shutdown. All 11 code cells have consecutive execution counts (1–11) and no error outputs in the inspected notebook.

## 4. Observed execution structure

The latest inspected local baseline and optimized lineages contain the following distinct `ShuffledRDD` instances:

| Operation | Baseline IDs | Optimized IDs |
|---|---|---|
| Zone flow aggregation | 15, 19 | 16 |
| OD aggregation | 26 | 21 |
| Origin mobility join | 33 | 28 |
| Destination mobility join | 40 | 35 |
| Origin geographic join | 47 | — |
| Destination geographic join | 54 | — |
| Final aggregation | 58 | 40 |
| **Total** | **8** | **5** |

The observed reduction is **37.5%** in distinct shuffle dependencies of the final lineage, not in elapsed time or bytes shuffled. IDs are run-specific. The optimized application ID is `local-1797430135702`; Spark UI was available at `http://localhost:4040` during the run.

| RDD | Baseline partitions | Optimized partitions |
|---|---:|---:|
| Input | 1 | 1 |
| Mobility imbalance | 1 | 2 |
| Route statistics | 1 | 2 |
| Integrated routes | 3 | 2 |
| Enriched routes | 5 | 2 |
| Final mobility | 5 | 2 |

The joins still have intermediate four-partition unions in the optimized lineage; their outputs have two partitions. Fewer partitions are not inherently faster. Parallelism and task sizes must be assessed on AWS.

The optimized lineage shows both persisted RDDs fully cached at inspection time: `valid_trips_rdd` (1474.4 KiB) and `mobility_imbalance_rdd` (90.6 KiB), one and two cached partitions respectively, with zero disk storage. This measures cached blocks, not total application memory or shuffle spill.

## 5. Validation and AWS deployment

The latest aggregate checks agree with the baseline, and the final lineages still contain eight and five distinct shuffle dependencies. The previous independent comparison of sample exports confirmed exact equivalence, independently of record order and file count. Rerun [Results Validation](05_results_validation.md) for the latest local exports. The Scala implementation and AWS benchmark are unchanged.

### Scala deployment

The local PySpark notebook uses `MEMORY_AND_DISK` for both persisted RDDs. The final Scala benchmark uses `MEMORY_AND_DISK_SER` for `validTrips` in `MobilityApp.scala` and retains `MEMORY_AND_DISK` for `zoneMobility` in `OptimizedJob.scala`. Explicit optimized keyed operations use `spark.mobility.partitions` (192 in the full benchmark). Both full applications disable extra diagnostic actions through `spark.mobility.validate=false`; geographic lookup checks remain active. The optimized application releases the cached RDDs and broadcast lookup after export.

Exploratory optimized full runs on `m4.large` failed with heap exhaustion, including a serialized-cache attempt. Both modes subsequently completed on the same `m4.xlarge` cluster using two executors with 8 GiB heap each. This is the benchmark to compare; the earlier trials are not equivalent hardware comparisons. All three full output tables passed exact distributed validation. The full benchmark shows 1.67× speedup (40.2% shorter application duration), 65.0% less shuffle write and 67.6% less shuffle read. The five local shuffle dependencies describe logical lineage; the ten versus five shuffle-writing stage attempts on AWS are runtime measurements. See [Performance Analysis](06_performance_analysis.md) for the configuration, partitioning rationale, memory trade-offs and limitations.
