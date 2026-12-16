# NYC Mobility Analysis — Performance Analysis

**Notebook:** [06_performance_analysis.ipynb](../src/main/python/06_performance_analysis.ipynb)  
**Language:** English | [Italiano](ita/06_performance_analysis_IT.md)  
**Status:** Sample and full 2023 benchmark analyzed; exact output equality confirmed separately.

## 1. Method and configuration

The analysis uses the Spark event logs of the Scala applications deployed in YARN cluster mode on AWS EMR (Spark 4.1.1-amzn-0, Scala 2.13.17, Java 17). Original histories are retained in `event_logs/aws/sample_2023/` and `event_logs/aws/full_2023_xl/`. The portable archive `event_logs/aws/spark_events_portable.zip` contains the same decoded JSON Lines events in standard ZIP DEFLATE format, with SHA-256 hashes of the original compressed segments and decoded bytes in its manifest. The notebook verifies decoded hashes, event counts, application IDs and successful completion without starting Spark or installing Zstandard.

| Dataset | Baseline application ID | Optimized application ID |
|---|---|---|
| Sample (75,631 trips) | `application_1797415409192_0001` | `application_1797415409192_0002` |
| Full 2023 (12 Parquet files, 5.82 GB) | `application_1797357251692_0002` | `application_1797357251692_0001` |

| Property | Sample (both modes) | Full XL (both modes) |
|---|---|---|
| EMR nodes | 1 primary + 2 core, m4.large | 1 primary + 2 core, m4.xlarge |
| Observed peak executors × cores | 1 × 4 | 2 × 2 |
| Executor heap | 4269M | 8 GiB each |
| Executor overhead | Default | 1024 MiB each |
| Driver heap / cores | 2048M / default | 2 GiB / 1 |
| Driver overhead | Default | 512 MiB |
| Dynamic allocation | Enabled | Disabled |
| Default parallelism | Automatic | 192 |
| Optimized keyed partitions | Automatic | 192 |
| Optional diagnostics | Enabled | Disabled |

The two full runs used the same submitted resource settings and the logs confirm identical peak executor allocations. Earlier optimized trials on m4.large failed with heap exhaustion; they are not included in the comparison. The valid-trip cache uses serialized persistence on the full optimized run. See [AWS Deployment](06_aws_deployment.md).

### Partitioning rationale

Lab 102 (slide 50) and Lab 104 (Tuning summary) describe approximately two partitions per execution core as a starting point/lower bound, not a universal optimum. The local sample uses two optimized partitions for one thread. For the full benchmark, 192 was selected as a conservative tuning choice to distribute large keyed intermediates across smaller tasks and reduce the memory pressure of large shuffle groups. With four executor cores, this allows up to four concurrent tasks and 48 waves for a stage with exactly 192 tasks (ignoring scheduling variability). It does not create 192 executors or cores.

The full logs show 1,392 input partitions in the principal scanning stages and 192 partitions in several keyed/shuffle stages; the one-partition lookup stages are different again. The baseline uses Spark's default partitioning with `spark.default.parallelism=192`, and optimized explicitly requests 192 for its keyed operations. Both receive the same configuration. Too many partitions can increase scheduling overhead; the observed very short input tasks illustrate this trade-off. The benchmark demonstrates effectiveness at this configuration, not that 192 is optimal: no controlled partition-count sweep was performed, nor can a particular partition count alone guarantee freedom from memory errors.

## 2. Metrics and results

Elapsed time is ApplicationEnd minus ApplicationStart; it excludes cluster provisioning and EMR step queue time. Stage attempts are counted once by stage ID and attempt number; job references to already available stages are not counted as new executions. Task CPU, executor run time, GC and shuffle metrics are summed over task attempts. GC times of concurrent tasks may overlap. Shuffle read includes local and remote bytes; the remote metric is a subset. Binary units: MiB = 2²⁰ bytes, GiB = 2³⁰ bytes.

| Metric | Sample baseline | Sample optimized | Full baseline | Full optimized |
|---|---:|---:|---:|---:|
| Application duration (s) | 55.73 | 44.47 | 1,737.33 | 1,038.71 |
| Completed jobs | 15 | 16 | 17 | 18 |
| Completed stage attempts | 25 | 21 | 27 | 23 |
| Shuffle-writing stage attempts | 10 | 5 | 10 | 5 |
| Task attempts | 44 | 103 | 5,728 | 3,951 |
| Shuffle write (MiB) | 20.91 | 9.81 | 11,124.32 | 3,896.09 |
| Shuffle read (MiB) | 42.50 | 17.53 | 15,026.90 | 4,863.34 |
| Remote shuffle read (MiB) | 0 | 0 | 7,511.87 | 2,422.79 |
| Executor run time (s) | 51.84 | 57.60 | 6,738.85 | 3,885.16 |
| Executor CPU time (s) | 30.28 | 18.85 | 6,245.01 | 3,407.91 |
| Cumulative task GC (s) | 1.20 | 1.55 | 62.64 | 128.48 |
| Memory/disk spill; unsuccessful tasks | 0 | 0 | 0 | 0 |

Speedup = baseline time / optimized time; time reduction = (baseline time − optimized time) / baseline time.

- **Sample:** 1.25× speedup, 20.2% less application time; all recorded shuffle reads are local to the single executor.
- **Full:** 1.67× speedup, 40.2% less application time (28 min 57 s → 17 min 19 s). Shuffle writes drop 65.0% (10.86 → 3.80 GiB), reads 67.6% (14.67 → 4.75 GiB), remote reads 67.7% (7.34 → 2.37 GiB), task attempts 31.0%, and cumulative CPU time 45.4%.

## 3. DAG and shuffle operations

The notebook compares sample and full application duration and shuffle traffic in one figure. For the full benchmark it displays job and shuffle-writing stage tables, completed-stage timelines, and four stage DAGs: enriched-route and final-mobility exports for each mode. Colored nodes are stages executed during the job; gray nodes are referenced stages not completed during that job. Edges represent dependencies, not measured shuffle volume. Shuffle writes are attributed to operations using call sites checked against the Scala source; both datasets are tabulated, with a chart for the full benchmark.

| Full benchmark operation | Baseline write (MiB) | Optimized write (MiB) |
|---|---:|---:|
| Mobility aggregation | 1,253.71 | 21.89 |
| OD aggregation | 4,602.12 | 1,933.85 |
| Origin mobility join | 916.89 | 930.37 |
| Destination mobility join | 987.25 | 967.25 |
| Geographic enrichment | 2,732.53 | 0.00 |
| Final aggregation | 631.82 | 42.72 |

Combining pickup/dropoff events and using `reduceByKey` with map-side combining substantially reduce aggregation traffic. On the sample, OD aggregation instead writes 1.71 → 2.55 MiB: many keys have few trips, and partial tuples are larger than individual durations. The two large mobility joins remain; the two geographic joins are replaced by local lookup via broadcast of 265 records. The additional `collectAsMap` action explains the extra Spark job (17 → 18 for full), while completed stages and shuffle-writing stages decrease. A job count alone is not a performance measure. Sample task attempts increase from 44 to 103 and cumulative executor run time rises from 51.84 to 57.60 s, while cumulative CPU time falls from 30.28 to 18.85 s.

For the full runs, the enriched-routes export job decreases from 1,119.104 to 529.261 s, including its required upstream work, and the final export job from 130.766 to 77.959 s. Durations are not pure S3 write timings. The course requirement of at least two non-sort shuffles is satisfied by the main job; the local final RDD lineage counts eight baseline versus five optimized shuffle dependencies, a different quantity from runtime stage attempts.

## 4. Task distribution and memory trade-offs

The notebook reports the median, 95th percentile and maximum task durations for the five longest stages of each full run. CPU, executor run time, GC and spill are reported in the application-level table rather than in a separate chart. The longest full baseline stage (S15, dropoff mapping/aggregation) lasts 273.03 s; the longest optimized stage (S15, combined mobility events) lasts 386.07 s, including the first scan/cache-related work. In the latter, the task median is 0.02 s, p95 5.05 s and maximum 204.47 s. These long tails suggest imbalance or other delays, not conclusive evidence of data skew. Several optimized join stages are much shorter than their baseline counterparts.

The optimized full run uses `MEMORY_AND_DISK_SER` for `validTrips` and `MEMORY_AND_DISK` for `zoneMobility`. GC summed over tasks increases from 62.64 to 128.48 s; this is consistent with increased memory-management work but does not isolate its cause. Both successful runs show zero shuffle spill and zero unsuccessful task attempts. Zero shuffle spill does not establish that no persisted block used disk. Event logs do not establish a complete cache-hit rate.

## 5. Conclusion and limitations

Both comparisons show lower total application duration and shuffle traffic with optimized code, despite the extra broadcast preparation job and the full-run GC increase. Exact equality of all three full exported tables was independently verified ([Results Validation](05_results_validation.md)).

There is one successful execution per mode and scale, not a repeated statistical benchmark. Run order, system caches and I/O variability may affect timings. The sample and full configurations differ, so this is not a scaling experiment. Earlier heap failures and the absence of a parameter sweep delimit the conclusions. The observed performance advantage is for the measured workloads and configurations.

**Sources:** course exam instructions; Labs 101, 102 and 104; original AWS Spark event logs; Scala source; executed notebook 06 and full validation report.
