# NYC Mobility Analysis

**Big Data Exam Project — University of Bologna (Course 81932, A.Y. 2026/27)**

## Overview

NYC Mobility Analysis investigates urban mobility patterns using New York City High Volume For-Hire Vehicle (HVFHV) trip records. The project combines zone-level pickup and dropoff flows with origin–destination trip volumes and travel-time statistics, comparing mobility across hours of the day, months and geographic areas during 2023.

The approved analytical job is implemented with Apache Spark RDDs. Two versions (baseline and optimized) were developed locally and deployed as a Scala application on AWS Virtual Lab. Exact equivalence has been verified on the development sample; full-dataset equivalence is still to be checked.

## Dataset

**Source:** [NYC Taxi and Limousine Commission (TLC) — Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page).

| Input | Description |
|---|---|
| Full trip dataset | 12 monthly HVFHV Parquet files (January–December 2023), approximately 5.82 GB based on verified HTTP metadata |
| Geographic lookup | [Taxi Zone Lookup CSV](https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv), 265 unique location IDs |
| Local development sample | 153,410 trips, 24 columns, 12 Parquet files, 6.77 MB including lookup and auxiliary files |

The full dataset exceeds the course minimum of 5 GB, and the sample is within the 10 MB limit. The development sample uses January and July of 2023 and 2024, with a sampling fraction of 0.002 and seed 42. The 2024 records are used exclusively for local development and sample validation (including the AWS sample test); they are not part of the 2023 production benchmark. The sample is not intended to be statistically representative of the benchmark year.

<details>
<summary>Direct download links — all 12 monthly Parquet files for 2023</summary>

| Month | 2023 |
|---|---|
| 01 | [2023-01](https://d37ci6vzurychx.cloudfront.net/trip-data/fhvhv_tripdata_2023-01.parquet) |
| 02 | [2023-02](https://d37ci6vzurychx.cloudfront.net/trip-data/fhvhv_tripdata_2023-02.parquet) |
| 03 | [2023-03](https://d37ci6vzurychx.cloudfront.net/trip-data/fhvhv_tripdata_2023-03.parquet) |
| 04 | [2023-04](https://d37ci6vzurychx.cloudfront.net/trip-data/fhvhv_tripdata_2023-04.parquet) |
| 05 | [2023-05](https://d37ci6vzurychx.cloudfront.net/trip-data/fhvhv_tripdata_2023-05.parquet) |
| 06 | [2023-06](https://d37ci6vzurychx.cloudfront.net/trip-data/fhvhv_tripdata_2023-06.parquet) |
| 07 | [2023-07](https://d37ci6vzurychx.cloudfront.net/trip-data/fhvhv_tripdata_2023-07.parquet) |
| 08 | [2023-08](https://d37ci6vzurychx.cloudfront.net/trip-data/fhvhv_tripdata_2023-08.parquet) |
| 09 | [2023-09](https://d37ci6vzurychx.cloudfront.net/trip-data/fhvhv_tripdata_2023-09.parquet) |
| 10 | [2023-10](https://d37ci6vzurychx.cloudfront.net/trip-data/fhvhv_tripdata_2023-10.parquet) |
| 11 | [2023-11](https://d37ci6vzurychx.cloudfront.net/trip-data/fhvhv_tripdata_2023-11.parquet) |
| 12 | [2023-12](https://d37ci6vzurychx.cloudfront.net/trip-data/fhvhv_tripdata_2023-12.parquet) |

</details>

Original files are downloaded locally as needed and excluded from Git. The 12 benchmark files and the debugging sample are available on S3 for distributed execution. All 12 benchmark files have been checked for the five required columns and compatible types. The geographic IDs are normalized to `long` before combining the monthly inputs.

## Analytical pipeline

1. **Data preparation:** read the required Parquet columns and filter records using timestamp, positive duration and geographic ID checks.
2. **Zone mobility:** aggregate pickups and dropoffs by year, month, hour of day and zone; compute net flow as dropoffs minus pickups.
3. **Origin–destination analysis:** calculate trip counts and total, minimum and maximum durations for each pair of endpoint mobility keys.
4. **Mobility integration:** join routes with origin and destination flow indicators and geographic metadata.
5. **Final aggregation:** summarize counts, duration statistics and trip-weighted endpoint net flows by pickup period and origin/destination borough.

The revised local baseline preserves 153,410 valid trips and 174,940,270 seconds of total duration. Its final RDD lineage contains eight distinct non-sort shuffle dependencies, exceeding the course minimum of two. This is a local structural observation, not a measurement of the Scala execution on AWS.

| Output | Sample records |
|---|---:|
| `zone_mobility` | 22,727 |
| `enriched_routes` | 136,621 |
| `final_mobility` | 2,535 |

Net flows describe completed trip records, not passenger counts, vehicle availability or unmet demand. The final analysis will distinguish the five NYC boroughs from special geographic categories.

## Optimization and evaluation

The baseline uses straightforward `groupByKey()` aggregations and distributed joins. The optimized version implements partial aggregation with `reduceByKey()`, combining pickup and dropoff aggregation, compatible partitioning, broadcast geographic enrichment and selective persistence.

Both local jobs use `local[4]`; the optimized keyed operations use `NUM_PARTITIONS = sc.defaultParallelism * 2` (eight partitions, following Lab 102, slide 50). The baseline retains automatic partitioning. The 15 December sample runs have eight and five distinct shuffle dependencies respectively, with sixteen and eight final partitions. These are structural observations, not measured speedups.

Both versions must produce exactly the same analytical results. Notebook 05 verifies six implementations on the same development sample: Python baseline and optimized, Scala baseline and optimized locally, and Scala baseline and optimized on AWS. All 15 comparisons against the Python baseline (five candidates for each of the three outputs) passed, covering 809,415 candidate key-value comparisons. The full-dataset comparison remains pending.

Both Scala versions completed on AWS using the development sample and the full 2023 input. The first full-scale trials on `m4.large` exposed executor heap exhaustion in the optimized implementation; the final comparison uses a larger cluster and identical submitted resource settings for both versions.

### Full AWS benchmark configuration

| Setting | Both versions |
|---|---|
| Cluster | 1 primary + 2 core `m4.xlarge` instances |
| Spark deployment | EMR Spark 8.1.0, YARN cluster mode |
| Executors | 2, each with 2 cores and 8 GiB heap |
| Executor memory overhead | 1024 MiB |
| Driver | 1 core, 2 GiB heap, 512 MiB overhead |
| Dynamic allocation | Disabled |
| Default parallelism | 192 |
| Optimized keyed operations | 192 configured partitions |
| Extra diagnostic validation | Disabled in both full runs |
| Output prefix | `outputs/full_2023_xl/` on S3 |

The full optimized Scala job uses `MEMORY_AND_DISK_SER` for valid trips and `MEMORY_AND_DISK` for zone mobility; the baseline does not persist these RDDs. Both full applications completed on 15 December 2026. Their original Spark event logs were exported from HDFS to S3; sample histories are retained as ZIP archives. Actual resource allocations, execution times, DAGs, shuffle traffic, stage/task durations, skew and spill must be verified from the histories before drawing performance conclusions. Full-output equivalence and mobility interpretation remain separate tasks.

## Technology stack

Apache Spark / PySpark (local notebooks), Scala and Gradle (application and JAR), Docker and VS Code Dev Containers (development), Amazon S3 and AWS Virtual Lab (distributed execution), Spark UI and History Server (performance evaluation).

## Getting started

Prerequisites: Docker and VS Code with the Dev Containers extension.

1. Open the repository in VS Code and select **Dev Containers: Reopen in Container**. The project is mounted at `/workspace`.
2. Open the notebooks in `src/main/python/` using the container's Python kernel.
3. Run `01_data_understanding.ipynb` to explore January 2024 as a separate development and data-quality check. Missing source files are downloaded automatically.
4. Run `02_sample_preparation.ipynb` to check source metadata, download the source files, verify the required schemas and validate or generate the development sample. The 2023 subset is the input for the full benchmark. Required monthly files and lookup are downloaded if needed; the existing sample is reused.
5. Run `03_baseline_job.ipynb` to execute and validate the baseline on the sample. The three JSON Lines outputs are written under `outputs/baseline/sample_<run_id>/`.
6. Run `04_optimized_job.ipynb` to generate the optimized outputs under `outputs/optimized/sample_<run_id>/`.
7. Run the Scala application in both modes on the sample and collect the corresponding AWS sample outputs. Notebook 05 expects the Python outputs under `outputs/baseline/` and `outputs/optimized/`, local Scala outputs under `outputs/scala/`, and downloaded AWS sample outputs under `outputs/aws/sample/`.
8. Run `05_results_validation.ipynb` to compare all six sample implementations. Generated outputs are ignored by Git; regenerate or download them after a fresh clone.
9. Use `src/main/scala/mobility/MobilityApp.scala` as the entry point for the AWS application. The Gradle JAR is built with `./gradlew clean jar` inside the Dev Container. Its arguments are mode (`baseline` or `optimized`), output root, lookup path, and one or more trip input paths. AWS authentication on EMR relies on the instance roles. Keep local AWS credentials private and do not distribute artifacts containing active credentials.
10. Use `06_performance_analysis.ipynb` for the event-log analysis. The current notebook analyzes the sample ZIP histories; support for the full benchmark's original `.zstd` logs and the full mobility analysis are still pending.

The first two notebooks perform data exploration and preparation. The main analytical job runs on the small sample for local development. Each notebook should be saved with all cells executed before submission. The Scala application has been deployed successfully. The detailed AWS deployment guide is being finalized.

## Repository structure

```text
.
├── .devcontainer/          # Local development configuration
├── aws/                    # AWS configuration templates
├── datasets/
│   ├── lookup/             # Geographic lookup
│   ├── raw/                # Downloaded source data (ignored by Git)
│   └── sample/             # Development sample and lookup
├── docs/                   # English technical documentation
│   └── ita/                # Italian translations
├── history/                # Local Spark History Server storage (ignored by Git)
├── event_logs/aws/         # Spark event logs retained for analysis
│   ├── sample/             # Sample History Server ZIP archives
│   └── full_2023_xl/       # Original full benchmark event-log directories
├── outputs/                # Generated results (ignored by Git)
├── readmes/                # Course instructions and lab material
├── src/main/
│   ├── python/             # Development notebooks
│   └── scala/              # Application source and lab utilities
├── build.gradle
├── docker-compose.yml
└── README.md
```

## Documentation

| Phase | Notebook | English | Italiano |
|---|---|---|---|
| 01 — Data Understanding | [Notebook](src/main/python/01_data_understanding.ipynb) | [EN](docs/01_data_understanding.md) | [IT](docs/ita/01_data_understanding_IT.md) |
| 02 — Sample Preparation | [Notebook](src/main/python/02_sample_preparation.ipynb) | [EN](docs/02_sample_preparation.md) | [IT](docs/ita/02_sample_preparation_IT.md) |
| 03 — Baseline Job | [Notebook](src/main/python/03_baseline_job.ipynb) | [EN](docs/03_baseline_job.md) | [IT](docs/ita/03_baseline_job_IT.md) |
| 04 — Optimized Job | [Notebook](src/main/python/04_optimized_job.ipynb) | [EN](docs/04_optimized_job.md) | [IT](docs/ita/04_optimized_job_IT.md) |
| 05 — Results Validation | [Notebook](src/main/python/05_results_validation.ipynb) | [EN](docs/05_results_validation.md) | [IT](docs/ita/05_results_validation_IT.md) |
| 06 — Performance Analysis | [Notebook](src/main/python/06_performance_analysis.ipynb) | Pending | Pending |

## Project status

- [x] Dataset and analytical job approved.
- [x] Dataset size verification and preliminary data-quality analysis.
- [x] Sample preparation, schema normalization and validation for the four selected months.
- [x] Baseline RDD implementation and local sample validation.
- [x] Optimized RDD implementation and exact output comparison on the sample.
- [x] Full-dataset schema compatibility, Scala application and JAR build.
- [x] Upload benchmark dataset and sample to S3; complete both Scala modes on AWS at both scales.
- [x] Exact sample validation across all six implementations.
- [x] Export both full benchmark event logs to S3.
- [ ] Verify and retain the full histories locally; finish the performance analysis.
- [ ] Verify exact equivalence of the full benchmark outputs.
- [ ] Finalize the AWS deployment documentation.
- [ ] Analyze and visualize mobility results.
- [ ] Prepare the final ZIP submission (at least three days before the exam).

## Course materials

The project uses the [University of Bologna Big Data laboratory repository](https://github.com/unibo-bigdata/lab-cse-26-27) as its development template. See the [official exam project instructions](readmes/project.md), [Spark setup](readmes/spark-setup.md) and [Spark deployment guide](readmes/deploying-spark.md).
