# NYC Mobility Analysis

**Big Data Exam Project — University of Bologna (Course 81932, A.Y. 2026/27)**

## Overview

NYC Mobility Analysis investigates urban mobility patterns using New York City High Volume For-Hire Vehicle (HVFHV) trip records. The project combines zone-level pickup and dropoff flows with origin–destination trip volumes and travel-time statistics, comparing mobility across hours of the day, months and geographic areas during 2023.

The approved analytical job is implemented with Apache Spark RDDs. Two versions (baseline and optimized) were developed locally and deployed as a Scala application on AWS Virtual Lab. Exact output equivalence has been verified on both the development sample and the full 2023 dataset. The optimized full AWS application achieves a measured 1.67× speedup with identical analytical results.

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

Original files are downloaded locally as needed and excluded from Git. The 12 benchmark files and the debugging sample were uploaded to S3 for distributed execution. All 12 benchmark files have been checked for the five required columns and compatible types. The geographic IDs are normalized to `long` before combining the monthly inputs.

## Analytical pipeline

1. **Data preparation:** read the required Parquet columns and filter records using timestamp, positive duration and geographic ID checks.
2. **Zone mobility:** aggregate pickups and dropoffs by year, month, hour of day and zone; compute net flow as dropoffs minus pickups.
3. **Origin–destination analysis:** calculate trip counts and total, minimum and maximum durations for each pair of endpoint mobility keys.
4. **Mobility integration:** join routes with origin and destination flow indicators and geographic metadata.
5. **Final aggregation:** summarize counts, duration statistics and trip-weighted endpoint net flows by pickup period and origin/destination borough.

The revised local baseline preserves 153,410 valid trips and 174,940,270 seconds of total duration. Its final RDD lineage contains eight distinct non-sort shuffle dependencies, exceeding the course minimum of two. This is a local structural observation, not a measurement of the Scala execution on AWS.

| Output | Sample records per version | Full 2023 records per version |
|---|---:|---:|
| `zone_mobility` | 22,727 | 75,245 |
| `enriched_routes` | 136,621 | 16,642,219 |
| `final_mobility` | 2,535 | 11,430 |

Net flows describe completed trip records, not passenger counts, vehicle availability or unmet demand. The final mobility analysis distinguishes the five NYC boroughs from special TLC geographic categories (EWR and N/A).

## Optimization and evaluation

The baseline uses straightforward `groupByKey()` aggregations and distributed joins. The optimized version implements partial aggregation with `reduceByKey()`, combining pickup and dropoff aggregation, compatible partitioning, broadcast geographic enrichment and selective persistence.

Both local jobs use `local[4]`; the optimized keyed operations use `NUM_PARTITIONS = sc.defaultParallelism * 2` (eight partitions, following Lab 102, slide 50). The baseline retains automatic partitioning. The 15 December sample runs have eight and five distinct shuffle dependencies respectively, with sixteen and eight final partitions. These are structural observations, not measured speedups.

Both versions must produce exactly the same analytical results. Notebook 05 verifies six implementations on the same development sample: Python baseline and optimized, Scala baseline and optimized locally, and Scala baseline and optimized on AWS. All 15 comparisons against the Python baseline (five candidates for each of the three outputs) passed, covering 809,415 candidate key-value comparisons. The separate Scala application `mobility.FullResultsValidation` verified all three full output tables on EMR (3/3 passed, zero missing or duplicate keys, differing values and invalid rows). Notebook 05 verifies the downloaded report.

Both Scala versions completed on AWS using the development sample and the full 2023 input. The first full-scale trials on `m4.large` exposed executor heap exhaustion in the optimized implementation; the final comparison uses a larger cluster and identical submitted resource settings for both versions.

### Full AWS benchmark configuration

| Setting | Both versions |
|---|---|
| Cluster | 1 primary + 2 core `m4.xlarge` instances |
| Spark deployment | EMR release emr-spark-8.1.0; Spark 4.1.1-amzn-0, Scala 2.13.17, Java 17; YARN cluster mode |
| Executors | 2, each with 2 cores and 8 GiB heap |
| Executor memory overhead | 1024 MiB |
| Driver | 1 core, 2 GiB heap, 512 MiB overhead |
| Dynamic allocation | Disabled |
| Default parallelism | 192 |
| Optimized keyed operations | 192 configured partitions |
| Extra diagnostic validation | Disabled in both full runs |
| Output prefix | `outputs/full_2023_xl/` on S3 |

The full optimized Scala job uses `MEMORY_AND_DISK_SER` for valid trips and `MEMORY_AND_DISK` for zone mobility; the baseline does not persist these RDDs. Both full applications completed on 15 December 2026; the logs confirm two executors with two cores each for both runs. The 192 configured partitions are a conservative tuning choice for the large keyed intermediates, not an experimentally optimal value; the principal read stages have 1,392 input partitions. See [Performance Analysis](docs/06_performance_analysis.md) for the rationale and limitations.

### Measured performance

| Metric | Baseline full | Optimized full | Change |
|---|---:|---:|---:|
| Application duration | 28 min 57 s | 17 min 19 s | **−40.2% (1.67× speedup)** |
| Shuffle write | 10.86 GiB | 3.80 GiB | −65.0% |
| Shuffle read | 14.67 GiB | 4.75 GiB | −67.6% |
| Remote shuffle read | 7.34 GiB | 2.37 GiB | −67.7% |
| Completed stage attempts | 27 | 23 | −14.8% |
| Shuffle-writing stage attempts | 10 | 5 | −50% |
| Task attempts | 5,728 | 3,951 | −31.0% |
| Completed jobs | 17 | 18 | +1 broadcast preparation job |
| Cumulative task GC | 62.64 s | 128.48 s | Increased |

The sample also improves from 83.36 to 53.97 s (1.54×). The full benchmark records no unsuccessful tasks or shuffle spill in either mode, but higher cumulative task GC in optimized. Application time excludes EMR queue/provisioning. Only one successful execution per mode and scale was measured; results do not establish an optimum or isolate scaling effects. The original logs are retained, and a losslessly converted portable ZIP enables event-log analysis without Zstandard.

## Mobility results

The validated full aggregates cover **232,481,513 valid trips** with a weighted mean duration of 19.86 minutes. The largest monthly volume occurs in December (20.52 million), the busiest pickup hour is 18:00–18:59, and 74.48% of trips whose endpoints both belong to the five NYC boroughs stay within one borough. The zone-flow ranking highlights airport arrivals and departure-heavy Manhattan zones. These are HVFHV trip-record patterns, not measures of all urban mobility or unmet demand.

The 5,896 dropoffs corresponding to 2023 pickups that occur in January 2024 are retained in the cohort balance. Notebook 07 creates four figures and documents the interpretation and limitations; no additional Spark run is necessary.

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
7. Run the Scala application in both modes on the sample and collect the corresponding AWS sample outputs (see [AWS deployment](docs/06_aws_deployment.md)). Notebook 05 expects Python outputs in `outputs/baseline/` and `outputs/optimized/`, local Scala outputs in `outputs/scala/`, and AWS sample outputs in `outputs/aws/sample/`. Use the same fixed sample across all six implementations.
8. Run `05_results_validation.ipynb` to compare the six sample implementations and verify the full validation report in `outputs/aws/validation/full_2023_xl/`.
9. Run `06_performance_analysis.ipynb` with `event_logs/aws/spark_events_portable.zip`. The notebook uses the original events for sample and full applications, losslessly repacked in standard ZIP format, without needing Spark or AWS credentials.
10. Run `07_mobility_analysis.ipynb` with the full optimized aggregate directories `outputs/aws/full_2023_xl/optimized/zone_mobility/` and `outputs/aws/full_2023_xl/optimized/final_mobility/`, the lookup and the validation report. No full raw-data download, new AWS job or Zstandard installation is needed for notebooks 05 (given the saved exports), 06 and 07.

The Gradle JAR is built in the Dev Container using `./gradlew clean jar`. `mobility.MobilityApp` accepts mode, output root, zones path and one or more trip paths. `mobility.FullResultsValidation` accepts two full run directories and a report output path. To reproduce the local Scala sample exports from the Dev Container:

```bash
./gradlew clean jar
for MODE in baseline optimized; do
  spark-submit --master 'local[4]' --class mobility.MobilityApp \
    build/libs/BigDataProject.jar "$MODE" /workspace/outputs/scala \
    /workspace/datasets/sample/taxi_zone_lookup.csv /workspace/datasets/sample/trips/
done
```

The Python job notebooks use the small sample. Notebooks 01–02 may download source files during data exploration and preparation. Source data, generated outputs and local history-server storage are excluded from Git, so a fresh clone alone does not provide every input for the analysis notebooks.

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
│   ├── full_2023_xl/       # Original full benchmark event-log directories
│   └── spark_events_portable.zip  # Standard ZIP of decoded original events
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
| AWS Deployment | — | [EN](docs/06_aws_deployment.md) | [IT](docs/ita/06_aws_deployment_IT.md) |
| 06 — Performance Analysis | [Notebook](src/main/python/06_performance_analysis.ipynb) | [EN](docs/06_performance_analysis.md) | [IT](docs/ita/06_performance_analysis_IT.md) |
| 07 — Mobility Analysis | [Notebook](src/main/python/07_mobility_analysis.ipynb) | [EN](docs/07_mobility_analysis.md) | [IT](docs/ita/07_mobility_analysis_IT.md) |

## Project status and submission

- [x] Dataset and analytical job approved; source size and schema verified.
- [x] Development sample prepared; local Python and Scala implementations completed.
- [x] Both Scala modes completed on AWS with sample and full 2023 data.
- [x] Exact sample validation (15/15) and full-output validation (3/3).
- [x] Original benchmark event logs retained and performance analyzed.
- [x] Full mobility results visualized and interpreted.
- [x] Technical and AWS deployment documentation completed.
- [ ] Prepare and send the final ZIP to the teacher at least three days before the oral exam, as specified by the course instructions.

The submission should include the project source, Gradle wrapper/configuration, Dev Container and Docker files, documentation, all notebooks saved with their cells executed, the fixed development sample, lookup, original sample and full execution histories, and the portable event archive. Keep the six sample output directories, the full optimized `zone_mobility` and `final_mobility` aggregates and the small full validation report (including each `_SUCCESS` marker) in the submission ZIP so notebooks 05–07 can run offline against the saved results. These outputs are ignored by Git; explicitly include them when packaging. Direct source links are listed above; the full raw dataset and huge full enriched-route exports need not be included. Exclude credentials, private keys, debugging artifacts and transient build/container caches.

## Course materials

The project uses the [University of Bologna Big Data laboratory repository](https://github.com/unibo-bigdata/lab-cse-26-27) as its development template. See the [official exam project instructions](readmes/project.md), [Spark setup](readmes/spark-setup.md) and [Spark deployment guide](readmes/deploying-spark.md).
