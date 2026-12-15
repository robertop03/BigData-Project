# NYC Mobility Analysis

**Big Data Exam Project — University of Bologna (Course 81932, A.Y. 2026/27)**

## Overview

NYC Mobility Analysis investigates urban mobility patterns using New York City High Volume For-Hire Vehicle (HVFHV) trip records. The project combines zone-level pickup and dropoff flows with origin–destination trip volumes and travel-time statistics, comparing mobility across hours of the day, months, years and geographic areas.

The approved analytical job is implemented with Apache Spark RDDs. Two equivalent versions (baseline and optimized) are developed locally before deployment as a Scala application on AWS Virtual Lab.

## Dataset

**Source:** [NYC Taxi and Limousine Commission (TLC) — Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page).

| Input | Description |
|---|---|
| Full trip dataset | 24 monthly HVFHV Parquet files (January 2023–December 2024), approximately 11.6 GB based on verified HTTP metadata |
| Geographic lookup | [Taxi Zone Lookup CSV](https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv), 265 unique location IDs |
| Local development sample | 153,410 trips, 24 columns, 12 Parquet files, 6.77 MB including lookup and auxiliary files |

The full dataset exceeds the course minimum of 5 GB, and the sample is within the 10 MB limit. The sample uses January and July of 2023 and 2024, with a sampling fraction of 0.002 and seed 42. It is intended for development and debugging, not as a statistically representative sample of the entire period.

<details>
<summary>Direct download links — all 24 monthly Parquet files</summary>

| Month | 2023 | 2024 |
|---|---|---|
| 01 | [2023-01](https://d37ci6vzurychx.cloudfront.net/trip-data/fhvhv_tripdata_2023-01.parquet) | [2024-01](https://d37ci6vzurychx.cloudfront.net/trip-data/fhvhv_tripdata_2024-01.parquet) |
| 02 | [2023-02](https://d37ci6vzurychx.cloudfront.net/trip-data/fhvhv_tripdata_2023-02.parquet) | [2024-02](https://d37ci6vzurychx.cloudfront.net/trip-data/fhvhv_tripdata_2024-02.parquet) |
| 03 | [2023-03](https://d37ci6vzurychx.cloudfront.net/trip-data/fhvhv_tripdata_2023-03.parquet) | [2024-03](https://d37ci6vzurychx.cloudfront.net/trip-data/fhvhv_tripdata_2024-03.parquet) |
| 04 | [2023-04](https://d37ci6vzurychx.cloudfront.net/trip-data/fhvhv_tripdata_2023-04.parquet) | [2024-04](https://d37ci6vzurychx.cloudfront.net/trip-data/fhvhv_tripdata_2024-04.parquet) |
| 05 | [2023-05](https://d37ci6vzurychx.cloudfront.net/trip-data/fhvhv_tripdata_2023-05.parquet) | [2024-05](https://d37ci6vzurychx.cloudfront.net/trip-data/fhvhv_tripdata_2024-05.parquet) |
| 06 | [2023-06](https://d37ci6vzurychx.cloudfront.net/trip-data/fhvhv_tripdata_2023-06.parquet) | [2024-06](https://d37ci6vzurychx.cloudfront.net/trip-data/fhvhv_tripdata_2024-06.parquet) |
| 07 | [2023-07](https://d37ci6vzurychx.cloudfront.net/trip-data/fhvhv_tripdata_2023-07.parquet) | [2024-07](https://d37ci6vzurychx.cloudfront.net/trip-data/fhvhv_tripdata_2024-07.parquet) |
| 08 | [2023-08](https://d37ci6vzurychx.cloudfront.net/trip-data/fhvhv_tripdata_2023-08.parquet) | [2024-08](https://d37ci6vzurychx.cloudfront.net/trip-data/fhvhv_tripdata_2024-08.parquet) |
| 09 | [2023-09](https://d37ci6vzurychx.cloudfront.net/trip-data/fhvhv_tripdata_2023-09.parquet) | [2024-09](https://d37ci6vzurychx.cloudfront.net/trip-data/fhvhv_tripdata_2024-09.parquet) |
| 10 | [2023-10](https://d37ci6vzurychx.cloudfront.net/trip-data/fhvhv_tripdata_2023-10.parquet) | [2024-10](https://d37ci6vzurychx.cloudfront.net/trip-data/fhvhv_tripdata_2024-10.parquet) |
| 11 | [2023-11](https://d37ci6vzurychx.cloudfront.net/trip-data/fhvhv_tripdata_2023-11.parquet) | [2024-11](https://d37ci6vzurychx.cloudfront.net/trip-data/fhvhv_tripdata_2024-11.parquet) |
| 12 | [2023-12](https://d37ci6vzurychx.cloudfront.net/trip-data/fhvhv_tripdata_2023-12.parquet) | [2024-12](https://d37ci6vzurychx.cloudfront.net/trip-data/fhvhv_tripdata_2024-12.parquet) |

</details>

Original files are downloaded locally as needed and excluded from Git. The full dataset and debugging sample will be uploaded to S3 for distributed execution. The schemas of the four sampled months have been checked and their geographic IDs normalized; compatibility across the remaining months must be addressed before full-dataset processing.

## Analytical pipeline

1. **Data preparation:** read the required Parquet columns and filter records using timestamp, positive duration and geographic ID checks.
2. **Zone mobility:** aggregate pickups and dropoffs by year, month, hour of day and zone; compute net flow as dropoffs minus pickups.
3. **Origin–destination analysis:** calculate trip counts and total, minimum and maximum durations for each pair of endpoint mobility keys.
4. **Mobility integration:** join routes with origin and destination flow indicators and geographic metadata.
5. **Final aggregation:** summarize counts, duration statistics and trip-weighted endpoint net flows by pickup period and origin/destination borough.

The revised local baseline preserves 153,410 valid trips and 174,940,270 seconds of total duration. Its final RDD lineage contains eight distinct non-sort shuffle dependencies, exceeding the course minimum of two. This is a local observation, not yet a measurement of the Scala execution on AWS.

| Output | Sample records |
|---|---:|
| `zone_mobility` | 22,727 |
| `enriched_routes` | 136,621 |
| `final_mobility` | 2,535 |

Net flows describe completed trip records, not passenger counts, vehicle availability or unmet demand. The final analysis will distinguish the five NYC boroughs from special geographic categories.

## Optimization and evaluation

The baseline uses straightforward `groupByKey()` aggregations and distributed joins. The optimized version implements partial aggregation with `reduceByKey()`, combining pickup and dropoff aggregation, compatible partitioning, broadcast geographic enrichment and selective persistence.

Both local jobs use `local[4]`; the optimized keyed operations use `NUM_PARTITIONS = sc.defaultParallelism * 2` (eight partitions, following Lab 102, slide 50). The baseline retains automatic partitioning. The 15 December sample runs have eight and five distinct shuffle dependencies respectively, with sixteen and eight final partitions. These are structural observations, not measured speedups.

Both versions must produce exactly the same analytical results. Independent comparison of the three 15 December sample exports confirmed exact equality of all 161,883 key-value pairs, regardless of record order.

Performance will be evaluated on AWS using equivalent inputs, resources and output requirements. The analysis will cover execution time, DAGs, shuffle read/write, stage and task durations, data skew and spill, where relevant. Execution histories will be retained for the exam. Mobility results will also be interpreted through charts and descriptive statistics.

## Technology stack

Apache Spark / PySpark (local notebooks), Scala and Gradle (application and JAR), Docker and VS Code Dev Containers (development), Amazon S3 and AWS Virtual Lab (distributed execution), Spark UI and History Server (performance evaluation).

## Getting started

Prerequisites: Docker and VS Code with the Dev Containers extension.

1. Open the repository in VS Code and select **Dev Containers: Reopen in Container**. The project is mounted at `/workspace`.
2. Open the notebooks in `src/main/python/` using the container's Python kernel.
3. Run `01_data_understanding.ipynb` to explore January 2024. Missing source files are downloaded automatically.
4. Run `02_sample_preparation.ipynb` to check the full dataset metadata and validate or generate the sample. Required monthly files and lookup are downloaded if needed; the existing sample is reused.
5. Run `03_baseline_job.ipynb` to execute and validate the baseline on the sample. The three JSON Lines outputs are written under `outputs/baseline/sample_<run_id>/`.
6. Run `04_optimized_job.ipynb` to generate the optimized outputs under `outputs/optimized/sample_<run_id>/`.
7. Run `05_results_validation.ipynb` to compare the latest output directories for both versions. Outputs are generated locally and ignored by Git; rerun both jobs after a fresh clone.

The first two notebooks perform data exploration and preparation. The main analytical job runs on the small sample for local development. Each notebook should be saved with all cells executed before submission. The Scala application and AWS instructions will be completed in later phases.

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
├── history/                # Execution histories (to be collected)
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

## Project status

- [x] Dataset and analytical job approved.
- [x] Dataset size verification and preliminary data-quality analysis.
- [x] Sample preparation, schema normalization and validation for the four selected months.
- [x] Baseline RDD implementation and local sample validation.
- [x] Optimized RDD implementation and exact output comparison on the sample.
- [ ] Full-dataset schema compatibility, Scala application and JAR build.
- [ ] Upload full dataset and sample to S3; deploy and test both Scala versions on AWS.
- [ ] Collect execution histories and evaluate performance.
- [ ] Analyze and visualize mobility results.
- [ ] Prepare the final ZIP submission (at least three days before the exam).

## Course materials

The project uses the [University of Bologna Big Data laboratory repository](https://github.com/unibo-bigdata/lab-cse-26-27) as its development template. See the [official exam project instructions](readmes/project.md), [Spark setup](readmes/spark-setup.md) and [Spark deployment guide](readmes/deploying-spark.md).
