# NYC Mobility Analysis

**Big Data Exam Project — University of Bologna (Course 81932, A.Y. 2026/27)**

## Overview

NYC Mobility Analysis is a distributed data-processing project that investigates urban mobility patterns in New York City using High Volume For-Hire Vehicle (HVFHV) trip records.

The project combines **passenger flows between geographic zones** with **changes in trip duration over time**, aiming to identify imbalances between departures and arrivals, characterize the most relevant origin–destination routes, and compare mobility patterns across time periods and geographic areas.

The dataset and proposed job have been approved by the course instructor. Implementation and experimental results are in progress.

## Dataset

**Source:** [NYC Taxi and Limousine Commission (TLC) — Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)

The analysis is planned around:

- **HVFHV trip records (2023–2024):** monthly Parquet files containing information about individual trips, including pickup and drop-off times and zone identifiers.
- **Taxi Zone Lookup Table:** a CSV file mapping zone identifiers to geographic areas, such as boroughs and taxi zones.

The combined input will be checked to ensure that it meets the course requirement of **at least 5 GB of data**. A representative sample of **no more than 10 MB** will be used for local development and debugging; the full dataset will be stored in an Amazon S3 bucket for distributed processing.

## Objectives

The project aims to:

1. **Measure passenger-flow imbalance:** aggregate departures and arrivals by zone and time interval to identify areas with more outgoing than incoming trips, and vice versa.
2. **Analyze origin–destination routes:** compute trip volumes and duration statistics for each route and time period.
3. **Combine geographic and temporal indicators:** relate route statistics to the departure/arrival imbalance of the corresponding zones.
4. **Identify mobility patterns:** compare indicators across hours, days, months, and broader geographic areas, and discuss the results.

## Proposed Spark Job

The processing pipeline will include:

1. **Data preparation:** load the required fields, clean invalid or incomplete records, and derive temporal features.
2. **Zone-flow aggregations:** count pickups and drop-offs by zone and time interval.
3. **Route aggregations:** calculate trip volumes and travel-time statistics by origin–destination pair and period.
4. **Joins:** combine route-level statistics with flow indicators for the origin and destination zones; enrich results with the Taxi Zone Lookup Table.
5. **Further aggregations:** produce summaries across larger time windows and geographic areas for interpretation and visualization.

The main job will be designed to include **at least two non-sort shuffle operations**, as required by the course. The actual physical plan will be verified using Spark's execution-plan output and the Spark UI.

## Optimization and Performance Evaluation

Two versions of the **same job** will be implemented:

- **Baseline (non-optimized):** a straightforward implementation of the analytical pipeline.
- **Optimized:** an equivalent implementation that evaluates techniques such as combining aggregations, reducing unnecessary data redistribution, improving partitioning, using broadcast joins when appropriate, pushing filters and column selection closer to the data source, and selectively reusing intermediate results.

Both versions must produce **exactly the same results**.

Their performance will be compared under consistent execution conditions, considering:

- Execution time and physical execution plans (DAGs).
- Shuffle read/write volumes.
- Stage and task durations, task distribution, and possible data skew.
- Memory usage and disk spill, where applicable.
- The effect of individual optimization choices.

The final analysis will also interpret the **mobility results**, not just the processing performance, using charts and summary statistics.

## Technology Stack

- **Apache Spark** for distributed data processing.
- **Scala** for the application deployed to the AWS cluster.
- **Gradle** for building the application JAR.
- **Python / PySpark notebooks** for local development and debugging only.
- **Amazon S3 and AWS Virtual Lab** for full-dataset storage and distributed execution.
- **Spark History Server / Spark UI** for execution-history and performance analysis.

## Project Status

- [x] Dataset and job proposal approved.
- [ ] Validate dataset size, schema, and data quality.
- [ ] Prepare the local sample (≤ 10 MB).
- [ ] Implement and validate baseline and optimized jobs.
- [ ] Deploy both Scala versions to AWS and collect execution histories.
- [ ] Compare performance and interpret analytical results.
- [ ] Prepare the final submission package.

## Course Materials

This project is based on the [University of Bologna Big Data laboratory repository](https://github.com/unibo-bigdata/lab-cse-26-27). The official exam requirements are available in [`readmes/project.md`](readmes/project.md), if retained from the original repository.
