# NYC Mobility Analysis — Data Understanding

**Course:** Big Data (81932), University of Bologna — A.Y. 2026/27  
**Notebook:** [01_data_understanding.ipynb](../src/main/python/01_data_understanding.ipynb)  
**Language:** English | [Italiano](ita/01_data_understanding_IT.md)

## 1. Purpose and scope

This notebook examines the structure, size and quality of NYC TLC HVFHV data, identifying the information needed to study trip flows and origin–destination travel durations. These checks support the cleaning rules used by the baseline and optimized jobs.

The exploration covers January 2024 as a development and data-quality check, separate from the full January–December 2023 benchmark. Its numerical findings cannot automatically be generalized to the 2023 benchmark dataset. Sampling for job development is described in the [next phase](02_sample_preparation.md), in accordance with the 10 MB limit in the [exam project instructions](../readmes/project.md).

## 2. Data sources and execution environment

### 2.1 Source files

Source: [NYC TLC — Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page).

| File | Repository-relative path |
|---|---|
| January 2024 trips | `datasets/raw/fhvhv_tripdata_2024-01.parquet` |
| Geographic lookup | `datasets/lookup/taxi_zone_lookup.csv` |

Parquet is a binary columnar format that allows Spark to read the required columns, potentially reducing I/O. The CSV maps taxi-zone identifiers to their geographic information.

### 2.2 Spark Initialization — Cell 1

The notebook uses PySpark DataFrame APIs through `SparkSession` and `pyspark.sql.functions`. The `local[2]` configuration runs with two local threads in the Dev Container, without using the AWS cluster.

### 2.3 Dataset Loading — Cell 2

`download_if_missing()` checks file existence and nonzero size, automatically downloading missing files. Downloads are written to a temporary `.part` file, checked against `Content-Length` when available and renamed upon completion. Existing nonempty files are reused without downloading them again; the check does not certify the integrity of preexisting files.

Spark loads trips into `trips` through the Parquet reader and the lookup into `zones` through the CSV reader with headers and schema inference. Paths are resolved relative to `/workspace/datasets`.

## 3. Notebook steps and findings

The results below refer to January 2024. The updated quality, geographic validation and cleaning checks were executed successfully.

### 3.1 Schema Inspection and Data Preview — Cell 3

`printSchema()` and `show()` inspect the types and records of both DataFrames.

| Field | Spark type | Meaning |
|---|---|---|
| `pickup_datetime` | `timestamp_ntz` | Pickup timestamp |
| `dropoff_datetime` | `timestamp_ntz` | Dropoff timestamp |
| `PULocationID` | `integer` | Origin zone |
| `DOLocationID` | `integer` | Destination zone |
| `trip_time` | `long` | Recorded duration (s) |
| `trip_miles` | `double` | Recorded distance (miles) |

The timestamps do not incorporate a time zone. Distance is examined for data quality purposes, but it is not required by the main job's indicators.

The lookup contains `LocationID` (integer), `Borough`, `Zone` and `service_zone` (strings). `LocationID` is the key used to associate origin and destination with their geographic zones.

### 3.2 Dataset Size and Temporal Coverage — Cell 4

| Indicator | Observed result |
|---|---:|
| Trips | 19,663,930 |
| Columns | 24 |
| First pickup | 2024-01-01 00:00:00 |
| Last pickup | 2024-01-31 23:59:59 |
| Lookup records | 265 |

The counts `total_trips` and `total_zones` are retained for subsequent checks, avoiding repeated actions. The temporal range concerns pickups, not necessarily dropoffs.

### 3.3 Data Quality Analysis — Cell 5

A single aggregation using `count_condition()` collects conditional counts and duration statistics. The output is displayed vertically for readability.

| Check | Result |
|---|---:|
| Nulls in the six inspected columns | 0 per column |
| Non-positive durations | 2 |
| Non-positive distances | 3,286 |
| Dropoff earlier than pickup | 0 |
| Median positive duration (s) | 912 |
| Maximum duration (s) | 52,060 |
| Timestamp-duration discrepancies > 60 s | 0 |

The approximate median (`percentile_approx`, quantile 0.5) is 15 min 12 s. The maximum is 14 h 27 min 40 s, a potential outlier that warrants caution when interpreting means and ranges; no arbitrary upper-duration filter is introduced. Comparing `trip_time` with the timestamp difference using `timestampdiff` reveals no discrepancies greater than 60 seconds. This does not imply exact agreement for every record; the threshold is diagnostic only.

Anomaly counts may overlap. The absence of nulls concerns only the six inspected columns.

### 3.4 Anomalous Trips Inspection — Cell 6

Inspecting anomalous records reveals two trips with zero duration and distance, identical timestamps and matching origin and destination zones. The displayed zero-distance examples generally have positive durations. The preview does not represent every anomalous record, motivating the additional check in cell 8.

### 3.5 Geographic Identifier Validation — Cell 7

Lookup IDs are deduplicated and collected on the driver in `valid_zone_ids`. Assertions check the absence of null IDs and equality between the number of distinct keys and `total_zones`. Both assertions passed: all 265 lookup IDs are non-null and unique.

Observed origin and destination IDs are compared with the lookup through a `left_anti` join. The updated execution confirms that no observed IDs are absent from the lookup. Coverage does not imply that every ID represents an ordinary NYC zone: the lookup also includes special categories.

### 3.6 Non-Positive Distance Analysis — Cell 8

The `non_positive_distance` DataFrame contains trips with `trip_miles <= 0`. Conditional counts reuse `count_condition()`.

| Check | Observed result |
|---|---:|
| Non-positive distances | 3,286 |
| Same origin and destination zone | 3,219 |
| Different origin and destination zones | 67 |
| Positive duration | 3,284 |
| Negative distances | 0 |

Almost all zero-distance trips have positive durations. The 67 records with different zones indicate a possible recording anomaly, without establishing its cause. These records should not automatically be excluded from flow and duration analysis.

## 4. Data Cleaning and Validation — Cell 9

The `valid_trips` DataFrame applies the same conditions as the baseline:

- Non-null pickup and dropoff timestamps.
- Non-null, strictly positive `trip_time`.
- `dropoff_datetime >= pickup_datetime`.
- Both geographic IDs present in `valid_zone_ids`.

Positive distance is not required by the main job. One aggregation calculates the valid trip count and how many valid trips have positive distances. No separate distance DataFrame is created. The original data remains unchanged.

| Indicator | Observed result |
|---|---:|
| Original trips | 19,663,930 |
| Valid trips | 19,663,928 |
| Removed trips | 2 |
| Valid trips with positive distance | 19,660,644 |

The assertion `0 <= distance_valid_count <= valid_count <= total_trips` passed. Only the two zero-duration trips were removed (approximately 0.000010% of the input). The remaining 3,284 zero-distance trips are retained for the main job.

## 5. Conclusions and shutdown — Cell 10

Preliminary profiling confirms the availability of the required fields, coverage of observed IDs and a limited number of duration and distance anomalies. The cleaning policy retains trips suitable for mobility indicators without imposing a positive-distance requirement. All reported quality and cleaning checks completed successfully. Extreme durations remain a limitation to consider in the final analysis. `spark.stop()` terminates the local application.
