# NYC Mobility Analysis — Data Understanding

**Course:** Big Data (81932), University of Bologna — A.Y. 2026/27  
**Notebook:** [01_data_understanding.ipynb](../src/main/python/01_data_understanding.ipynb)  
**Language:** English | [Italiano](ita/01_data_understanding_IT.md)

## 1. Purpose and scope

The notebook examines the **complete January 2023 HVFHV monthly file**, which belongs to the twelve-month benchmark and the two development-sample months. The observations concern January, not necessarily every month. The main job analyzes mobility flows and origin–destination travel time.

## 2. Dataset and local environment

- Source: [NYC TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page).
- Trip file: `datasets/raw/fhvhv_tripdata_2023-01.parquet`.
- Geographic lookup: `datasets/lookup/taxi_zone_lookup.csv`.
- PySpark DataFrames in the Dev Container, `local[1]`, with a Parquet vectorized reader batch size of 1024.
- Missing inputs are downloaded to temporary `.part` files and checked against the advertised size when available; existing nonempty files are reused.

## 3. Schema and geographic lookup

The trip data contain 24 columns. The job uses `pickup_datetime` and `dropoff_datetime` (`timestamp_ntz`), `PULocationID` and `DOLocationID` (`long` in January), and `trip_time` (`long`, seconds). `trip_miles` (`double`) is inspected only for data-quality purposes. The lookup relates a unique `LocationID` to `Borough`, `Zone` and `service_zone`. Its 265 identifiers are non-null and unique.

## 4. Data quality results

A single aggregation computes the number of records, pickup coverage, anomaly counts, duration statistics and the number of valid records. The same predicate is used to create the filtered DataFrame, avoiding a second full scan just to count it.

| Indicator | January 2023 result |
|---|---:|
| Total trips | 18,479,031 |
| First pickup | 2023-01-01 00:00:00 |
| Last pickup | 2023-01-31 23:59:59 |
| Nulls in the six inspected columns | 0 per column |
| Non-positive duration | 2 |
| Non-positive distance | 3,741 |
| Dropoff before pickup | 0 |
| Unknown origin / destination zone | 0 / 0 |
| Approximate median positive duration | 906 s |
| Maximum recorded duration | 35,359 s |
| Duration/timestamp discrepancies greater than 60 s | 406 |

Anomaly categories can overlap, so their counts cannot be added to determine removal counts. The median is 15 min 6 s; the maximum is 9 h 49 min 19 s. The duration discrepancies and maximum are diagnostic observations, not additional filtering criteria. Long durations warrant caution when interpreting travel-time averages.

## 5. Cleaning and validation

The predicate exactly follows the baseline and optimized jobs: non-null timestamps and duration, positive recorded duration, dropoff not earlier than pickup, and both geographic identifiers in the lookup. Distance is not a filter because the job focuses on trip counts and duration. No arbitrary maximum duration or timestamp-difference threshold is imposed.

| Metric | Result |
|---|---:|
| Original trips | 18,479,031 |
| Valid trips | 18,479,029 |
| Removed trips | 2 |
| Valid trips also having positive distance | 18,475,289 |

The 3,740 retained trips without positive distance remain part of the mobility/time analysis. Assertions passed, and the Spark session was stopped. The saved January exploration supports the cleaning policy; the sample-development workflow follows in [Sample Preparation](02_sample_preparation.md).
