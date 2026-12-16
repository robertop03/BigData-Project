# NYC Mobility Analysis — Dataset Validation and Sample Preparation

**Course:** Big Data (81932), University of Bologna — A.Y. 2026/27  
**Companion notebook:** [`02_sample_preparation.ipynb`](../src/main/python/02_sample_preparation.ipynb)  
**Previous phase:** [Data Understanding](01_data_understanding.md)  
**Language:** English | [Italiano](ita/02_sample_preparation_IT.md)

## 1. Purpose and scope

The full benchmark comprises the 12 monthly HVFHV files for January–December 2023 (5.82 GB), exceeding the 5 GB course minimum. The sample is restricted to January and July 2023, two seasons within the benchmark input. It is a debugging subset and not a statistically representative sample of the year.

## 2. Data sources and environment

| Input/output | Path |
|---|---|
| Monthly source files | `datasets/raw/fhvhv_tripdata_2023-MM.parquet` |
| Geographic lookup | `datasets/lookup/taxi_zone_lookup.csv` |
| Packaged trip sample | `datasets/sample/trips/` |
| Sample lookup | `datasets/sample/taxi_zone_lookup.csv` |

Source: [NYC TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page); [lookup CSV](https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv). Direct monthly download links are in the [README](../README.md#dataset). The Dev Container mounts the repository at `/workspace`.

## 3. Implementation and results

- **Cell 1 — Dataset Availability and Size Verification:** HTTP HEAD requests confirmed the availability and advertised size of all 12 monthly files (5.82 GB). This verifies metadata, not content integrity.
- **Cell 2 — Input Preparation:** prepare raw monthly files only if needed and reuse the geographic lookup. With the packaged sample present and `DOWNLOAD_FULL_DATASET = False`, no monthly files are downloaded.
- **Cell 3 — Schema Validation and Sample Generation:** one Spark session (`local[1]`, Parquet reader batch size 1024) handles schema checks and sampling. When generating the sample, check the five required columns, cast geographic IDs to `long`, compare the normalized schemas, and sample January and July separately without replacement (fraction 0.002, seed 42). With the packaged sample present, the saved execution skips the raw-month scan and reuses the records without rewriting them. With `DOWNLOAD_FULL_DATASET = True`, the five-column compatibility checks also cover all 12 downloaded files. During preparation of the full benchmark all 12 passed these checks: January has `bigint` geographic IDs and the other months have `int` IDs; observed timestamps are `timestamp_ntz` and trip time is `bigint`. Spark versions and input layouts may affect the exact records when regenerating, even with a fixed seed; use the packaged sample to reproduce the submitted results.
- **Cell 4 — Sample Validation:** verify non-empty sample, expected month coverage, normalized geographic IDs and required column types, 24 columns, size limit and identical valid lookup files.
- **Cell 5 — Stop Spark Session:** release Spark resources.

### Observed sample validation

| Metric | Result |
|---|---:|
| January 2023 trips | 37,169 |
| July 2023 trips | 38,462 |
| Total trips | 75,631 |
| Columns | 24 |
| Parquet files | 2 |
| Complete sample size including lookup | 3.17 MB |
| Unique geographic IDs | 265 |
| Validation | Passed |

The 3.17 MB sample is below the 10 MB limit. The reduced local parallelism addresses memory constraints of the development machine, not AWS tuning. The same packaged sample is used by both Python and both Scala implementations locally and by both Scala applications on AWS. See [Results Validation](05_results_validation.md) for the exact comparison.
