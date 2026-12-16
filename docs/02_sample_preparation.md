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

- **Cell 1:** HTTP HEAD requests confirmed the availability and advertised sizes of all 12 monthly files (5.82 GB; zero failures). This checks metadata, not content integrity.
- **Cells 2–3:** prepare the selected monthly files and lookup only as needed. The fixed packaged sample is reused; full download is disabled by default (`DOWNLOAD_FULL_DATASET = False`). The saved run found two complete local monthly files and did not download the full year again.
- **Cell 4:** optional full required-column schema validation. During preparation of the full benchmark all 12 files passed the five-column compatibility checks. This cell skips the check in the saved sample-only run. January 2023 has `bigint` geographic IDs and the other months have `int` IDs; the timestamps are `timestamp_ntz` and trip time is `bigint` in the observed files.
- **Cells 5–6:** a local Spark session (`local[1]`, Parquet reader batch size 1024) supports raw schema inspection and normalizes both geographic IDs to `long` when regenerating the sample. With the packaged sample present, the raw-month scan is skipped.
- **Cell 7:** if needed, regenerate using per-month sampling without replacement, fraction 0.002 and seed 42, then write normalized Parquet files sequentially. The saved execution reuses the exact packaged records. Spark versions/input layouts may affect regenerated records even with a fixed seed; use the packaged files to reproduce the submitted results.
- **Cell 8:** verify non-empty sample, expected month coverage, normalized geographic IDs, size limit and lookup validity; **Cell 9:** stop Spark.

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
