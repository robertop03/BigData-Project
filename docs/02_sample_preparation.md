# NYC Mobility Analysis — Dataset Validation and Sample Preparation

**Course:** Big Data (81932), University of Bologna — A.Y. 2026/27  
**Companion notebook:** [`02_sample_preparation.ipynb`](../src/main/python/02_sample_preparation.ipynb)  
**Previous phase:** [Data Understanding](01_data_understanding.md)  
**Language:** English | [Italiano](ita/02_sample_preparation_IT.md)

## 1. Purpose and scope

The full benchmark dataset consists of 12 monthly files covering January–December 2023 (approximately 5.82 GB). This notebook checks source availability and schemas and prepares a small, reusable development sample. The source inventory also includes 2024 files for development checks; only the 2023 files are passed to the full benchmark. The [exam project instructions](../readmes/project.md) require at least 5 GB of source data and a debugging sample no larger than 10 MB.

DataFrames are used for Parquet reading, schema inspection, sampling and writing. This preparation is separate from the main RDD job and its performance evaluation.

## 2. Data sources and environment

| Input/output | Path |
|---|---|
| Original monthly files | `datasets/raw/fhvhv_tripdata_YYYY-MM.parquet` |
| Geographic lookup | `datasets/lookup/taxi_zone_lookup.csv` |
| Trip sample | `datasets/sample/trips/` |
| Sample lookup | `datasets/sample/taxi_zone_lookup.csv` |

Source: [NYC TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page). Monthly files are available under `https://d37ci6vzurychx.cloudfront.net/trip-data/`; the [lookup CSV](https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv) is downloaded separately. The notebook runs in the Dev Container with the repository mounted at `/workspace`.

## 3. Implementation and results

### 3.1 Dataset Availability and Size Verification — Cell 1

HTTP `HEAD` requests retrieve the `Content-Length` of the source inventory without downloading its contents. Successful checks populate `dataset_files` with filenames, URLs and byte sizes; failures are stored in `failed_files`. The notebook checks availability of all 24 source files (including auxiliary 2024 development data). The 2023 benchmark comprises the 12 entries for that year.

All 12 benchmark files were available. Summing their reported monthly sizes gives approximately **5.82 GB** (5,820.79 MB, based on rounded displayed metadata), exceeding the 5 GB requirement. The metadata check also returned no failures for the auxiliary files. This checks remote metadata, not the integrity of the downloaded files.

### 3.2 Download Selected Monthly Datasets — Cell 2

| Period | Source size (MB) |
|---|---:|
| January 2023 | 473.82 |
| July 2023 | 492.31 |
| January 2024 | 472.76 |
| July 2024 | 468.44 |
| **Total** | **1,907.33** |

The selection spans two seasons and includes auxiliary 2024 data for testing across year boundaries and schema variations. It is a deliberate development subset, not a statistically representative sample of the 2023 benchmark.

`download_if_missing()` downloads the four trip files and the geographic lookup when needed. Existing trip files are reused if their size matches the metadata; an existing non-empty lookup is reused. Downloads stream to a temporary `.part` file with a 1 MiB buffer and a 120-second timeout. The final filename is assigned after checking the expected size when available; failed downloads are cleaned up. The notebook no longer depends on notebook 01 to obtain the lookup.

### 3.3 Source Download and Required Schema Validation — Cells 3–4

The notebook downloads the 12 files in `full_dataset_files` using `download_if_missing()` and checks each local file against its advertised byte size. The auxiliary January and July 2024 files are handled separately in cell 2. The schema check verifies the presence and compatible types of the five required trip columns in each file: the pickup and dropoff timestamps are `timestamp_ntz`, the location IDs are `int` or `bigint`, and `trip_time` is `bigint` in the observed files. All 12 benchmark files passed these checks; January 2023 has `bigint` location IDs, while the other 11 months have `int` IDs. The check is restricted to the required columns, not equality of all 24 fields.

### 3.4 Schema Consistency Check — Cell 5

Spark reads each month separately and compares `dict(df.dtypes)` against January 2024. All four files contain 24 columns, but two fields differ:

| Field | January 2023 | Other three months |
|---|---|---|
| `PULocationID` | `bigint` | `int` |
| `DOLocationID` | `bigint` | `int` |
| Other 22 columns | Matching types | Matching types |

The check covers column names and data types, not column order, nullability or all schema metadata. Reading incompatible Parquet files together may fail before a cast can be applied.

### 3.5 Schema Normalization — Cell 6

Both geographic identifiers are cast to `long` (`bigint`), preserving integer values without narrowing the January 2023 fields. The normalized DataFrames are stored by filename in `normalized_datasets`; an assertion checks equality of their name/type mappings in `normalized_schemas`.

These transformations are lazy and do not rewrite the raw files. The Scala reader projects the five analytical fields and casts both geographic IDs and `trip_time` to `long` for each of the 12 benchmark files before `unionByName()`.

### 3.6 Reproducible Dataset Sampling — Cell 7

The sample uses all 24 columns, with normalized location IDs, and the same sampling configuration for each selected month:

| Parameter | Value |
|---|---|
| Sampling fraction | 0.002 (0.2%) |
| Replacement | No |
| Random seed | 42 |
| Format | Parquet |

The fraction determines the expected proportion, not an exact record count. A fixed seed supports reproducibility under equivalent input and partitioning conditions; it does not guarantee identical samples across Spark versions or changed input layouts. No analytical cleaning is applied at this stage.

If the trip sample already exists and contains Parquet files, generation is skipped. Otherwise, each month is sampled and written sequentially (`overwrite` for the first month, `append` for subsequent months). The lookup is copied if missing. The existing sample is retained to ensure a stable input for the baseline and optimized jobs.

The revised execution reported `Existing trip sample found. Skipping generation.` and `Sample is ready.` An interrupted generation may leave a partial directory: if validation fails, move or remove the incomplete trip sample before regenerating it. File presence or `_SUCCESS` alone is not proof of completeness.

### 3.7 Sample Validation — Cell 8

The cell reads the sample, checks its size including the lookup and auxiliary files, compares its column name/type mapping with the normalized schema and groups records by pickup year and month. The total trip count is derived from these grouped counts. Assertions require a non-empty sample, the expected four months, matching types and at most 10,000,000 bytes.

The lookup is checked for 265 records, non-null and unique IDs, and byte-for-byte equality with the source CSV. Only the small monthly summary and lookup IDs are collected to the driver.

**Observed results after revision:**

| Metric | Result |
|---|---:|
| Trips | 153,410 |
| Columns | 24 |
| Parquet files | 12 |
| Total sample size (rounded) | 6.77 MB |
| Unique geographic IDs | 265 |
| Validation assertions | Passed |

| Pickup period | Trips |
|---|---:|
| January 2023 | 37,169 |
| July 2023 | 38,462 |
| January 2024 | 39,370 |
| July 2024 | 38,409 |
| **Total** | **153,410** |

The sample occupies approximately 67.7% of the permitted size. Its counts and dimensions match the original sample, and the revised cell reports `Sample validation completed successfully.` These checks support reuse but are not a record-by-record checksum of the trip data.

### 3.8 Stop Spark Session — Cell 9

`spark.stop()` releases Spark resources after validation.

## 4. Local execution considerations

The original union-and-write approach with forced `coalesce(1)` encountered Py4J connection errors under substantial local memory pressure. Successful sample generation used `local[1]`, a Parquet vectorized reader batch size of 1024 rows, separate monthly writes and no forced coalescing. The current preparation notebook initializes the sample session with `local[2]` and the same 1024-row reader batch size. These settings address local preparation constraints, not AWS benchmark tuning.

## 5. Conclusions

The dataset and sample satisfy the respective size requirements. The existing 153,410-trip sample has been reused and successfully validated, making it suitable for local development of both job versions. It is not statistically representative of the 2023 benchmark. The required-column schema checks passed for all 12 benchmark files; exact baseline/optimized result equivalence on the full benchmark remains a separate check.
