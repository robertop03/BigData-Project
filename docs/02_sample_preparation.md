# NYC Mobility Analysis — Dataset Validation and Sample Preparation

**Course:** Big Data (81932), University of Bologna — A.Y. 2026/27  
**Project:** NYC Mobility Analysis  
**Companion notebook:** [`src/main/python/02_sample_preparation.ipynb`](../src/main/python/02_sample_preparation.ipynb)  
**Previous phase:** [Data Understanding](01_data_understanding.md)  
**Language:** English | [Italiano](ita/02_sample_preparation_IT.md)

## 1. Purpose and scope

This phase prepares the input for local development of the distributed mobility analysis. The previous notebook investigated January 2024 trip records and identified data-quality issues and initial cleaning rules. This notebook extends the preparation to multiple periods, verifies the size of the full dataset, checks structural compatibility and produces a reproducible debugging sample.



The notebook uses the DataFrame API because reading Parquet, inspecting schemas, casting columns and writing structured files are naturally expressed through that API. The main analytical job will instead use RDD transformations, in line with the Spark laboratory exercises. These preparation steps are not part of the main job's performance comparison and do not demonstrate compliance with its requirement of at least two non-sort shuffles.

## 2. Data sources and environment

| Input | Location | Role |
|---|---|---|
| Monthly HVFHV Parquet files | `datasets/raw/` | Original trip records |
| Taxi-zone CSV | `datasets/lookup/taxi_zone_lookup.csv` | Geographic reference table |
| Generated sample | `datasets/sample/trips/` | Small, normalized trip dataset |
| Lookup copy | `datasets/sample/taxi_zone_lookup.csv` | Geographic reference included with the sample |

Monthly files are named `fhvhv_tripdata_YYYY-MM.parquet` and served from `https://d37ci6vzurychx.cloudfront.net/trip-data/`. The [taxi-zone lookup CSV](https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv) must already be present in the lookup directory; the notebook's download cell retrieves only the trip files.

The notebook runs in the project's Docker Dev Container, with the repository mounted at `/workspace`. Python's standard library handles HTTP downloads and filesystem operations. PySpark handles structured data processing.

Parquet is retained both for the raw inputs and for the sample..

## 3. Notebook steps and findings

### 3.1 Dataset Availability and Size Verification — cell 1

**What:** the notebook generates the names and URLs of all 24 monthly files. For each URL, it sends an HTTP `HEAD` request with a 20-second timeout and reads the `Content-Length` header. Successful checks are stored in `dataset_files` as dictionaries containing `filename`, `url` and `size_bytes`; failures are recorded in `failed_files`.

**Why:** retrieving the headers allows the size requirement to be checked without transferring the full dataset. The metadata also supports the download cell. A failed request or missing size header is reported rather than silently counted as a zero-byte file.

**Observed results:**

| Metric | Result |
|---|---:|
| Monthly files verified | 24/24 |
| Failed requests | 0 |
| Total advertised size | 11.6 GB |
| Minimum dataset size | 5 GB |
| Size requirement satisfied | Yes |

Monthly sizes reported by the notebook (decimal MB, rounded):

| Month | 2023 (MB) | 2024 (MB) |
|---|---:|---:|
| January | 473.82 | 472.76 |
| February | 458.90 | 462.48 |
| March | 522.48 | 507.94 |
| April | 491.83 | 476.12 |
| May | 513.11 | 498.58 |
| June | 498.80 | 484.42 |
| July | 492.31 | 468.44 |
| August | 450.26 | 465.99 |
| September | 478.07 | 466.47 |
| October | 485.83 | 485.10 |
| November | 464.93 | 480.23 |
| December | 490.45 | 507.53 |


### 3.2 Download Selected Monthly Datasets — cell 2

**What:** four monthly files are selected, downloaded if necessary and stored in `/workspace/datasets/raw/`:

| Selected period | Reported size | Reason |
|---|---:|---|
| January 2023 | 473.82 MB | Winter, first year |
| July 2023 | 492.31 MB | Summer, first year |
| January 2024 | 472.76 MB | Winter, second year; previously profiled |
| July 2024 | 468.44 MB | Summer, second year |
| **Total** | **1,907.33 MB** | Four input files for sampling |

**Why:** the selection covers two years and two seasons, allowing temporal groupings and comparisons to be tested while avoiding a local download of all 11.6 GB. It is a deliberate development subset, not a random selection of months from the full period.

The cell creates the target directory using `Path.mkdir()`, reuses the metadata from cell 1 and skips an existing file if its size matches `size_bytes`. Downloads use `urlopen(..., timeout=120)` and `shutil.copyfileobj()` with a 1 MiB buffer. This streams data to disk instead of holding a complete file in memory. A temporary `.part` file is renamed to the final name only after the size check succeeds; it is removed if an exception occurs.

**Observed result:** all four downloads completed and the notebook printed `All selected datasets are ready.`
### 3.3 Schema Consistency Check — cell 3

**What:** initializes Spark and reads each of the four Parquet files separately. The configuration used in the successful notebook is:

```python
spark = (
    SparkSession.builder
    .master("local[1]")
    .appName("NYC Mobility - Sample Preparation")
    .config("spark.sql.parquet.columnarReaderBatchSize", "1024")
    .getOrCreate()
)
```

The local master allows one task to run at a time; the smaller Parquet reader batch limits the number of rows in a vectorized read batch. These choices address local resource constraints (see section 4), not final AWS performance tuning. No explicit `SparkContext` variable is needed because this notebook uses DataFrames directly.

Before reading, `path.is_file()` checks whether each download exists. `dict(df.dtypes)` extracts a mapping of column names to Spark data types. The January 2024 schema is used as the reference because it was examined in the preceding notebook. Only missing, extra or differently typed columns are printed.

**Observed results:** all four files contain 24 columns. January 2023 differs from the reference in two fields; the other three files match the reference by name and type.

| Field | January 2023 | July 2023, January 2024, July 2024 |
|---|---|---|
| `PULocationID` | `bigint` | `int` |
| `DOLocationID` | `bigint` | `int` |
| Other 22 columns | Matching types | Matching types |

**Why:** detecting type changes before combining files prevents incompatible reads and inconsistent join keys. `int` is a signed 32-bit integer, while `bigint` is a signed 64-bit integer  

The comparison is intentionally limited to column names and data types. It does not compare order, nullability or additional schema metadata, nor does it certify geographic identifier validity for every month.

### 3.4 Schema Normalization — cell 4

**What:** each monthly file is read separately, and the two location columns are cast to `long`:

```python
df = df.withColumn(
    "PULocationID", df["PULocationID"].cast("long")
).withColumn(
    "DOLocationID", df["DOLocationID"].cast("long")
)
```

The resulting DataFrames are stored in `normalized_datasets`, keyed by filename. The `normalized_schemas` list contains their name-to-type mappings. An assertion verifies that all four mappings are equal.

**Why:** widening 32-bit identifiers to 64 bits preserves their integer values and avoids narrowing the January 2023 identifiers. Normalization provides a common input contract for later analysis, with `PULocationID` and `DOLocationID` both represented as `bigint`. Geographic lookup IDs will need compatible types when joined in the main job.

**Observed result:** both location columns are `bigint` in every selected DataFrame; the assertion succeeded and the notebook printed `All datasets have consistent column names and types.`

The transformation does not rewrite the raw files. Spark's lazy evaluation means the casts are applied when computation is triggered, such as during sample writing. The dictionary holds DataFrame references, not four fully materialized datasets in Python memory. The same normalization principle must be applied to the full input after inspecting the remaining 20 schemas.

### 3.5 Reproducible Dataset Sampling — cell 5

**What:** the notebook samples each normalized monthly DataFrame separately with the following parameters:

```python
SAMPLE_FRACTION = 0.002
RANDOM_SEED = 42
monthly_sample = df.sample(
    withReplacement=False,
    fraction=SAMPLE_FRACTION,
    seed=RANDOM_SEED
)
```

The same fraction (0.2%) is used for each month. Sampling without replacement means that an individual input row is selected at most once in that sampling operation; it does not remove any duplicate records already present in the source. The fraction specifies an expected proportion, not an exact sample count. The seed supports reproducibility when the source data, execution conditions and partitioning are unchanged.

**Why:** this approach avoids taking only the first records in a file, and it retains records from all four selected periods. All 24 columns are preserved, with normalized location-ID types. No analytical cleaning filters are applied during sample creation: cleaning rules swillbe applied consistently in both job versions, not hidden in the preparation of their inputs.

Each monthly sample is written immediately into the same Parquet directory. The first write uses `overwrite`, replacing any previous trip sample, and subsequent writes use `append`, adding records from the remaining months.

```python
write_mode = "overwrite" if i == 0 else "append"
monthly_sample.write.mode(write_mode).parquet(str(sample_path))
```

The lookup CSV is then copied into `sample_dir` with `shutil.copy2()`. A complete rerun of the sampling cell starts again with `overwrite`, avoiding accumulation of previous successful runs. If execution fails halfway through, the directory may contain only a partial sample; rerun the whole cell and validate it before using it.

**Observed result:** the four months completed in sequence, and the notebook reported `Sample successfully created.`

Spark writes several `part-*.snappy.parquet` data files rather than a single physical file. The dataset remains one logical table. The `.crc` files are Hadoop filesystem checksums, and `_SUCCESS` is a successful-write marker. The marker alone does not establish that all four monthly writes occurred; the completion messages and final validation provide additional evidence.

### 3.6 Sample Validation — cell 6

The validation cell reads the complete Parquet directory using `spark.read.parquet(str(sample_path))`, counts trips and columns, counts the Parquet part files, and sums the sizes of all files under `sample_dir`, including the copied lookup and auxiliary files. It groups trips by year and month of `pickup_datetime` and checks that the column name/type mapping matches `normalized_schemas[0]`. Finally, an assertion enforces the limit of `10_000_000` bytes.


**Observed validation results (reported after the uploaded notebook snapshot):**

| Metric | Result |
|---|---:|
| Total trips | **153,410** |
| Columns | **24** |
| Parquet data files | **12** |
| Total sample size, rounded | **6.77 MB** |
| Maximum allowed size | 10 MB |
| Remaining margin, approximately | 3.23 MB |
| Size and name/type assertions | Passed |

| Pickup year | Pickup month | Trips | Share of sample |
|---:|---|---:|---:|
| 2023 | January | 37,169 | 24.23% |
| 2023 | July | 38,462 | 25.07% |
| 2024 | January | 39,370 | 25.66% |
| 2024 | July | 38,409 | 25.04% |
| **Total** | | **153,410** | **100.00%** |

The four counts sum to the reported total, and the reported output ends with `Sample validation completed successfully.` The sample uses approximately 67.7% of the permitted size.
### 3.7 Stop Spark Session — proposed final cell

```python
spark.stop()
```

Stopping Spark releases resources associated with its context.
## 4. Local execution issues and resolution

The initial sampling implementation created four sample DataFrames, combined them using `unionByName()` and attempted to save them with `coalesce(1)`. It failed during the write with `Py4JNetworkError: Answer from Java side is empty`, followed by `ConnectionRefusedError: [Errno 111] Connection refused`. Removing `coalesce(1)` alone did not resolve the failure.

A diagnostic snapshot of the Dev Container reported 3.4 GiB total memory, 861 MiB available and only 44 MiB of free swap out of 1 GiB. The workspace still had 29 GB of free disk space. This suggests substantial memory pressure.
The final successful notebook incorporates these changes:

| Initial approach | Final approach | Rationale |
|---|---|---|
| `local[2]` | `local[1]` | Limit simultaneous tasks and their memory demand |
| Default Parquet reader batch | 1,024 rows | Reduce vectorized read-batch memory footprint |
| Union of all monthly samples before writing | Separate monthly writes | Bound the work submitted per write and make failures easier to localize |
| `coalesce(1)` | No forced coalescing | Retain input partitioning rather than funneling work into one task |
| Single overwrite | First overwrite, then append | Assemble the complete logical sample incrementally |





## 5. Conclusions

Both size requirements have been met at their respective verification levels: the 24 source files advertise a combined 11.6 GB, and the generated development sample occupies 6.77 MB. Four monthly schemas have been normalized by widening both location identifiers, and the sample contains 153,410 trips spanning January and July of 2023 and 2024.


The sample is not a statistically representative sample of every month of 2023–2024. The validation establishes size, row count, temporal coverage and column names/types.


