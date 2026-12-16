# NYC Mobility Analysis — Results Validation

**Companion notebook:** [`05_results_validation.ipynb`](../src/main/python/05_results_validation.ipynb)  
**Previous phase:** [Optimized Job](04_optimized_job.md)  
**Language:** English | [Italiano](ita/05_results_validation_IT.md)  
**Status:** Exact sample output equivalence confirmed across six implementations (16 December 2026). Full-output validation passed (3/3 tables).

## 1. Objective and method

Verify exact equality between baseline and optimized outputs, as required by the [exam project instructions](../readmes/project.md). The notebook uses four Python cells: execution selection, JSON Lines loading and normalization, exact sample comparison, and inspection of the distributed full-dataset validation report. No local Spark session is required.

The notebook selects the latest `sample_*` or `run_*` directory for each implementation, checks `_SUCCESS` for each output, reads all `part-*` files, parses JSON Lines and recursively normalizes Scala tuple objects (`_1`, `_2`, …) to the same representation as Python lists. Duplicate keys are rejected. Each comparison against Python Baseline checks expected cardinality, missing and extra keys, and exact value equality independently of record order and partitioning.

## 2. Executed sample runs

| Implementation | Run directory |
|---|---|
| Python Baseline | `sample_20261216_135215_394096` |
| Python Optimized | `sample_20261216_140909_775852` |
| Scala Baseline — local | `run_20261216_094339_584285` |
| Scala Optimized — local | `run_20261216_094620_930014` |
| Scala Baseline — AWS | `run_20261216_101025_872304` |
| Scala Optimized — AWS | `run_20261216_101154_231739` |

## 3. Results

| Dataset | Records per version | Passed comparisons | Missing / extra keys | Different values |
|---|---:|---:|---|---:|
| `zone_mobility` | 11,343 | 5/5 | 0 / 0 | 0 |
| `enriched_routes` | 67,469 | 5/5 | 0 / 0 | 0 |
| `final_mobility` | 1,276 | 5/5 | 0 / 0 | 0 |
| **Total** | **80,088** | **15/15** | **0 / 0** | **0** |

The latest execution, including the new Python baseline and optimized exports, confirms all 15 comparisons passed (five candidates against Python Baseline for each of the three datasets), corresponding to 400,440 candidate key-value comparisons. The shared sample is the fixed 75,631-trip development subset from 2023. The tests verify equivalence on this sample, not the complete year.

## 4. Full-year results validation (AWS)

The full January–December 2023 benchmark was validated independently of the timed applications. Both runs disabled optional diagnostic actions (`spark.mobility.validate=false`), but retained lookup checks. The validation application `mobility.FullResultsValidation` ([source](../src/main/scala/mobility/FullResultsValidation.scala)) was submitted to a new XL cluster and read the completed exports in S3, without rerunning the trip pipeline.

| Mode | Exact run directory under `outputs/full_2023_xl/` on S3 |
|---|---|
| Baseline | `baseline/run_20261215_182132_356159` |
| Optimized | `optimized/run_20261215_180203_021944` |

For each table, the application checks `_SUCCESS`, reads JSON with explicit schemas derived from the Scala output types and `FAILFAST` mode, tags each source, unions the records and groups by the complete key. It counts rows from each source and uses `countDistinct(value)` on the complete nested value, not a checksum. The aggregated report counts missing keys on either side, duplicate keys, differing values for matched unique keys and rows with null top-level keys or values. A table passes only if the row counts are equal and positive and all six error counters are zero. This compares the exported typed values independently of record order and partitioning; it is not an independent audit of every raw trip or nested field's validity.

| Table | Baseline rows | Optimized rows | Missing / duplicate / different / invalid | Result |
|---|---:|---:|---|---|
| `zone_mobility` | 75,245 | 75,245 | All zero | PASS |
| `enriched_routes` | 16,642,219 | 16,642,219 | All zero | PASS |
| `final_mobility` | 11,430 | 11,430 | All zero | PASS |
| **Total** | **16,728,894** | **16,728,894** | **All zero** | **3/3** |

The notebook's final cell reads `outputs/aws/validation/full_2023_xl/part-*.json` and checks `_SUCCESS`, the presence of the three expected tables, equal positive counts, zero error counters and `passed=true`. The saved execution confirms **3/3 tables PASSED**. This distributed approach avoids loading over 16 million enriched-route records into local Python dictionaries. Commands are in the [AWS deployment guide](06_aws_deployment.md).

## 5. Conclusion

All fifteen sample comparisons and all three complete AWS comparisons passed. The two Scala benchmark executions produce exactly equivalent exported analytical results, making the separate [performance comparison](06_performance_analysis.md) meaningful. The [mobility analysis](07_mobility_analysis.md) uses the validated optimized aggregates.
