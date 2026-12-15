# NYC Mobility Analysis — Results Validation

**Companion notebook:** [`05_results_validation.ipynb`](../src/main/python/05_results_validation.ipynb)  
**Previous phase:** [Optimized Job](04_optimized_job.md)  
**Language:** English | [Italiano](ita/05_results_validation_IT.md)  
**Status:** Exact sample output equivalence confirmed across six implementations (15 December 2026). Full-output validation pending.

## 1. Objective and method

Verify exact equality between baseline and optimized outputs, as required by the [exam project instructions](../readmes/project.md). The five-code-cell notebook uses Python without Spark because the sample outputs fit in memory.

The notebook selects the latest `sample_*` or `run_*` directory for each implementation, checks `_SUCCESS` for each output, reads all `part-*` files, parses JSON Lines and recursively normalizes Scala tuple objects (`_1`, `_2`, …) to the same representation as Python lists. Duplicate keys are rejected. Each comparison against Python Baseline checks expected cardinality, missing and extra keys, and exact value equality independently of record order and partitioning.

## 2. Executed sample runs

| Implementation | Run directory |
|---|---|
| Python Baseline | `sample_20261215_102811_265080` |
| Python Optimized | `sample_20261215_103059_151634` |
| Scala Baseline — local | `run_20261215_115010_609402` |
| Scala Optimized — local | `run_20261215_115209_878573` |
| Scala Baseline — AWS | `run_20261215_125742_807006` |
| Scala Optimized — AWS | `run_20261215_130230_985181` |

## 3. Results

| Dataset | Records per version | Passed comparisons | Missing / extra keys | Different values |
|---|---:|---:|---|---:|
| `zone_mobility` | 22,727 | 5/5 | 0 / 0 | 0 |
| `enriched_routes` | 136,621 | 5/5 | 0 / 0 | 0 |
| `final_mobility` | 2,535 | 5/5 | 0 / 0 | 0 |
| **Total** | **161,883** | **15/15** | **0 / 0** | **0** |

The executed notebook confirms all 15 comparisons passed (five candidates against Python Baseline for each of the three datasets), corresponding to 809,415 candidate key-value comparisons. The shared sample is the fixed 153,410-trip development subset from 2023 and 2024. The tests verify equivalence on this sample, not the complete year.

## 4. Full benchmark

Both Scala applications completed on the same XL cluster using the full January–December 2023 input, writing under `outputs/full_2023_xl/` on S3. Extra in-application diagnostic actions were disabled in both benchmark runs to avoid including repeated validation work in the performance comparison. Completion alone does not establish exact equality. All three full output datasets must be compared independently, including key uniqueness, missing/extra records and exact values. A distributed validation is preferable to loading the full enriched routes into local Python dictionaries. Results remain pending.
