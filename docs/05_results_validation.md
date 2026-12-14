# NYC Mobility Analysis — Results Validation

**Companion notebook:** [`05_results_validation.ipynb`](../src/main/python/05_results_validation.ipynb)  
**Previous phase:** [Optimized Job](04_optimized_job.md)  
**Language:** English | [Italiano](ita/05_results_validation_IT.md)  
**Status:** Local exact output validation passed (14 December 2026).

## 1. Objective and method

Verify exact equality between the baseline and optimized outputs, as required by the [exam project instructions](../readmes/project.md). The five-cell notebook uses Python without Spark, since the sample outputs fit in memory.

The selected runs are `baseline/sample_20261214_122952_715525` and `optimized/sample_20261214_123603_582350` under `/workspace/outputs/`.

For each dataset, the notebook checks `_SUCCESS`, reads all `part-*` files, parses JSON Lines and canonicalizes keys and values. Duplicate keys are rejected. The comparison checks expected cardinalities, missing and extra keys, and exact value equality for every common key, independently of record order and partitioning.

## 2. Results

| Dataset | Records per version | Missing keys | Extra keys | Different values | Status |
|---|---:|---:|---:|---:|---|
| `zone_mobility` | 22,727 | 0 | 0 | 0 | PASSED |
| `enriched_routes` | 136,621 | 0 | 0 | 0 | PASSED |
| `final_mobility` | 2,535 | 0 | 0 | 0 | PASSED |
| **Total** | **161,883** | **0** | **0** | **0** | **PASSED** |

No duplicate keys were detected. All assertions passed, confirming exact equivalence of the three outputs on the local sample. Full-dataset equivalence and performance evaluation of the Scala implementations on AWS remain pending.
