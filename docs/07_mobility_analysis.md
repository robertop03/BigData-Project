# NYC Mobility Analysis — Analysis of results

**Notebook:** [07_mobility_analysis.ipynb](../src/main/python/07_mobility_analysis.ipynb)  
**Language:** English | [Italiano](ita/07_mobility_analysis_IT.md)

## 1. Objective and input

The final analysis interprets the analytical outputs rather than measuring Spark performance. It uses the two validated optimized aggregates `zone_mobility` (75,245 groups) and `final_mobility` (11,430 groups) from the full 2023 benchmark, the geographic lookup and the distributed validation report. No trip-processing job or AWS access is needed. The notebook checks output completion, expected cardinalities, key uniqueness and aggregate consistency before creating charts. All checks passed in the final execution.

**Local inputs:** `outputs/aws/full_2023_xl/optimized/zone_mobility/`, `outputs/aws/full_2023_xl/optimized/final_mobility/`, `outputs/aws/validation/full_2023_xl/` and `datasets/lookup/taxi_zone_lookup.csv`. Each export and the validation report require their `_SUCCESS` marker and `part-*.json` files.

The 12 monthly HVFHV files contain **232,481,513 valid trips** after the pipeline filters. Aggregate pickup and dropoff totals both equal this count, and net flows sum to zero. Pickups belong to 2023; 5,896 corresponding dropoffs occur in January 2024. The aggregate zone-flow analysis retains these arrivals to preserve the balance of the 2023 trip cohort.

## 2. Findings

| Analysis | Observed result |
|---|---|
| Monthly trip volume | December has the highest volume (20,516,295 trips) and highest daily average (661,816 trips/day). |
| Pickup hour | 18:00–18:59 has the most pickups (13,859,839). |
| Origin–destination | Of 221,271,516 trips with both endpoints in the five NYC boroughs, 164,811,099 (74.48%) remain in the same borough. Manhattan → Manhattan is the largest pair (66,460,564 trips). |
| Mean trip duration | 19.86 min overall (276,994,880,545 total seconds); Manhattan → Manhattan 15.81 min; Manhattan → Queens 35.29 min; Queens → Manhattan 36.34 min. |
| Zone imbalance | JFK Airport +879,326; LaGuardia Airport +517,164; East Village −559,050; Lower East Side −541,556 (dropoffs − pickups). |

The notebook visualizes monthly and hourly demand, the directional borough-flow matrix (logarithmic color scale), weighted mean durations and the five greatest positive and negative NYC zone balances. The duration chart displays only pairs with at least 100 trips; this threshold is for visualization, not a pipeline filter. Mean duration is total seconds divided by total trips and converted to minutes, not an unweighted mean of group means.

The `final_mobility` table also contains sums of zone net flows weighted by trip counts. Dividing each such sum by the total route trip count gives the average net-flow context of the endpoint zone–year–month–hour cells, weighted by the trips using them. The final table displays the six pairs with the greatest trip volumes. For Manhattan → Queens, the mean origin context is −846.50 and the destination context is +5,173.85. This is not a simple borough-level net balance.

## 3. Interpretation and limitations

The results reveal pronounced evening demand, prevalent intra-borough trips and different arrival/departure balances across geographic areas. The special TLC categories EWR and N/A are kept in the full totals and matrices but excluded from the named NYC zone ranking and intra-borough percentage denominator. Outside of NYC (LocationID 265) is not a single urban neighborhood.

These records describe the HVFHV service, not all urban mobility, passenger counts, vehicle availability or unmet demand. A positive net flow means more recorded arrivals than departures, not physical vehicle accumulation. The aggregates lack day-of-week or route-level detail and cannot establish causes such as congestion. The cleaning policy does not impose an upper duration limit; outliers can affect means.

## 4. Conclusion

The validated outputs support a reproducible interpretation of NYC HVFHV mobility during 2023 and connect the zone-flow, route and borough-aggregation components of the agreed Spark job. The optimized pipeline provides the same analytical results as baseline with the measured performance improvements reported separately in [Performance Analysis](06_performance_analysis.md).
