# NYC Mobility Analysis — Implementazione baseline con RDD

**Corso:** Big Data (81932), Università di Bologna — A.A. 2026/27  
**Notebook di riferimento:** [`03_baseline_job.ipynb`](../../src/main/python/03_baseline_job.ipynb)  
**Fase precedente:** [Sample Preparation](02_sample_preparation_IT.md)  
**Lingua:** Italiano | [English](../03_baseline_job.md)  
**Stato:** Baseline completato localmente e su AWS; validazione esatta del sample e degli output full superata (15 dicembre 2026).

## 1. Obiettivi e ambito

Il baseline è l'implementazione di riferimento del job approvato. Analizza i flussi di corse per zona, le statistiche origine–destinazione e gli indicatori di mobilità per borough. Le [istruzioni del progetto d'esame](../../readmes/project.md) richiedono almeno due shuffle non dovuti a sort e risultati esattamente equivalenti tra baseline e optimized. La lettura Parquet usa l'API DataFrame; la pipeline analitica usa gli RDD.

## 2. Input e ambiente di esecuzione

| Input | Percorso relativo alla repository |
|---|---|
| Sample delle corse | `datasets/sample/trips/` |
| Lookup geografico | `datasets/sample/taxi_zone_lookup.csv` |

Il sample contiene 153.410 corse di gennaio e luglio 2023 e 2024 (6,77 MB complessivi). I dati del 2024 appartengono esclusivamente al sample di sviluppo e validazione; il benchmark completo comprende gennaio–dicembre 2023 (5,82 GB). Il Dev Container monta la repository in `/workspace`. Tutti i risultati riportati riguardano il sample, non il dataset completo. Si rimanda a [Data Understanding](01_data_understanding_IT.md) e [Sample Preparation](02_sample_preparation_IT.md) per fonte, regole di pulizia e campionamento.

## 3. Implementazione e risultati

### 3.1 Parte 1 — Setup and Data Preparation (celle 1–4)

- **Cella 1:** inizializza `SparkSession` e `SparkContext` con `local[4]` (quattro thread locali per i task, non quattro worker del cluster).
- **Cella 2:** legge il Parquet e seleziona cinque attributi prima della conversione in `trips_rdd`: `pickup_datetime`, `dropoff_datetime`, `PULocationID`, `DOLocationID`, `trip_time`. L'attributo inutilizzato `trip_miles` è stato rimosso. Il conteggio viene salvato in `total_trips` e riutilizzato nella cella 4. Risultato: 153.410 record e quattro partizioni di input.
- **Cella 3:** legge il CSV con `sc.textFile()` e `mapPartitions()` usando `csv.reader`. `zones_rdd` contiene `(LocationID, (Borough, Zone, ServiceZone))`. I 265 ID vengono raccolti in una lista e in un set; un'assert verifica l'univocità prima dei join. Non serve un `distinct()` distribuito per questo controllo.
- **Cella 4:** applica `filter(is_valid_trip)` con le regole del Data Understanding: timestamp e durata non nulli, durata positiva, arrivo non precedente alla partenza, entrambi gli ID nel lookup. Un'assert richiede un sottoinsieme valido non vuoto. Tutte le 153.410 corse del sample superano il filtro; zero rimosse. Distanza, duplicati, limite superiore della durata e corrispondenza esatta fra durata e timestamp non sono criteri di esclusione.

### 3.2 Parte 2 — Zone Mobility Flow Analysis (celle 5–8)

**Celle 5–6:** `mobility_key()` crea `(year, month, hour, location_id)`. Ogni corsa valida genera una coppia per la partenza, usando timestamp di partenza e origine, e una per l'arrivo, usando timestamp di arrivo e destinazione, in RDD separati. Entrambi i conteggi sono calcolati con `groupByKey().mapValues(sum)` (nel codice la somma dei valori è espressa mediante una lambda). Il giorno è intenzionalmente escluso: i conteggi riguardano una fascia oraria nell'intero mese, non una singola data o una media giornaliera.

**Cella 7:** `fullOuterJoin()` combina i conteggi preservando le chiavi con sole partenze o soli arrivi. I valori mancanti diventano zero e `mapValues(calculate_imbalance)` produce `mobility_imbalance_rdd`:

```text
((year, month, hour, location_id), (pickups, dropoffs, net_flow))
net_flow = dropoffs - pickups
```

Un valore positivo indica più arrivi che partenze; un valore negativo il contrario. Esempio: `((2023, 7, 0, 230), (23, 17, -6))` indica un saldo negativo di sei corse campionate.

**Cella 8:** `summarize_flow()` associa sette contatori a ciascun gruppo. Un unico `fold()` li somma componente per componente, sostituendo conteggi dei gruppi e somme globali separate. Le assert verificano la conservazione ed escludono gruppi con conteggi negativi, volume complessivo nullo o net flow incoerente.

| Indicatore di validazione | Risultato |
|---|---:|
| Gruppi di partenze | 20.923 |
| Gruppi di arrivi | 21.034 |
| Gruppi di mobilità | 22.727 |
| Totale partenze / arrivi | 153.410 ciascuno |
| Net flow complessivo | 0 |
| Gruppi di mobilità non validi | 0 |

L'unione comprende 1.693 chiavi con sole partenze e 1.804 con soli arrivi; un inner join perderebbe questi 3.497 gruppi. Tutte le assert sono superate.

### 3.3 Parte 3 — Origin-Destination Analysis (celle 9–10)

**Cella 9:** `route_pairs_rdd` associa a ogni coppia di chiavi degli estremi la durata registrata. `groupByKey().mapValues(calculate_route_statistics)` costruisce `route_stats_rdd`:

```text
((origin_key, destination_key),
 (count, total_duration, min_duration, max_duration))
```

Entrambi gli estremi conservano il proprio mese e la propria ora, gestendo anche corse a cavallo di fasce temporali. La media si ricava come `total_duration / count`, evitando medie di medie. Ad esempio, la tratta di luglio 2023 dalla zona 188 alla zona 76, ora 0, ha statistiche `(3, 3751, 1066, 1355)`, corrispondenti a una durata media di 20,84 minuti.

**Cella 10:** si mantiene la validazione originale, più esplicita, per leggibilità. Action `sum()` separate confrontano conteggi e durate totali; `filter().count()` controlla per ogni gruppo `count > 0`, `0 < min_duration <= max_duration` e `count * min_duration <= total_duration <= count * max_duration`.

**Risultato:** 153.410 corse aggregate, 174.940.270 secondi di durata sia prima sia dopo l'aggregazione e zero gruppi non validi. Tutte le assert sono superate. Il numero di gruppi delle tratte (136.621) è riportato nella cella 14.

### 3.4 Parte 4 — Mobility Indicators Integration (celle 11–13)

**Cella 11:** le tratte vengono riorganizzate prima per chiave di mobilità dell'origine e poi della destinazione. Due inner join associano i corrispondenti indicatori di zona. La chiave originale viene ripristinata in `route_mobility_rdd`:

```text
((origin_key, destination_key), (stats, origin_flow, destination_flow))
```

I flussi riguardano tutte le corse osservate nella zona e fascia temporale dell'estremo, non solo quelle della specifica tratta. Il conteggio intermedio esplicito è mantenuto: 136.621 gruppi integrati.

**Cella 12:** due join sugli ID geografici associano le informazioni di origine e destinazione. L'univocità del lookup è già verificata nella cella 3. `enriched_routes_rdd` ha struttura:

```text
((origin_key, destination_key),
 ((stats, origin_flow, destination_flow), origin_geo, destination_geo))
```

**Cella 13:** `create_borough_pair()` raggruppa le tratte per periodo di partenza e borough di origine/destinazione. `groupByKey().mapValues(calculate_borough_statistics)` crea `final_mobility_rdd`:

```text
((year, month, hour, origin_borough, destination_borough),
 (total_count, total_duration, min_duration, max_duration,
  weighted_origin_net_flow, weighted_destination_net_flow))
```

Si sommano conteggi e durate, si conservano gli estremi globali e si pesa ogni net flow per il numero di corse della relativa tratta. Per ciascun gruppo:

```text
mean_duration = total_duration / total_count
mean_origin_net_flow = weighted_origin_net_flow / total_count
mean_destination_net_flow = weighted_destination_net_flow / total_count
```

Gli indicatori ponderati descrivono il saldo delle zone associate alle corse, non il saldo complessivo del borough o la disponibilità di veicoli. Il saldo di destinazione si riferisce al periodo di arrivo, anche se la chiave finale usa la partenza. I numeratori interi mantengono l'aggregazione esatta.

Esempio dall'output: gennaio 2023, ora 23, Manhattan → Manhattan: 484 corse, 373.843 secondi, durata media 12,87 minuti, net flow medio ponderato di origine −5,44 e di destinazione −1,12. Sono osservazioni descrittive sul sample, non risultati causali.

### 3.5 Parte 5 — Results and Execution Analysis (celle 14–17)

**Cella 14:** `summarize_statistics()` è definita qui, indipendentemente dalla cella 10. Un `map()` e un `fold()` sintetizzano ciascuno dei quattro RDD. Le assert controllano la conservazione dei totali, la validità dei limiti delle durate e la cardinalità delle tratte dopo i join.

| RDD | Gruppi | Corse | Durata (s) | Non validi |
|---|---:|---:|---:|---:|
| Route statistics | 136.621 | 153.410 | 174.940.270 | 0 |
| Integrated routes | 136.621 | 153.410 | 174.940.270 | 0 |
| Enriched routes | 136.621 | 153.410 | 174.940.270 | 0 |
| Final mobility | 2.535 | 153.410 | 174.940.270 | 0 |

Tutte le assert sono superate. Le categorie osservate sono i cinque borough di NYC, EWR (Newark Airport, ID 1) e N/A (Outside of NYC, ID 265). L'ID 264 è denominato Unknown nel lookup e non compare tra le categorie finali osservate. Le categorie speciali rimangono incluse ma vanno distinte nell'analisi.

**Cella 15:** `json.dumps()` e `saveAsTextFile()` esportano JSON Lines senza raccogliere tutto l'RDD sul driver. Ciascun export è identificato da un job group, poi azzerato tramite `setLocalProperty()`. L'ultimo output salvato conferma il completamento degli export in `outputs/baseline/sample_20261215_102811_265080/`:

| Output | Record attesi dagli RDD validati |
|---|---:|
| `zone_mobility` | 22.727 |
| `enriched_routes` | 136.621 |
| `final_mobility` | 2.535 |

**Cella 16:** stampa nel notebook la lineage completa con `toDebugString()` e il riepilogo di esecuzione. Sono state osservate otto dipendenze di shuffle distinte, non dovute a sort:

| ID ShuffledRDD | Operazione | Cella |
|---:|---|---:|
| 18 | Aggregazione partenze | 5 |
| 23 | Aggregazione arrivi | 6 |
| 33 | Aggregazione OD | 9 |
| 45 | Join mobilità origine | 11 |
| 52 | Join mobilità destinazione | 11 |
| 61 | Join geografico origine | 12 |
| 68 | Join geografico destinazione | 12 |
| 73 | Aggregazione finale | 13 |

Il `fullOuterJoin()` non introduce un ulteriore shuffle in questa esecuzione (`PartitionerAwareUnionRDD[28]`), coerentemente con partitioner compatibili (Lab 102, slide 58–61). Input, mobility e route statistics hanno quattro partizioni; integrated routes ne ha dodici (dalla lineage), enriched e final RDD ne hanno sedici. L'Application ID è `local-1797330465699`; la Spark UI era disponibile su `http://localhost:4040`. Gli ID sono specifici dell'esecuzione e la lineage finale non include action diagnostiche estranee.

**Cella 17:** `spark.stop()` è terminato con successo. Tutte le 17 celle di codice hanno contatori consecutivi (1–17) e output salvati, senza output di errore.

## 4. Considerazioni tecniche e prossimi passi

La pipeline conserva quattro aggregazioni con `groupByKey()` e quattro join distribuiti che causano shuffle. Il baseline non usa persistenza o broadcast espliciti. Le ottimizzazioni candidate comprendono aggregazione parziale, unificazione dei flussi di partenza/arrivo, partitioner compatibili, broadcast del piccolo lookup e persistenza selettiva (Lab 101–102). La strategia implementata e gli effetti strutturali sono descritti in [Optimized Job](04_optimized_job_IT.md); gli effetti misurati sono riportati in [Performance Analysis](06_performance_analysis_IT.md).

La revisione riduce le action diagnostiche senza cambiare l'elaborazione analitica. La validazione interna conferma totali e limiti. Il confronto indipendente dei tre export del 15 dicembre conferma anche l'uguaglianza esatta di tutte le 161.883 coppie chiave-valore rispetto all'optimized; si veda [Results Validation](05_results_validation_IT.md).

Le otto dipendenze nella lineage non sono misure di prestazione. Le applicazioni Scala baseline e optimized sul dataset 2023 completo sono terminate sullo stesso cluster `m4.xlarge`, con le stesse risorse richieste. La [validazione distribuita](05_results_validation_IT.md) conferma l’equivalenza esatta dei tre output full. Le [history AWS](06_performance_analysis_IT.md) riportano una durata applicativa baseline di 1.737,326 s contro 1.038,710 s per optimized (speedup 1,67×). L’[analisi della mobilità](07_mobility_analysis_IT.md) interpreta gli output validati. La schermata della Spark UI locale non è la cronologia della run AWS.
