# NYC Mobility Analysis — Implementazione baseline con RDD

**Corso:** Big Data (81932), Università di Bologna — A.A. 2026/27  
**Notebook di riferimento:** [`03_baseline_job.ipynb`](../../src/main/python/03_baseline_job.ipynb)  
**Fase precedente:** [Sample Preparation](02_sample_preparation_IT.md)  
**Lingua:** Italiano | [English](../03_baseline_job.md)  
**Stato:** Baseline completato localmente e su AWS. L’ultima esecuzione locale ha superato la validazione interna; i precedenti confronti esatti del sample e degli output full sono stati superati (16 dicembre 2026).

## 1. Obiettivi e ambito

Il baseline è l'implementazione di riferimento del job approvato. Analizza i flussi di corse per zona, le statistiche origine–destinazione e gli indicatori di mobilità per borough. Le [istruzioni del progetto d'esame](../../readmes/project.md) richiedono almeno due shuffle non dovuti a sort e risultati esattamente equivalenti tra baseline e optimized. La lettura Parquet usa l'API DataFrame; la pipeline analitica usa gli RDD.

## 2. Input e ambiente di esecuzione

| Input | Percorso relativo alla repository |
|---|---|
| Sample delle corse | `datasets/sample/trips/` |
| Lookup geografico | `datasets/sample/taxi_zone_lookup.csv` |

Il sample contiene 75.631 corse di gennaio e luglio 2023 (3,17 MB complessivi). Il benchmark completo comprende gennaio–dicembre 2023 (5,82 GB). Il Dev Container monta la repository in `/workspace`. Tutti i risultati riportati riguardano il sample, non il dataset completo. Si rimanda a [Data Understanding](01_data_understanding_IT.md) e [Sample Preparation](02_sample_preparation_IT.md) per fonte, regole di pulizia e campionamento.

## 3. Implementazione e risultati

### 3.1 Setup and Data Preparation (celle 1–2)

- **Cella 1:** inizializza Spark con `local[1]` (un thread locale per i task), legge il Parquet e seleziona cinque attributi (`pickup_datetime`, `dropoff_datetime`, `PULocationID`, `DOLocationID`, `trip_time`) prima della conversione in RDD. Carica il lookup CSV con `sc.textFile()` e `mapPartitions(csv.reader)`. I 265 ID geografici vengono raccolti e validati come non vuoti e univoci. Risultato: 75.631 corse, una partizione di input.
- **Cella 2:** `filter(is_valid_trip)` applica le regole del Data Understanding: timestamp e durata non nulli, durata positiva, arrivo non precedente alla partenza e entrambi gli ID nel lookup. Tutte le 75.631 corse superano il filtro; zero rimosse. Distanza, duplicati, limite superiore della durata e corrispondenza esatta fra durata e timestamp non sono criteri di esclusione.

### 3.2 Zone Mobility Flow Analysis (cella 3)

**Cella 3:** `mobility_key()` crea `(year, month, hour, location_id)`. Ogni corsa valida genera una coppia per la partenza, usando timestamp di partenza e origine, e una per l'arrivo, usando timestamp di arrivo e destinazione, in RDD separati. Entrambi i conteggi sono calcolati con `groupByKey().mapValues(sum)` (nel codice la somma dei valori è espressa mediante una lambda). Il giorno è intenzionalmente escluso: i conteggi riguardano una fascia oraria nell'intero mese, non una singola data o una media giornaliera.

`fullOuterJoin()` combina i conteggi preservando le chiavi con sole partenze o soli arrivi. I valori mancanti diventano zero e `mapValues(calculate_imbalance)` produce `mobility_imbalance_rdd`:

```text
((year, month, hour, location_id), (pickups, dropoffs, net_flow))
net_flow = dropoffs - pickups
```

Un valore positivo indica più arrivi che partenze; un valore negativo il contrario.

**Validazione (cella 8):** `summarize_flow()` associa sette contatori a ciascun gruppo. Un unico `fold()` li somma componente per componente, sostituendo conteggi dei gruppi e somme globali separate. Le assert verificano la conservazione ed escludono gruppi con conteggi negativi, volume complessivo nullo o net flow incoerente.

| Indicatore di validazione | Risultato |
|---|---:|
| Gruppi di partenze | 10.417 |
| Gruppi di arrivi | 10.483 |
| Gruppi di mobilità | 11.343 |
| Totale partenze / arrivi | 75.631 ciascuno |
| Net flow complessivo | 0 |
| Gruppi di mobilità non validi | 0 |

L'unione comprende 860 chiavi con sole partenze e 926 con soli arrivi; un inner join perderebbe questi 1.786 gruppi. Tutte le assert sono superate.

### 3.3 Origin-Destination Analysis (cella 4)

**Cella 4:** `route_pairs_rdd` associa a ogni coppia di chiavi degli estremi la durata registrata. `groupByKey().mapValues(calculate_route_statistics)` costruisce `route_stats_rdd`:

```text
((origin_key, destination_key),
 (count, total_duration, min_duration, max_duration))
```

Entrambi gli estremi conservano il proprio mese e la propria ora, gestendo anche corse a cavallo di fasce temporali. La media si ricava come `total_duration / count`, evitando medie di medie.

**Validazione (cella 8):** la funzione comune `summarize_statistics()` verifica conteggi, durate totali e coerenza dei limiti di durata di ciascun gruppo (`count > 0`, `0 < min_duration <= max_duration` e `count * min_duration <= total_duration <= count * max_duration`) in un unico fold per RDD.

**Risultato:** 75.631 corse aggregate, 85.625.811 secondi di durata sia prima sia dopo l'aggregazione e zero gruppi non validi. Tutte le assert sono superate. Il numero di gruppi delle tratte (67.469) è riportato nella cella 8.

### 3.4 Mobility Integration, Geographic Enrichment and Borough Aggregation (celle 5–7)

**Cella 5:** le tratte vengono riorganizzate prima per chiave di mobilità dell'origine e poi della destinazione. Due inner join associano i corrispondenti indicatori di zona. La chiave originale viene ripristinata in `route_mobility_rdd`:

```text
((origin_key, destination_key), (stats, origin_flow, destination_flow))
```

I flussi riguardano tutte le corse osservate nella zona e fascia temporale dell'estremo, non solo quelle della specifica tratta. La cella 8 conferma 67.469 gruppi integrati.

**Cella 6:** due join sugli ID geografici associano le informazioni di origine e destinazione. L'univocità del lookup è già verificata nella cella 1. `enriched_routes_rdd` ha struttura:

```text
((origin_key, destination_key),
 ((stats, origin_flow, destination_flow), origin_geo, destination_geo))
```

**Cella 7:** `create_borough_pair()` raggruppa le tratte per periodo di partenza e borough di origine/destinazione. `groupByKey().mapValues(calculate_borough_statistics)` crea `final_mobility_rdd`:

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

### 3.5 Results and Execution Analysis (celle 8–11)

**Cella 8:** `summarize_flow()` e `summarize_statistics()` validano flussi e statistiche. La funzione comune `add_counters()` somma i contatori componente per componente con `fold()` per ciascun RDD. Le assert controllano la conservazione dei totali, la validità dei limiti delle durate e la cardinalità delle tratte dopo i join.

| RDD | Gruppi | Corse | Durata (s) | Non validi |
|---|---:|---:|---:|---:|
| Route statistics | 67.469 | 75.631 | 85.625.811 | 0 |
| Integrated routes | 67.469 | 75.631 | 85.625.811 | 0 |
| Enriched routes | 67.469 | 75.631 | 85.625.811 | 0 |
| Final mobility | 1.276 | 75.631 | 85.625.811 | 0 |

Tutte le assert sono superate nell’ultima esecuzione. Le categorie geografiche vengono analizzate separatamente nel notebook dedicato alla mobilità.

**Cella 9:** `json.dumps()` e `saveAsTextFile()` esportano JSON Lines senza raccogliere tutto l'RDD sul driver. Ciascun export è identificato da un job group, poi azzerato tramite `setLocalProperty()`. L'ultimo output salvato conferma il completamento degli export in `outputs/baseline/sample_20261216_135215_394096/`:

| Output | Record attesi dagli RDD validati |
|---|---:|
| `zone_mobility` | 11.343 |
| `enriched_routes` | 67.469 |
| `final_mobility` | 1.276 |

**Cella 10:** stampa nel notebook la lineage completa con `toDebugString()` e il riepilogo di esecuzione. Sono state osservate otto dipendenze di shuffle distinte, non dovute a sort:

| ID ShuffledRDD | Operazione | Cella |
|---:|---|---:|
| 15 | Aggregazione partenze | 3 |
| 19 | Aggregazione arrivi | 3 |
| 26 | Aggregazione OD | 4 |
| 33 | Join mobilità origine | 5 |
| 40 | Join mobilità destinazione | 5 |
| 47 | Join geografico origine | 6 |
| 54 | Join geografico destinazione | 6 |
| 58 | Aggregazione finale | 7 |

Il `fullOuterJoin()` non introduce un ulteriore shuffle in questa esecuzione (`PartitionerAwareUnionRDD[23]`), coerentemente con partitioner compatibili (Lab 102, slide 58–61). Input, mobility e route statistics hanno una partizione; integrated routes ne ha tre, enriched e final RDD ne hanno cinque. L'Application ID è `local-1797429119539`; la Spark UI era disponibile su `http://localhost:4040`. Gli ID sono specifici dell'esecuzione e la lineage finale non include action diagnostiche estranee.

**Cella 11:** `spark.stop()` è terminato con successo. Tutte le 11 celle hanno contatori consecutivi (1–11), senza errori; le celle con sole trasformazioni non devono necessariamente produrre output.

## 4. Considerazioni tecniche e prossimi passi

La pipeline conserva quattro aggregazioni con `groupByKey()` e quattro join distribuiti che causano shuffle. Il baseline non usa persistenza o broadcast espliciti. Le ottimizzazioni candidate comprendono aggregazione parziale, unificazione dei flussi di partenza/arrivo, partitioner compatibili, broadcast del piccolo lookup e persistenza selettiva (Lab 101–102). La strategia implementata e gli effetti strutturali sono descritti in [Optimized Job](04_optimized_job_IT.md); gli effetti misurati sono riportati in [Performance Analysis](06_performance_analysis_IT.md).

Il notebook accorpa le action diagnostiche senza cambiare l’elaborazione analitica. La validazione interna conferma gli stessi totali e limiti, e la lineage finale contiene ancora otto dipendenze di shuffle distinte. Il precedente confronto esatto delle 80.088 coppie chiave-valore con l’optimized è stato superato; per confrontare gli ultimi export locali basta rieseguire [Results Validation](05_results_validation_IT.md). Gli eseguibili Scala e i risultati del benchmark AWS restano invariati.

Le otto dipendenze nella lineage non sono misure di prestazione. Le applicazioni Scala baseline e optimized sul dataset 2023 completo sono terminate sullo stesso cluster `m4.xlarge`, con le stesse risorse richieste. La [validazione distribuita](05_results_validation_IT.md) conferma l’equivalenza esatta dei tre output full. Le [history AWS](06_performance_analysis_IT.md) riportano una durata applicativa baseline di 1.737,326 s contro 1.038,710 s per optimized (speedup 1,67×). L’[analisi della mobilità](07_mobility_analysis_IT.md) interpreta gli output validati. La schermata della Spark UI locale non è la cronologia della run AWS.
