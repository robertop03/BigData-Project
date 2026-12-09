# NYC Mobility Analysis — Implementazione baseline con RDD

**Corso:** Big Data (81932), Università di Bologna — A.A. 2026/27  
**Progetto:** NYC Mobility Analysis  
**Notebook di riferimento:** [`src/main/python/03_baseline_job.ipynb`](../src/main/python/03_baseline_job.ipynb)  
**Fasi precedenti:** [Data Understanding](01_data_understanding_IT.md) · [Sample Preparation](02_sample_preparation_IT.md)  
**Lingua:** Italiano | [English](03_baseline_job.md)  
**Stato:** In corso — celle 1–13 eseguite localmente; validazione finale, esportazione e analisi della lineage da completare.

## 1. Obiettivi e ambito

Il baseline costituisce l'implementazione di riferimento del job Spark approvato. Analizza i flussi delle zone, le statistiche delle tratte e gli indicatori aggregati per borough. La futura versione ottimizzata dovrà produrre esattamente gli stessi risultati. La lettura Parquet avviene mediante DataFrame, mentre l'elaborazione analitica utilizza gli RDD.

## 2. Input e ambiente di esecuzione

| Input | Percorso relativo alla repository |
|---|---|
| Sample delle corse | `datasets/sample/trips/` |
| Lookup geografico | `datasets/sample/taxi_zone_lookup.csv` |

Ambiente: PySpark 4.2.0, Docker Dev Container, repository in `/workspace`, master `local[2]`. Il sample contiene 153.410 corse di gennaio e luglio 2023 e 2024 (6,77 MB complessivi). Per origine dei dati, verifica degli 11,6 GB, normalizzazione e campionamento si rimanda alle fasi precedenti. Tutti i risultati di questo documento riguardano il sample.

## 3. Descrizione delle celle e analisi dei risultati

### 3.1 Parte 1 — Setup and Data Preparation

#### 3.1.1 Spark Initialization — Cella 1

La `SparkSession` gestisce la lettura Parquet; lo `SparkContext` (`sc`) viene utilizzato per il lookup RDD. `local[2]` permette due task concorrenti in locale, non due worker fisici. Sessione avviata correttamente nonostante i warning Java/Log4j. La configurazione dovrà essere comparabile nei test delle due versioni.

#### 3.1.2 Dataset Loading and RDD Conversion — Cella 2

Vengono selezionati `pickup_datetime`, `dropoff_datetime`, `PULocationID`, `DOLocationID`, `trip_time` e `trip_miles` prima della conversione `.rdd` in `trips_rdd`. La proiezione limita i campi letti e trasferiti all'elaborazione RDD. La distanza è conservata ma non utilizzata negli indicatori implementati finora.

**Risultato:** 153.410 record, 6 colonne selezionate e 2 partizioni iniziali, a fronte di 12 file Parquet fisici.

#### 3.1.3 Geographic Lookup Loading — Cella 3

`sc.textFile()` e `mapPartitions()` con `csv.reader` leggono il CSV, escludendo intestazione e righe vuote. `zones_rdd` contiene 265 record nella forma:

```text
(LocationID, (Borough, Zone, ServiceZone))
```

La chiave intera permette i join geografici. Il controllo di univocità viene effettuato nella cella 12.

#### 3.1.4 Data Cleaning and Validation — Cella 4

`valid_trips_rdd` è ottenuto con `filter(is_valid_trip)`: timestamp non nulli e ordinati cronologicamente, durata registrata positiva e ID presenti nel lookup. Solo il piccolo insieme degli ID viene raccolto sul driver con `collect()`, senza broadcast esplicito.

**Risultato:** 153.410 corse iniziali, 153.410 valide, 0 rimosse. Le regole seguono la [politica di pulizia](01_data_understanding_IT.md), aggiungendo il controllo di appartenenza al lookup. Non sono verificati duplicati, limite superiore della durata, coerenza esatta fra durata e timestamp o distanza. Le corse a distanza zero restano ammissibili per questi indicatori.

### 3.2 Parte 2 — Zone Mobility Flow Analysis

#### 3.2.1 Pickup Flow Aggregation — Cella 5

`mobility_key()` costruisce la chiave `(year, month, hour, location_id)`. Ogni corsa genera una coppia `(pickup_key, 1)`, aggregata con `groupByKey().mapValues(lambda values: sum(values))` in `pickup_flows_rdd`.

**Risultato:** 20.923 gruppi. `((2023, 7, 0, 230), 23)` indica 23 partenze campionate dalla zona 230 tra mezzanotte e l'una, nell'intero luglio 2023. La chiave non distingue il giorno: i conteggi sono totali mensili per fascia oraria, non medie giornaliere.

#### 3.2.2 Dropoff Flow Aggregation — Cella 6

La stessa aggregazione produce `dropoff_flows_rdd`, utilizzando timestamp e zona di arrivo. Una corsa può contribuire a fasce, mesi o anni differenti per partenza e arrivo.

**Risultato:** 21.034 gruppi, 111 in più rispetto alle partenze. La differenza riguarda le chiavi distinte, non il numero totale di eventi.

#### 3.2.3 Mobility Imbalance Analysis — Cella 7

Il `fullOuterJoin()` conserva anche le chiavi presenti in un solo RDD. I valori mancanti diventano zero e si calcola `net_flow = dropoffs - pickups`:

```text
((year, month, hour, location_id), (pickups, dropoffs, net_flow))
```

**Risultato:** 22.727 gruppi in `mobility_imbalance_rdd`. Dalle cardinalità si ricavano 19.230 chiavi comuni, 1.693 con sole partenze e 1.804 con soli arrivi; un inner join avrebbe escluso 3.497 gruppi (15,4%).

| Esempi dal sample: luglio 2023, ore 0 | Partenze | Arrivi | Net flow |
|---|---:|---:|---:|
| Zona 230 | 23 | 17 | -6 |
| Zona 188 | 14 | 20 | +6 |
| Zona 150 | 3 | 3 | 0 |

Un valore positivo indica prevalenza di arrivi, uno negativo di partenze, zero equilibrio dei conteggi. Non misura la disponibilità di veicoli.

#### 3.2.4 Mobility Flow Validation — Cella 8

| Controllo | Risultato |
|---|---:|
| Corse valide | 153.410 |
| Partenze totali | 153.410 |
| Arrivi totali | 153.410 |
| Net flow globale | 0 |

Tutte le assert sono superate: ogni corsa contribuisce con una partenza e un arrivo. Il saldo globale nullo non implica equilibrio nelle singole zone.

### 3.3 Parte 3 — Origin-Destination Analysis

#### 3.3.1 Origin-Destination Aggregation — Cella 9

Ogni corsa viene associata alla coppia delle chiavi spazio-temporali di origine e destinazione. `groupByKey()` e `mapValues(calculate_route_statistics)` producono `route_stats_rdd`:

```text
((origin_key, destination_key),
 (count, total_duration, min_duration, max_duration))
```

Le durate sono in secondi. Mantenere entrambe le chiavi permette i join successivi; conservare conteggio e somma interi evita medie delle medie e facilita il confronto esatto.

**Risultato:** 136.621 gruppi, circa 1,123 corse per gruppo. Esempi reali di luglio 2023:

| Origine (zona, ora) | Destinazione (zona, ora) | Corse | Totale (s) | Min (s) | Max (s) |
|---|---|---:|---:|---:|---:|
| 208, 0 | 183, 1 | 1 | 492 | 492 | 492 |
| 188, 0 | 76, 0 | 3 | 3751 | 1066 | 1355 |
| 223, 0 | 223, 0 | 1 | 202 | 202 | 202 |

Il primo esempio cambia fascia oraria; il secondo ha durata media di 20,84 minuti; il terzo è interno alla stessa zona. Non si tratta di una classifica. Almeno 119.832 gruppi (87,71%) contengono una sola corsa: limite inferiore dedotto da `2 × 136.621 − 153.410`, non conteggio misurato. L'elevata granularità e il sample ridotto limitano le inferenze sulle singole tratte e possono ridurre il vantaggio della preaggregazione locale.

#### 3.3.2 Route Statistics Validation — Cella 10

| Controllo | Originale | Aggregato |
|---|---:|---:|
| Corse | 153.410 | 153.410 |
| Durata totale (s) | 174.940.270 | 174.940.270 |

Gruppi non validi: 0. Le tre assert verificano conservazione delle corse, delle durate e coerenza di conteggi e limiti (`count > 0`, `0 < min <= max`, `count * min <= total <= count * max`). La durata media globale del sample è 1.140,34 s, pari a 19,01 minuti.

### 3.4 Parte 4 — Mobility Indicators Integration

#### 3.4.1 Route and Mobility Flow Join — Cella 11

`route_stats_rdd` viene riorganizzato per chiave di origine, collegato a `mobility_imbalance_rdd` con `join()`, poi riorganizzato per destinazione e collegato nuovamente allo stesso RDD. L'inner join è appropriato perché entrambi gli endpoint provengono dalle medesime corse valide e devono avere indicatori corrispondenti. Si ricostruisce infine la chiave originale in `route_mobility_rdd`:

```text
((origin_key, destination_key), (route_stats, origin_flow, destination_flow))
```

**Risultato:** 136.621 gruppi, come prima dei join. Esempio effettivo:

```text
(((2023, 7, 0, 158), (2023, 7, 0, 186)),
 ((1, 875, 875, 875), (10, 9, -1), (13, 9, -4)))
```

Una corsa da 875 s collega le zone 158 e 186 nella fascia 00:00–01:00 di luglio 2023. I rispettivi saldi sono -1 e -4: entrambe mostrano prevalenza di partenze. I flussi si riferiscono a tutte le corse del gruppo della zona, non soltanto alla tratta considerata. Il conteggio invariato è coerente con la conservazione dei gruppi; la validazione finale deve ancora essere eseguita.

#### 3.4.2 Geographic Enrichment — Cella 12

L'univocità degli ID del lookup viene verificata con `count()` e `keys().distinct().count()` (assert superata). Due join su `LocationID` aggiungono borough, nome della zona e service zone di entrambi gli endpoint. `enriched_routes_rdd` mantiene la chiave della tratta:

```text
((origin_key, destination_key),
 ((route_stats, origin_flow, destination_flow), origin_geo, destination_geo))
```

**Risultato:** 136.621 gruppi. Il primo record descrive una corsa da Two Bridges/Seward Park (zona 232, Manhattan) a Flatiron (zona 90, Manhattan), partita nella fascia delle 17 e arrivata in quella delle 18 di luglio 2023. Dura 1.432 s (23,87 min); i net flow sono +3 e +15. Le informazioni geografiche rendono interpretabili le statistiche senza modificarne la definizione. Categorie speciali come EWR o gli ID con geografia non ordinaria (ad es. 265) restano incluse e dovranno essere considerate separatamente.

#### 3.4.3 Final Aggregation — Cella 13

Le tratte arricchite vengono aggregate con `groupByKey().mapValues(calculate_borough_statistics)` in `final_mobility_rdd`. Si usa il periodo di partenza; il periodo di arrivo resta disponibile nel dettaglio delle tratte.

```text
((year, month, hour, origin_borough, destination_borough),
 (total_count, total_duration, min_duration, max_duration,
  weighted_origin_net_flow, weighted_destination_net_flow))
```

Per ogni tratta `i`, di numerosità `n_i`, si sommano conteggi e durate, si ricavano gli estremi e si accumulano `n_i * origin_net_flow_i` e `n_i * destination_net_flow_i`. Le medie si calcolano dopo l'aggregazione:

```text
mean_duration = total_duration / total_count
mean_origin_net_flow = weighted_origin_net_flow / total_count
mean_destination_net_flow = weighted_destination_net_flow / total_count
```

Le due medie ponderate descrivono il saldo delle zone associate alle corse, non il saldo complessivo dei borough. Sommare direttamente i saldi delle tratte conterebbe ripetutamente le zone. Il saldo di destinazione si riferisce alla fascia di arrivo propria di ogni tratta, anche se la chiave finale usa la partenza. I numeratori interi mantengono l'aggregazione esatta e combinabile.

**Risultato:** 2.535 gruppi finali rispetto a 136.621 gruppi dettagliati (-98,14% di gruppi, non di corse). Esempio effettivo:

```text
((2023, 1, 23, 'Manhattan', 'Manhattan'),
 (484, 373843, 140, 6073, -2632, -540))
```

Nel sample di gennaio 2023, 484 corse interne a Manhattan iniziano tra le 23 e mezzanotte. La durata media è 12,87 min (min 2,33; max 101,22). I net flow medi ponderati sono -5,44 all'origine e -1,12 a destinazione.

Un confronto tratto dall'output, a parità di periodo di partenza (luglio 2024, ore 22–23):

| Indicatore | Manhattan → Manhattan | Brooklyn → Manhattan |
|---|---:|---:|
| Corse | 569 | 71 |
| Durata media (min) | 14,58 | 27,97 |
| Net flow medio ponderato origine | -5,01 | -0,70 |
| Net flow medio ponderato destinazione | -1,41 | -1,80 |

Nel sample la seconda tipologia ha durata media quasi doppia. Il confronto è descrittivo: non dimostra congestione, causalità o una relazione generale fra squilibrio e durata. I net flow grezzi dipendono anche dai volumi osservati; confronti fra periodi richiedono attenzione alla copertura temporale. Le anteprime `take(10)` non sono classifiche.

### 3.5 Parte 5 — Results and Execution Analysis

*Non ancora implementata.* Restano validazione finale (conservazione di 153.410 corse e 174.940.270 s dopo i join e l'aggregazione), esportazione degli output, ispezione della lineage/shuffle e chiusura Spark.

## 4. Elaborazione distribuita e considerazioni sulle ottimizzazioni

```text
valid_trips_rdd
  |-- pickup / dropoff aggregations -> fullOuterJoin -> mobility_imbalance_rdd
  |-- route aggregation -> route_stats_rdd
          |-- join origin and destination mobility indicators
          |-- join origin and destination geographic lookup
          |-- borough-level aggregation -> final_mobility_rdd
```

Le quattro aggregazioni `groupByKey()` (partenze, arrivi, tratte e borough) introducono dipendenze di shuffle attese su nuove chiavi. I join possono comportare ulteriore redistribuzione in funzione dei partitioner; `mapValues()` conserva il partitioner, `map()` normalmente no. Il `distinct()` del lookup è diagnostico, non uno shuffle del job analitico principale (Lab 101, slide 24–37; Lab 102, slide 53–63).

Possibili ottimizzazioni: aggregazione parziale tramite `reduceByKey()`/`aggregateByKey()`, riutilizzo del partizionamento e persistenza selettiva degli intermedi, broadcast del lookup geografico (265 record). Nelle celle 1–13 non è utilizzato caching o broadcast esplicito. Le azioni diagnostiche ripetute non sono benchmark controllati; il DAG, gli shuffle effettivi e i relativi costi devono ancora essere misurati. Il confronto finale richiede input, regole, output e risorse comparabili e uguaglianza esatta di chiavi e valori, non soltanto dei totali.
