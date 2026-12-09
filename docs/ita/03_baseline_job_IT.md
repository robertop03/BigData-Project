# NYC Mobility Analysis — Implementazione baseline con RDD

**Corso:** Big Data (81932), Università di Bologna — A.A. 2026/27  
**Progetto:** NYC Mobility Analysis  
**Notebook di riferimento:** [`src/main/python/03_baseline_job.ipynb`](../src/main/python/03_baseline_job.ipynb)  
**Fase precedente:** [Validazione del dataset e preparazione del sample](02_sample_preparation_IT.md)  
**Lingua:** Italiano | [English](03_baseline_job.md)  
**Stato:** In corso — celle 1–10 documentate ed eseguite localmente; il baseline non è ancora completo.

## 1. Obiettivi e ambito

Questo notebook sviluppa la versione non ottimizzata (baseline) del job Spark approvato per il progetto. Lo scopo è ottenere un'implementazione di riferimento corretta e semplice, rispetto alla quale confrontare la versione ottimizzata. Come richiesto dalle istruzioni del progetto, entrambe devono produrre esattamente gli stessi risultati analitici.

Le prime dieci celle implementano la preparazione degli RDD di input, l'analisi dei flussi di partenze e arrivi per zona geografica e periodo temporale e le statistiche delle tratte origine–destinazione. Verificano inoltre la conservazione globale dei flussi e la coerenza delle statistiche delle tratte. L'integrazione degli indicatori di mobilità e le elaborazioni successive sono escluse da questa revisione.

A differenza dei notebook precedenti, nei quali si utilizzano principalmente i DataFrame per esplorare e preparare i dati strutturati in Parquet, qui l'elaborazione principale è svolta mediante trasformazioni RDD. Un DataFrame viene comunque utilizzato inizialmente per leggere il Parquet e selezionare le colonne necessarie. Questo approccio mantiene i vantaggi del formato colonnare e rende esplicite le elaborazioni distribuite, le aggregazioni per chiave e i join, in linea con i Lab 101 e 102.

## 2. Input e ambiente di esecuzione

| Input | Percorso | Funzione |
|---|---|---|
| Sample delle corse (Parquet) | `datasets/sample/trips/` | Record delle corse HVFHV |
| Lookup geografico (CSV) | `datasets/sample/taxi_zone_lookup.csv` | Associazione degli ID a borough e taxi zone |

Il sample contiene 153.410 corse di gennaio e luglio 2023 e 2024, con 24 colonne, distribuite in 12 file Parquet. Nella fase precedente l'intera cartella del sample è risultata pari a 6,77 MB, inclusi il lookup e i file ausiliari. È quindi rispettato il limite di 10 MB per lo sviluppo locale. Il dataset completo previsto comprende 24 file mensili per una dimensione complessiva dichiarata di 11,6 GB; i risultati del baseline riportati qui riguardano soltanto il sample.

Il notebook viene eseguito con PySpark nel Docker Dev Container, con la repository montata in `/workspace`. La versione Spark osservata è la 4.2.0 e il master è `local[2]`.

## 3. Descrizione delle celle e analisi dei risultati

### 3.1 Parte 1 — Setup and Data Preparation

#### 3.1.1 Spark Initialization — Cella 1

**Cosa:** la cella importa `SparkSession`, crea o recupera una sessione e accede allo `SparkContext` sottostante:

```python
spark = (
    SparkSession.builder
    .master("local[2]")
    .appName("NYC Mobility - Baseline Job")
    .getOrCreate()
)
sc = spark.sparkContext
```

**Perché:** `SparkSession` fornisce il lettore Parquet, mentre `SparkContext` viene utilizzato direttamente per leggere il CSV geografico come RDD nella cella 3. Non serve creare un contesto separato né importare l'alias delle funzioni SQL. La modalità locale consente di sviluppare il job senza inviarlo a un cluster remoto. `local[2]` mette a disposizione due thread locali per l'esecuzione dei task; non significa che siano attivi due worker fisici del cluster o che ogni RDD abbia due partizioni.

**Risultato osservato:** lo SparkContext mostra la versione `v4.2.0`, il master `local[2]` e il nome atteso dell'applicazione. I warning relativi ai moduli Java e a Log4j non impediscono la corretta esecuzione. Questa configurazione locale dovrà essere mantenuta uguale nei test equivalenti di baseline e optimized.

#### 3.1.2 Dataset Loading and RDD Conversion — Cella 2

**Cosa:** la cella legge la cartella del sample mediante `spark.read.parquet(TRIPS_PATH)`, seleziona sei colonne e converte il DataFrame risultante in un RDD tramite `.rdd`.

| Campo selezionato | Significato |
|---|---|
| `pickup_datetime` | Timestamp di partenza |
| `dropoff_datetime` | Timestamp di arrivo |
| `PULocationID` | ID della taxi zone di origine |
| `DOLocationID` | ID della taxi zone di destinazione |
| `trip_time` | Durata registrata della corsa in secondi |
| `trip_miles` | Distanza registrata in miglia |

**Perché:** selezionare soltanto i campi necessari prima della conversione riduce la quantità di dati da leggere e rappresentare sotto forma di record RDD. Parquet supporta la lettura delle sole colonne richieste (column pruning), particolarmente utile per le analisi (BigData 3 Storage, slide 51–59). Durata e distanza vengono conservate per le elaborazioni successive; la distanza non è utilizzata per calcolare i flussi delle celle 5–8.

`trips_rdd` contiene oggetti Python `Row`, i cui attributi sono accessibili per nome. `count()` restituisce il numero di record, `getNumPartitions()` indica il numero di partizioni dell'RDD e `take(5)` permette di visualizzare una piccola anteprima senza raccogliere tutto l'RDD sul driver.

**Risultati osservati:**

| Indicatore | Valore |
|---|---:|
| Record delle corse | 153.410 |
| Colonne selezionate | 6 |
| Partizioni iniziali dell'RDD | 2 |

Ad esempio, il primo record visualizzato parte il 01/07/2023 alle 00:35:21 dalla zona 213 e arriva alle 00:52:44 nella zona 78, con `trip_time=1043` secondi e `trip_miles=3.13`. In questa esecuzione i 12 file fisici Parquet vengono letti mediante due partizioni di input: il numero di file e il numero di partizioni sono concetti distinti.

#### 3.1.3 Geographic Lookup Loading — Cella 3

**Cosa:** la cella usa `sc.textFile(ZONES_PATH)` per creare `zones_raw_rdd`. Analizza ogni partizione con `csv.reader`, esclude l'intestazione e le righe vuote e trasforma ciascun record in una coppia chiave-valore:

```text
(LocationID, (Borough, Zone, ServiceZone))
```

L'ID viene convertito in un intero. L'RDD risultante si chiama `zones_rdd`.

**Perché:** un Key-Value RDD permette di effettuare successivamente join geografici sulla chiave `LocationID`. L'utilizzo di un parser CSV, anziché un semplice split sulle virgole, gestisce correttamente i campi tra virgolette nel CSV organizzato per righe che stiamo utilizzando. Il lookup fornisce anche l'insieme degli ID riconosciuti per la pulizia delle corse. Applichiamo così i concetti di Key-Value RDD e trasformazioni del Lab 101 (slide 24–28).

**Risultato osservato:** sono stati caricati 265 record del lookup. Esempi dall'anteprima:

| ID | Borough | Zona | Service zone |
|---:|---|---|---|
| 1 | EWR | Newark Airport | EWR |
| 2 | Queens | Jamaica Bay | Boro Zone |
| 3 | Bronx | Allerton/Pelham Gardens | Boro Zone |
| 4 | Manhattan | Alphabet City | Yellow Zone |
| 5 | Staten Island | Arden Heights | Boro Zone |

Il solo conteggio non dimostra l'univocità delle chiavi. Prima dell'arricchimento geografico occorre verificare che ogni ID abbia un unico record, evitando che i join moltiplichino i risultati. Inoltre, gli ID riconosciuti non corrispondono necessariamente tutti a normali zone geografiche di New York: eventuali categorie speciali del lookup richiedono un'interpretazione separata.

#### 3.1.4 Data Cleaning and Validation — Cella 4

**Cosa:** `valid_zone_ids = set(zones_rdd.keys().collect())` raccoglie sul driver il piccolo insieme degli ID del lookup. Il predicato `is_valid_trip(trip)` viene applicato tramite `trips_rdd.filter(is_valid_trip)`, producendo `valid_trips_rdd`.

Una corsa viene conservata se:

- Entrambi i timestamp di partenza e arrivo non sono nulli.
- `trip_time` non è nullo ed è strettamente positivo.
- Il timestamp di arrivo non precede quello di partenza.
- Entrambi gli ID geografici appartengono a `valid_zone_ids`.

**Perché:** queste regole seguono le decisioni iniziali sulla qualità dei dati documentate nella fase di Data Understanding e assicurano che ogni record mantenuto possa contribuire con una partenza e un arrivo. Il lookup è abbastanza piccolo da poter utilizzare `collect()` senza problemi; raccogliere tutte le corse sul driver non sarebbe invece appropriato. Il set Python è catturato dalla funzione di filtro, non viene esplicitamente trasmesso mediante `sc.broadcast()`.

Le corse con distanza zero non vengono scartate automaticamente, perché la distanza non è necessaria per contare i flussi. Il predicato attuale non verifica il chilometraggio, non controlla eventuali duplicati, non impone un limite massimo alla durata e non confronta `trip_time` con la differenza esatta tra i timestamp. Si tratta di limitazioni, non di controlli già superati.

**Risultati osservati:**

| Indicatore | Valore |
|---|---:|
| Corse originali (`total_trips`) | 153.410 |
| Corse valide (`valid_trips`) | 153.410 |
| Corse rimosse | 0 |

Tutti i record del sample soddisfano il predicato implementato. Ciò non implica che tutti i file mensili originali siano privi di record non validi. Entrambe le versioni del job dovranno applicare le stesse regole di pulizia.

### 3.2 Parte 2 — Zone Mobility Flow Analysis

#### 3.2.1 Pickup Flow Aggregation — Cella 5

**Cosa:** `mobility_key(timestamp, location_id)` costruisce una chiave composta:

```python
(timestamp.year, timestamp.month, timestamp.hour, location_id)
```

Ogni corsa valida viene trasformata in `(mobility_key(trip.pickup_datetime, trip.PULocationID), 1)` all'interno di `pickup_pairs_rdd`. I conteggi delle partenze sono calcolati così:

```python
pickup_flows_rdd = (
    pickup_pairs_rdd.groupByKey()
    .mapValues(lambda values: sum(values))
)
```

**Perché:** la chiave raggruppa le partenze per zona, anno, mese e ora del giorno. `map()` costruisce le coppie, `groupByKey()` raggruppa i valori associati alla stessa chiave e `mapValues()` ne calcola la somma mantenendo la chiave. È un'aggregazione baseline semplice, che nella versione ottimizzata potrà essere sostituita da `reduceByKey()`, in grado di effettuare aggregazioni parziali prima dello shuffle (Lab 101, slide 33–34).

La chiave non contiene intenzionalmente il giorno del mese. Ad esempio, l'ora `0` di luglio 2023 indica la fascia 00:00–01:00 considerando tutti i giorni del mese, non soltanto il primo luglio. I conteggi sono totali mensili per ciascuna fascia oraria, non medie giornaliere.

**Risultato osservato:** 20.923 gruppi distinti di partenze. Nell'anteprima compare `((2023, 7, 0, 230), 23)`, cioè 23 partenze campionate dalla zona 230 tra mezzanotte e l'una, nell'intero luglio 2023.

#### 3.2.2 Dropoff Flow Aggregation — Cella 6

**Cosa:** lo stesso schema di aggregazione viene applicato a `(mobility_key(trip.dropoff_datetime, trip.DOLocationID), 1)`, producendo `dropoff_pairs_rdd` e `dropoff_flows_rdd`.

**Perché:** gli arrivi devono essere associati al proprio timestamp e alla propria destinazione, non all'intervallo o alla zona di partenza. Una corsa che parte alle 08:50 e arriva alle 09:15 contribuisce al gruppo delle partenze delle 08:00 e al gruppo degli arrivi delle 09:00. Lo stesso vale al cambio di mese o di anno. I gruppi di arrivo non sono necessariamente limitati ai quattro mesi di partenza presenti nel sample.

**Risultato osservato:** 21.034 gruppi distinti di arrivi, 111 in più rispetto alle partenze. Ad esempio, `((2023, 7, 0, 78), 9)` indica nove arrivi campionati nella zona 78 tra mezzanotte e l'una, nell'intero luglio 2023.

Un diverso numero di gruppi non significa che ci siano complessivamente più arrivi che partenze: riflette una diversa distribuzione degli eventi tra le chiavi distinte.

#### 3.2.3 Mobility Imbalance Analysis — Cella 7

**Cosa:** `pickup_flows_rdd.fullOuterJoin(dropoff_flows_rdd)` crea `mobility_flows_rdd`. La funzione `calculate_imbalance()` sostituisce i conteggi mancanti (`None`) con zero e calcola `net_flow = dropoffs - pickups`. L'RDD risultante, `mobility_imbalance_rdd`, ha questa struttura:

```text
((year, month, hour, location_id), (pickups, dropoffs, net_flow))
```

**Perché:** il full outer join mantiene le chiavi presenti in almeno uno dei due RDD, comprese le zone e i periodi con sole partenze o soli arrivi osservati. Un inner join eliminerebbe questi gruppi, nascondendo squilibri rilevanti. Gli outer join sono trattati nel Lab 101, slide 36.

| Net flow | Interpretazione nel sample |
|---|---|
| Positivo | Più arrivi che partenze |
| Negativo | Più partenze che arrivi |
| Zero | Conteggi uguali |

**Risultato osservato:** 22.727 gruppi distinti di mobilità. I dieci record visualizzati dal notebook sono:

| Anno | Mese | Ora | ID zona | Partenze | Arrivi | Net flow |
|---:|---:|---:|---:|---:|---:|---:|
| 2023 | 7 | 0 | 230 | 23 | 17 | -6 |
| 2023 | 7 | 0 | 208 | 4 | 6 | +2 |
| 2023 | 7 | 0 | 98 | 4 | 1 | -3 |
| 2023 | 7 | 0 | 188 | 14 | 20 | +6 |
| 2023 | 7 | 0 | 140 | 7 | 6 | -1 |
| 2023 | 7 | 0 | 72 | 7 | 5 | -2 |
| 2023 | 7 | 0 | 158 | 10 | 9 | -1 |
| 2023 | 7 | 0 | 18 | 6 | 7 | +1 |
| 2023 | 7 | 0 | 116 | 7 | 11 | +4 |
| 2023 | 7 | 0 | 150 | 3 | 3 | 0 |

La zona 230 presenta un deflusso netto di sei corse osservate, mentre la zona 188 presenta un afflusso netto di sei. La zona 150 è in equilibrio per questa chiave. L'anteprima è ottenuta con `take(10)`: non rappresenta una classifica né una selezione statisticamente rappresentativa delle zone.

Dai conteggi dei gruppi possiamo inoltre ricavare il seguente calcolo (non è un ulteriore output del notebook):

| Presenza della chiave | Calcolo | Gruppi |
|---|---|---:|
| Sia partenze sia arrivi | 20.923 + 21.034 - 22.727 | 19.230 |
| Solo partenze | 20.923 - 19.230 | 1.693 |
| Solo arrivi | 21.034 - 19.230 | 1.804 |
| Almeno uno dei due | 19.230 + 1.693 + 1.804 | 22.727 |

Poiché ciascuna aggregazione produce un solo record per chiave, questi calcoli insiemistici sono applicabili direttamente. Un inner join avrebbe mantenuto soltanto 19.230 chiavi, perdendo 3.497 gruppi (circa il 15,4% dell'unione). Ciò quantifica perché il full outer join è necessario dal punto di vista analitico.

#### 3.2.4 Mobility Flow Validation — Cella 8

**Cosa:** la cella calcola `total_pickups` e `total_dropoffs` utilizzando `.values().sum()`. Estrae e somma la terza componente di ogni tupla di squilibrio per ottenere `total_net_flow`. Tre assert confrontano i totali con `valid_trips` e con zero.

**Perché:** ogni corsa conservata deve generare esattamente una partenza e un arrivo. Indicando con `P(k)` e `D(k)` i conteggi associati alla chiave spazio-temporale `k`, la conservazione globale impone:

```text
sum_k P(k) = sum_k D(k) = N_valid
sum_k (D(k) - P(k)) = 0
```

**Risultati osservati:**

| Controllo | Risultato | Esito |
|---|---:|---|
| Corse valide | 153.410 | Riferimento |
| Partenze totali | 153.410 | Superato |
| Arrivi totali | 153.410 | Superato |
| Net flow totale | 0 | Superato |

La cella stampa `Mobility flow validation completed successfully.` Tutte e tre le assert sono state superate. Il saldo globale nullo è un'identità di conservazione, non la dimostrazione che ogni zona sia in equilibrio. Questi controlli sono necessari ma non verificano indipendentemente ogni singola chiave o conteggio; il successivo confronto tra baseline e optimized dovrà riguardare chiavi e valori, non soltanto i totali.

### 3.3 Parte 3 — Origin-Destination Analysis

#### 3.3.1 Origin-Destination Aggregation — Cella 9

**Cosa:** la cella trasforma ogni corsa valida in una coppia la cui chiave combina i risultati della funzione `mobility_key()` per partenza e arrivo e il cui valore è `trip_time` in secondi:

```text
((origin_key, destination_key), trip_time)
```

Ciascuna chiave spazio-temporale ha la forma `(year, month, hour, location_id)`. L'RDD `route_pairs_rdd` viene aggregato tramite `groupByKey().mapValues(calculate_route_statistics)`. La funzione scorre le durate del gruppo calcolando conteggio, somma, minimo e massimo. L'RDD risultante `route_stats_rdd` ha questa struttura:

```text
((origin_key, destination_key), (count, total_duration, min_duration, max_duration))
```

**Perché:** mantenere entrambe le chiavi spazio-temporali permette di collegare ciascun estremo della tratta agli indicatori di mobilità della cella 7. Un gruppo rappresenta una tratta con le due fasce orarie, non un singolo giorno o una tratta geografica univoca. Si conservano conteggio e somma delle durate come interi, anziché direttamente la media, per facilitare confronti esatti e successive aggregazioni ponderate. La media si ricava con `total_duration / count`.

**Risultati osservati:** 136.621 gruppi distinti di tratte a partire da 153.410 corse valide, pari a circa 1,123 corse per gruppo. Alcuni esempi tratti dall'output effettivo:

| Chiave di origine | Chiave di destinazione | Corse | Totale (s) | Min (s) | Max (s) | Media (s) |
|---|---|---:|---:|---:|---:|---:|
| `(2023, 7, 0, 151)` | `(2023, 7, 0, 75)` | 1 | 799 | 799 | 799 | 799 |
| `(2023, 7, 0, 208)` | `(2023, 7, 1, 183)` | 1 | 492 | 492 | 492 | 492 |
| `(2023, 7, 0, 157)` | `(2023, 7, 0, 37)` | 2 | 1161 | 485 | 676 | 580,5 |
| `(2023, 7, 0, 188)` | `(2023, 7, 0, 76)` | 3 | 3751 | 1066 | 1355 | 1250,33 |
| `(2023, 7, 0, 223)` | `(2023, 7, 0, 223)` | 1 | 202 | 202 | 202 | 202 |

Il secondo esempio attraversa un cambio di fascia oraria; l'ultimo è una corsa interna alla stessa taxi zone, non necessariamente a distanza nulla. Il gruppo dalla zona 188 alla zona 76 contiene tre corse campionate, con una durata media registrata di circa 20,84 minuti. L'anteprima non rappresenta una classifica.

**Interpretazione derivata:** indicando con N = 153.410 le corse e G = 136.621 i gruppi non vuoti, le corse oltre la prima di ogni gruppo sono N − G = 16.789. Di conseguenza, al massimo 16.789 gruppi possono contenere più corse e almeno 2G − N = 119.832 gruppi (87,71%) contengono una sola corsa. Si tratta di un limite inferiore, non di un conteggio direttamente misurato. L'elevata cardinalità è coerente con la granularità della chiave e la ridotta frazione di campionamento. Limita l'affidabilità dei confronti tra singoli gruppi e potrebbe ridurre il beneficio dell'aggregazione parziale sul sample; le prestazioni sul dataset completo devono essere misurate, non dedotte da questi conteggi.

#### 3.3.2 Route Statistics Validation — Cella 10

**Cosa:** la cella somma i conteggi aggregati, confronta la somma delle durate originali e aggregate e conta i gruppi che violano le condizioni `count > 0`, `0 < min_duration <= max_duration` e `count * min_duration <= total_duration <= count * max_duration`. Tre assert richiedono l'uguaglianza dei totali delle corse e delle durate e l'assenza di gruppi non validi.

**Risultati osservati:**

| Controllo | Risultato | Esito |
|---|---:|---|
| Corse valide | 153.410 | Riferimento |
| Corse aggregate | 153.410 | Superato |
| Durata totale originale (s) | 174.940.270 | Riferimento |
| Durata totale aggregata (s) | 174.940.270 | Superato |
| Gruppi non validi | 0 | Superato |

La cella stampa `Route statistics validation completed successfully.` Tutte e tre le assert sono state superate. La media globale derivata è 174.940.270 / 153.410 = circa 1.140,34 secondi (19,01 minuti). È la media ponderata per corsa del sample, non la media non ponderata delle medie delle tratte, né una stima confermata dell'intera mobilità di New York nel 2023–2024. I controlli verificano la conservazione globale e la coerenza interna dei limiti, ma non verificano indipendentemente ciascuna chiave né l'uguaglianza tra baseline e optimized.

### 3.4 Parte 4 — Mobility Indicators Integration

*Prevista — non ancora implementata.*

### 3.5 Parte 5 — Results and Execution Analysis

*Prevista — non ancora implementata.*

## 4. Elaborazione distribuita e considerazioni sulle ottimizzazioni

Le dipendenze logiche delle pipeline di analisi dei flussi e delle tratte implementate sono:

```text
Parquet -> select -> RDD -> filter -> valid_trips_rdd
                                    |-- map(pickup key)  -> groupByKey -> mapValues(sum) --+
                                    |-- map(dropoff key) -> groupByKey -> mapValues(sum) --+
                                                                                         |
                                                                              fullOuterJoin
                                                                                         |
                                                                              mapValues(imbalance)

valid_trips_rdd -> map(route key) -> groupByKey -> mapValues(route statistics)
```

Ci aspettiamo tre dipendenze di shuffle non legate all'ordinamento, una per ciascuna aggregazione `groupByKey()` (partenze, arrivi e tratte), perché gli RDD di input sono appena stati trasformati in coppie chiave-valore. `map()` e `mapValues()` non richiedono di per sé una redistribuzione. Il full outer join può riutilizzare partitioner compatibili e non va contato automaticamente come ulteriore shuffle. Il Lab 102 (slide 57–63) spiega queste dipendenze e i relativi costi di rete, disco e serializzazione.

Questa è una spiegazione logica, non un DAG fisico misurato. Le schermate non dimostrano il numero di shuffle, i volumi di lettura/scrittura o i costi dei singoli stage. Dovremo verificarli mediante Spark UI / History Server e la lineage degli RDD (`toDebugString()`) quando il job completo sarà eseguito. Nelle celle 1–10 la baseline non usa esplicitamente caching o broadcast. Le azioni diagnostiche ripetute (`count()`, `take()`, `sum()`) possono innescare ulteriori elaborazioni, anche se Spark può riutilizzare gli output di shuffle disponibili. I tempi delle singole celle non costituiscono misure controllate delle prestazioni end-to-end.

Le possibili ottimizzazioni successive includono aggregazioni parziali prima dello shuffle con `reduceByKey()` o `aggregateByKey()`, eliminazione di join o redistribuzioni non necessarie e persistenza selettiva degli intermedi riutilizzati. Sono proposte, non miglioramenti già misurati. Il confronto finale dovrà utilizzare input, regole di pulizia, definizioni degli indicatori e perimetro di output identici, con configurazioni di risorse comparabili.


