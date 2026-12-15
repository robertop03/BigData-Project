# NYC Mobility Analysis — Data Understanding

**Corso:** Big Data (81932), Università di Bologna — A.A. 2026/27  
**Notebook:** [01_data_understanding.ipynb](../../src/main/python/01_data_understanding.ipynb)  
**Lingua:** Italiano | [English](../01_data_understanding.md)

## 1. Obiettivo e ambito

Il notebook analizza struttura, dimensioni e qualità dei dati HVFHV della NYC TLC, individuando le informazioni necessarie per lo studio dei flussi di corse e delle durate delle tratte origine–destinazione. I controlli supportano la definizione delle regole di pulizia utilizzate dal baseline e dall'optimized.

L'esplorazione riguarda gennaio 2024 come verifica di sviluppo e qualità dei dati, distinta dal benchmark completo gennaio–dicembre 2023. I risultati numerici non sono automaticamente generalizzabili al dataset del benchmark 2023. Il campionamento per lo sviluppo del job è descritto nella [fase successiva](02_sample_preparation_IT.md), nel rispetto del limite di 10 MB previsto dal [progetto d'esame](../../readmes/project.md).

## 2. Fonti dei dati e ambiente di esecuzione

### 2.1 File sorgente

Fonte: [NYC TLC — Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page).

| File | Percorso relativo alla repository |
|---|---|
| Corse di gennaio 2024 | `datasets/raw/fhvhv_tripdata_2024-01.parquet` |
| Lookup geografico | `datasets/lookup/taxi_zone_lookup.csv` |

Parquet è un formato binario colonnare che consente a Spark di leggere le colonne richieste, riducendo potenzialmente l'I/O. Il CSV associa gli identificativi delle taxi zone alle rispettive informazioni geografiche.

### 2.2 Spark Initialization — Cella 1

Il notebook utilizza le API DataFrame di PySpark tramite `SparkSession` e `pyspark.sql.functions`. La modalità `local[2]` consente l'esecuzione con due thread locali nel Dev Container, senza utilizzare il cluster AWS.

### 2.3 Dataset Loading — Cella 2

`download_if_missing()` controlla l'esistenza e la dimensione non nulla dei file, scaricando automaticamente quelli mancanti. Il download viene scritto in un file temporaneo `.part`, verificato rispetto al `Content-Length` se disponibile e rinominato al termine. I file locali non vuoti vengono riutilizzati senza riscaricarli; il controllo non certifica l'integrità dei file preesistenti.

Spark carica le corse in `trips` tramite il lettore Parquet e il lookup in `zones` tramite il lettore CSV con intestazione e inferenza dello schema. I percorsi sono risolti rispetto a `/workspace/datasets`.

## 3. Operazioni del notebook e risultati

I risultati riportati riguardano gennaio 2024. I controlli aggiornati di qualità, validazione geografica e pulizia sono stati eseguiti con successo.

### 3.1 Schema Inspection and Data Preview — Cella 3

`printSchema()` e `show()` permettono di ispezionare tipi e record dei due DataFrame.

| Campo | Tipo Spark | Significato |
|---|---|---|
| `pickup_datetime` | `timestamp_ntz` | Timestamp di partenza |
| `dropoff_datetime` | `timestamp_ntz` | Timestamp di arrivo |
| `PULocationID` | `integer` | Zona di origine |
| `DOLocationID` | `integer` | Zona di destinazione |
| `trip_time` | `long` | Durata registrata (s) |
| `trip_miles` | `double` | Distanza registrata (miglia) |

I timestamp non incorporano un fuso orario. La distanza viene esaminata per valutare la qualità dei dati, ma non è necessaria agli indicatori del job principale.

Il lookup contiene `LocationID` (intero), `Borough`, `Zone` e `service_zone` (stringhe). `LocationID` costituisce la chiave per associare origine e destinazione alle rispettive zone.

### 3.2 Dataset Size and Temporal Coverage — Cella 4

| Indicatore | Risultato osservato |
|---|---:|
| Corse | 19.663.930 |
| Colonne | 24 |
| Prima partenza | 2024-01-01 00:00:00 |
| Ultima partenza | 2024-01-31 23:59:59 |
| Record del lookup | 265 |

I conteggi `total_trips` e `total_zones` vengono conservati per le verifiche successive, evitando di ripetere le stesse action. Il range temporale riguarda le partenze, non necessariamente gli arrivi.

### 3.3 Data Quality Analysis — Cella 5

Una sola aggregazione con `count_condition()` raccoglie i conteggi condizionali e le statistiche delle durate. L'output è visualizzato verticalmente per migliorarne la leggibilità.

| Controllo | Risultato |
|---|---:|
| Null nelle sei colonne esaminate | 0 per colonna |
| Durate non positive | 2 |
| Distanze non positive | 3.286 |
| Arrivo precedente alla partenza | 0 |
| Durata mediana positiva (s) | 912 |
| Durata massima (s) | 52.060 |
| Discrepanze temporali > 60 s | 0 |

La mediana approssimata (`percentile_approx`, quantile 0,5) è pari a 15 min e 12 s. Il massimo è di 14 h, 27 min e 40 s: un possibile outlier da considerare nell’interpretazione di medie e range, senza introdurre un limite superiore arbitrario. Il confronto di `trip_time` con la differenza dei timestamp tramite `timestampdiff` non rileva discrepanze superiori a 60 secondi. Ciò non implica una coincidenza esatta per ogni record; la soglia è soltanto diagnostica.

I conteggi delle anomalie possono sovrapporsi. L'assenza di valori nulli riguarda soltanto le sei colonne ispezionate.

### 3.4 Anomalous Trips Inspection — Cella 6

La visualizzazione dei record anomali mostra due corse con durata e distanza nulle, timestamp coincidenti e stessa zona di origine e destinazione. Gli esempi di corse a distanza nulla presentano generalmente durate positive. L'anteprima non rappresenta tutte le anomalie, perciò viene approfondita nella cella 8.

### 3.5 Geographic Identifier Validation — Cella 7

Gli ID del lookup vengono deduplicati e raccolti sul driver in `valid_zone_ids`. Le assert controllano l'assenza di ID nulli e l'uguaglianza tra numero di chiavi distinte e `total_zones`. Entrambe le assert sono superate: tutti i 265 ID del lookup sono non nulli e univoci.

Gli ID di origine e destinazione osservati vengono confrontati con quelli del lookup tramite un `left_anti` join. La nuova esecuzione conferma che nessun ID osservato è assente dal lookup. La copertura non implica che tutti gli ID rappresentino zone ordinarie di NYC: il lookup comprende anche categorie speciali.

### 3.6 Non-Positive Distance Analysis — Cella 8

Il DataFrame `non_positive_distance` contiene le corse con `trip_miles <= 0`. I conteggi condizionali riutilizzano `count_condition()`.

| Controllo | Risultato osservato |
|---|---:|
| Distanze non positive | 3.286 |
| Origine e destinazione nella stessa zona | 3.219 |
| Origine e destinazione in zone differenti | 67 |
| Durata positiva | 3.284 |
| Distanze negative | 0 |

Quasi tutte le corse a distanza nulla hanno durata positiva. I 67 record con zone diverse evidenziano una possibile anomalia di registrazione, senza permetterne di stabilire la causa. Non è opportuno escludere automaticamente questi record dall'analisi dei flussi e delle durate.

## 4. Data Cleaning and Validation — Cella 9

Il DataFrame `valid_trips` applica le stesse condizioni del baseline:

- Timestamp di partenza e arrivo non nulli.
- `trip_time` non nullo e strettamente positivo.
- `dropoff_datetime >= pickup_datetime`.
- Entrambi gli ID geografici presenti in `valid_zone_ids`.

La distanza positiva non è richiesta dal job principale. Un'unica aggregazione calcola il numero di corse valide e quante tra queste hanno distanza positiva. Non viene creato un secondo DataFrame per le distanze. I dati originali restano invariati.

| Indicatore | Risultato osservato |
|---|---:|
| Corse originali | 19.663.930 |
| Corse valide | 19.663.928 |
| Corse rimosse | 2 |
| Corse valide con distanza positiva | 19.660.644 |

L'assert `0 <= distance_valid_count <= valid_count <= total_trips` è superata. Sono state rimosse soltanto le due corse con durata nulla (circa lo 0,000010% dell'input). Le restanti 3.284 corse a distanza nulla vengono mantenute per il job principale.

## 5. Conclusioni e chiusura — Cella 10

La profilazione preliminare conferma la disponibilità dei campi necessari, la copertura degli ID osservati e la presenza di poche anomalie di durata e distanza. La politica di pulizia conserva le corse utilizzabili per gli indicatori di mobilità senza imporre un requisito di distanza positiva. Tutti i controlli di qualità e pulizia riportati sono stati completati con successo. Le durate estreme restano un limite da considerare nell’analisi finale. `spark.stop()` conclude l'applicazione locale.
