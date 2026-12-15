# NYC Mobility Analysis — Validazione del dataset e preparazione del sample

**Corso:** Big Data (81932), Università di Bologna — A.A. 2026/27  
**Notebook di riferimento:** [`02_sample_preparation.ipynb`](../../src/main/python/02_sample_preparation.ipynb)  
**Fase precedente:** [Data Understanding](01_data_understanding_IT.md)  
**Lingua:** Italiano | [English](../02_sample_preparation.md)

## 1. Obiettivi e ambito

Il dataset del benchmark completo comprende 12 file mensili da gennaio a dicembre 2023 (circa 5,82 GB). Il notebook verifica disponibilità e schemi dei dati sorgente e prepara un sample riutilizzabile per lo sviluppo locale. L’inventario delle sorgenti comprende anche file del 2024 per i controlli di sviluppo; soltanto quelli del 2023 sono passati al benchmark completo. Le [istruzioni del progetto d'esame](../../readmes/project.md) richiedono almeno 5 GB di dati originali e un sample di debugging non superiore a 10 MB.

I DataFrame sono utilizzati per leggere il Parquet, ispezionare gli schemi, campionare e scrivere i dati. Questa preparazione è separata dal job principale con RDD e dal relativo confronto prestazionale.

## 2. Fonti e ambiente

| Input/output | Percorso |
|---|---|
| File mensili originali | `datasets/raw/fhvhv_tripdata_YYYY-MM.parquet` |
| Lookup geografico | `datasets/lookup/taxi_zone_lookup.csv` |
| Sample delle corse | `datasets/sample/trips/` |
| Lookup del sample | `datasets/sample/taxi_zone_lookup.csv` |

Fonte: [NYC TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page). I file mensili sono disponibili sotto `https://d37ci6vzurychx.cloudfront.net/trip-data/`; il [CSV geografico](https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv) viene scaricato separatamente. Il notebook viene eseguito nel Dev Container con la repository montata in `/workspace`.

## 3. Implementazione e risultati

### 3.1 Dataset Availability and Size Verification — Cella 1

Le richieste HTTP `HEAD` recuperano l'header `Content-Length` dei file sorgente senza scaricarne il contenuto. I controlli riusciti popolano `dataset_files` con nomi, URL e dimensioni in byte; quelli falliti sono registrati in `failed_files`. Il notebook verifica la disponibilità di tutti i 24 file sorgente (compresi i dati ausiliari del 2024). Il benchmark comprende le 12 voci relative al 2023.

Tutti i 12 file del benchmark risultano disponibili. La somma delle dimensioni mensili riportate è pari a circa **5,82 GB** (5.820,79 MB, sulla base dei metadati visualizzati arrotondati), superando il requisito di 5 GB. La verifica non ha rilevato errori neppure per i file ausiliari. Si tratta di una verifica dei metadati remoti, non dell'integrità dei file scaricati.

### 3.2 Download Selected Monthly Datasets — Cella 2

| Periodo | Dimensione originale (MB) |
|---|---:|
| Gennaio 2023 | 473,82 |
| Luglio 2023 | 492,31 |
| Gennaio 2024 | 472,76 |
| Luglio 2024 | 468,44 |
| **Totale** | **1.907,33** |

La selezione copre due stagioni e include dati ausiliari del 2024 per verificare la gestione di anni differenti e delle variazioni di schema. È un sottoinsieme scelto per lo sviluppo, non un sample statisticamente rappresentativo del benchmark 2023.

`download_if_missing()` scarica quando necessario i quattro file delle corse e il lookup geografico. I file delle corse già presenti sono riutilizzati se la dimensione coincide con i metadati; il lookup esistente viene riutilizzato se non vuoto. Il download avviene mediante un file temporaneo `.part`, un buffer di 1 MiB e un timeout di 120 secondi. Il file viene rinominato dopo il controllo della dimensione attesa, quando disponibile; in caso di errore il temporaneo viene eliminato. Il notebook non dipende più dal notebook 01 per ottenere il lookup.

### 3.3 Download delle sorgenti e validazione degli schemi richiesti — Celle 3–4

Il notebook scarica i 12 file di `full_dataset_files` con `download_if_missing()` e verifica che la dimensione locale coincida con quella dichiarata in byte. I file ausiliari di gennaio e luglio 2024 sono gestiti separatamente nella cella 2. La verifica degli schemi controlla la presenza e i tipi compatibili delle cinque colonne richieste: i timestamp di partenza e arrivo sono `timestamp_ntz`, gli ID geografici sono `int` o `bigint` e `trip_time` è `bigint` nei file osservati. Tutti i 12 file del benchmark superano i controlli; gennaio 2023 presenta ID geografici `bigint`, mentre gli altri 11 mesi presentano ID `int`. La verifica riguarda le colonne richieste, non l'uguaglianza di tutti i 24 campi.

### 3.4 Schema Consistency Check — Cella 5

Spark legge separatamente ogni mese e confronta `dict(df.dtypes)` con gennaio 2024. Tutti e quattro i file hanno 24 colonne, ma due campi differiscono:

| Campo | Gennaio 2023 | Altri tre mesi |
|---|---|---|
| `PULocationID` | `bigint` | `int` |
| `DOLocationID` | `bigint` | `int` |
| Altre 22 colonne | Tipi coincidenti | Tipi coincidenti |

Il controllo riguarda nomi e tipi delle colonne, non l'ordine, la nullability o tutti i metadati dello schema. Leggere insieme file Parquet incompatibili può causare errori prima di poter applicare un cast.

### 3.5 Schema Normalization — Cella 6

Entrambi gli identificativi geografici vengono convertiti in `long` (`bigint`), preservando i valori interi senza restringere il tipo di gennaio 2023. I DataFrame normalizzati sono memorizzati per nome del file in `normalized_datasets`; un'asserzione verifica l'uguaglianza delle mappature nome-tipo in `normalized_schemas`.

Le trasformazioni sono lazy e non riscrivono i file originali. Il lettore Scala proietta i cinque campi analitici e converte entrambi gli ID geografici e `trip_time` a `long` per ciascuno dei 12 file del benchmark prima della `unionByName()`.

### 3.6 Reproducible Dataset Sampling — Cella 7

Il sample conserva tutte le 24 colonne, con gli ID normalizzati, e utilizza la stessa configurazione per ciascun mese selezionato:

| Parametro | Valore |
|---|---|
| Frazione di campionamento | 0,002 (0,2%) |
| Con reinserimento | No |
| Random seed | 42 |
| Formato | Parquet |

La frazione determina una proporzione attesa, non un numero esatto di record. Il seed favorisce la riproducibilità a parità di input e partizionamento, senza garantire campioni identici tra versioni Spark o organizzazioni dei dati differenti. Non vengono applicati filtri di pulizia analitica in questa fase.

Se il sample delle corse è già presente e contiene file Parquet, la generazione viene saltata. Altrimenti ciascun mese viene campionato e scritto separatamente (`overwrite` per il primo, `append` per i successivi). Il lookup viene copiato se mancante. Il riutilizzo conserva un input stabile per baseline e optimized.

La nuova esecuzione ha restituito `Existing trip sample found. Skipping generation.` e `Sample is ready.` Una generazione interrotta può lasciare una directory parziale: se la validazione fallisce, occorre spostare o rimuovere il sample incompleto prima di rigenerarlo. La presenza dei file o di `_SUCCESS` non dimostra da sola la completezza.

### 3.7 Sample Validation — Cella 8

La cella legge il sample, ne verifica la dimensione comprensiva di lookup e file ausiliari, confronta la mappatura nome-tipo con lo schema normalizzato e raggruppa le corse per anno e mese di partenza. Il totale delle corse è ricavato dai conteggi mensili. Le asserzioni richiedono un sample non vuoto, i quattro mesi previsti, tipi coincidenti e al massimo 10.000.000 byte.

Per il lookup vengono verificati 265 record, ID non nulli e univoci e uguaglianza byte per byte con il CSV originale. Solo i piccoli riepiloghi mensili e gli ID geografici vengono raccolti sul driver.

**Risultati osservati dopo la revisione:**

| Indicatore | Risultato |
|---|---:|
| Corse | 153.410 |
| Colonne | 24 |
| File Parquet | 12 |
| Dimensione complessiva (arrotondata) | 6,77 MB |
| ID geografici univoci | 265 |
| Asserzioni di validazione | Superate |

| Periodo di partenza | Corse |
|---|---:|
| Gennaio 2023 | 37.169 |
| Luglio 2023 | 38.462 |
| Gennaio 2024 | 39.370 |
| Luglio 2024 | 38.409 |
| **Totale** | **153.410** |

Il sample occupa circa il 67,7% del limite consentito. Conteggi e dimensioni coincidono con quelli del sample originale e la cella aggiornata restituisce `Sample validation completed successfully.` Questi controlli supportano il riutilizzo, ma non costituiscono un confronto puntuale o checksum dei record delle corse.

### 3.8 Stop Spark Session — Cella 9

`spark.stop()` rilascia le risorse Spark al termine della validazione.

## 4. Considerazioni sull'esecuzione locale

La prima soluzione, basata su union e scrittura con `coalesce(1)` forzato, ha incontrato errori di connessione Py4J in condizioni di forte pressione sulla memoria locale. La generazione riuscita ha utilizzato `local[1]`, batch di lettura vettoriale Parquet di 1024 righe, scritture mensili separate e nessun coalesce forzato. Il notebook attuale usa `local[2]` per la preparazione del sample e mantiene il batch size di 1024 righe. Queste impostazioni rispondono ai vincoli della preparazione locale, non al tuning del benchmark AWS.

## 5. Conclusioni

Dataset e sample rispettano i rispettivi requisiti dimensionali. Il sample esistente di 153.410 corse è stato riutilizzato e validato con successo, risultando adatto allo sviluppo locale di entrambe le versioni del job. Non è statisticamente rappresentativo del benchmark 2023. I controlli degli schemi delle colonne richieste sono stati superati da tutti i 12 file del benchmark; l'uguaglianza esatta dei risultati baseline/optimized sul benchmark completo rimane una verifica distinta.
