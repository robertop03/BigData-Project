# NYC Mobility Analysis — Validazione del dataset e preparazione del sample

**Corso:** Big Data (81932), Università di Bologna — A.A. 2026/27  
**Progetto:** NYC Mobility Analysis  
**Notebook di riferimento:** [`src/main/python/02_sample_preparation.ipynb`](../src/main/python/02_sample_preparation.ipynb)  
**Fase precedente:** [Data Understanding](01_data_understanding_IT.md)  
**Lingua:** Italiano | [English](../02_sample_preparation.md)

## 1. Obiettivo e ambito

Questa fase prepara i dati di input per lo sviluppo locale dell'analisi distribuita della mobilità. Il notebook precedente ha esaminato le corse di gennaio 2024, individuando anomalie e prime regole di pulizia. Questo notebook estende la preparazione a più periodi, verifica la dimensione del dataset completo, controlla la compatibilità strutturale e produce un sample riproducibile per il debugging.


In questo notebook si utilizza l'API DataFrame, perché la lettura dei Parquet, l'ispezione degli schemi, la conversione dei tipi e la scrittura di file strutturati si prestano naturalmente a tale API. Il job analitico principale utilizzerà invece le trasformazioni RDD, in linea con gli esercizi dei laboratori di Spark. Queste operazioni preliminari non fanno parte del confronto prestazionale del main job e non dimostrano il rispetto del suo requisito di almeno due shuffle, esclusi quelli dovuti al sort.

## 2. Fonti dei dati e ambiente di lavoro

| Input | Posizione | Funzione |
|---|---|---|
| File Parquet mensili HVFHV | `datasets/raw/` | Record originali delle corse |
| CSV delle zone | `datasets/lookup/taxi_zone_lookup.csv` | Tabella geografica di riferimento |
| Sample generato | `datasets/sample/trips/` | Dataset ridotto con tipi normalizzati |
| Copia del lookup | `datasets/sample/taxi_zone_lookup.csv` | Tabella geografica inclusa nel sample |

I file mensili si chiamano `fhvhv_tripdata_YYYY-MM.parquet` e sono distribuiti da `https://d37ci6vzurychx.cloudfront.net/trip-data/`. Il [CSV delle zone](https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv) deve essere già presente nella cartella lookup: la cella di download recupera soltanto i file delle corse.

Il notebook viene eseguito nel Dev Container Docker del progetto, con la repository montata in `/workspace`. La libreria standard di Python gestisce i download HTTP e le operazioni sul filesystem, mentre PySpark gestisce l'elaborazione dei dati strutturati. 

Il formato Parquet viene mantenuto sia per gli input originali sia per il sample.

## 3. Spiegazione delle celle e risultati

### 3.1 Dataset Availability and Size Verification — cella 1

**Cosa fa:** il notebook genera i nomi e gli URL di tutti i 24 file mensili. Per ciascun URL invia una richiesta HTTP `HEAD` con un timeout di 20 secondi e legge l'header `Content-Length`. I controlli riusciti sono memorizzati in `dataset_files`, come dizionari con `filename`, `url` e `size_bytes`; gli eventuali errori vengono registrati in `failed_files`.

**Perché:** il recupero degli header permette di verificare il requisito dimensionale senza trasferire l'intero dataset. I metadati vengono riutilizzati anche nella cella di download. Una richiesta fallita o un header dimensionale mancante vengono segnalati anziché essere conteggiati implicitamente come file da zero byte.

**Risultati osservati:**

| Indicatore | Risultato |
|---|---:|
| File mensili verificati | 24/24 |
| Richieste fallite | 0 |
| Dimensione complessiva dichiarata | 11,6 GB |
| Dimensione minima richiesta | 5 GB |
| Requisito dimensionale rispettato | Sì |

Dimensioni mensili riportate dal notebook (MB decimali, arrotondati):

| Mese | 2023 (MB) | 2024 (MB) |
|---|---:|---:|
| Gennaio | 473,82 | 472,76 |
| Febbraio | 458,90 | 462,48 |
| Marzo | 522,48 | 507,94 |
| Aprile | 491,83 | 476,12 |
| Maggio | 513,11 | 498,58 |
| Giugno | 498,80 | 484,42 |
| Luglio | 492,31 | 468,44 |
| Agosto | 450,26 | 465,99 |
| Settembre | 478,07 | 466,47 |
| Ottobre | 485,83 | 485,10 |
| Novembre | 464,93 | 480,23 |
| Dicembre | 490,45 | 507,53 |


### 3.2 Download Selected Monthly Datasets — cella 2

**Cosa fa:** seleziona quattro file mensili, li scarica se necessario e li salva in `/workspace/datasets/raw/`:

| Periodo selezionato | Dimensione dichiarata | Motivazione |
|---|---:|---|
| Gennaio 2023 | 473,82 MB | Inverno, primo anno |
| Luglio 2023 | 492,31 MB | Estate, primo anno |
| Gennaio 2024 | 472,76 MB | Inverno, secondo anno; già analizzato |
| Luglio 2024 | 468,44 MB | Estate, secondo anno |
| **Totale** | **1.907,33 MB** | Quattro input per il campionamento |

**Perché:** la selezione copre due anni e due stagioni e permette di testare raggruppamenti e confronti temporali senza scaricare localmente tutti gli 11,6 GB. È un sottoinsieme scelto intenzionalmente per lo sviluppo, non una selezione casuale di mesi dell'intero periodo.

La cella crea la directory di destinazione con `Path.mkdir()`, riutilizza i metadati della cella 1 e salta un file già presente se la sua dimensione coincide con `size_bytes`. I download utilizzano `urlopen(..., timeout=120)` e `shutil.copyfileobj()` con un buffer di 1 MiB. I dati vengono trasferiti progressivamente sul disco, senza caricare l'intero file in memoria. Un file temporaneo `.part` viene rinominato con il nome definitivo soltanto dopo il controllo della dimensione; viene eliminato in caso di eccezione.

**Risultato osservato:** tutti e quattro i download sono terminati e il notebook ha stampato `All selected datasets are ready.`
### 3.3 Schema Consistency Check — cella 3

**Cosa fa:** inizializza Spark e legge separatamente ciascuno dei quattro file Parquet. La configurazione utilizzata nel notebook eseguito con successo è:

```python
spark = (
    SparkSession.builder
    .master("local[1]")
    .appName("NYC Mobility - Sample Preparation")
    .config("spark.sql.parquet.columnarReaderBatchSize", "1024")
    .getOrCreate()
)
```

Il master locale permette di eseguire un task alla volta; il batch di lettura Parquet più piccolo limita il numero di righe per batch nella lettura vettoriale. Queste scelte rispondono ai vincoli delle risorse locali (si veda la sezione 4), non all'ottimizzazione delle prestazioni finali su AWS. Non è necessario dichiarare esplicitamente una variabile `SparkContext`, perché il notebook utilizza direttamente i DataFrame.

Prima della lettura, `path.is_file()` verifica la presenza del file. `dict(df.dtypes)` estrae una mappatura dei nomi delle colonne ai rispettivi tipi Spark. Lo schema di gennaio 2024 viene usato come riferimento perché già esaminato nel notebook precedente. Si stampano soltanto le colonne mancanti, aggiuntive o con tipi differenti.

**Risultati osservati:** tutti e quattro i file hanno 24 colonne. Gennaio 2023 differisce dal riferimento in due campi; gli altri tre file coincidono per nomi e tipi delle colonne.

| Campo | Gennaio 2023 | Luglio 2023, gennaio 2024, luglio 2024 |
|---|---|---|
| `PULocationID` | `bigint` | `int` |
| `DOLocationID` | `bigint` | `int` |
| Altre 22 colonne | Tipi coincidenti | Tipi coincidenti |

**Perché:** rilevare variazioni nei tipi prima di combinare i file evita letture incompatibili e chiavi di join incoerenti. `int` è un intero con segno a 32 bit, mentre `bigint` è un intero con segno a 64 bit.

Il confronto è volutamente limitato ai nomi e ai tipi delle colonne. Non confronta l'ordine, la nullability o gli altri metadati dello schema e non certifica la validità degli identificativi geografici di tutti i mesi.

### 3.4 Schema Normalization — cella 4

**Cosa fa:** legge separatamente ciascun file mensile e converte le due colonne geografiche al tipo `long`:

```python
df = df.withColumn(
    "PULocationID", df["PULocationID"].cast("long")
).withColumn(
    "DOLocationID", df["DOLocationID"].cast("long")
)
```

I DataFrame risultanti sono memorizzati in `normalized_datasets`, usando il nome del file come chiave. La lista `normalized_schemas` contiene le rispettive mappature nome-tipo. Un'assert verifica che tutte e quattro le mappature coincidano.

**Perché:** ampliare gli identificativi da 32 a 64 bit conserva i valori interi ed evita di restringere il tipo degli identificativi di gennaio 2023. La normalizzazione definisce una struttura di input comune per le successive analisi, con `PULocationID` e `DOLocationID` entrambi di tipo `bigint`. Anche gli identificativi della tabella geografica dovranno avere tipi compatibili quando verranno usati nei join del main job.

**Risultato osservato:** entrambe le colonne geografiche risultano `bigint` in ogni DataFrame selezionato; l'asserzione è superata e il notebook stampa `All datasets have consistent column names and types.`

La trasformazione non riscrive i file originali. Per il principio della lazy evaluation di Spark, i cast vengono applicati quando si avvia la computazione, ad esempio durante la scrittura del sample. Il dizionario conserva riferimenti ai DataFrame, non quattro dataset interamente materializzati nella memoria Python. Lo stesso principio di normalizzazione dovrà essere applicato all'input completo, dopo avere esaminato gli schemi degli altri 20 mesi.

### 3.5 Reproducible Dataset Sampling — cella 5

**Cosa fa:** campiona separatamente ciascun DataFrame mensile normalizzato, con questi parametri:

```python
SAMPLE_FRACTION = 0.002
RANDOM_SEED = 42
monthly_sample = df.sample(
    withReplacement=False,
    fraction=SAMPLE_FRACTION,
    seed=RANDOM_SEED
)
```

Si utilizza la stessa frazione (0,2%) per ogni mese. Il campionamento senza reinserimento implica che una singola riga di input può essere selezionata al massimo una volta nella relativa operazione; non elimina eventuali duplicati già presenti nei dati originali. La frazione indica una proporzione attesa, non un numero esatto di record. Il seed favorisce la riproducibilità a parità di dati di origine, condizioni di esecuzione e partizionamento.

**Perché:** questa strategia evita di estrarre soltanto i primi record di un file e conserva osservazioni provenienti da tutti e quattro i periodi scelti. Vengono mantenute tutte le 24 colonne, con i tipi degli identificativi geografici normalizzati. Durante il campionamento non si applicano filtri di pulizia analitica: le regole di pulizia verranno applicate in modo coerente nelle due versioni del job, non nascoste nella preparazione dei loro input.

Ciascun campione mensile viene scritto immediatamente nella stessa directory Parquet. La prima scrittura utilizza `overwrite`, sostituendo l'eventuale sample precedente delle corse; le successive utilizzano `append`, aggiungendo i record degli altri mesi.

```python
write_mode = "overwrite" if i == 0 else "append"
monthly_sample.write.mode(write_mode).parquet(str(sample_path))
```

Il CSV delle zone viene infine copiato in `sample_dir` tramite `shutil.copy2()`. Una nuova esecuzione completa della cella riparte con `overwrite`, evitando l'accumulo delle esecuzioni precedenti. Se si verifica un errore a metà procedura, la directory potrebbe contenere solo un sample parziale: occorre rieseguire l'intera cella e validare il risultato prima di utilizzarlo.

**Risultato osservato:** tutti e quattro i mesi sono stati elaborati in sequenza e il notebook ha stampato `Sample successfully created.`

Spark scrive più file di dati `part-*.snappy.parquet` anziché un singolo file fisico. Il dataset rimane un'unica tabella logica. I file `.crc` sono checksum del filesystem Hadoop, mentre `_SUCCESS` indica il completamento di una scrittura. Il solo marker non dimostra che tutte e quattro le scritture mensili siano avvenute; i messaggi di completamento e la validazione finale forniscono ulteriori evidenze.

### 3.6 Sample Validation — cella 6

La cella di validazione legge l'intera directory Parquet con `spark.read.parquet(str(sample_path))`, conta corse, colonne e file Parquet e somma la dimensione di tutti i file in `sample_dir`, inclusi il lookup copiato e i file ausiliari. Raggruppa le corse per anno e mese di `pickup_datetime` e verifica che la mappatura nome-tipo delle colonne coincida con `normalized_schemas[0]`. Infine, un'asserzione impone il limite di `10_000_000` byte.


**Risultati osservati (comunicati dopo la versione del notebook caricata):**

| Indicatore | Risultato |
|---|---:|
| Corse complessive | **153.410** |
| Colonne | **24** |
| File Parquet di dati | **12** |
| Dimensione complessiva del sample, arrotondata | **6,77 MB** |
| Dimensione massima consentita | 10 MB |
| Margine residuo, approssimativo | 3,23 MB |
| Asserzioni dimensionali e nome-tipo | Superate |

| Anno di partenza | Mese di partenza | Corse | Quota del sample |
|---:|---|---:|---:|
| 2023 | Gennaio | 37.169 | 24,23% |
| 2023 | Luglio | 38.462 | 25,07% |
| 2024 | Gennaio | 39.370 | 25,66% |
| 2024 | Luglio | 38.409 | 25,04% |
| **Totale** | | **153.410** | **100,00%** |

La somma dei quattro conteggi coincide con il totale riportato e l'output termina con `Sample validation completed successfully.` Il sample occupa circa il 67,7% del limite consentito.
### 3.7 Stop Spark Session — cella finale proposta

```python
spark.stop()
```

Arrestare Spark libera le risorse associate al suo context.

## 4. Problemi di esecuzione locale e soluzione adottata

La prima implementazione del campionamento creava quattro DataFrame campionati, li combinava tramite `unionByName()` e tentava di salvarli usando `coalesce(1)`. Durante la scrittura si è verificato `Py4JNetworkError: Answer from Java side is empty`, seguito da `ConnectionRefusedError: [Errno 111] Connection refused`. La sola eliminazione di `coalesce(1)` non ha risolto il problema.

Una rilevazione delle risorse del Dev Container mostrava 3,4 GiB di memoria totale, 861 MiB disponibili e soltanto 44 MiB di swap libera su 1 GiB. Nel workspace erano ancora disponibili 29 GB di spazio su disco. Questi risultati suggeriscono una forte pressione sulla memoria.
Il notebook finale eseguito con successo incorpora queste modifiche:

| Approccio iniziale | Approccio finale | Motivazione |
|---|---|---|
| `local[2]` | `local[1]` | Limitare i task contemporanei e la loro richiesta di memoria |
| Batch di lettura Parquet predefinito | 1.024 righe | Ridurre la memoria richiesta dal batch di lettura vettoriale |
| Union di tutti i campioni prima della scrittura | Scritture mensili separate | Limitare il lavoro inviato per scrittura e localizzare più facilmente gli errori |
| `coalesce(1)` | Nessun coalesce forzato | Conservare il partizionamento di input senza concentrare il lavoro in un solo task |
| Unico overwrite | Primo overwrite, poi append | Costruire progressivamente l'intero sample logico |



## 5. Conclusioni

Entrambi i requisiti dimensionali sono rispettati ai rispettivi livelli di verifica: i 24 file originali dichiarano complessivamente 11,6 GB, mentre il sample di sviluppo generato occupa 6,77 MB. Gli schemi dei quattro mesi sono stati normalizzati ampliando il tipo dei due identificativi geografici e il sample contiene 153.410 corse distribuite tra gennaio e luglio del 2023 e del 2024.


Il sample non è statisticamente rappresentativo di ogni mese del biennio 2023–2024. La validazione verifica dimensione, numero di righe, copertura temporale e nomi/tipi delle colonne.


