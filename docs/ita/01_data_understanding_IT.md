# NYC Mobility Analysis — Comprensione dei dati (Data Understanding)

**Corso:** Big Data (81932), Università di Bologna — A.A. 2026/27  
**Progetto:** NYC Mobility Analysis  
**Notebook di riferimento:** [`src/main/python/01_data_understanding.ipynb`](../src/main/python/01_data_understanding.ipynb)  
**Fase:** Esplorazione iniziale dei dati e valutazione della qualità, prima del campionamento e dell'implementazione del job  
**Dati esaminati:** Corse High Volume For-Hire Vehicle (HVFHV) della NYC TLC, gennaio 2024, e tabella di riferimento delle zone dei taxi

## 1. Obiettivo e ambito dell'analisi

Questo notebook costituisce la prima fase del progetto **NYC Mobility Analysis**. Il suo scopo è comprendere struttura, dimensioni, copertura temporale e qualità dei dati **prima** di implementare la pipeline distribuita in Spark. In particolare, verifichiamo la disponibilità delle colonne richieste per l'analisi approvata, la possibilità di associare gli identificativi geografici alle zone e la presenza di record anomali da gestire esplicitamente.

Il progetto studia due fenomeni complementari:

1. **Squilibrio dei flussi di passeggeri:** differenza tra numero di partenze e arrivi per zona geografica e intervallo temporale.
2. **Comportamento delle tratte origine–destinazione:** volume delle corse e variabilità dei tempi di percorrenza nelle diverse tratte e nei diversi periodi.

Queste analisi saranno successivamente combinate tramite join e aggregazioni, quindi implementate in due versioni Scala/Spark, **non ottimizzata** e **ottimizzata**, che dovranno produrre esattamente gli stessi risultati.

**Limite dell'analisi attuale:** i controlli documentati riguardano **soltanto gennaio 2024**. Non è corretto generalizzare automaticamente i risultati a tutti i file mensili del 2023–2024. Il file di gennaio serve alla profilazione iniziale; il sample definitivo per lo sviluppo dovrà essere di **massimo 10 MB**, mentre il dataset completo dovrà soddisfare il requisito di **almeno 5 GB**.

## 2. Fonti dei dati e ambiente di esecuzione

### 2.1 File sorgente

| Fonte                                  | Percorso locale nel Dev Container                        | Funzione                                                                |
| -------------------------------------- | -------------------------------------------------------- | ----------------------------------------------------------------------- |
| Corse HVFHV, gennaio 2024 (`.parquet`) | `/workspace/datasets/raw/fhvhv_tripdata_2024-01.parquet` | Record delle corse, con orari, origine, destinazione, durata e distanza |
| Tabella delle zone (`.csv`)            | `/workspace/datasets/lookup/taxi_zone_lookup.csv`        | Associa gli identificativi numerici ai nomi delle zone e ai borough     |

Fonte ufficiale: [NYC Taxi and Limousine Commission — Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page).

Le corse sono distribuite in formato **Apache Parquet**, un formato binario a colonne adatto alle analisi su grandi volumi di dati: Spark può leggere le sole colonne necessarie e ridurre alcune operazioni di I/O. La tabella delle zone è invece un piccolo file di riferimento **CSV**. La differenza di formato non impedisce di effettuare join tra i due dataset.

### 2.2 Ambiente Spark — sezione 1 del notebook

Il notebook importa `SparkSession` e `pyspark.sql.functions`, quindi inizializza una sessione denominata `NYC Mobility - Data Understanding` con `master("local[2]")`.

**Che cosa fa:** rende disponibili le API DataFrame di Spark e imposta due thread locali per l'esplorazione.

**Perché:** la sessione Spark è necessaria per leggere file Parquet/CSV ed eseguire trasformazioni e azioni. La modalità locale è comoda per l'ispezione preliminare, ma **non rappresenta** la configurazione di deploy AWS né un benchmark attendibile del job finale.

I messaggi iniziali relativi ai moduli Java _incubator_ e al livello predefinito di Log4j sono **warning non bloccanti**: le successive letture ed elaborazioni sono state eseguite correttamente.

### 2.3 Caricamento dei dataset — sezione 2 del notebook

Il file delle corse viene letto con `spark.read.parquet(...)`. La tabella geografica viene caricata con il lettore CSV di Spark, impostando `header=True` e `inferSchema=True`.

**Perché:** Parquet contiene lo schema dei dati, mentre nel CSV è necessario interpretare la prima riga come intestazione e inferire i tipi delle colonne. I percorsi assoluti `/workspace/...` evitano ambiguità legate alla directory di lavoro del notebook nel container Docker.

I DataFrame risultanti si chiamano `trips` e `zones`. Essi costituiscono gli input logici riutilizzati nelle analisi successive; molte operazioni Spark sono valutate in modo _lazy_ e vengono eseguite solo quando è richiesta un'azione.

## 3. Operazioni del notebook e risultati

### 3.1 Ispezione dello schema e dei primi record — sezione 3

**Operazioni eseguite:**

- `trips.printSchema()` mostra nomi e tipi di tutte le colonne delle corse.
- `trips.count()` conta i record (il conteggio è ripetuto anche nella sezione sulle dimensioni; in una versione finale più snella del notebook si può evitare la ripetizione).
- `trips.select(...).show(10, truncate=False)` visualizza le sei colonne principali per il job.
- `zones.printSchema()` e `zones.show(10, truncate=False)` mostrano struttura e primi record della tabella geografica.

**Perché:** conoscere i nomi e i tipi delle colonne previene errori nei join e nei raggruppamenti. Visualizzare pochi record reali permette di verificare l'interpretazione dei timestamp, degli ID di zona, delle durate e delle distanze senza trasferire tutto il dataset al driver.

**Schema osservato delle corse:** 24 colonne. I campi principali sono:

| Campo              | Tipo Spark      | Utilizzo nell'analisi                            |
| ------------------ | --------------- | ------------------------------------------------ |
| `pickup_datetime`  | `timestamp_ntz` | Timestamp di partenza e raggruppamenti temporali |
| `dropoff_datetime` | `timestamp_ntz` | Timestamp di arrivo e verifica cronologica       |
| `PULocationID`     | `integer`       | Chiave della zona di origine                     |
| `DOLocationID`     | `integer`       | Chiave della zona di destinazione                |
| `trip_time`        | `long`          | Durata della corsa, in secondi                   |
| `trip_miles`       | `double`        | Distanza della corsa, in miglia                  |

Le altre colonne descrivono aspetti operativi ed economici delle corse, non tutti necessari al job principale. In particolare, `timestamp_ntz` indica un timestamp **senza fuso orario incorporato**: un'interpretazione temporale coerente sarà importante per i raggruppamenti per ora e per mese.

**Schema osservato della tabella delle zone:** `LocationID: integer`, `Borough: string`, `Zone: string`, `service_zone: string`.

Il join previsto associa `trips.PULocationID` o `trips.DOLocationID` a `zones.LocationID`. Poiché ogni corsa possiede una zona di origine e una di destinazione, per arricchire entrambe le informazioni potrà essere necessario eseguire due join con alias distinti della tabella delle zone.

### 3.2 Dimensioni e copertura temporale — sezione 4

**Operazioni eseguite:** conteggio dei record, `len(trips.columns)`, minimo e massimo di `pickup_datetime` e numero di righe della tabella geografica.

| Misura                         |     Risultato osservato |
| ------------------------------ | ----------------------: |
| Corse HVFHV                    |          **19.663.930** |
| Colonne delle corse            |                  **24** |
| Prima partenza                 | **2024-01-01 00:00:00** |
| Ultima partenza                | **2024-01-31 23:59:59** |
| Righe nella tabella delle zone |                 **265** |

**Perché:** il numero di record quantifica la scala dei dati; l'intervallo temporale verifica la copertura delle partenze di gennaio; la dimensione della tabella di riferimento fornisce una prima indicazione sulla cardinalità geografica.

**Interpretazione:** un solo mese contiene circa 19,7 milioni di corse, una quantità adeguata per osservare i costi di join e aggregazioni. Tuttavia, **numero di record e dimensione in byte non sono equivalenti**: il requisito di almeno 5 GB per il periodo 2023–2024 dovrà essere verificato sui file effettivi. Inoltre, **265 righe** nella tabella geografica non dimostrano che `LocationID` sia univoco: questa proprietà andrà controllata prima di assumere un join uno-a-uno.

### 3.3 Valori nulli e misure potenzialmente non valide — sezione 5

**Operazioni eseguite:** per ognuna delle sei colonne selezionate viene sommato l'indicatore Booleano `isNull()`. Un'ulteriore aggregazione conta le corse che soddisfano le condizioni:

- `trip_time <= 0`;
- `trip_miles <= 0`;
- `dropoff_datetime < pickup_datetime`.

**Perché:** chiavi nulle comprometterebbero i join; timestamp mancanti impedirebbero i raggruppamenti temporali; durate e distanze non positive o date incoerenti potrebbero alterare gli indicatori calcolati. Il controllo consente di definire regole di pulizia **basate su osservazioni**, anziché arbitrarie.

| Controllo di qualità                       |        Risultato osservato |
| ------------------------------------------ | -------------------------: |
| Valori nulli nelle sei colonne selezionate | **0 per ciascuna colonna** |
| `trip_time` non positivo                   |               **2 record** |
| `trip_miles` non positivo                  |           **3.286 record** |
| Arrivo precedente alla partenza            |               **0 record** |

Le distanze non positive rappresentano circa lo **0,0167%** delle corse di gennaio. L'assenza di null riguarda **soltanto le sei colonne selezionate**, non tutte le 24. Le anomalie non sono necessariamente gruppi distinti: i due record a durata nulla presentano anche distanza nulla.

### 3.4 Ispezione delle corse anomale — sezione 6

**Operazioni eseguite:** filtraggio delle corse con `trip_time <= 0` e, separatamente, con `trip_miles <= 0`, seguito dalla visualizzazione delle colonne principali.

**Risultati osservati:**

- I **2 record** con durata non positiva hanno `trip_time = 0`, `trip_miles = 0`, timestamp di partenza e arrivo identici e stessa zona di origine e destinazione.
- I primi **20 record** mostrati tra quelli con distanza non positiva hanno `trip_miles = 0` e, nella maggior parte dei casi, durata **positiva**. Negli esempi visualizzati, la zona di origine coincide con quella di arrivo.

**Perché:** i semplici conteggi mostrano la frequenza delle anomalie, ma osservare record concreti aiuta a capire se situazioni diverse richiedano trattamenti diversi. Una distanza registrata pari a zero non implica automaticamente una corsa duplicata o impossibile: la distanza potrebbe essere inaccurata, e una zona geografica rappresenta un'area, non un punto singolo.

**Interpretazione:** i due record a durata zero non sono utilizzabili per statistiche sensate sui tempi. Una corsa con durata positiva e distanza zero può però rimanere utile per i **conteggi di partenze/arrivi** ed eventualmente per le **statistiche delle durate**, in funzione delle regole adottate. I primi 20 esempi **non rappresentano da soli** tutti i 3.286 record anomali: per questo è stata eseguita l'analisi dettagliata della sezione 3.6.

### 3.5 Copertura degli identificativi geografici — sezione 7

**Operazioni eseguite:** estrazione degli ID distinti di origine e destinazione con `select`, `union` e `distinct`, seguita dal confronto con gli ID del lookup tramite **left anti join**.

**Perché:** il _left anti join_ restituisce gli identificativi presenti nelle corse ma **assenti** nella tabella delle zone. In presenza di ID sconosciuti dovremmo definire una regola esplicita, altrimenti un successivo _inner join_ rischierebbe di eliminare silenziosamente alcuni record.

**Risultato osservato:** **nessun identificativo geografico sconosciuto** per gennaio 2024.

**Interpretazione:** tutti gli ID distinti di origine e destinazione utilizzati a gennaio trovano corrispondenza nel lookup. Questo controllo **non dimostra** l'univocità della chiave nella tabella di riferimento, la validità geografica di eventuali codici particolari né lo stesso risultato per gli altri mesi.

### 3.6 Diagnostica dettagliata delle corse a distanza zero — sezione 8

**Operazioni eseguite:** filtro `trip_miles <= 0`, quindi conteggi condizionali in base alla coincidenza degli ID di origine/destinazione, alla positività della durata e all'eventuale presenza di distanze negative.

| Diagnostica sui record con distanza non positiva |    Numero | Percentuale su 3.286 |
| ------------------------------------------------ | --------: | -------------------: |
| Totale record con distanza non positiva          | **3.286** |             **100%** |
| Stessa zona di partenza e arrivo                 | **3.219** |           **97,96%** |
| Zone di partenza e arrivo differenti             |    **67** |            **2,04%** |
| Durata positiva                                  | **3.284** |           **99,94%** |
| Distanza negativa                                |     **0** |               **0%** |

**Perché:** questo approfondimento distingue i casi potenzialmente compatibili con spostamenti all'interno della stessa zona da quelli in cui la distanza numerica è zero nonostante zone di origine e destinazione differenti. Conferma anche che a gennaio la categoria `<= 0` comprende **distanze nulle**, non negative.

**Interpretazione:** quasi tutti i record con distanza zero hanno origine e destinazione nella stessa zona; **67** hanno invece zone differenti e richiedono attenzione. Non è possibile dedurre con certezza la causa dell'anomalia: potrebbe trattarsi di distanza non registrata o codificata a zero, oppure di altri problemi di acquisizione. I risultati sostengono una strategia prudente: conservare i record altrimenti utilizzabili per i conteggi dei flussi ed escludere i valori zero dalle misure basate sulla distanza.

## 4. Politica di pulizia proposta — sezione 9 del notebook

Il passo successivo consiste nel creare DataFrame filtrati separati, senza sovrascrivere la fonte originale. In questo modo le osservazioni restano riproducibili e ogni indicatore ha regole di ammissibilità esplicite.

| Vista analitica        | Condizioni proposte                                                                              | Utilizzo previsto                                     |
| ---------------------- | ------------------------------------------------------------------------------------------------ | ----------------------------------------------------- |
| `valid_trips`          | `trip_time > 0`, `dropoff_datetime >= pickup_datetime`, chiavi di origine/destinazione non nulle | Conteggi di partenze/arrivi; statistiche delle durate |
| `distance_valid_trips` | Tutte le condizioni di `valid_trips` **e** `trip_miles > 0`                                      | Statistiche sulle distanze e indicatori derivati      |

**Motivazioni delle regole:**

- Una durata strettamente positiva rende interpretabili le statistiche sui tempi ed esclude i due record di gennaio con durata nulla.
- La coerenza cronologica protegge da timestamp invertiti; a gennaio non ne sono stati rilevati.
- Gli identificativi non nulli sono necessari per collegare le corse alle zone. A gennaio non sono stati osservati null in questi campi e tutti gli ID distinti hanno una corrispondenza nella tabella delle zone.
- La condizione di distanza positiva viene applicata **solo agli indicatori che dipendono dalla distanza**, così da non eliminare inutilmente record utili per conteggi o durate.

Implementazione prevista:

```python
valid_trips = trips.filter(
    (F.col("trip_time") > 0)
    & (F.col("dropoff_datetime") >= F.col("pickup_datetime"))
    & F.col("PULocationID").isNotNull()
    & F.col("DOLocationID").isNotNull()
)

distance_valid_trips = valid_trips.filter(F.col("trip_miles") > 0)
```

**Conteggi attesi (dedotti dalle diagnostiche precedenti, ma non ancora confermati dall'output condiviso di questa cella):**

- `valid_trips`: **19.663.928** = 19.663.930 − 2;
- `distance_valid_trips`: **19.660.644** = 19.663.930 − 3.286.

La copia del notebook fornita per la stesura di questa documentazione termina dopo i primi controlli di qualità. Le sezioni 3.4–3.6 si basano sulle **schermate delle celle successive condivise nella conversazione**. L'output dell'operazione di pulizia proposta **non è ancora stato fornito**: i due conteggi precedenti devono pertanto rimanere indicati come _attesi_ fino a una verifica sul notebook aggiornato.

**Vincolo di coerenza:** le applicazioni Scala non ottimizzata e ottimizzata devono applicare **le stesse regole semantiche di filtraggio**. L'ottimizzazione delle prestazioni non deve modificare quali record contribuiscono agli indicatori.

## 5. Conclusioni della profilazione di gennaio 2024

1. I dati sono leggibili nell'ambiente locale Spark/Dev Container del corso e i campi principali della mobilità hanno tipi adatti alle elaborazioni.
2. Gennaio 2024 contiene **19.663.930 corse**; gli orari di **partenza** coprono l'intero mese.
3. Nessuna delle sei colonne principali esaminate presenta valori nulli a gennaio.
4. Sono presenti **2 corse a durata zero** e **3.286 corse a distanza zero**; non sono state rilevate distanze negative né date di arrivo precedenti alla partenza, secondo i controlli eseguiti.
5. Tra le corse a distanza zero, **3.219** presentano gli stessi ID di origine e destinazione, mentre **67** presentano ID differenti.
6. Tutti gli ID geografici di origine/destinazione osservati nel mese sono presenti nella tabella di riferimento.
7. Una **pulizia specifica per indicatore** è preferibile alla cancellazione indiscriminata di tutti i record con anomalie di distanza, perché flussi e misure della distanza hanno requisiti diversi.

**Aspetti non ancora verificati:** dimensioni e schemi di tutti i file 2023–2024, univocità delle chiavi della tabella geografica, durate estreme, coerenza sistematica tra `trip_time` e durata calcolata dai timestamp, qualità dei dati negli altri mesi ed effettivo superamento della soglia complessiva di 5 GB.

## 6. Prossime attività e riproducibilità

Le attività seguenti sono **pianificate**, non ancora concluse.

1. **Verificare l'inventario delle fonti complete.** Elencare tutti i file mensili 2023–2024 previsti, registrarne dimensioni esatte e totale in byte e confrontare gli schemi delle colonne principali.
2. **Verificare ulteriori ipotesi sui dati.** Controllare l'univocità di `zones.LocationID`, studiare la distribuzione delle durate e gli outlier e identificare eventuali codici geografici particolari prima di finalizzare i filtri.
3. **Creare un sample rappresentativo e riproducibile (≤10 MB).** Includere record provenienti da più mesi e il CSV delle zone; documentare procedura e seed, numero di record, dimensione effettiva e copertura temporale/geografica.
4. **Separare dati grezzi e derivati.** Conservare la fonte originale nell'area `raw` (esclusa da Git), versionare soltanto il sample compatto e il codice del notebook e documentare le trasformazioni.
5. **Definire gli indicatori analitici esatti.** Stabilire l'ampiezza degli intervalli temporali, il significato dei conteggi di pickup/arrivo, i denominatori degli indici, le soglie minime per statistiche robuste e il trattamento degli spostamenti entro una stessa zona.
6. **Implementare due job Scala/Spark equivalenti.** Applicare le medesime regole di pulizia e lo stesso schema di output alla versione base e a quella ottimizzata. Esaminare il **piano fisico** per verificare almeno **due shuffle effettivi non dovuti a sort**, senza assumere che ciascun join o raggruppamento logico produca necessariamente uno shuffle.
7. **Valutare e interpretare.** Sul cluster AWS, confrontare tempi, shuffle read/write, eventuali spill e comportamento di stage/task; visualizzare gli indicatori di mobilità e discuterne significato e limiti.

### Note sulla riproducibilità

- Ambiente del notebook: PySpark nel Dev Container del corso; la sessione iniziale utilizza `local[2]`.
- I percorsi dei dati sono **assoluti rispetto a `/workspace`** e devono essere adattati se la repository viene montata altrove.
- I conteggi osservati riguardano **gennaio 2024**, non l'insieme previsto dei dati 2023–2024.
- Le azioni Spark come `count` e `show` possono causare nuove letture dei dati: nella versione finale è opportuno evitare scansioni complete duplicate non necessarie.
- I grandi file Parquet originali **non devono essere caricati su GitHub**; il dataset completo sarà gestito separatamente in S3 per il deploy AWS.
- Il codice finale dovrà rendere esplicite e verificabili le decisioni di pulizia, evitando filtri privi di motivazione.

## 7. Riferimenti

- NYC Taxi and Limousine Commission, [TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page) (fonte ufficiale).
- Materiale del corso, **BigData 1 Introduction**, _Big Data lifecycle: Acquisition and Extraction / Cleaning, error handling_ (pp. 20–22).
- Materiale del corso, **BigData 3 Storage**, _File formats / Row-oriented vs Column-oriented / Apache Parquet_ (in particolare slide 50–54).
- Materiale del corso, **BigData Lab 101 Spark basics**, _Spark architecture, SparkSession and lazy evaluation_.
- Materiale del corso, **BigData Lab 102 Spark opt**, _Partitioning and Shuffling_.
- Notebook sorgente: `src/main/python/01_data_understanding.ipynb` e i relativi output di gennaio, insieme alle schermate delle celle successive condivise durante lo sviluppo.
