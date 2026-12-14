# NYC Mobility Analysis — Implementazione ottimizzata con RDD

**Corso:** Big Data (81932), Università di Bologna — A.A. 2026/27  
**Notebook di riferimento:** [`04_optimized_job.ipynb`](../../src/main/python/04_optimized_job.ipynb)  
**Fase precedente:** [Baseline Job](03_baseline_job_IT.md)  
**Lingua:** Italiano | [English](../04_optimized_job.md)  
**Stato:** Implementato; validazione aggregata locale superata sul sample (14 dicembre 2026). Equivalenza esatta degli output e valutazione prestazionale ancora da verificare.

## 1. Obiettivi e ambito

L'implementazione ottimizzata conserva le regole di pulizia, le chiavi analitiche, gli indicatori e le strutture degli output del baseline, riducendo le dipendenze di shuffle, limitando i ricalcoli e controllando il partizionamento. Le [istruzioni del progetto d'esame](../../readmes/project.md) richiedono risultati esattamente equivalenti e una valutazione prestazionale di entrambe le implementazioni Scala su AWS.

Il documento si concentra sulle differenze implementative. Le definizioni degli indicatori, la qualità dei dati e le scelte di campionamento sono descritte in [Baseline Job](03_baseline_job_IT.md), [Data Understanding](01_data_understanding_IT.md) e [Sample Preparation](02_sample_preparation_IT.md).

## 2. Input e ambiente di esecuzione

Entrambi i job utilizzano lo stesso sample di 153.410 corse (gennaio e luglio 2023/2024, 6,77 MB inclusi lookup e file ausiliari), il lookup geografico di 265 record e cinque attributi delle corse. Il Dev Container locale esegue Spark 4.2.0 con `local[2]`. `NUM_PARTITIONS = 2` configura esplicitamente le operazioni per chiave dell'optimized; è una scelta per lo sviluppo locale, non una configurazione ottimale dimostrata sul cluster.

## 3. Implementazione e risultati

### 3.1 Parte 1 — Setup and Data Preparation (celle 1–4)

Le celle 1–3 mantengono la proiezione degli input e il controllo di univocità degli ID geografici del baseline, aggiungendo la configurazione delle partizioni e l'import di `StorageLevel`. La cella 4 applica `persist()` con `MEMORY_AND_DISK` a `valid_trips_rdd` dopo il filtro invariato. La successiva `count()` materializza l'RDD; tutte le 153.410 corse superano il filtro.

La persistenza permette di riutilizzare i record filtrati nell'aggregazione dei flussi, delle tratte e nelle validazioni senza ripetere le trasformazioni a monte finché le partizioni persistenti sono disponibili. Il livello scelto consente di utilizzare il disco quando la memoria non è sufficiente. La persistenza è lazy e comporta un costo in termini di risorse (Lab 102, slide 77–79).

### 3.2 Parte 2 — Zone Mobility Flow Analysis (celle 5–8)

Le celle 5–6 sostituiscono le aggregazioni separate di partenze/arrivi e il `fullOuterJoin()` con un unico `flatMap()` e `reduceByKey(merge_flows, numPartitions=NUM_PARTITIONS)`. Ogni corsa genera due eventi utilizzando timestamp e zona del rispettivo estremo:

```text
(pickup_key, (1, 0))
(dropoff_key, (0, 1))
```

La funzione di merge somma entrambe le componenti. Associatività e commutatività consentono la map-side aggregation, conservando le chiavi con sole partenze o soli arrivi senza outer join. La chiave temporale rimane `(year, month, hour, location_id)` (ora del giorno nell'intero mese). Si veda il Lab 101, slide 30, 33–34.

La cella 7 usa `mapValues()` per ricavare `(pickups, dropoffs, dropoffs - pickups)`, preservando il partitioner. L'RDD risultante `mobility_imbalance_rdd` viene reso persistente con `MEMORY_AND_DISK`, perché riutilizzato per la validazione, i due join di mobilità e l'esportazione. La cella 8 mantiene la validazione del baseline tramite `fold()` e ispeziona la lineage dei flussi.

| Indicatore | Baseline | Optimized |
|---|---:|---:|
| Gruppi di partenza | 20.923 | 20.923 |
| Gruppi di arrivo | 21.034 | 21.034 |
| Gruppi di mobilità | 22.727 | 22.727 |
| Partenze / arrivi | 153.410 ciascuno | 153.410 ciascuno |
| Net flow globale | 0 | 0 |
| Gruppi di mobilità non validi | 0 | 0 |
| Dipendenze di shuffle dei flussi | 2 | 1 |

### 3.3 Parte 3 — Origin-Destination Analysis (celle 9–10)

La cella 9 sostituisce `groupByKey()` con `reduceByKey(merge_route_statistics, ...)`. Ogni corsa inizializza `(1, duration, duration, duration)` per la chiave OD originale. Il merge somma conteggi e durate e combina minimi/massimi. È così possibile calcolare statistiche parziali prima dello shuffle, senza conservare le singole durate. La struttura dell'output `(count, total_duration, min_duration, max_duration)` rimane invariata.

La sostituzione conserva uno shuffle. Sul sample, 153.410 corse formano 136.621 gruppi (1,12 corse per gruppo in media): le opportunità di aggregazione sono quindi limitate e le tuple intermedie più grandi potrebbero compensare i risparmi. Il volume dello shuffle deve essere misurato, non assunto in diminuzione.

La cella 10 conserva i controlli espliciti del baseline. Entrambi i totali delle durate valgono 174.940.270 secondi, il numero di corse è conservato e non risultano gruppi di tratte non validi.

### 3.4 Parte 4 — Mobility Indicators Integration (celle 11–13)

**Cella 11 — Partizionamento controllato.** Due join distribuiti associano ancora gli indicatori di mobilità di origine e destinazione. Entrambi specificano `numPartitions=NUM_PARTITIONS`; l'output ha due partizioni invece di sei. `mapValues()` preserva il partitioner dei flussi, ma il re-keying delle tratte tramite `map()` non conserva il partitioner precedente. La lineage osservata contiene due shuffle di join; lo stesso numero di partizioni non elimina automaticamente la redistribuzione (Lab 102, slide 57–63). L'RDD di mobilità, più grande, non viene raccolto per il broadcast.

**Cella 12 — Arricchimento geografico tramite broadcast.** `zones_rdd.collectAsMap()` raccoglie soltanto i 265 record univoci del lookup. `sc.broadcast()` distribuisce il dizionario in sola lettura e `enrich_route()` recupera localmente le descrizioni dei due estremi tramite `.value`. Una sola trasformazione `map()` sostituisce due join distribuiti, eliminando due dipendenze di shuffle e conservando la struttura annidata dell'output. Tutti gli ID delle corse valide appartengono al lookup, quindi l'accesso diretto al dizionario è appropriato. Il broadcast richiede comunque la distribuzione dei dati, ma non uno shuffle delle tratte (Lab 102, slide 81–82).

**Cella 13 — Aggregazione parziale per borough.** Si conserva la semantica di `create_borough_pair()` del baseline. `reduceByKey(merge_borough_statistics, ...)` somma conteggi, durate totali ed entrambi i numeratori del net flow pesato per il numero di corse, mantenendo gli estremi delle durate. La chiave per borough basata sulla partenza e tutte le sei componenti del valore rimangono invariate. Con 136.621 gruppi arricchiti aggregati in 2.535 gruppi finali (53,89 record in input per gruppo in media), questa fase offre un potenziale di aggregazione parziale superiore a quella OD, a seconda della distribuzione delle chiavi nelle partizioni.

### 3.5 Parte 5 — Results and Execution Analysis (celle 14–17)

**Cella 14:** superati gli stessi controlli del baseline su conservazione dei totali, limiti delle durate e cardinalità dei join:

| RDD | Gruppi | Corse | Durata (s) | Non validi |
|---|---:|---:|---:|---:|
| Route statistics | 136.621 | 153.410 | 174.940.270 | 0 |
| Integrated routes | 136.621 | 153.410 | 174.940.270 | 0 |
| Enriched routes | 136.621 | 153.410 | 174.940.270 | 0 |
| Final mobility | 2.535 | 153.410 | 174.940.270 | 0 |

Si osservano le stesse sette categorie geografiche, comprese EWR e N/A.

**Cella 15:** le esportazioni distribuite in JSON Lines conservano il formato del baseline: `zone_mobility` (22.727 record attesi), `enriched_routes` (136.621) e `final_mobility` (2.535). La destinazione prevista è `outputs/optimized/sample_<run_id>/`, con job group `optimized_export_`. Nel notebook esaminato tutte le esportazioni sono riuscite, ma utilizzano ancora il vecchio percorso `outputs/baseline/sample_20261214_123136_427009/` e le etichette dei job group del baseline. Tenere questa esecuzione separata dal vero baseline (`sample_20261214_122952_715525`). La configurazione corretta dell'export deve essere confermata nel notebook finale salvato. I record JSON esportati non sono ancora stati confrontati indipendentemente.

**Cella 16:** stampa la lineage completa e il riepilogo delle partizioni; si veda la Sezione 4.

**Cella 17:** `unpersist()` rilascia i due RDD persistenti, `zones_broadcast.destroy()` rilascia il broadcast e `spark.stop()` termina l'applicazione. L'output salvato conferma il completamento del cleanup e dello stop. Nel notebook esaminato tutte le 17 celle di codice hanno contatori di esecuzione consecutivi (18–34) e nessun output di errore.

## 4. Struttura di esecuzione osservata

Le ultime lineage locali del baseline e dell'optimized esaminate contengono le seguenti istanze distinte di `ShuffledRDD`:

| Operazione | ID baseline | ID optimized |
|---|---|---|
| Aggregazione dei flussi per zona | 18, 23 | 20 |
| Aggregazione OD | 33 | 27 |
| Join di mobilità dell'origine | 45 | 39 |
| Join di mobilità della destinazione | 52 | 46 |
| Join geografico dell'origine | 61 | — |
| Join geografico della destinazione | 68 | — |
| Aggregazione finale | 73 | 54 |
| **Totale** | **8** | **5** |

La riduzione osservata è del **37,5%** nelle dipendenze di shuffle distinte della lineage finale, non nel tempo di esecuzione o nei byte trasferiti. Gli ID sono specifici dell'esecuzione. L'Application ID dell'optimized è `local-1797251483384`; la Spark UI era disponibile su `http://localhost:4040` durante l'esecuzione.

| RDD | Partizioni baseline | Partizioni optimized |
|---|---:|---:|
| Input / mobilità / OD | 2 | 2 |
| Integrated routes | 6 | 2 |
| Enriched routes | 10 | 2 |
| Final mobility | 10 | 2 |

Nella lineage dell'optimized i join presentano ancora union intermedie con quattro partizioni; i loro output ne hanno due. Un numero inferiore di partizioni non implica necessariamente prestazioni migliori. Parallelismo e dimensione dei task vanno valutati su AWS.

La lineage dell'optimized mostra entrambi gli RDD interamente in cache al momento dell'ispezione: `valid_trips_rdd` (2,9 MiB) e `mobility_imbalance_rdd` (181,8 KiB), due partizioni persistenti ciascuno e occupazione su disco nulla. Questi valori misurano i blocchi in cache, non la memoria totale dell'applicazione o lo spill dello shuffle.

## 5. Prossimi passi

I controlli aggregati coincidono con quelli del baseline, ma l'equivalenza esatta richiede il confronto dei tre dataset chiave-valore esportati, rilevando chiavi mancanti o duplicate e valori differenti indipendentemente dall'ordine dei record e dal numero di file. Il notebook Results Validation previsto effettuerà questa verifica.

La valutazione prestazionale finale utilizzerà entrambe le implementazioni Scala su AWS, input e risorse comparabili e le Spark history. Tempo di esecuzione, shuffle read/write, distribuzione dei task, spill e costi della persistenza devono essere misurati prima di dichiarare uno speedup. La lineage locale del sample dimostra miglioramenti strutturali, non le prestazioni sul dataset completo.
