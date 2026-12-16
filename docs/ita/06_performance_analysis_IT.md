# NYC Mobility Analysis — Analisi delle prestazioni

**Notebook:** [06_performance_analysis.ipynb](../../src/main/python/06_performance_analysis.ipynb)  
**Lingua:** Italiano | [English](../06_performance_analysis.md)  
**Stato:** Analisi sample e full 2023 completata; uguaglianza degli output verificata separatamente.

## 1. Method and configuration

L'analisi usa gli event log delle applicazioni Scala in YARN cluster mode su AWS EMR (Spark 4.1.1-amzn-0, Scala 2.13.17, Java 17). Le history originali sono conservate in `event_logs/aws/sample_2023/` e `event_logs/aws/full_2023_xl/`. L'archivio portabile `event_logs/aws/spark_events_portable.zip` conserva gli stessi eventi JSON Lines decompressi, in formato ZIP DEFLATE standard, con manifest SHA-256 dei segmenti compressi originali e dei byte decodificati. Il notebook verifica gli hash dei byte decodificati, il numero di eventi, gli ID delle applicazioni e la conclusione corretta senza avviare Spark o installare Zstandard.

| Dataset | Application ID baseline | Application ID optimized |
|---|---|---|
| Sample (75.631 corse) | `application_1797415409192_0001` | `application_1797415409192_0002` |
| Full 2023 (12 Parquet, 5,82 GB) | `application_1797357251692_0002` | `application_1797357251692_0001` |

| Proprietà | Sample (entrambe) | Full XL (entrambe) |
|---|---|---|
| Nodi EMR | 1 primary + 2 core, m4.large | 1 primary + 2 core, m4.xlarge |
| Picco executor × core osservato | 1 × 4 | 2 × 2 |
| Heap executor | 4269M | 8 GiB ciascuno |
| Overhead executor | Default | 1024 MiB ciascuno |
| Heap / core driver | 2048M / default | 2 GiB / 1 |
| Overhead driver | Default | 512 MiB |
| Dynamic allocation | Attiva | Disattivata |
| Parallelismo di default | Automatico | 192 |
| Partizioni keyed optimized | Automatiche | 192 |
| Diagnostica facoltativa | Attiva | Disattivata |

Le run full hanno le stesse impostazioni richieste e gli event log confermano uguale picco di risorse executor. I precedenti tentativi optimized su m4.large sono falliti per esaurimento dell'heap e non rientrano nel confronto. La cache delle corse valide nella versione optimized full usa la persistenza serializzata. Si veda [AWS Deployment](../06_aws_deployment.md).

### Partitioning rationale

Il Lab 102 (slide 50) e il Lab 104 (Tuning summary) indicano circa due partizioni per core come punto di partenza/limite inferiore, non come optimum universale. Nel sample locale si usano due partizioni optimized per un thread. Per il full si è scelto 192 come configurazione prudenziale di tuning, per distribuire intermedi keyed di grandi dimensioni su task più piccoli e contenere la pressione in memoria delle aggregazioni e degli shuffle. Con quattro core executor possono essere eseguiti al massimo quattro task contemporaneamente; uno stage di esattamente 192 task richiede idealmente 48 ondate, trascurando le differenze di durata. Non vengono creati 192 executor o core.

Nei log full gli stage principali di scansione hanno 1.392 partizioni in input, mentre diversi stage keyed/shuffle ne hanno 192; gli stage del lookup hanno una singola partizione. La baseline usa il partizionamento automatico con `spark.default.parallelism=192`; l'optimized imposta esplicitamente 192 nelle operazioni per chiave. Entrambe ricevono la stessa configurazione. Troppe partizioni possono aumentare l'overhead di schedulazione, come ricordano i task in input molto brevi osservati. Il benchmark dimostra l'efficacia in questa configurazione, non l'ottimalità di 192: non è stato eseguito uno sweep controllato del numero di partizioni, né il valore da solo garantisce l'assenza di errori di memoria.

## 2. Metrics and results

La durata applicativa è ApplicationEnd meno ApplicationStart: non include provisioning e attesa dello step EMR. Gli stage vengono contati una volta per ID e tentativo, senza ricontare gli stage già disponibili referenziati dai job. Le metriche CPU, executor run time, GC e shuffle sono sommate sui tentativi di task; il GC dei task concorrenti può sovrapporsi. Lo shuffle read include byte locali e remoti; la lettura remota è un sottoinsieme. MiB = 2²⁰ byte, GiB = 2³⁰ byte.

| Metrica | Sample baseline | Sample optimized | Full baseline | Full optimized |
|---|---:|---:|---:|---:|
| Durata applicativa (s) | 55,73 | 44,47 | 1.737,33 | 1.038,71 |
| Job completati | 15 | 16 | 17 | 18 |
| Tentativi di stage completati | 25 | 21 | 27 | 23 |
| Tentativi di stage con shuffle write | 10 | 5 | 10 | 5 |
| Tentativi di task | 44 | 103 | 5.728 | 3.951 |
| Shuffle write (MiB) | 20,91 | 9,81 | 11.124,32 | 3.896,09 |
| Shuffle read (MiB) | 42,50 | 17,53 | 15.026,90 | 4.863,34 |
| Remote shuffle read (MiB) | 0 | 0 | 7.511,87 | 2.422,79 |
| Executor run time (s) | 51,84 | 57,60 | 6.738,85 | 3.885,16 |
| Executor CPU time (s) | 30,28 | 18,85 | 6.245,01 | 3.407,91 |
| GC cumulativo dei task (s) | 1,20 | 1,55 | 62,64 | 128,48 |
| Spill memoria/disco; task non riusciti | 0 | 0 | 0 | 0 |

Speedup = tempo baseline / tempo optimized; riduzione del tempo = (tempo baseline − tempo optimized) / tempo baseline.

- **Sample:** speedup 1,25×, durata applicativa ridotta del 20,2%; le letture di shuffle sono locali al singolo executor.
- **Full:** speedup 1,67×, riduzione della durata applicativa del 40,2% (28 min 57 s → 17 min 19 s). Shuffle write −65,0% (10,86 → 3,80 GiB), shuffle read −67,6% (14,67 → 4,75 GiB), remote read −67,7% (7,34 → 2,37 GiB), tentativi di task −31,0%, tempo CPU cumulativo −45,4%.

## 3. DAG and shuffle operations

Il notebook confronta durata e traffico di shuffle di sample e full in un unico grafico composto. Per il benchmark completo mostra le tabelle dei job e degli stage con shuffle write, le timeline degli stage completati e quattro DAG: export enriched routes e final mobility per ciascuna modalità. I nodi colorati indicano gli stage eseguiti durante il job, quelli grigi gli stage referenziati ma non completati durante quel job. Le frecce indicano dipendenze, non volumi di shuffle. Le scritture di shuffle sono attribuite alle operazioni tramite i call site verificati nel sorgente Scala: tabelle per entrambi i dataset e grafico per il full.

| Operazione full | Baseline write (MiB) | Optimized write (MiB) |
|---|---:|---:|
| Mobility aggregation | 1.253,71 | 21,89 |
| OD aggregation | 4.602,12 | 1.933,85 |
| Origin mobility join | 916,89 | 930,37 |
| Destination mobility join | 987,25 | 967,25 |
| Geographic enrichment | 2.732,53 | 0,00 |
| Final aggregation | 631,82 | 42,72 |

L'unificazione degli eventi pickup/dropoff e `reduceByKey` con map-side combining riducono sostanzialmente lo shuffle delle aggregazioni. Nel sample lo shuffle write OD aumenta invece da 1,71 a 2,55 MiB: molte chiavi hanno poche corse, e le tuple parziali sono più grandi delle durate isolate. I due join di mobilità rimangono; i due join geografici vengono sostituiti dall'accesso al lookup di 265 record in broadcast. Il job aggiuntivo `collectAsMap` prepara il broadcast: i job full passano da 17 a 18, mentre gli stage eseguiti e quelli con shuffle write diminuiscono. Il solo numero di job non è una misura di prestazione. Nel sample i task aumentano da 44 a 103 e il tempo executor cumulativo sale da 51,84 a 57,60 s, mentre il tempo CPU diminuisce da 30,28 a 18,85 s.

Il job di export enriched routes full, comprensivo del lavoro a monte necessario, passa da 1.119,104 a 529,261 s; quello final mobility da 130,766 a 77,959 s. Non sono tempi di pura scrittura S3. Il requisito di almeno due shuffle non di sort è rispettato dal job principale. Le otto dipendenze baseline e cinque optimized nella lineage RDD finale locale non equivalgono ai tentativi di stage osservati a runtime.

## 4. Task distribution and memory trade-offs

Il notebook mostra mediana, 95° percentile e massimo della durata dei task per i cinque stage più lunghi di ciascun run full. CPU, executor run time, GC e spill sono riportati nella tabella delle metriche applicative, senza un grafico separato. Lo stage più lungo della baseline full (S15, mapping/aggregazione dropoff) dura 273,03 s; quello dell'optimized (S15, eventi di mobilità unificati) dura 386,07 s, includendo il lavoro di prima scansione/cache. In quest'ultimo i task hanno mediana 0,02 s, p95 5,05 s e massimo 204,47 s. Le code lunghe indicano un possibile sbilanciamento o altre cause di ritardo, non dimostrano da sole data skew. Diversi stage di join optimized sono molto più brevi dei corrispondenti baseline.

L'optimized full usa `MEMORY_AND_DISK_SER` per `validTrips` e `MEMORY_AND_DISK` per `zoneMobility`. Il GC cumulativo dei task cresce da 62,64 a 128,48 s: è compatibile con un maggiore costo di gestione della memoria, senza dimostrare la causa specifica. Entrambi i run riusciti hanno zero spill di shuffle e zero tentativi di task non riusciti. L'assenza di shuffle spill non dimostra l'assenza di blocchi persistiti su disco. Gli event log non permettono di misurare completamente il cache hit rate.

## 5. Conclusion and limitations

Entrambi i confronti mostrano minore durata complessiva e traffico di shuffle nella versione optimized, nonostante il job aggiuntivo per il broadcast e il maggiore GC nel full. L'uguaglianza esatta delle tre tabelle full esportate è stata verificata indipendentemente ([Results Validation](05_results_validation_IT.md)).

È disponibile una sola esecuzione riuscita per modalità e scala, non un benchmark statistico ripetuto. Ordine delle esecuzioni, cache di sistema e variabilità I/O possono influire sui tempi. Le configurazioni del sample e del full differiscono: non si tratta di un test di scalabilità. I precedenti errori di heap e l'assenza di uno sweep dei parametri delimitano le conclusioni, valide per i workload e le configurazioni osservate.

**Fonti:** istruzioni del progetto; Lab 101, 102 e 104; event log originali AWS; sorgenti Scala; notebook 06 eseguito e report di validazione full.
