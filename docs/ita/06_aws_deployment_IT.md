# NYC Mobility Analysis — Deployment AWS

**Date delle esecuzioni:** 15 dicembre 2026 (full), 16 dicembre 2026 (sample)  
**Lingua:** Italiano | [English — guida operativa con tutti i comandi](../06_aws_deployment.md)

## 1. AWS CLI and S3

Avvio del Learner Lab, configurazione di AWS CLI con credenziali temporanee e regione us-east-1. Creazione del bucket S3, caricamento dei dodici Parquet del 2023 (5,82 GB), del sample di sviluppo (3,17 MB) e del lookup geografico. Il sample include solo gennaio e luglio 2023. Le credenziali e le chiavi private non sono incluse nel repository o nella consegna.

## 2. JAR and cluster

Compilazione dell'applicazione Scala con `./gradlew clean jar` nel Dev Container e upload del JAR su S3. Il runtime EMR è Spark 4.1.1-amzn-0, Scala 2.13.17 e Java 17. Il cluster sample usa un nodo primary e due core m4.large, con step concurrency 1 per eseguire le due versioni in sequenza.

## 3. Sample execution

I due step `spark-submit` con il JAR definitivo e `spark.mobility.validate=true` in YARN cluster mode avviano `mobility.MobilityApp` nelle modalità baseline e optimized. Gli export vengono scaricati in `outputs/aws/sample/` e le due history originali, esportate via `s3-dist-cp`, in `event_logs/aws/sample_2023/`. Il notebook 05 conferma 15/15 confronti esatti tra sei implementazioni.

## 4. Full-year benchmark

I primi tentativi optimized su m4.large sono falliti per esaurimento dell'heap Java. Il benchmark definitivo usa un nuovo cluster con un primary e due core m4.xlarge, due executor da due core e 8 GiB di heap ciascuno, driver da 2 GiB, dynamic allocation disabilitata e parallelismo 192. Il codice optimized usa persistenza serializzata delle corse valide; entrambe le versioni disattivano le azioni diagnostiche facoltative.

Sono stati eseguiti soltanto i dodici file del 2023, prima optimized poi baseline. I due step sono completati; le directory esatte e gli application ID sono riportati nella [guida operativa](../06_aws_deployment.md#4-full-year-benchmark).

## 5. Histories and outputs

Non essendo accessibile direttamente Spark History Server dalla rete di casa, gli event log originali full sono stati esportati da HDFS verso S3 tramite uno step `s3-dist-cp`, poi scaricati in `event_logs/aws/full_2023_xl/`. È stato inoltre ottenuto un archivio portabile ZIP standard `event_logs/aws/spark_events_portable.zip` contenente gli stessi eventi decodificati e il manifest SHA-256. Gli originali rimangono disponibili. Il notebook 06 usa l'archivio portabile, senza installazioni aggiuntive.

Gli aggregati optimized `zone_mobility` e `final_mobility` sono stati scaricati sotto `outputs/aws/full_2023_xl/optimized/` per il notebook 07. L'enriched routes full non è necessario in locale.

## 6. Full results validation

Dopo la scadenza del Learner Lab, il cluster del benchmark non era più disponibile. Un nuovo cluster XL ha eseguito `mobility.FullResultsValidation` sugli export già conservati in S3, senza rieseguire la pipeline. Il report scaricato in `outputs/aws/validation/full_2023_xl/` conferma 3/3 tabelle identiche e tutti i contatori di differenza a zero. Il notebook 05 verifica il report, il notebook 06 misura lo speedup di 1,67× e il notebook 07 interpreta i risultati.

## 7. Shutdown

Dopo il salvataggio degli output e delle history, terminare i cluster rimasti attivi e chiudere il Learner Lab, evitando ulteriore consumo di crediti.

Per i comandi completi (upload, creazione cluster, submit, export, validazione e shutdown), utilizzare la [guida operativa in inglese](../06_aws_deployment.md).
