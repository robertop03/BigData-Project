# NYC Mobility Analysis — Validazione del dataset e preparazione del sample

**Corso:** Big Data (81932), Università di Bologna — A.A. 2026/27  
**Notebook di riferimento:** [`02_sample_preparation.ipynb`](../../src/main/python/02_sample_preparation.ipynb)  
**Fase precedente:** [Data Understanding](01_data_understanding_IT.md)  
**Lingua:** Italiano | [English](../02_sample_preparation.md)

## 1. Purpose and scope

Il benchmark completo comprende i 12 file HVFHV mensili da gennaio a dicembre 2023 (5,82 GB), oltre il minimo di 5 GB previsto dal corso. Il sample riguarda gennaio e luglio 2023, due stagioni appartenenti al dataset di riferimento. È un sottoinsieme di debugging, non statisticamente rappresentativo dell'intero anno.

## 2. Data sources and environment

| Input/output | Percorso |
|---|---|
| File mensili originali | `datasets/raw/fhvhv_tripdata_2023-MM.parquet` |
| Lookup geografico | `datasets/lookup/taxi_zone_lookup.csv` |
| Sample incluso | `datasets/sample/trips/` |
| Lookup del sample | `datasets/sample/taxi_zone_lookup.csv` |

Fonte: [NYC TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page); [lookup CSV](https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv). I link diretti ai dodici file sono nel [README](../../README.md#dataset). Il Dev Container monta la repository in `/workspace`.

## 3. Implementation and results

- **Cella 1 — Dataset Availability and Size Verification:** richieste HTTP HEAD per verificare disponibilità e dimensione dichiarata dei 12 file (5,82 GB). Il controllo riguarda i metadati, non l'integrità dei contenuti.
- **Cella 2 — Input Preparation:** prepara i file mensili originali solo se necessario e riutilizza il lookup geografico. Con il sample incluso e `DOWNLOAD_FULL_DATASET = False`, non vengono scaricati file mensili.
- **Cella 3 — Schema Validation and Sample Generation:** un'unica sessione Spark (`local[1]`, batch del lettore Parquet pari a 1024) gestisce schemi e campionamento. Quando si genera il sample, verifica le cinque colonne richieste, converte gli ID geografici a `long`, confronta gli schemi normalizzati e campiona separatamente gennaio e luglio senza reinserimento (frazione 0,002, seed 42). Nell'esecuzione salvata si riutilizzano i record del sample incluso senza riscriverli e senza leggere i file mensili originali. Con `DOWNLOAD_FULL_DATASET = True`, la verifica di compatibilità delle cinque colonne riguarda anche tutti i 12 file scaricati. Durante la preparazione del benchmark completo i 12 file hanno superato questi controlli: gennaio ha ID geografici `bigint`, gli altri mesi `int`; i timestamp osservati sono `timestamp_ntz` e la durata `bigint`. Versione di Spark e layout degli input possono influenzare i record ottenuti rigenerando il sample anche con seed fisso; usare i file inclusi per riprodurre i risultati consegnati.
- **Cella 4 — Sample Validation:** verifica sample non vuoto, mesi attesi, ID geografici normalizzati e tipi richiesti, 24 colonne, limite dimensionale e lookup validi e identici.
- **Cella 5 — Stop Spark Session:** arresto della sessione Spark.

### Risultati della validazione del sample

| Metrica | Risultato |
|---|---:|
| Corse di gennaio 2023 | 37.169 |
| Corse di luglio 2023 | 38.462 |
| Totale corse | 75.631 |
| Colonne | 24 |
| File Parquet | 2 |
| Dimensione complessiva con lookup | 3,17 MB |
| ID geografici unici | 265 |
| Validazione | Superata |

Il sample di 3,17 MB rispetta il limite di 10 MB. Il parallelismo locale ridotto risponde ai vincoli di memoria della macchina di sviluppo, non al tuning AWS. Tutte le sei implementazioni utilizzano lo stesso sample incluso. Si veda [Results Validation](05_results_validation_IT.md) per il confronto esatto.
