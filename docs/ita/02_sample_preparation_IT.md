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

- **Cella 1:** richieste HTTP HEAD per verificare disponibilità e dimensione dichiarata dei 12 file (5,82 GB; nessun errore). Il controllo riguarda i metadati, non l'integrità dei contenuti.
- **Celle 2–3:** preparano i file mensili selezionati e il lookup solo se necessario. Il sample incluso viene riutilizzato; il download completo è disabilitato di default (`DOWNLOAD_FULL_DATASET = False`). L'esecuzione salvata ha trovato due file mensili locali completi e non ha riscaricato l'anno.
- **Cella 4:** verifica opzionale degli schemi dei file completi. Nella preparazione del benchmark i 12 file hanno superato i controlli di compatibilità delle cinque colonne richieste. Nell'esecuzione salvata del solo sample questo controllo è saltato. Gennaio 2023 ha ID geografici `bigint`, gli altri mesi `int`; i timestamp osservati sono `timestamp_ntz` e la durata `bigint`.
- **Celle 5–6:** sessione Spark `local[1]`, batch del lettore Parquet pari a 1024; ispezione degli schemi raw e conversione degli ID geografici a `long` in caso di rigenerazione. Con il sample incluso l'ispezione dei file raw è saltata.
- **Cella 7:** eventuale rigenerazione con campionamento mensile senza reinserimento, frazione 0,002 e seed 42, scrivendo i Parquet normalizzati in sequenza. L'esecuzione salvata riutilizza esattamente i record inclusi. Versioni Spark e layout degli input possono influenzare la rigenerazione anche a seed fisso; usare i file inclusi per riprodurre i risultati consegnati.
- **Cella 8:** verifica sample non vuoto, mesi attesi, ID normalizzati, limite dimensionale e validità del lookup; **Cella 9:** arresto della sessione Spark.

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
