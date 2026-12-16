# NYC Mobility Analysis — Data Understanding

**Corso:** Big Data (81932), Università di Bologna — A.A. 2026/27  
**Notebook:** [01_data_understanding.ipynb](../../src/main/python/01_data_understanding.ipynb)  
**Lingua:** Italiano | [English](../01_data_understanding.md)

## 1. Purpose and scope

Il notebook analizza il **file HVFHV completo di gennaio 2023**, appartenente sia al benchmark annuale sia ai due mesi scelti per il sample di sviluppo. Le osservazioni riguardano gennaio, non necessariamente ogni mese. Il job principale analizza i flussi di mobilità e le durate delle tratte origine-destinazione.

## 2. Dataset and local environment

- Fonte: [NYC TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page).
- File delle corse: `datasets/raw/fhvhv_tripdata_2023-01.parquet`.
- Lookup geografico: `datasets/lookup/taxi_zone_lookup.csv`.
- DataFrame PySpark nel Dev Container, `local[1]`, batch di lettura Parquet pari a 1024.
- I file mancanti vengono scaricati in file temporanei `.part` e confrontati con la dimensione dichiarata quando disponibile; quelli locali non vuoti vengono riutilizzati.

## 3. Schema and geographic lookup

Il dataset delle corse contiene 24 colonne. Il job usa `pickup_datetime` e `dropoff_datetime` (`timestamp_ntz`), `PULocationID` e `DOLocationID` (`long` a gennaio), `trip_time` (`long`, in secondi). `trip_miles` (`double`) viene esaminato solo per la qualità dei dati. Il lookup associa ogni `LocationID` univoco a `Borough`, `Zone` e `service_zone`. I 265 identificativi sono non nulli e univoci.

## 4. Data quality results

Un'unica aggregazione calcola conteggio delle corse, copertura temporale delle partenze, anomalie, statistiche di durata e numero di record validi. Lo stesso predicato costruisce il DataFrame filtrato, evitando una seconda scansione completa per il solo conteggio.

| Indicatore | Risultato gennaio 2023 |
|---|---:|
| Corse totali | 18.479.031 |
| Prima partenza | 2023-01-01 00:00:00 |
| Ultima partenza | 2023-01-31 23:59:59 |
| Null nelle sei colonne esaminate | 0 per colonna |
| Durata non positiva | 2 |
| Distanza non positiva | 3.741 |
| Arrivo precedente alla partenza | 0 |
| Zone origine / destinazione sconosciute | 0 / 0 |
| Mediana approssimata delle durate positive | 906 s |
| Durata massima registrata | 35.359 s |
| Discrepanze durata/timestamp oltre 60 s | 406 |

Le categorie di anomalie possono sovrapporsi; non si sommano per determinare il numero di record rimossi. La mediana è 15 min 6 s, la durata massima 9 h 49 min 19 s. Le discrepanze e il massimo sono indicatori diagnostici, non ulteriori filtri. Le durate molto elevate richiedono cautela nell'interpretazione delle medie.

## 5. Cleaning and validation

Il predicato coincide con quello dei job baseline e optimized: timestamp e durata non nulli, durata registrata positiva, arrivo non precedente alla partenza e identificativi geografici presenti nel lookup. La distanza non è un filtro poiché il job analizza flussi e tempi di percorrenza. Non viene introdotta una soglia arbitraria sulla durata massima o sulla differenza tra durata e timestamp.

| Metrica | Risultato |
|---|---:|
| Corse originali | 18.479.031 |
| Corse valide | 18.479.029 |
| Corse rimosse | 2 |
| Corse valide anche con distanza positiva | 18.475.289 |

Le 3.740 corse valide prive di distanza positiva vengono mantenute nell'analisi di flussi e durate. Le assert sono superate e la sessione Spark è stata arrestata. L'esplorazione di gennaio motiva la pulizia; segue la [Sample Preparation](02_sample_preparation_IT.md).
