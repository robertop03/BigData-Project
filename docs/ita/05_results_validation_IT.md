# NYC Mobility Analysis — Validazione dei risultati

**Notebook di riferimento:** [`05_results_validation.ipynb`](../../src/main/python/05_results_validation.ipynb)  
**Fase precedente:** [Optimized Job](04_optimized_job_IT.md)  
**Lingua:** Italiano | [English](../05_results_validation.md)  
**Stato:** Validazione esatta degli output locali superata (14 dicembre 2026).

## 1. Obiettivo e metodo

Verificare l'uguaglianza esatta degli output di baseline e optimized, come richiesto dalle [istruzioni del progetto d'esame](../../readmes/project.md). Il notebook, composto da cinque celle di codice, utilizza Python senza Spark, poiché gli output del sample possono essere caricati in memoria.

Le esecuzioni selezionate sono `baseline/sample_20261214_122952_715525` e `optimized/sample_20261214_123603_582350`, nella directory `/workspace/outputs/`.

Per ogni dataset, il notebook verifica `_SUCCESS`, legge tutti i file `part-*`, interpreta le righe JSON Lines e uniforma la rappresentazione di chiavi e valori. Le chiavi duplicate vengono rifiutate. Il confronto verifica le cardinalità attese, le chiavi mancanti e aggiuntive e l'uguaglianza esatta dei valori per ogni chiave comune, indipendentemente dall'ordine dei record e dal partizionamento.

## 2. Risultati

| Dataset | Record per versione | Chiavi mancanti | Chiavi aggiuntive | Valori differenti | Esito |
|---|---:|---:|---:|---:|---|
| `zone_mobility` | 22.727 | 0 | 0 | 0 | PASSED |
| `enriched_routes` | 136.621 | 0 | 0 | 0 | PASSED |
| `final_mobility` | 2.535 | 0 | 0 | 0 | PASSED |
| **Totale** | **161.883** | **0** | **0** | **0** | **PASSED** |

Non sono state rilevate chiavi duplicate. Tutte le assert sono state superate, confermando l'equivalenza esatta dei tre output sul sample locale. Rimangono da verificare l'equivalenza sul dataset completo e le prestazioni delle implementazioni Scala su AWS.
