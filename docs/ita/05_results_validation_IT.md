# NYC Mobility Analysis — Validazione dei risultati

**Notebook di riferimento:** [`05_results_validation.ipynb`](../../src/main/python/05_results_validation.ipynb)  
**Fase precedente:** [Optimized Job](04_optimized_job_IT.md)  
**Lingua:** Italiano | [English](../05_results_validation.md)  
**Stato:** Equivalenza esatta degli output locali confermata (15 dicembre 2026).

## 1. Obiettivo e metodo

Verificare l'uguaglianza esatta degli output di baseline e optimized, come richiesto dalle [istruzioni del progetto d'esame](../../readmes/project.md). Il notebook, composto da cinque celle di codice, utilizza Python senza Spark, poiché gli output del sample possono essere caricati in memoria.

La cella 2 aggiornata seleziona automaticamente l'ultima esecuzione `sample_*` di ciascuna versione sotto `/workspace/outputs/`, in ordine cronologico, e verifica i file `_SUCCESS`. Gli output sono generati dai notebook 03 e 04 e ignorati da Git. Le esecuzioni del 15 dicembre confrontate sono `baseline/sample_20261215_102811_265080` e `optimized/sample_20261215_103059_151634`.

Per ogni dataset, il notebook verifica `_SUCCESS`, legge tutti i file `part-*`, interpreta le righe JSON Lines e uniforma la rappresentazione di chiavi e valori. Le chiavi duplicate vengono rifiutate. Il confronto verifica le cardinalità attese, le chiavi mancanti e aggiuntive e l'uguaglianza esatta dei valori per ogni chiave comune, indipendentemente dall'ordine dei record e dal partizionamento.

## 2. Risultati

| Dataset | Record per versione | Chiavi mancanti | Chiavi aggiuntive | Valori differenti | Esito |
|---|---:|---:|---:|---:|---|
| `zone_mobility` | 22.727 | 0 | 0 | 0 | PASSED |
| `enriched_routes` | 136.621 | 0 | 0 | 0 | PASSED |
| `final_mobility` | 2.535 | 0 | 0 | 0 | PASSED |
| **Totale** | **161.883** | **0** | **0** | **0** | **PASSED** |

Il confronto indipendente dei nuovi JSON esportati non ha rilevato chiavi duplicate o differenze. L'output salvato del notebook nello ZIP si riferisce ancora al 14 dicembre; la riesecuzione della nuova cella 2 nel Dev Container non è stata verificata. Rimangono da verificare l'equivalenza sul dataset completo e le prestazioni delle implementazioni Scala su AWS.
