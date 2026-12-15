# NYC Mobility Analysis — Validazione dei risultati

**Notebook di riferimento:** [`05_results_validation.ipynb`](../../src/main/python/05_results_validation.ipynb)  
**Fase precedente:** [Optimized Job](04_optimized_job_IT.md)  
**Lingua:** Italiano | [English](../05_results_validation.md)  
**Stato:** Equivalenza esatta del sample confermata tra sei implementazioni (15 dicembre 2026). Validazione full da completare.

## 1. Obiettivo e metodo

Verificare l'uguaglianza esatta degli output di baseline e optimized, come richiesto dalle [istruzioni del progetto d'esame](../../readmes/project.md). Il notebook, composto da cinque celle di codice, usa Python senza Spark perché gli output del sample possono essere caricati in memoria.

Il notebook seleziona l'ultima directory `sample_*` o `run_*` di ciascuna implementazione, verifica `_SUCCESS` per ciascun output, legge tutti i file `part-*`, interpreta JSON Lines e normalizza ricorsivamente le tuple Scala (`_1`, `_2`, …) nella stessa rappresentazione delle liste Python. Le chiavi duplicate vengono rifiutate. Ogni confronto rispetto a Python Baseline verifica cardinalità attese, chiavi mancanti e aggiuntive e uguaglianza esatta dei valori, indipendentemente da ordine e partizionamento.

## 2. Esecuzioni del sample

| Implementazione | Directory dell'esecuzione |
|---|---|
| Python Baseline | `sample_20261215_102811_265080` |
| Python Optimized | `sample_20261215_103059_151634` |
| Scala Baseline — locale | `run_20261215_115010_609402` |
| Scala Optimized — locale | `run_20261215_115209_878573` |
| Scala Baseline — AWS | `run_20261215_125742_807006` |
| Scala Optimized — AWS | `run_20261215_130230_985181` |

## 3. Risultati

| Dataset | Record per versione | Confronti superati | Chiavi mancanti / aggiuntive | Valori differenti |
|---|---:|---:|---|---:|
| `zone_mobility` | 22.727 | 5/5 | 0 / 0 | 0 |
| `enriched_routes` | 136.621 | 5/5 | 0 / 0 | 0 |
| `final_mobility` | 2.535 | 5/5 | 0 / 0 | 0 |
| **Totale** | **161.883** | **15/15** | **0 / 0** | **0** |

Il notebook eseguito conferma il superamento di tutti i 15 confronti (cinque candidati rispetto a Python Baseline per ciascuno dei tre dataset), per un totale di 809.415 confronti chiave-valore dei candidati. Il sample comune è il sottoinsieme fisso di sviluppo di 153.410 corse del 2023 e 2024. I test verificano l'equivalenza su questo sample, non sull'intero anno.

## 4. Benchmark completo

Entrambe le applicazioni Scala sono terminate sullo stesso cluster XL con l'input gennaio–dicembre 2023, scrivendo sotto `outputs/full_2023_xl/` su S3. Le action diagnostiche aggiuntive dell'applicazione sono state disattivate in entrambe le run per non includere il lavoro ripetuto di validazione nella misura prestazionale. Il completamento non dimostra l'uguaglianza esatta: occorre confrontare separatamente tutti e tre gli output full, verificando univocità delle chiavi, record mancanti o aggiuntivi e valori esatti. È preferibile una validazione distribuita al caricamento dell'intero output enriched routes in dizionari Python locali. I risultati restano da verificare.
