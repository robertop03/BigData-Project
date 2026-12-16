# NYC Mobility Analysis — Validazione dei risultati

**Notebook di riferimento:** [`05_results_validation.ipynb`](../../src/main/python/05_results_validation.ipynb)  
**Fase precedente:** [Optimized Job](04_optimized_job_IT.md)  
**Lingua:** Italiano | [English](../05_results_validation.md)  
**Stato:** Equivalenza esatta del sample confermata tra sei implementazioni (16 dicembre 2026). Validazione full superata (3/3 tabelle).

## 1. Obiettivo e metodo

Verificare l'uguaglianza esatta degli output di baseline e optimized, come richiesto dalle [istruzioni del progetto d'esame](../../readmes/project.md). Il notebook usa quattro celle Python: selezione delle esecuzioni, lettura e normalizzazione dei JSON Lines, confronto esatto del sample e controllo del report di validazione distribuita del full dataset. Non richiede una sessione Spark locale.

Il notebook seleziona l'ultima directory `sample_*` o `run_*` di ciascuna implementazione, verifica `_SUCCESS` per ciascun output, legge tutti i file `part-*`, interpreta JSON Lines e normalizza ricorsivamente le tuple Scala (`_1`, `_2`, …) nella stessa rappresentazione delle liste Python. Le chiavi duplicate vengono rifiutate. Ogni confronto rispetto a Python Baseline verifica cardinalità attese, chiavi mancanti e aggiuntive e uguaglianza esatta dei valori, indipendentemente da ordine e partizionamento.

## 2. Esecuzioni del sample

| Implementazione | Directory dell'esecuzione |
|---|---|
| Python Baseline | `sample_20261216_135215_394096` |
| Python Optimized | `sample_20261216_140909_775852` |
| Scala Baseline — locale | `run_20261216_094339_584285` |
| Scala Optimized — locale | `run_20261216_094620_930014` |
| Scala Baseline — AWS | `run_20261216_101025_872304` |
| Scala Optimized — AWS | `run_20261216_101154_231739` |

## 3. Risultati

| Dataset | Record per versione | Confronti superati | Chiavi mancanti / aggiuntive | Valori differenti |
|---|---:|---:|---|---:|
| `zone_mobility` | 11.343 | 5/5 | 0 / 0 | 0 |
| `enriched_routes` | 67.469 | 5/5 | 0 / 0 | 0 |
| `final_mobility` | 1.276 | 5/5 | 0 / 0 | 0 |
| **Totale** | **80.088** | **15/15** | **0 / 0** | **0** |

L’ultima esecuzione, che include i nuovi export Python di baseline e optimized, conferma il superamento di tutti i 15 confronti (cinque candidati rispetto a Python Baseline per ciascuno dei tre dataset), per un totale di 400.440 confronti chiave-valore dei candidati. Il sample comune è il sottoinsieme fisso di sviluppo di 75.631 corse del 2023. I test verificano l'equivalenza su questo sample, non sull'intero anno.

## 4. Validazione dei risultati full (AWS)

Il benchmark gennaio–dicembre 2023 è stato validato separatamente dalle esecuzioni temporizzate. Entrambe disattivano le action diagnostiche facoltative (`spark.mobility.validate=false`), mantenendo i controlli del lookup. L’applicazione `mobility.FullResultsValidation` ([sorgente](../../src/main/scala/mobility/FullResultsValidation.scala)) è stata eseguita su un nuovo cluster XL leggendo gli export completati in S3, senza rieseguire la pipeline delle corse.

| Modalità | Directory esatta sotto `outputs/full_2023_xl/` su S3 |
|---|---|
| Baseline | `baseline/run_20261215_182132_356159` |
| Optimized | `optimized/run_20261215_180203_021944` |

Per ogni tabella l’applicazione verifica `_SUCCESS`, legge JSON con schemi espliciti derivati dai tipi Scala e modalità `FAILFAST`, identifica la sorgente, unisce i record e raggruppa per chiave completa. Conta le righe per sorgente e usa `countDistinct(value)` sul valore annidato completo, non su un checksum. Il report aggregato conta chiavi mancanti da ciascuna parte, chiavi duplicate, valori differenti per chiavi univoche corrispondenti e righe con chiave o valore di primo livello nullo. La tabella supera il confronto se le cardinalità sono positive e uguali e tutti i sei contatori d’errore sono nulli. Il confronto riguarda i valori tipizzati esportati indipendentemente da ordine e partizionamento; non è una verifica indipendente della validità di ogni corsa raw o campo annidato.

| Tabella | Righe baseline | Righe optimized | Mancanti / duplicati / differenti / non validi | Esito |
|---|---:|---:|---|---|
| `zone_mobility` | 75.245 | 75.245 | Tutti zero | PASS |
| `enriched_routes` | 16.642.219 | 16.642.219 | Tutti zero | PASS |
| `final_mobility` | 11.430 | 11.430 | Tutti zero | PASS |
| **Totale** | **16.728.894** | **16.728.894** | **Tutti zero** | **3/3** |

L’ultima cella del notebook legge `outputs/aws/validation/full_2023_xl/part-*.json` e controlla `_SUCCESS`, le tre tabelle attese, cardinalità positive e uguali, assenza di errori e `passed=true`. L’output salvato conferma **3/3 tabelle PASSED**. La validazione distribuita evita di caricare oltre 16 milioni di record enriched routes in dizionari Python locali. I comandi sono nella [guida al deployment AWS](../06_aws_deployment.md).

## 5. Conclusioni

Tutti i quindici confronti del sample e tutti e tre i confronti full su AWS sono stati superati. Le due esecuzioni Scala producono output analitici esattamente equivalenti, rendendo significativo il [confronto prestazionale](06_performance_analysis_IT.md). L’[analisi della mobilità](07_mobility_analysis_IT.md) usa gli aggregati optimized validati.
