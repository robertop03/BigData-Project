# NYC Mobility Analysis — Analisi dei risultati

**Notebook:** [07_mobility_analysis.ipynb](../../src/main/python/07_mobility_analysis.ipynb)  
**Lingua:** Italiano | [English](../07_mobility_analysis.md)

## 1. Objective and input

L'analisi finale interpreta gli output analitici, anziché misurare le prestazioni Spark. Usa i due aggregati optimized validati `zone_mobility` (75.245 gruppi) e `final_mobility` (11.430 gruppi) del benchmark full 2023, il lookup geografico e il report della validazione distribuita. Non occorre rieseguire la pipeline né accedere ad AWS. Il notebook verifica il completamento degli export, le cardinalità attese, l'univocità delle chiavi e la coerenza aggregata prima di generare i grafici. Tutti i controlli dell’esecuzione finale sono superati.

**Input locali:** `outputs/aws/full_2023_xl/optimized/zone_mobility/`, `outputs/aws/full_2023_xl/optimized/final_mobility/`, `outputs/aws/validation/full_2023_xl/` e `datasets/lookup/taxi_zone_lookup.csv`. Ogni export e il report devono contenere il rispettivo `_SUCCESS` e i file `part-*.json`.

I dodici file mensili HVFHV producono **232.481.513 corse valide** dopo i filtri. I totali di pickup e dropoff coincidono entrambi con tale numero e la somma dei net flow è zero. I pickup appartengono al 2023; 5.896 dropoff corrispondenti avvengono a gennaio 2024. L'analisi dei flussi di zona conserva questi arrivi per rispettare il bilancio della coorte di corse del 2023.

## 2. Findings

| Analisi | Risultato osservato |
|---|---|
| Volume mensile | Dicembre ha il maggior volume (20.516.295 corse) e la maggiore media giornaliera (661.816 corse/giorno). |
| Ora del pickup | La fascia 18:00–18:59 presenta più pickup (13.859.839). |
| Origine–destinazione | Tra le 221.271.516 corse con entrambi gli estremi nei cinque borough NYC, 164.811.099 (74,48%) rimangono nello stesso borough. Manhattan → Manhattan è il flusso maggiore (66.460.564 corse). |
| Durata media | 19,86 min complessivi (276.994.880.545 secondi totali); Manhattan → Manhattan 15,81 min; Manhattan → Queens 35,29 min; Queens → Manhattan 36,34 min. |
| Squilibrio di zona | JFK Airport +879.326; LaGuardia Airport +517.164; East Village −559.050; Lower East Side −541.556 (dropoff − pickup). |

Il notebook visualizza domanda mensile e oraria, matrice direzionale dei flussi tra borough (scala cromatica logaritmica), durate medie ponderate e cinque saldi di zona positivi e negativi più estremi di NYC. Il grafico delle durate mostra soltanto coppie con almeno 100 corse: è una soglia di visualizzazione, non un filtro della pipeline. La durata media si ricava da secondi totali divisi per numero di corse e convertiti in minuti, non dalla media semplice delle medie dei gruppi.

La tabella `final_mobility` contiene inoltre le somme dei net flow di zona pesati per numero di corse. Dividendo ciascuna somma per il totale delle corse della coppia si ricava il contesto medio di net flow delle celle zona–anno–mese–ora degli estremi, ponderato per le corse. La tabella finale mostra le sei coppie con più corse. Per Manhattan → Queens il contesto medio di origine è −846,50, quello di destinazione +5.173,85. Non equivale al saldo semplice del borough.

## 3. Interpretation and limitations

Emergono la domanda serale, la prevalenza dei flussi intraborough e differenti bilanci tra arrivi e partenze nelle zone. Le categorie TLC speciali EWR e N/A sono mantenute nei totali e nelle matrici, ma escluse dalla classifica delle zone NYC e dal denominatore della percentuale intraborough. Outside of NYC (LocationID 265) non rappresenta una singola zona urbana.

I record descrivono il servizio HVFHV, non tutti gli spostamenti, il numero di passeggeri, la disponibilità di veicoli o la domanda insoddisfatta. Un saldo positivo indica più arrivi registrati rispetto alle partenze, non un accumulo fisico di veicoli. Gli aggregati non contengono il giorno della settimana o il percorso effettivo e non consentono di stabilire cause come il traffico. La pulizia non impone un limite massimo alla durata; osservazioni anomale possono influenzare le medie.

## 4. Conclusion

Gli output validati permettono un'interpretazione riproducibile della mobilità HVFHV di NYC nel 2023 e collegano i componenti del job concordato: flussi di zona, rotte e aggregazioni per borough. La pipeline optimized restituisce i medesimi risultati analitici della baseline con i miglioramenti misurati separatamente in [Performance Analysis](06_performance_analysis_IT.md).
