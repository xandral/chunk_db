# ChunkDB · Revisione generale del 21 dicembre 2026

> **Aggiornamento dopo le correzioni.** Questa revisione documenta il codice esaminato prima degli interventi. Il [rapporto sul motore corretto](review-generale-2026-12-21/correzioni.md) riporta i risultati delle stesse prove, i nuovi test di regressione e i limiti ancora aperti.

**Non userei oggi ChunkDB come unica copia di dati importanti.** Il motivo decisivo è che una modifica confermata può sparire dopo una compattazione riuscita. In un secondo gruppo di prove, anche a processo integro e con un solo scrittore, filtri e aggregazioni hanno restituito risultati sbagliati senza segnalare errori.

Il primo obiettivo che sceglierei è conservare esattamente le righe confermate attraverso scrittura, lettura, compattazione e riavvio. Sospenderei le nuove regole di suddivisione e il confronto di velocità HTAP finché questi controlli falliscono. Per chi vuole provare subito il caso d'uso degli allarmi, terrei un archivio indipendente come riferimento.

[Verifica delle revisioni e controprove](review-generale-2026-12-21/verifica.md) · [Esiti originali](review-generale-2026-12-21/esiti.txt) · [Prove Rust](review-generale-2026-12-21/prove.rs) · [Esecuzione isolata](review-generale-2026-12-21/riproduci.py) · [Priorità operative](#ordine-di-intervento)

## Progetto che ha senso concretizzare

Per il motore la prima consegna verificabile è conservare un lotto
confermato anche dopo compattazione, pulizia e riavvio. La
[controprova su due celle](review-generale-2026-12-21/verifica.md)
mostra che può sopravvivere solo metà di un trasferimento già confermato.
La lettura deve restituire gli stessi valori anche con la cache popolata
durante la scrittura.

Per valutare il prodotto userei la [demo DuckDB](htap-review.md#il-prossimo-passo-che-sceglierei)
su un allarme reale. La demo salva i campioni visibili alla cattura. Per
sapere quali campioni abbiano determinato l'allarme serve fissare la versione
alla decisione o registrare gli input effettivi della regola. Verificherei
con chi fa manutenzione quale diagnosi cambia dopo gli arrivi tardivi.

Le [prove del 18 dicembre](htap.md) riguardano implementazioni diverse.
Il prototipo diretto con registro ha mantenuto la somma in 32 trasferimenti
su 64 rettangoli per geometria e ha superato la riapertura ordinata.
Il calo da 282 a 142 blocchi riguarda la griglia in RAM, con appena lo
0,71% di heap in meno a fine carico nella [misura del 20 dicembre](htap-review.md#stessi-dati-numeri-di-sensore-diversi).
I 51,13 ms contro 69,70 ms per una somma con correzioni pendenti riguardano
invece il motore Parquet, rispettivamente adattivo e fisso largo.

## Dove si rischia di più

| Priorità | Cosa è successo | Conseguenza |
|---|---|---|
| Bloccante | Dopo `compact()` e uscita immediata, 5 aggiornamenti su 5 sono scomparsi e 5 righe cancellate su 5 sono riapparse | Lo stato confermato può regredire al riavvio |
| Bloccante | Una query su una tabella perde una riga dopo una scrittura su un'altra tabella | Un allarme basato su una soglia può essere omesso |
| Bloccante | Un lotto di modifiche è risultato visibile e recuperabile solo in parte | Lettori e recupero possono osservare combinazioni di stati invalide |
| Alta | Una scrittura rifiutata ha lasciato dati visibili in una sola proiezione | Il chiamante non può dedurre dallo stato di errore quali dati siano entrati |
| Alta | La somma logica di `10, NULL, 20` vale 150 nel buffer e 50 su disco | Una misura derivata cambia al solo passaggio su Parquet |
| Alta, se gli istanti si ripetono | Con la chiave suggerita nel README si leggono 800 misure su 1.456 | Più sensori allo stesso istante possono sovrascriversi |

Sono casi costruiti per mettere alla prova singole proprietà. I rapporti fra successi e insuccessi descrivono queste esecuzioni. Non stimano la frequenza dei difetti in produzione.

## 1. Una modifica confermata può sparire al riavvio

La [prova con processo figlio](review-generale-2026-12-21/prove.rs#L705) crea un database nuovo, inserisce `(1, 10)`, aggiorna a 35 oppure cancella la riga. Attende il successo delle chiamate. Quando esegue `compact`, verifica anche che sia stato riscritto un file, applicata una modifica e svuotato il registro. Il figlio chiama quindi `process::exit` senza eseguire i distruttori. Il genitore riapre il database. Nessun file viene alterato dalla prova.

| Sequenza, cinque ripetizioni per colonna | Dopo aggiornamento | Dopo cancellazione |
|---|---|---|
| Uscita immediata prima di compattare | 35 in 5/5 | Riga assente in 5/5 |
| Compattazione e chiusura ordinata | 35 in 5/5 | Riga assente in 5/5 |
| Compattazione e uscita immediata | **10 in 5/5** | **10 in 5/5** |
| Stessa uscita, sincronizzazione aggiunta nella copia sperimentale | 35 in 5/5 | Riga assente in 5/5 |

**Evidenza sul disco.** Nell'ultima sequenza che fallisce, i file delle versioni 1 e 3 sono entrambi presenti. Il catalogo riaperto punta alla 1 e il registro delle modifiche su disco (WAL) ha già lunghezza zero. La vecchia versione torna visibile. La presenza del nuovo file non garantisce il recupero automatico.

**Causa isolata.** La [compattazione](../src/write/compaction.rs#L116-L143) aggiorna il [catalogo](../src/catalog/version_catalog.rs#L117-L131) e poi [rimuove le modifiche dal WAL](../src/write/patch_log.rs#L179-L191). Nella copia temporanea ho inserito soltanto `self.catalog.flush()?;` prima di `clear_patches_up_to` nel ramo che ha riscritto i file. Il catalogo riaperto punta alla versione 3 in tutti i controlli. **Questa modifica è rimasta nella copia temporanea.**

Il test riguarda l'uscita del processo. Non simula un blackout e non dimostra che una sola sincronizzazione copra i guasti durante una riscrittura su più file. Per il rilascio serve verificare anche la persistenza dei Parquet, la pubblicazione atomica del catalogo e la possibilità di ripetere il recupero.

### Due guasti artificiali, separati dal caso precedente

| Esperimento su dati temporanei | Osservazione | Correzione richiesta |
|---|---|---|
| [File base indisponibile](review-generale-2026-12-21/prove.rs#L176) durante `compact`, poi ripristinato | Prima leggo 35. Compattazione riuscita con 0 file riscritti, 1 modifica dichiarata applicata e 0 pendenti. Alla riapertura leggo 10 | [Interrompere](../src/write/compaction.rs#L104-L143) se manca un file attivo e mantenere le modifiche recuperabili |
| [Un bit alterato](review-generale-2026-12-21/prove.rs#L198) nel checksum del secondo di tre record completi del WAL | Apertura riuscita, una sola riga. Il WAL passa da 2.817 a 939 byte. Anche il terzo record integro sparisce. Il controllo senza alterazione recupera 3/3 | [Distinguere](../src/write/patch_wal.rs#L137-L158) una coda incompleta da un record corrotto. Segnalare l'errore e preservare il file prima della [riscrittura automatica](../src/write/patch_log.rs#L44-L86) |

## 2. Risultati errati senza concorrenza

### Filtri e statistiche

La patch già applicata supera i [quattro test di regressione](../tests/pending_patch_filter.rs) e la prova sul nuovo massimo di 174.720 misure. Con cache fredda e calda la ricerca vuota lascia poi correttamente 2 righe e somma 31. **La mia precedente descrizione della correzione era troppo ampia.** La patch protegge la scelta dei [gruppi di righe Parquet](../src/query/direct_executor.rs#L415-L484). Il motore può ancora escludere l'intera cella nel passaggio precedente.

| Prova | Risultato riprodotto | Spiegazione nel codice |
|---|---|---|
| [Due tabelle](review-generale-2026-12-21/prove.rs#L81) con dimensione `v` a intervalli di 10 | `misure` contiene 105. Dopo aver scritto 5 in `misure_z`, `v >= 0` su `misure` passa da 1 a 0 e resta 0 alla riapertura. La scansione completa e `v = 105` trovano la riga | La [ricerca per prefisso](../src/catalog/version_catalog.rs#L409-L442) include anche le statistiche dell'altra tabella. La [mappa per colonna](../src/query/pruning.rs#L94-L101) conserva un solo massimo per `v` |
| [Aggiornamento nella stessa cella](review-generale-2026-12-21/prove.rs#L253) da 10 a 15 | Scansione completa e `BETWEEN 14 AND 18` trovano 15. `v >= 14` trova 0 righe, anche dopo compattazione e riapertura | [Insert](../src/write/batch_insert.rs#L169-L170) aggiorna le statistiche, [update](../src/write/batch_insert.rs#L315-L344) lascia il massimo a 10. Il [limite implicito](../src/query/pruning.rs#L264-L292) diventa inferiore a 14 |
| [Ridefinizione della tabella](review-generale-2026-12-21/prove.rs#L508) con `chunk_rows` da 1.024 a 2.048 | `create_table` accetta il cambio. Alla riapertura la scansione completa vede `(1, 10)`, l'uguaglianza su ID 1 restituisce 0 | La [configurazione](../src/api/database.rs#L138-L151) viene sostituita senza ricollocare i file |

Userei chiavi di catalogo con confini espliciti, statistiche valide per la versione osservata e una scansione conservativa quando mancano limiti affidabili. Rifiuterei la ridefinizione incompatibile di una tabella popolata.

### Aggregazioni e proiezioni

| Dati o richiesta | Risultato osservato | Risultato da garantire |
|---|---|---|
| [Int64 nullable](review-generale-2026-12-21/prove.rs#L295), valori logici `10, NULL, 20` verificati prima e dopo il flush | Somma 150 → 50, media 50 → 16,67, massimo 120 → 20 | Somma 30, media 15, massimo 20 in entrambi gli stati |
| [Float64](review-generale-2026-12-21/prove.rs#L332) con 1,5 e 2,5 | Somma e media ritornano successo con zero | 4 e 2 oppure errore esplicito per tipo incompatibile |
| [Int32](review-generale-2026-12-21/prove.rs#L349) con 10 e 20 | La somma vale 30 con `id BETWEEN 1 AND 2` e 0 con `id=1 OR id=2` | 30 in entrambi i percorsi |
| [Estremi Int64](review-generale-2026-12-21/prove.rs#L376) presi singolarmente | `min(MAX)` e `max(MIN)` danno entrambi `None` | Il valore presente |
| [Solo `__row_id`](review-generale-2026-12-21/prove.rs#L398) | 2 righe nel buffer, 0 dopo il flush, scansione completa ancora a 2 | Una proiezione supportata conserva il numero di righe |
| [`limit(1).count()`](review-generale-2026-12-21/prove.rs#L413) con due filtri equivalenti | 2 con intervallo, 1 con OR | Definire un ordine di applicazione unico |

Il test sui nulli mette intenzionalmente 120 nello spazio fisico marcato nullo. Quel contenuto può cambiare durante la serializzazione. Il difetto è leggerlo come dato. Le [aggregazioni dirette](../src/query/direct_executor.rs#L497-L596) e il [percorso OR](../src/query/query_builder.rs#L120-L233) usano i valori grezzi, supportano tipi diversi e gestiscono diversamente i risultati vuoti. Per la sola colonna interna, la [selezione dei gruppi](../src/query/pruning.rs#L230-L242) può scartare ogni file.

## 3. Identità delle righe ed errori di scrittura

**Una manutenzione cambia l'esito di operazioni successive.** Parto dal solo ID 1. Un [aggiornamento dell'ID 2](review-generale-2026-12-21/prove.rs#L114) a 99 viene accettato. Inserisco per la prima volta ID 2 con valore 20 e dopo la riapertura leggo 99. Se compatto tra le due operazioni leggo 20. Con una [cancellazione dell'ID assente](review-generale-2026-12-21/prove.rs#L137) la nuova riga sparisce, oppure sopravvive se compatto prima. Le [modifiche](../src/write/patch_apply.rs#L49-L96) si applicano alla base che esiste al momento della lettura.

Il [README](../README.md#L706-L707) suggerisce cancellazione e reinserimento per cambiare partizione. Nella [prova con lo stesso ID](../examples/htap_counterexamples.rs#L91-L105) la riga attesa a 35 resta assente anche dopo compattazione e riapertura. Ritirerei questa indicazione fino a quando il motore distingue l'ordine delle operazioni sulla stessa chiave.

**Scritture incomplete.** Entrambe le prove seguenti omettono deliberatamente una colonna richiesta. Il problema è l'effetto persistente dell'errore.

- Un [update senza `v`](review-generale-2026-12-21/prove.rs#L157) ritorna successo e salva una modifica. Conteggio e compattazione falliscono. Il conteggio fallisce anche alla riapertura. La [validazione](../src/write/patch_apply.rs#L17-L47) avviene quando si applica la modifica.
- Con [due gruppi di colonne](review-generale-2026-12-21/prove.rs#L540), una riga valida e 24 inserimenti rifiutati, la scansione completa restituisce solo la riga valida. Selezionando il solo `id` dopo la riapertura ho letto 12, 16 e 14 righe nelle tre esecuzioni release. L'[inserimento](../src/write/batch_insert.rs#L214-L272) pubblica un gruppo alla volta. L'ordine di visita può cambiare.

**Chiavi duplicate e telemetria.** Ho ripreso la [configurazione del README](../README.md#L230-L239) con il solo timestamp come ID, quattro bucket per sensore e due lotti sintetici da 728 campioni. I 17 sensori seguono le [frequenze del replay](../examples/telemetry_replay/hydraulic.rs#L31-L36). Le coppie sensore e istante sono distinte, gli istanti si ripetono tra sensori.

| [Stessi dati, cambia solo la strategia di ID](review-generale-2026-12-21/prove.rs#L633) | Primo lotto | Primo lotto ancora leggibile dopo il secondo | Totale dopo riapertura |
|---|---:|---:|---:|
| Timestamp come ID | 728 | 400 | 800 / 1.456 |
| ID generati | 728 | 728 | 1.456 / 1.456, valori verificati |

Il primo schema viola l'unicità della chiave. Il motore accetta i duplicati e li tratta diversamente a seconda che [esista già un file](../src/write/batch_insert.rs#L240-L253). Anche un [inserimento estraneo](review-generale-2026-12-21/prove.rs#L458) riduce due righe precedenti a una. Con [lo stesso ID su disco e nel buffer](review-generale-2026-12-21/prove.rs#L436), la scansione completa mostra soltanto 10, il filtro per 20 trova una riga e il flush porta la scansione a 20. Il controllo con ID generati copre l'aggiunta di eventi distinti. Un ritentativo richiede un'identità stabile dell'evento.

## 4. Concorrenza, recupero e gestione operativa

- **Visibilità parziale.** In quattro esecuzioni di [`htap_atomic`](../examples/htap_atomic.rs#L64-L112), 32 letture mirate su 32 hanno restituito una somma diversa da zero durante trasferimenti su 64 celle, metà su griglia fissa e metà su adattiva. Il saldo totale è zero prima e dopo ciascun lotto. La prova inizia apposta dopo la prima modifica visibile.
- **Interruzione prima della conferma.** In quattro esecuzioni della [prova su 16 saldi](../examples/htap_counterexamples.rs#L107-L148) ho recuperato somme di +2, −15, +1 e −8. L'intero lotto e lo stato precedente danno entrambi zero. È un problema distinto dalla regressione dopo conferma della sezione 1. Il [contatore](../src/catalog/version_catalog.rs#L83-L97) avanza prima che tutte le [modifiche per cella](../src/write/batch_insert.rs#L324-L344) siano registrate.
- **Vista instabile.** Lo stesso esecutore vede il primo saldo passare da 0 a 4 dopo `compact` e, in un'altra prova, una somma da 10 a 45 dopo il flush. Il [README](../README.md#L711-L714) dichiara già che l'isolamento copre solo le modifiche nel registro. Un lettore che deve ricostruire un allarme richiede una versione stabile dei file.
- **Spostamento dell'archivio.** Dopo aver [rinominato una directory a database chiuso](review-generale-2026-12-21/prove.rs#L232), i dati iniziali sono leggibili. Un nuovo inserimento ritorna successo, ricrea il vecchio percorso e il conteggio fallisce con `NotFound`. La [scrittura](../src/write/batch_insert.rs#L122) usa il percorso salvato nella configurazione, la [lettura](../src/api/database.rs#L219-L229) quello di apertura. Verificare anche la prima scrittura dopo un ripristino.
- **Compattazione automatica, sola ispezione del codice.** Il [ciclo](../src/api/database.rs#L453-L482) usa il totale delle modifiche dell'intero database, ignora la [soglia per chunk](../src/write/auto_compaction.rs#L6-L18) e scarta l'esito del compattatore. Servono soglie verificabili e un errore osservabile da chi gestisce il servizio.

## 5. Spazio e prestazioni misurabili

### Nuova prova sul motore persistente

Ho inserito in un solo lotto le [stesse 8.192 righe](review-generale-2026-12-21/prove.rs#L773) con due colonne Int64, riaperto e confrontato tutti i valori. Le dimensioni sono lunghezze dei file Parquet in byte. Sono esclusi catalogo, WAL e spazio allocato dal filesystem.

| Configurazione | File attivi / presenti | Byte attivi | Di cui filtri Bloom | Byte presenti prima della pulizia |
|---|---:|---:|---:|---:|
| Fissa da 8.192 righe | 1 / 1 | 1.188.438 | 1.048.594 | 1.188.438 |
| Fissa da 512 righe | 16 / 16 | 16.922.330 | 16.777.504 | 16.922.330 |
| Base 8.192, suddivisione fino a 512 | 16 / 31 | 16.922.330 | 16.777.504 | 84.589.602 |

Con 16 file attivi, il **99,1%** dei byte appartiene ai filtri Bloom secondo i metadati. Il [writer](../src/storage/parquet_writer.rs#L47-L60) li abilita su `__row_id` e sulle dimensioni hash. Nel lettore del progetto ho trovato il [controllo min/max](../src/query/direct_executor.rs#L865-L929). Il [README](../README.md#L739) elenca ancora l'uso dei Bloom in query tra i lavori futuri. A parità di foglie, le due griglie occupano gli stessi byte attivi. Qui il costo aggiuntivo degli split si vede nei 15 file precedenti conservati fino alla pulizia.

La [normalizzazione](../src/query/filter.rs#L187-L215) di 4, 8 e 12 coppie di alternative unite da AND ha prodotto [16, 256 e 4.096 rami](review-generale-2026-12-21/prove.rs#L685). Il [lettore](../src/query/direct_executor.rs#L80-L111) avvia una ricerca per ramo e la [selezione delle celle](../src/query/pruning.rs#L87-L98) parte dall'[intero indice della tabella](../src/catalog/version_catalog.rs#L178-L186). Ho misurato i rami generati. Il costo in tempo e memoria sotto carico resta da misurare.

### Cosa regge ai confronti già disponibili

Ho ricalcolato i seguenti valori dai CSV locali del 18 e 20 dicembre, con risultati nell'[allegato](review-generale-2026-12-21/esiti.txt). Sono esperimenti separati, con condizioni di persistenza e di cache diverse.

- **Lettura di dati già chiusi.** Su 180 finestre da 10 secondi e tutti i canali, la [griglia storica](telemetry-history.md) ha mediana 0,397 ms contro 0,661 ms di DuckDB nativo. Al 95° percentile l'ordine si inverte, 1,584 contro 0,863 ms. A 60 secondi anche la mediana favorisce DuckDB, 0,931 contro 1,787 ms. Il vantaggio osservato riguarda la mediana di una richiesta specifica.
- **Griglia in RAM.** In due sessioni da 12 giri, per arrivi regolari il p95 della [lettura di 10 secondi](htap-review.md#quanto-costa-dividere-i-blocchi-durante-lacquisizione) è circa 15 µs per entrambe le griglie. L'inserimento di un lotto passa da circa 12 µs sulla fissa a 20 µs sull'adattiva. Senza WAL e con un singolo thread, il costo dello split è visibile e il beneficio in lettura è piccolo.
- **Compattazione persistente.** Nella traccia storica di 64 correzioni su 174.720 righe, 18 dei 36 file contenevano righe toccate. Il motore ne ha riscritti 36. La misura riguarda quella distribuzione di chiavi.
- **Allarmi.** Ho rieseguito la [demo DuckDB](../examples/htap/alarm.py) su 174.720 misure. La finestra originale conserva 7.279 campioni, quella corrente ne contiene 7.280 con 8 correzioni e 1 arrivo tardivo simulati. I cinque test del [servizio separato](../examples/telemetry/test_service.py), incluso HTTP locale, passano. Questo dimostra che la doppia vista si può provare su un archivio esistente. Resta da verificare su un allarme reale quale decisione cambierebbe.

## Ordine di intervento

1. **Proteggere le conferme.** Portare la prova di uscita nella suite del motore. Rendere persistenti i nuovi file e la loro pubblicazione prima di eliminare le modifiche dal WAL. Interrompere il lavoro su file mancanti o corrotti. Verificare aggiornamenti e cancellazioni anche con più gruppi e interruzioni tra ogni passaggio.
2. **Rendere indivisibile ogni scrittura.** Validare schema, unicità e destinazione prima del primo effetto visibile. Pubblicare il lotto una volta sola. Dopo errore, interruzione o lettura concorrente accettare soltanto l'intero stato precedente o quello successivo. Mantenere i file necessari ai lettori aperti.
3. **Verificare ogni risultato contro le righe.** Confrontare filtri e aggregazioni con una scansione di riferimento verificata sui dati di ingresso, comprese molteplicità, nulli e tipi. Ripetere a cache fredda e calda, dopo flush, compattazione e riapertura. Richiedere zero divergenze prima di usare i tempi come criterio di scelta.
4. **Verificare se serve la griglia.** Concordare sul dispositivo reale limiti per latenza al p99, memoria, spazio e ritardo di conferma. Se il riferimento DuckDB li rispetta, usarlo per il primo prodotto. Se emerge un limite sulle finestre recenti, confrontare serie per sensore e griglia fissa con le stesse garanzie. Valutare gli split adattivi solo se risolvono un limite misurato, includendo i costi di acquisizione, consolidamento e riavvio.

## Come verificare

Revisione del ramo `main` a `0b63847` con le modifiche locali presenti, inclusa la patch dei filtri. Rust e Cargo 1.96.1, macOS ARM64, due thread Rayon. Nessuna modifica al motore o alla suite ordinaria durante questa revisione. Il [design](design.md) descrive anche funzionalità proposte.

- `cargo test --locked --offline --all-targets` con funzionalità predefinite ha superato **126 test** fra libreria (74), integrazione (32) ed esempi (20). La funzionalità facoltativa `duckdb-benchmark` è esclusa. I binari `htap_atomic` e `htap_counterexamples` registrano zero test in quel comando e vanno lanciati con `--strict`.
- Nella copia isolata **20 delle 25 prove aggiuntive falliscono** con gli stessi nomi in debug e in tre esecuzioni release. Le altre cinque comprendono tre controlli e due misure. Sono verifiche mirate, alcune su input invalidi, configurazioni ambigue o guasti artificiali. Il numero di fallimenti non equivale al numero di cause indipendenti.
- Per il servizio Python ho usato il modulo nativo locale `_duckdb` 2.0.1 come `duckdb` perché il pacchetto Python disponibile era incompleto. L'applicazione usa `connect`. Non ho verificato l'installazione da zero del pacchetto.

Dalla radice del progetto eseguire separatamente i comandi seguenti. Lo script copia sorgenti e prove in una directory temporanea, poi la elimina. Richiede Python 3 e Cargo. Le prime due invocazioni terminano con codice 101 quando si riproducono gli errori. La terza ha dato 0 e applica la sola sincronizzazione **alla copia**. I due esempi strict hanno dato 1. Il numero di letture concorrenti e di gruppi pubblicati prima di un errore può variare.

```bash
python3 docs/review-generale-2026-12-21/riproduci.py
python3 docs/review-generale-2026-12-21/riproduci.py --solo-uscita --ripeti 5
python3 docs/review-generale-2026-12-21/riproduci.py --controllo-flush --ripeti 5
RAYON_NUM_THREADS=2 cargo run --locked --release --example htap_atomic -- --strict
RAYON_NUM_THREADS=2 cargo run --locked --release --example htap_counterexamples -- --strict
```

I dati UCI servono soltanto per [ripetere il controllo sul predicato e la demo degli allarmi](htap-review.md#riproduzione). Le 25 prove allegate generano i propri dati.
