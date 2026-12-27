# ChunkDB dopo le correzioni del motore

**Continuerei con il prototipo persistente.** Il motore ora conserva righe, valori e molteplicità nei casi che bloccavano il progetto. Su 174.720 misure, una somma con 64 correzioni pendenti sulla griglia adattiva scende da **50,89 a 4,21 ms**. Anche entrambe le griglie fisse migliorano. Il prossimo confronto utile riguarda quanto costa mantenere la vista aggiornata mentre un altro lettore consulta quella precedente.

[Revisione iniziale](../review-generale-2026-12-21.md) · [Controprove iniziali](verifica.md) · [Esiti dopo le modifiche](esiti-correzioni.txt) · [Misure per esecuzione](confronto-motore.csv)

## Risultati verificati

| Verifica | Esito |
|---|---|
| Suite Rust con funzionalità predefinite, libreria, integrazione ed esempi | 140/140 sia in debug sia in release, inclusi 14 nuovi test |
| [25 prove originali](prove.rs) in una copia isolata | 25/25, rispetto a 5/25 prima. Due prove misurano il comportamento |
| [Quattro controprove](controprove.rs) e controllo originale dell'uscita senza distruttori | 5 giri su 5 superati, inclusi trasferimento confermato, pulizia immediata, cache e base mancante |
| [Interruzioni controllate](../../src/write/crash_tests.rs) su due celle e due gruppi di colonne | 21 scenari su 21. Verifica delle righe, nuova compattazione, pulizia e seconda riapertura |
| [Sonda di atomicità](../../examples/htap_atomic.rs) con 64 saldi | 4 scritture sulla fissa e 4 sull'adattiva. Nessuna vista parziale. Lo snapshot iniziale conserva il saldo 0 dopo compattazione e GC, quello riaperto legge 4 |
| [Recupero su 16 saldi](../../examples/htap_counterexamples.rs) | 16 correzioni esatte dopo uscita immediata. Quattro troncamenti del record recuperano la base, ripristinando il record intero tornano le 16 correzioni |
| Crescita con letture concorrenti, 342 lotti per geometria | Fissa con celle grandi, 241 letture e 226 che attraversano almeno una conferma. Adattiva, 240 e 227. Zero somme invalide, riaperture riuscite |

Alcuni controlli compaiono in più righe della tabella. La suite contiene già i test di interruzione e la prova originale di uscita viene ripetuta anche nelle controprove. Gli esiti descrivono gli scenari esercitati. Il numero di letture simultanee dipende dalla pianificazione dei thread.

### Cosa succede durante una scrittura

1. Il motore valida colonne, tipi, valori obbligatori, identità e instradamento. Le scritture attraverso `ChunkDb` sono serializzate per tabella.
2. Una chiamata a `update_rows`, `delete_rows` o `insert_buffered` scrive tutte le sue modifiche in un [record WAL](../../src/write/patch_wal.rs) con checksum. Il motore sincronizza il record prima di rendere visibili insieme tutte le celle. Un record finale incompleto viene ignorato. Un record completo con checksum errato blocca l'apertura e lascia intatto il registro.
3. Per inserimento diretto, flush e compattazione il motore sincronizza i nuovi Parquet e le voci di directory. Il [catalogo](../../src/catalog/version_catalog.rs) registra in un unico lotto le nuove versioni e fino a quale transazione sono già rappresentate nei file. Solo dopo la sincronizzazione del catalogo le relative modifiche vengono ritirate dalla memoria. Se il processo esce in mezzo, la riapertura usa gli stessi limiti per evitare di applicare due volte il buffer.
4. `create_executor` fissa file, patch e buffer della stessa tabella. Un esecutore aperto resta leggibile durante scritture, split, compattazione e pulizia. La cache delle celle complete richiede lo stesso snapshot. Il GC può rimuovere i file trattenuti dopo il rilascio del lettore.

Le interruzioni avvengono tramite `process::exit` senza distruttori. Per update e delete si prova dopo l'intestazione WAL, dopo la sincronizzazione e dopo il ritorno della chiamata. Per insert, flush e compattazione si prova dopo il primo file, prima e dopo la pubblicazione nel catalogo, dopo il ritorno e dopo il GC. Il test unitario del WAL prova anche **tutte** le lunghezze troncate di un secondo record su 64 celle e altera un byte alla volta in un record intermedio completo.

### Regole dell'API

| Operazione | Comportamento |
|---|---|
| `insert` | Può sostituire un ID esistente nella stessa cella. Rifiuta ID duplicati nello stesso lotto |
| `insert_buffered` | Richiede ID nuovi. Per più sensori con lo stesso timestamp usare ID generati o una chiave univoca per evento |
| `update_rows` | Richiede `__row_id` e la riga completa. Rifiuta una chiave assente, già cancellata o che cambierebbe cella |
| `delete_rows` | Rifiuta il lotto se un ID manca o si ripete. Dopo la cancellazione si può riutilizzare l'ID |
| Spostamento tra celle | Cancellazione e nuovo inserimento restano due chiamate distinte. Un lettore può osservare lo stato intermedio |
| `StreamInserter::write` | Con `BufferedCommit` la scrittura è registrata e il flush automatico è fallito. Ritentare solo `flush` |
| Compattazione automatica | Applica soglie per tabella e per chiave, include il buffer e rende disponibile `last_error()` fino al successivo tentativo riuscito |
| `create_table` | Accetta di nuovo la stessa configurazione e rifiuta una ridefinizione incompatibile. Per i file vale il percorso di apertura corrente |

### Letture e aggregazioni

I [test di contratto](../../tests/engine_contract.rs) confrontano le righe con un modello indipendente costruito dagli input. Coprono anche un buffer attivo, più gruppi di colonne in ordine diverso dallo schema, cache fredda e calda, aggiornamenti ripetuti, riuso degli ID, filtri con nulli, riaperture e file mancanti o illeggibili.

- Gli intervalli aperti usano la geometria della cella. Un aggiornamento da 10 a 15 nella stessa cella resta visibile a `>= 14`. Per celle con modifiche pendenti il lettore conserva tutti i gruppi di righe Parquet e legge le colonne necessarie.
- `OR` viene valutato con maschere Arrow sulla stessa scansione. La funzione pubblica `normalize()` conserva l'espansione esplicita per chi la invoca. L'esecutore evita di usarla. Un test con 30 coppie di alternative verifica somma e media senza enumerare oltre un miliardo di combinazioni.
- `limit` si applica prima dell'aggregazione. `count` conta le righe. Le altre funzioni ignorano i valori nulli. Per `10, NULL, 20` si ottengono somma 30 e media 15 nel buffer e su disco.
- `sum`, `min` e `max` hanno un risultato intero e segnalano tipi incompatibili o risultati fuori dall'intervallo di `i64`. `avg` accetta anche dati in virgola mobile. In assenza di valori validi, somma e media conservano lo zero dell'API esistente, gli estremi di `QueryBuilder` restituiscono `None`. Per distinguere gli estremi validi da un risultato vuoto su `DirectExecutor`, usare `min_opt` e `max_opt`.

## Quanto cambia il costo delle correzioni

Le [patch](../../src/write/patch_apply.rs) vengono raggruppate per ID e applicate in un passaggio sulla base, conservando l'ordine delle righe superstiti. La compattazione verifica i riferimenti in tutti i gruppi e riscrive solo quelli con righe interessate. Il lettore usa Rayon sulle celle e può proiettare colonne anche con modifiche pendenti.

Misure in millisecondi sul [motore Parquet](../../examples/htap/persistent.rs). Ogni coppia riporta **prima → dopo**. I dati grezzi sono nel [CSV](confronto-motore.csv).

| Geometria | SUM con 64 correzioni, p50 | SUM dopo compattazione, p50 | Lettura puntuale, p95 | Aggiornamento, p95 | SUM durante scritture, p95 | Compattazione |
|---|---:|---:|---:|---:|---:|---:|
| Fissa, 18 celle | 70,86 → 4,03 | 4,05 → 2,60 | 29,51 → 2,80 | 11,74 → 10,45 | 70,16 → 12,48 | 309,19 → 126,38 |
| Adattiva, 36 celle | 50,89 → 4,21 | 4,86 → 3,05 | 6,49 → 1,26 | 13,08 → 11,33 | 58,63 → 12,12 | 394,39 → 224,93 |
| Fissa, 72 celle | 54,09 → 5,37 | 6,83 → 4,20 | 6,35 → 1,19 | 13,06 → 11,11 | 64,64 → 11,62 | 733,82 → 212,38 |

Sull'adattiva la somma con correzioni impiega circa l'8,3% del tempo iniziale. La fissa con 18 celle resta la più rapida per questa somma (4,03 ms). Sulla lettura puntuale subito dopo una scrittura, il p95 dell'adattiva è 1,26 ms, contro 2,80 ms della fissa grande e 1,19 ms della fissa fine. Terrei la griglia adattiva come opzione da misurare quando la distribuzione varia. Per 48 correzioni su 64 il generatore sceglie una misura del ciclo più recente. Per le altre 16 può scegliere da tutta la traccia.

Nelle quattro esecuzioni il programma verifica anche la lettura immediata dopo ogni modifica, le righe alla riapertura con il registro attivo e dopo averlo compattato, e la ricerca del nuovo massimo. Le 180 righe del CSV coprono 4.608 aggiornamenti. Tutti i contatori di somme invalide sono a zero.

**Metodo.** macOS ARM64, Rust 1.96.1, release, due thread Rayon. Due compilazioni separate dalla copia locale di partenza e da quella corretta. La prima include la correzione ai filtri Parquet già presente prima degli interventi. Stesso [programma](../../examples/htap_bench.rs), stesse 174.720 misure dei quattro cicli UCI, stesso seme e 64 aggiornamenti. L'ordine delle quattro esecuzioni è prima, dopo, dopo, prima. Ogni esecuzione ruota le geometrie su tre giri, alternando la presenza del lettore concorrente.

La tabella usa la mediana dei sei percentili per versione e geometria. Le somme a scrittore fermo usano 12 letture per giro, dopo riapertura, verifica di tutte le righe e riscaldamento. Lettura puntuale e aggiornamento si riferiscono alla modalità `writer_only`, che rilegge subito ogni modifica. Il p95 delle somme concorrenti viene dalla modalità `mixed`. La compattazione riporta la mediana di 12 tempi. La cache del sistema operativo è libera. I risultati misurano l'insieme degli interventi. Non isolano l'effetto di una singola ottimizzazione e non comprendono un confronto con DuckDB.

### Spazio fisico

La [prova su 8.192 righe](prove.rs#L773) verifica i valori dopo riapertura. Il budget dei Bloom filter ora dipende dal numero massimo di righe nel gruppo Parquet. Il lettore continua a usare le coordinate e le statistiche. Le dimensioni in byte escludono catalogo e WAL. Sulla traccia UCI, i 36 file attivi dell'adattiva occupano 2.839.394 byte dopo gli interventi, contro i 40.389.642 iniziali.

| Configurazione | Parquet attivi prima | Parquet attivi dopo | Di cui Bloom dopo | Parquet presenti prima del GC, dopo le modifiche |
|---|---:|---:|---:|---:|
| Fissa 8.192 | 1.188.438 | 148.046 | 8.209 | 148.046 |
| Fissa 512 | 16.922.330 | 153.146 | 8.448 | 153.146 |
| Adattiva 8.192 → 512 | 16.922.330 | 153.146 | 8.448 | 743.143 |

A parità di 16 file attivi, la fissa fine e l'adattiva hanno lo stesso ingombro finale. Prima della pulizia l'adattiva conserva anche 15 file precedenti. Il costo delle riscritture resta rilevante.

## Compatibilità e limiti operativi

**Conservare una copia dell'intera directory a database chiuso prima del primo avvio.** La nuova versione legge anche il vecchio WAL e lo riscrive al checkpoint. Un vecchio eseguibile può interpretare il nuovo formato come una coda incompleta e scartare modifiche. Per tornare indietro usare la copia precedente.

Ho verificato anche un archivio creato con il codice precedente, con due gruppi, una modifica, una cancellazione e un inserimento nel buffer. Dopo lo spostamento della directory il nuovo motore ha recuperato `(1, 13)` e `(3, 33)`. Una nuova modifica a `NULL` è sopravvissuta a compattazione, GC e riapertura. La correzione non ricostruisce dati già persi in passato.

Le garanzie provate riguardano chiamate singole attraverso `ChunkDb`, su un nodo e una tabella. Una nuova vista può attendere lo scrittore durante l'I/O. Un lettore già aperto può proseguire e trattiene i file necessari fino al rilascio. Non esiste uno storico riapribile dopo la chiusura dell'esecutore. Le API interne di scrittura diretta del registro possono aggirare le validazioni.

Restano da verificare blackout, errori del dispositivo e limiti di memoria, di spazio e di latenza sul dispositivo reale. Eviterei per ora di usare il prototipo come unica copia di dati industriali. Il passo successivo è provare una diagnosi di allarme reale e confrontare fissa e adattiva sullo stesso carico, includendo il costo dei lettori lunghi e dei file trattenuti.

## Riproduzione

Eseguire dalla radice con le dipendenze Cargo già disponibili. Per l'ultimo gruppo di comandi impostare `UCI` alla directory dei file di testo dell'impianto idraulico. Gli script storici usano copie temporanee indipendenti. La variante `--controllo-flush` si riferisce ai sorgenti precedenti.

```bash
export RAYON_NUM_THREADS=2
cargo test --locked --offline --all-targets
cargo test --locked --offline --release --all-targets
CARGO_NET_OFFLINE=true python3 docs/review-generale-2026-12-21/riproduci.py
python3 docs/review-generale-2026-12-21/controprove.py --ripeti 5
cargo run --locked --offline --release --example htap_atomic -- --strict
cargo run --locked --offline --release --example htap_counterexamples -- --strict

cargo run --locked --offline --release --example htap_bench -- "$UCI" --suite all --rounds 1 --writes 64 --ram-writes 8192 --strict
cargo run --locked --offline --release --example htap_bench -- "$UCI" --suite persistent --rounds 3 --writes 64 --strict
```

La verifica con `cargo clippy --locked --offline --lib --tests` termina senza errori e lascia 11 avvisi, fra cui il numero di parametri di alcuni costruttori.

Per replicare il confronto occorrono due copie con cartelle Cargo separate. Gli [esiti](esiti-correzioni.txt) identificano i sorgenti tramite SHA-256. Il riferimento locale è `0b63847` con la [correzione preesistente](../htap-filter-fix.patch) e gli esempi HTAP dello spazio di lavoro.
