# Verifica delle revisioni di ChunkDB · 21 dicembre 2026

**Il problema decisivo è la conservazione dei dati confermati.** Ho
riprodotto i 20 fallimenti della [revisione generale](../review-generale-2026-12-21.md)
e verificato quattro casi aggiuntivi. Una singola correzione al catalogo
risolve i casi di riavvio provati. Restano difetti indipendenti nella cache
e nel trattamento dei file mancanti.

## Quattro controprove sul motore persistente

Ogni numero indica quante volte il risultato atteso è stato violato su
cinque tentativi. La seconda variante aggiunge una sola sincronizzazione
del catalogo prima di rimuovere le modifiche dal WAL, nella copia temporanea.
[Misure per giro](controprove.csv) · [Codice delle prove](controprove.rs)

| Sequenza | Motore attuale | Copia con sincronizzazione |
|---|---:|---:|
| Un aggiornamento o una cancellazione, compattazione, uscita immediata, controllo originale | 5/5 per operazione | 0/5 |
| Trasferimento confermato su due celle, compattazione, uscita immediata | 5/5 | 0/5 |
| Compattazione, pulizia immediata dei vecchi file, uscita immediata | 5/5 | 0/5 |
| Lettura completa dopo una scrittura osservata in corso da un altro lettore | 5/5 | 5/5 |
| Inserimento con file attivo temporaneamente indisponibile | 5/5 | 5/5 |

Sono casi mirati su archivi temporanei, con un solo scrittore. L'uscita
immediata avviene con `process::exit` dopo il successo delle operazioni,
senza eseguire i distruttori. La prova non simula una perdita di alimentazione.
Le percentuali non stimano la frequenza dei difetti su un impianto.

### 1. Metà di una scrittura già confermata

[Due saldi a zero](controprove.rs#L123) diventano insieme `(+1, −1)`.
Dopo la conferma di `update_rows` e di `compact`, l'uscita immediata
lascia una sola modifica alla riapertura. Il WAL ha zero byte. Nei controlli
con uscita prima di compattare o chiusura ordinata dopo la compattazione,
entrambe le righe conservano i valori corretti.

La [compattazione](../../src/write/compaction.rs#L104) pubblica le versioni
una alla volta. L'[allocazione della transazione](../../src/catalog/version_catalog.rs#L84)
successiva sincronizza anche gli aggiornamenti di catalogo precedenti.
Questo spiega perché può sopravvivere la prima delle due celle riscritte.
L'ordine delle celle può cambiare. Il caso è distinto dall'interruzione
**durante** la scrittura documentata il 20 dicembre.

### 2. La pulizia può rendere il dato illeggibile

Dopo la compattazione ho eseguito [la pulizia con età minima zero](controprove.rs#L27)
a scrittore fermo, senza lettori aperti. Il file della versione 3 è presente.
Alla riapertura il catalogo indica la versione 1, già eliminata.
L'apertura riesce e la query fallisce con `NotFound`. La chiusura ordinata
restituisce 35. Il [GC](../../src/api/database.rs#L377) deve conservare i
file necessari sia al recupero sia ai lettori attivi.

### 3. Una lettura concorrente può alterare la lettura successiva

[La prova](controprove.rs#L68) prepara 64 righe con modifiche pendenti
e cache fredda. Durante un secondo aggiornamento una scansione completa
legge una parte dei nuovi valori. Dopo il ritorno dello scrittore, una
**nuova query** su tutte le colonne legge ancora valori vecchi. Una query
esplicita su `id, v` e la riapertura restituiscono tutte le righe attese.
Nel motore originale le righe vecchie dopo la conferma sono state 1, 3,
9, 8 e 9 su 64 nei cinque giri. Omettendo la lettura concorrente il difetto
non si è presentato.

L'[esecutore](../../src/query/direct_executor.rs#L345) riutilizza le celle
complete con lo stesso identificativo di transazione. La scrittura assegna
l'identificativo [prima di registrare tutte le celle](../../src/write/batch_insert.rs#L320).
La scansione può così salvare un risultato parziale sotto l'identificativo
finale. La precedente sonda verificava dopo la scrittura una somma con
proiezione, che esclude questa cache. Il problema è distinto dal filtro
Parquet corretto il 20 dicembre.

### 4. File mancante anche in inserimento

La [prova artificiale](controprove.rs#L5) sposta temporaneamente l'unico
file attivo con la riga `(1, 10)`. L'inserimento di `(2, 20)` nella stessa
cella ritorna successo. Dopo il ripristino del file e la riapertura resta
solo la seconda riga. Il [ramo di inserimento](../../src/write/batch_insert.rs#L241)
tratta il file mancante come base vuota. La protezione deve coprire anche
il percorso di [suddivisione per righe](../../src/write/batch_insert.rs#L1094),
dove ho trovato un salto analogo per ispezione del codice.

## Lettura critica dei tre rapporti

| Documento | Che cosa confermo | Dove restringerei la conclusione |
|---|---|---|
| [18 dicembre](../htap.md) | Nel prototipo diretto con WAL, 32 trasferimenti per geometria hanno conservato la somma. | Le 5.645 somme sull'adattiva includono 32 scansioni che attraversano il completamento di una scrittura. Il numero di somme dipende anche dalla durata dello scrittore. La riapertura era ordinata. |
| [20 dicembre](../htap-review.md) | I quattro controlli della patch sui gruppi Parquet e la ricerca del nuovo massimo passano. Il confronto con la griglia fissa raggruppata è il controllo più utile sulla geometria. | La patch lascia aperti lo scarto anticipato di celle per statistiche obsolete e il caso concorrente della cache. L'allarme è simulato. La demo conserva quanto era visibile alla cattura. |
| [21 dicembre](../review-generale-2026-12-21.md) | Riprodotti gli stessi 20 fallimenti su 25, compresa la regressione dopo compattazione. Le 126 prove ordinarie passano. | Due delle cinque prove riuscite misurano il comportamento. I 20 fallimenti includono contratti da definire, input invalidi e guasti simulati. La mia integrazione attribuiva alla griglia diretta una misura del motore Parquet e suggeriva troppo presto di adottare la griglia fissa. Ho corretto entrambi i punti. |

I documenti precedenti alla revisione, inclusa la [review della 0.2](../review-0.2-code-review.md),
riguardano operazioni specifiche. La protezione dell'instradamento durante
uno split non garantisce che una scrittura su più celle diventi visibile
tutta insieme. Le affermazioni sulla sopravvivenza dopo un arresto nelle
note [0.3](../release-0.3-patch-wal.md) e [0.4](../release-0.4-hot-buffer-gc.md)
vanno limitate alla luce delle controprove.

### Riscontri sui dati conservati

- **Storico.** Ho accoppiato le richieste per seme, giro e intervallo nel
  CSV del 18 dicembre, modalità `reads`, tutti i canali. La griglia per tempo
  batte DuckDB nativo in 150/180 finestre da 10 s (78/90 e 72/90 per seme).
  Il p95 resta peggiore, 1,584 contro 0,863 ms. A 60 s vince in 3/36.
  Sono [letture di file chiusi](../telemetry-history.md), con cache non controllata.
- **Griglia diretta in RAM.** I 142 blocchi contro 282 corrispondono a
  1.643.904 contro 1.655.656 byte di heap iniziale, appena lo 0,71% in meno.
  Nelle tre serie del 20 dicembre, con arrivi regolari, la mediana dei p95
  per inserire un lotto è 19,9–20,0 µs con split e 11,9–12,4 µs sulla fissa
  raggruppata. Le letture di 10 s restano tra 14,6 e 15,1 µs per entrambe.
  Entrambe scelgono fra forma densa e sparsa. Resta aperto il valore di
  questa scelta a geometria fissa.
- **Correzioni su Parquet.** Le 64 correzioni coinvolgono 18 file su 36.
  Questi 18 file contengono 113.627 delle 174.720 righe, circa il 65%.
  Il conteggio dei file non quantifica i byte o il tempo risparmiabili.
  Nelle tre serie sperimentali, aggregare gli aggiornamenti per ID e leggere
  le sole colonne necessarie porta la somma da 49,47–50,45 ms a 7,00–7,16 ms.
  È la [variante sperimentale](../htap-review.md#dove-investire-se-lobiettivo-è-la-ricerca-sul-motore)
  a scrittore fermo con sole correzioni complete, su una tabella con un gruppo di colonne.

## Che cosa fare prima di cambiare il formato

1. **Proteggere il dato confermato.** Una versione deve essere recuperabile
   prima di ritirare il registro e rimuovere i file precedenti. Un file
   attivo assente deve interrompere l'operazione senza sostituire la base.
   Verificare anche più gruppi di colonne e interruzioni tra i passaggi.
2. **Pubblicare un lotto intero.** Validare schema, unicità e destinazione
   prima di scrivere. Un lettore deve poter osservare solo una versione
   completa, anche con cache fredda o calda. Dopo la conferma ogni lettore
   nuovo deve trovare tutte le modifiche. Un lettore già aperto deve poter
   mantenere i file e le correzioni della propria versione.
3. **Confrontare righe e aggregazioni.** Usare valori e molteplicità attesi
   dall'input, includendo nulli e valori estremi. Precisare la politica su
   ID assenti, riuso, duplicati e `limit` prima di trasformare quelle prove
   in requisiti dell'API. Rifiutare con un errore chiaro le richieste non supportate.

Per il primo caso industriale terrei DuckDB come riferimento e verificherei
su un allarme reale se distinguere i dati della decisione dai dati successivi
cambia la diagnosi. Prima di investire in un nuovo formato servono requisiti
misurabili che il riferimento fatica a rispettare. Per la ricerca sul motore
darei priorità al costo delle correzioni su una base immutabile.

## Metodo e riproduzione

Ho verificato le 15 impronte riportate in [esiti.txt](esiti.txt) sullo stato
locale di `0b63847` con la patch ai filtri. Ho eseguito le prove in una copia
isolata su macOS ARM64, Rust 1.96.1, release, due thread Rayon. Per i 126 test
ordinari ho reindirizzato i percorsi temporanei fissi di `integration_test.rs`
nella copia. I risultati prestazionali sopra sono ricalcoli dei CSV locali in
`benchmarks/results/`, esclusi da Git.

Ho anche rieseguito i tre esempi con `--strict`. La sonda UCI sul nuovo massimo
passa. In `htap_atomic` ho osservato 7 somme parziali su 8. In
`htap_counterexamples` ho recuperato 12 modifiche e totale −4 su 16 saldi.
Il [controllo di interruzione](../../examples/htap_counterexamples.rs#L138)
segnala anche il caso inconcludente in cui non osserva stati intermedi.
Analogamente [la sonda concorrente](../../examples/htap_atomic.rs#L112)
richiede almeno una lettura in corsa. Per verificare una futura correzione
servono punti di arresto deterministici attorno alla pubblicazione.
Il solo codice di uscita di queste sonde non distingue tutti gli esiti.

La [demo](../../examples/htap/alarm.py) rieseguita su DuckDB 2.0.1 ha
conservato 7.279 misure alla cattura, 7.280 nella vista aggiornata,
8 correzioni e un arrivo tardivo. Non comprende una regola d'allarme reale.

Le [25 prove originali](prove.rs) si eseguono con il primo comando.
Gli altri due comandi eseguono le [quattro controprove](controprove.rs)
più la prova originale di uscita. Ciascuno usa una copia temporanea.
Il [programma delle controprove](controprove.py) usa directory di compilazione
indipendenti. Ho escluso una verifica preliminare con una cartella Cargo
condivisa che dava esiti ambigui dopo il cambio di variante. Il CSV riporta
solo le due serie finali ricompilate da zero. Servono le
dipendenze Cargo già disponibili localmente. Eseguire i comandi separatamente.

```bash
CARGO_NET_OFFLINE=true python3 docs/review-generale-2026-12-21/riproduci.py
python3 docs/review-generale-2026-12-21/controprove.py --ripeti 5
python3 docs/review-generale-2026-12-21/controprove.py --ripeti 5 --controllo-flush
```

Sul codice esaminato tutti e tre restituiscono 101 per asserzioni fallite.
Il controllo con sincronizzazione comprende anche la cache e il file mancante.
Il numero di righe vecchie dipende dall'ordine delle operazioni. Una corsa
in cui la lettura parte troppo tardi può non mostrare il difetto.
