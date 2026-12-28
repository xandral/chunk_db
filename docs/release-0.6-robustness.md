# Release 0.6 — Robustezza

Data: 2026-12-28. Nessuna nuova architettura: questa versione corregge ciò che
impediva di affidare dei dati veri alla libreria come archivio di misure.

## Cosa cambia per chi la usa

| Prima | Ora |
|---|---|
| Correggere o cancellare una riga riscriveva su Parquet tutto il buffer | La modifica è un record nel log, anche per le righe ancora nel buffer |
| Una query attendeva la fine della scrittura in corso | Le query non attendono mai: vedono la tabella prima o dopo una modifica |
| Leggendo la cartella Parquet da fuori alcune righe risultavano doppie | `manifest.json` elenca i file correnti di ogni tabella |
| Filtri e somme sulle colonne decimali davano errore | Filtri su `f64` e `f32`, `sum_f64`, `min_f64`, `max_f64` |
| Una correzione in sospeso faceva leggere per intero la sua cella | Si leggono solo i gruppi di righe che possono contenere la risposta |
| Gli interi occupavano più del necessario | La codifica di ogni colonna numerica è scelta in base alla dimensione |
| Un `create_table` interrotto non si poteva ripetere | Si può ripetere. Una cartella con altri file viene rifiutata |
| Una copia senza catalogo si apriva come database vuoto | L'apertura fallisce senza toccare nulla |
| Nessuna indicazione della versione del formato | Il file `FORMAT` fa rifiutare i database più recenti della libreria |
| La compattazione automatica richiedeva Tokio e teneva bloccata la cartella dopo la chiusura | Usa un proprio thread, che la chiusura del database ferma |
| Una correzione mai compattata faceva crescere il log senza limite | Il log viene riscritto quando raddoppia, a partire da 4 MiB |
| La cache in memoria non aveva un limite in byte | Al massimo 64 MiB |

## Modifiche all'API

- `Filter::gt`, `gte`, `lt`, `lte` e `between` accettano anche decimali. Un
  letterale intero oltre `i32` richiede ora il suffisso, per esempio
  `3_000_000_000_i64`.
- `sum`, `min` e `max` restano per gli interi. Sulle colonne decimali l'errore
  indica la variante `_f64`.
- `BatchInserter::new`, `DirectExecutor::new` e `CompactionHandle::new` non sono
  più pubblici: si ottengono da `ChunkDb`.
- `HashRegistry::new` riceve solo il numero di gruppi.
- La libreria non dipende più da Tokio. Le query restano `async` e funzionano
  con qualsiasi esecutore.
- Serve Rust 1.91 o successivo.

## Aggiornare un database

Il codice legge i database scritti dalle versioni precedenti. L'ho provato con
quelli della versione pubblicata finora e di quella intermedia, con correzioni
e righe ancora nel buffer. Prima di aprirli conviene fare una copia: una
versione precedente non deve più aprirli, perché può scartare le modifiche in
sospeso.

La versione pubblicata prima di questa (`0b63847`) perdeva correzioni confermate
dopo una compattazione seguita dalla chiusura del processo, in 5 prove su 5.

## Misure

Mediane del 28 dicembre 2026 su un portatile Mac: due thread, dati già in
memoria, ogni conferma sincronizzata sul disco, DuckDB 2.0.1 senza chiave
primaria. Un intervallo indica prove ripetute. «Prima» è il codice precedente a
questa versione (`5f2c6b0`), misurato lo stesso giorno.

| 25,2 milioni di righe | Prima | Ora | DuckDB |
|---|---:|---:|---:|
| Spazio | 377 MiB | 53 MiB | 144 MiB |
| 10 secondi, tutti i sensori | 1,6 ms | 0,8–1,0 ms | 0,6 ms |
| Lo stesso, con correzioni in sospeso | 28,9 ms | 1,1–1,2 ms | 0,6–0,7 ms |
| 1 ora, un sensore | 76 ms | 38–40 ms | 6,1 ms |
| Somma di tutto | 292 ms | 154–174 ms | 6,0–6,5 ms |
| Correggere una riga | 18,0 ms | 7,0 ms | 4,0 ms |
| Aggiungere 73 righe | 13,0 ms | 5,0 ms | 6,9 ms |
| Importazione | 17,6 s | 15–16 s | 3,3 s |

Il secondo carico registra misure e corregge le ultime arrivate mentre altri
leggono 40 volte al secondo. I tempi comprendono l'attesa in coda.

| 1 milione di righe, 30 secondi per prova | Prima | Ora | DuckDB |
|---|---:|---:|---:|
| Letture, p95 per prova | 67–74 ms | 13–19 ms | 12–16 ms |
| Letture oltre 50 ms | 10,6% | 0–0,3% | 0,1–0,5% |
| Correzione, mediana | 88 ms | 10–13 ms | 12–14 ms |

DuckDB resta più veloce nelle letture, soprattutto sui periodi lunghi. ChunkDB
occupa meno spazio su questi dati, che hanno pochi valori distinti per sensore:
altri possono comprimersi meno. Un milione di righe occupa 2,4 MiB, contro
circa 6,5 su DuckDB senza chiave primaria e 42 con la chiave.

La prima tabella si ripete con `examples/archive_scale.rs` e
`benchmarks/comparison/scale.py`, la seconda con
`benchmarks/comparison/live.py --mode immediate`. Per DuckDB va aggiunto
`fsync_mode=FULL`, che quel programma non imposta.

## Cosa non è stato provato

- Mancanza di corrente, dischi guasti, cartelle di rete.
- Archivi più grandi della memoria, oltre 25 milioni di righe, esecuzioni di
  giorni.
- Windows.

## Next

Cosa resta, in ordine di importanza:

1. **Una prova con misure vere.** Prima di altro lavoro sul motore serve
   qualcuno che abbia i dati e il bisogno di file aperti.
2. **Tre dipendenze da sostituire.** `bincode` 1 e `serde_yaml` non sono più
   mantenuti e `sled` prevede un cambio di formato. Cambierebbero i file del
   catalogo e del log, quindi vanno sostituiti insieme, in un solo passaggio a
   `FORMAT` 2: la nuova versione legge il formato 1, scrive il nuovo catalogo
   accanto al vecchio e solo alla fine aggiorna `FORMAT`. `serde_yaml` si può
   togliere prima, usando `serde_json` per le definizioni delle tabelle.
3. **Scritture durante il flush.** Le letture non attendono più, ma chi scrive
   attende ancora che il buffer sia su Parquet.
