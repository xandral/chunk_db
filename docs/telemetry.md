# Chunk adattivi per la telemetria industriale

L'esperimento affronta una richiesta tipica di manutenzione. Dopo un allarme
vogliamo rileggere i campioni del motore coinvolto e confrontarli con quelli
degli altri motori nello stesso secondo. Il servizio accetta anche misure
arrivate in ritardo. Le query vedono insieme gli ultimi inserimenti e lo storico.

Il [programma Rust](../examples/telemetry.rs) funziona anche da solo sui file
Parquet. Il [servizio locale](../examples/telemetry/service.py) usa DuckDB per
la tabella persistente delle misure recenti, il catalogo e le query. L'esempio
è separato dal motore di ChunkDB in `src/`.

## Come vengono scelti i rettangoli

Gli assi sono **sensore × tempo**. Qui la densità indica il numero di campioni
in una finestra. Le colonne delle metriche restano insieme. Il programma
ricalcola i confini per ogni file e scrive un *row group* Parquet per rettangolo.

1. Ordina per sensore e tempo. Un sensore con almeno `--target-rows` campioni
   nel file ha finestre dedicate. Il valore predefinito è 65.536.
2. I sensori sotto soglia, adiacenti nell'ordine degli identificativi, condividono
   finestre ordinate per tempo.
3. Per ciascun insieme di `n` righe, genera `ceil(n / target)` finestre con
   quasi lo stesso numero di righe. Durante un picco le finestre coprono meno
   tempo. Un timestamp a cavallo di un taglio può apparire in due gruppi.

La regola dipende dal volume del singolo lotto. Se nessun sensore supera o
raggiunge la soglia, il risultato segue l'ordine temporale. Non c'è un modello
che apprende dalle query o dalla percentuale di valori nulli.

## Prova sui file

Dalla radice del progetto, con Rust e Python 3.13, esegui questi comandi.
Solo il benchmark e il servizio richiedono il pacchetto Python DuckDB.

```bash
cargo build --locked --release --example telemetry
bin=target/release/examples/telemetry
d=$(mktemp -d)
"$bin" generate "$d/time.parquet"
"$bin" optimize "$d/time.parquet" "$d/sorted.parquet" --layout sorted
"$bin" optimize "$d/time.parquet" "$d/adaptive.parquet"

python3.13 -m venv "$d/venv"
py="$d/venv/bin/python"
"$py" -m pip install duckdb==2.0.1
"$py" benchmarks/telemetry_duckdb.py "$d/time.parquet" "$d/sorted.parquet" "$d/adaptive.parquet" --native --runs 61
```

Per file propri, `optimize` richiede un identificativo UTF-8 non vuoto e un
tempo INT64 in millisecondi Unix, entrambi senza nulli. Si possono cambiare i
nomi con `--sensor-column` e `--time-column`. Le altre colonne seguono la
permutazione delle righe. La riscrittura può cambiare codifiche e metadati
del file. Nessun file esistente viene sovrascritto. L'ordinamento carica le
colonne in memoria e accetta da 1 a 2.000.000 di righe per file. La memoria
necessaria dipende anche dalla larghezza delle righe.

## Prova del servizio locale

Nella stessa shell, avvia il servizio. Usa `--seed` solo alla prima esecuzione
con un archivio vuoto. Il file iniziale viene riorganizzato e registrato nello
storico. Per ripartire basta riusare la stessa directory senza `--seed`.

```bash
"$py" examples/telemetry/service.py --dir "$d/archive" --seed "$d/time.parquet"
```

In un secondo terminale, aggiungi una misura tardiva durante il primo allarme.

```bash
url=http://127.0.0.1:8787
q="$url/measurements?sensor=motor-002&from_ms=1735689900000&to_ms=1735689900002"
curl -sS "$url/status"
curl -sS -H 'Content-Type: application/json' -d '[{"sensor":"motor-002","timestamp":1735689900001,"rpm":1365}]' "$url/measurements"
curl -sS "$q"
curl -sS -X POST "$url/flush"
curl -sS "$q"
```

Le due letture restituiscono le stesse tre misure, fra cui due con lo stesso
timestamp. La finestra include `from_ms` ed esclude `to_ms`. Il parametro
`limit` vale 1.000 di default, massimo 10.000. `truncated` segnala altri
risultati e `candidate_segments` conta i file selezionati dal catalogo.

- Il servizio accetta un array di 1–10.000 misure per richiesta, massimo
  1 MiB. Sono obbligatori `sensor` e `timestamp`. I campi facoltativi sono
  `temperature_c`, `vibration_mm_s`, `rpm` e `status`. Per `--seed` occorrono
  tutte e sei le colonne con i tipi della demo. Le metriche possono essere nulle.
- Ogni inserimento aggiunge righe, inclusi i duplicati. Ritentare una richiesta
  già confermata aggiunge nuovamente le misure. Mancano correzioni e cancellazioni.
- A 500.000 righe (`--flush-rows`) o su richiesta, il servizio scrive un file
  immutabile. Registra gli intervalli per sensore e file nella stessa transazione
  DuckDB che svuota la tabella recente. Se il flush automatico fallisce viene
  annullato anche il lotto in corso. I dati già confermati restano leggibili.
- Per il ripristino servono il catalogo DuckDB e i file in `segments/`.
  Un'interruzione può lasciare file orfani, ignorati in lettura. Non ci sono
  pulizia automatica, compattazione tra file o rotazione dello storico.
- È un prototipo locale su loopback, senza autenticazione. Serve una richiesta
  per volta e il flush blocca il servizio. Non è pronto per un impianto in produzione.

## Confronto riproducibile

La demo genera 12 cicli da dieci minuti, 100 motori e 1.797.240 righe.
Il primo motore campiona a 100 Hz, il secondo passa da 1 Hz a 1.000 Hz per
30 secondi a ciclo. Gli altri inviano un campione ogni 250 o 1.500 ms.

Il [benchmark](../benchmarks/telemetry_duckdb.py) verifica l'uguaglianza dei
dati con `EXCEPT ALL` in entrambe le direzioni e confronta i risultati di ogni
query, duplicati compresi. Misure locali su macOS ARM64, DuckDB 2.0.1, 8 thread,
5 esecuzioni di riscaldamento e 61 misurate, alternando l'ordine delle prove.
I tempi sono mediane in millisecondi e includono il recupero dei risultati in
Python. Escludono HTTP, inserimenti, riscrittura e flush.

| Lettura | Tempo | Sensore e tempo | Adattivo | DuckDB COPY | DuckDB nativo |
|---|---:|---:|---:|---:|---:|
| Allarme, 100 ms | 1,94 | 2,24 | 2,03 | 2,52 | 0,84 |
| Sensore frequente, 1 s | 2,09 | 2,42 | 2,13 | 2,58 | 0,91 |
| Sensore poco attivo, 20 s | 2,05 | 1,91 | 1,86 | 1,88 | 0,81 |
| Tutti i motori, 1 s | 2,24 | 4,02 | 2,44 | 4,15 | 1,59 |
| Aggregazione completa | 5,28 | 4,58 | 4,65 | 4,41 | 2,99 |
| Dimensione Parquet, MB decimali | 7,61 | 8,85 | 7,30 | 6,87 | — |

I primi tre file usano lo stesso writer Rust, Snappy e 28 gruppi con limite
65.536. La tabella DuckDB nativa è ordinata per sensore e tempo. La colonna
COPY misura il Parquet esportato da quella tabella con le impostazioni
predefinite di DuckDB, 15 gruppi. Le differenze rispetto a COPY includono
quelle del writer e della dimensione dei gruppi.

**Il risultato dipende dal tipo di query.** Per un secondo di tutti i motori,
i gruppi candidati mediani scendono da 15 con l'ordine per sensore a 3 con i
rettangoli. L'ordine cronologico ne seleziona 1. Sono stime dai minimi e
massimi dei gruppi, non misure dei byte letti. Con 8.192 righe per gruppo
la lettura adattiva impiega 6,49 ms, con 122.880 ne impiega 2,36. Per ripetere
queste prove, cambia `--target-rows` in tutti e tre i comandi Rust usando
nuovi nomi di file.

La scelta di 65.536 è un compromesso per la demo. Il vantaggio rispetto alla
sola ordinazione per sensore non dimostra un vantaggio generale rispetto a
DuckDB. Prima di adottare il layout servono tracce reali, letture a cache
fredda su più segmenti e misure dei tempi di risposta durante i flush.

Per ripetere i test dopo la compilazione release, esegui i comandi seguenti.
Il test HTTP usa una porta temporanea locale.

```bash
cargo test --locked
cargo test --locked --example telemetry
"$py" -m unittest discover -s examples/telemetry -v
```
