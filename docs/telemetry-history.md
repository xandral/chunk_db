# Rileggere i dati di un allarme

Il 18 dicembre 2026 abbiamo riletto i file della [griglia compatta](telemetry-replay.md)
su 4.586.400 misure reali. **Per finestre brevi l'accesso diretto è utile.**
Il vantaggio specifico dei rettangoli è meno chiaro. Un file indicizzato per
sensore è più rapido per una singola serie, uno ordinato per tempo è più
rapido per finestre brevi su tutti i canali. La griglia usa meno spazio di
entrambi i file binari e può servire le due richieste con una sola copia.

## Confronto con DuckDB

Tempi mediani in **millisecondi** con finestre variabili. La griglia usa
l'ordine temporale scelto nella prova di scrittura. Anche DuckDB legge
dati ordinati per tempo, sia nella tabella nativa sia nel Parquet ZSTD
con gruppi di 65.536 righe. Le colonne sono fisse per tutte le richieste.

| Finestra | Misure | Griglia | DuckDB nativo | DuckDB su Parquet |
|---|---:|---:|---:|---:|
| Un canale a 100 Hz, 1 s | 100 | 0,010 | 0,629 | 2,462 |
| Un canale a 100 Hz, 10 s | 1.000 | 0,410 | 0,633 | 2,637 |
| Un canale a 1 Hz, 10 s | 10 | 0,338 | 0,582 | 2,498 |
| Tutti i canali, 1 s | 728 | 0,182 | 0,577 | 2,168 |
| Tutti i canali, 10 s | 7.280 | 0,397 | 0,661 | 2,257 |
| Tutti i canali, 60 s | 43.680 | 1,787 | 0,931 | 3,045 |

I risultati dipendono dalla cache. Per tutti i canali su 10 s, il 95°
percentile è 1,584 ms per la griglia, 0,863 ms per DuckDB nativo e
2,761 ms su Parquet. Su un altro insieme di finestre, ripetendo subito
la stessa lettura e misurando la seconda, le mediane sono rispettivamente
0,040, 0,496 e 2,256 ms. Non è stato forzato lo svuotamento delle cache.
Il costo della lettura specializzata include ricerca, I/O e costruzione
delle righe. Quello di DuckDB comprende anche l'esecuzione di SQL preparato.

## Cosa aggiungono i rettangoli

Seconda prova con i soli lettori Rust nello stesso processo. Tempi mediani
in **microsecondi**. Le condizioni di cache sono diverse dalla prima prova.
I due file di controllo hanno un indice ogni 256 istanti e conservano
esplicitamente il tempo locale di ciascuna misura.

| Finestra | Griglia per tempo | Griglia per sensore | File per sensore | File per tempo |
|---|---:|---:|---:|---:|
| Un canale a 100 Hz, 1 s | 4,46 | 4,65 | 2,67 | 6,56 |
| Un canale a 100 Hz, 10 s | 14,33 | 14,92 | 6,15 | 15,92 |
| Un canale a 1 Hz, 10 s | 11,21 | 11,60 | 1,83 | 14,75 |
| Tutti i canali, 1 s | 10,58 | 9,71 | 22,92 | 7,44 |
| Tutti i canali, 10 s | 41,52 | 42,02 | 49,35 | 33,92 |
| Tutti i canali, 60 s | 278,19 | 271,12 | 246,96 | 269,67 |

Una griglia occupa **37,45 MiB** su disco e ricostruisce 40.328 byte
di offset in RAM all'apertura. I file per sensore e per tempo occupano
44,07 e 48,13 MiB inclusi gli indici. Parquet ZSTD occupa da 9,19 a
11,24 MiB. Il binario della griglia non comprime i valori. Tutti i
formati sono sperimentati separatamente, senza sommare le copie.

## Metodo e riproduzione

Dati [UCI, Condition Monitoring of Hydraulic Systems](https://doi.org/10.24432/C5CW21)
di Helwig, Pignanelli e Schütze, CC BY 4.0. Sono gli stessi 105 cicli
della [prova di acquisizione](telemetry-replay.md), 17 canali a frequenze
diverse. Gli allarmi sono simulati come finestre casuali interne a un ciclo.
Il tempo è l'ordinale del ciclo campionato × 6.000 più l'istante locale
in centesimi di secondo. Nessuna finestra collega due cicli.

Il [lettore Rust](../examples/telemetry_replay/history.rs) riapre i file
dopo aver rilasciato i dati originali. Il [benchmark](../benchmarks/telemetry_history.py)
confronta ogni risultato completo con una lettura indipendente dei file UCI,
inclusi valori, coordinate e molteplicità. I tempi escludono costruzione,
apertura, trasferimento a Python, ordinamento di verifica e confronto.
DuckDB 2.0.1 usa l'[API C](../benchmarks/telemetry_duck_native.py) a un thread,
con parametri e risultati materializzati di tre interi a 64 bit. Oltre alle
colonne riportate, i CSV contengono l'ordine per sensore e gruppi Parquet di
8.192 righe. Le richieste ruotano tra i lettori dopo nove giri di riscaldamento.

Le mediane aggregano i semi 42 e 73, 180 finestre per caso nella prima
prova e 176 nella seconda. Sul ciclo completo sono 36 in entrambe.
Per il controllo con ripetizione il seme è 123 con 36 finestre, 18 sul ciclo
completo. I file locali in `benchmarks/results/` sono
`telemetry_history_20261218.csv` (modalità `reads` e `repeat`) e
`telemetry_history_direct_20261218.csv`. La directory è esclusa da Git.

Con i dati estratti come in [Riproduzione](telemetry-replay.md#riproduzione)
e Python 3.13 con `duckdb==2.0.1`, dalla radice del progetto si eseguono
i comandi seguenti.

```bash
cargo test --locked --example telemetry_replay
cargo build --release --locked --example telemetry_replay
for seed in 42 73
do
  python3.13 benchmarks/telemetry_history.py "$d/uci" --seed "$seed" > "$d/reads-$seed.csv"
  python3.13 benchmarks/telemetry_history.py "$d/uci" --direct --runs 88 --seed "$seed" > "$d/direct-$seed.csv"
done
python3.13 benchmarks/telemetry_history.py "$d/uci" --repeat --runs 36 --seed 123 > "$d/repeat.csv"
```

La prova riguarda rettangoli fissi e un lettore specializzato. Mancano
scritture concorrenti, una misura a cache fredda controllata e la latenza
dell'applicazione completa. Il limite di 512 KiB della prova di acquisizione
non è applicato ai lettori.
