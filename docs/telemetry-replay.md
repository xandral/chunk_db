# Un archivio per i sensori di un impianto

Quando scatta un allarme, il manutentore vuole sapere che cosa misuravano i
sensori nei secondi precedenti. L'idea di ChunkDB è dividere le misure in
rettangoli **sensori × tempo**. Date le due coordinate si trova il blocco
con un calcolo, anche se mancano molte misure.

**Scelta consigliata per il prototipo**. Dentro ogni rettangolo conviene
partire dai valori presenti, ordinati per tempo. Una bitmap distingue un
campione mancante da uno zero. L'espansione temporanea dei rettangoli più
scritti ha un vantaggio evidente solo se il formato impone di raggruppare
le misure per sensore. La [prova di lettura dello storico](telemetry-history.md) confronta
le due disposizioni durante un allarme simulato.

## Prova del 17 dicembre 2026

Il [benchmark](../examples/telemetry_replay.rs) confronta due modi di
registrare gli stessi dati. La versione **compatta** mantiene sempre i soli
valori presenti. La versione **adattiva** può aprire al massimo due blocchi
in forma di array con una casella per ogni coordinata. Alla 64ª scrittura
su un blocco lo espande. Se necessario ricompatta quello che da più tempo
non riceve scritture. Il conteggio riparte da zero dopo la ricompattazione.
Le due soglie sono scelte sperimentali e la politica non conosce gli arrivi
futuri. La geometria resta fissa, 16 canali × 256 intervalli di 10 ms.

I tempi sono mediane su 16 esecuzioni per strategia, in millisecondi per
**4.586.400 misure**. Includono scritture, letture intercalate, conversioni,
chiusura dei blocchi, scrittura sul file temporaneo e una sincronizzazione
finale. Tempi più bassi sono migliori.

| Ordine interno | Arrivi | Compatta, ms | Adattiva, ms |
|---|---|---:|---:|
| Tempo | Regolari | **51,24** | 56,69 |
| Tempo | Ritardi e correzioni | **106,81** | 109,37 |
| Sensore | Regolari | 322,90 | **57,37** |
| Sensore | Ritardi e correzioni | 339,26 | **112,00** |

Con l'ordine temporale la versione adattiva impiega il 10,6% e il 2,4%
in più rispetto alla compatta. La compatta ha il minor tempo totale in
16 coppie su 16 in entrambi i casi. Nella replica più piccola, con 49 cicli
e 12 ripetizioni, la compatta vince 11 e 9 volte rispettivamente. Il
margine con i ritardi è limitato e sensibile alla variabilità del sistema.

Il massimo di heap richiesto è **417,75 KiB** per la compatta e **474,125 KiB**
per l'adattiva. Il test limita a due gli array aperti e scarta le esecuzioni
che superano 512 KiB. Conta un ciclo attivo per volta, inclusi directory,
indici, capacità dei vettori, formati coesistenti nelle conversioni e buffer
di uscita. Il limite riguarda la struttura in prova. Esclude tracce e risposte
precalcolate, stack, overhead dell'allocatore e cache del sistema operativo.

### Perché il primo risultato è cambiato

Con i valori in ordine temporale la maggior parte degli inserimenti avviene
in coda. La prima versione aggiornava i contatori di tutte le parole successive
della bitmap, incluse quelle ancora vuote. Ora entrambe le strategie
inizializzano i contatori necessari quando raggiungono una nuova porzione
del blocco. Le correzioni e gli inserimenti fuori ordine restano possibili.

Il controllo con `--plain` disabilita questa ottimizzazione in entrambe.
Su 105 cicli in ordine temporale, il tempo totale passa a 70,23 e 56,07 ms
rispettivamente per compatta e adattiva con arrivi regolari, a 125,25 e
108,15 ms con perturbazioni. Questa versione favoriva l'espansione.
Con l'ordine per sensore gli arrivi intercalati richiedono comunque molti
spostamenti nel vettore compatto, che l'array temporaneo evita.

### Dati e verifiche

Fonte delle misure reali, [Condition Monitoring of Hydraulic Systems](https://archive.ics.uci.edu/dataset/447/condition+monitoring+of+hydraulic+systems),
N. Helwig, E. Pignanelli e A. Schütze, UCI, [DOI](https://doi.org/10.24432/C5CW21),
[CC BY 4.0](https://creativecommons.org/licenses/by/4.0/). Sono stati usati
17 canali a 1, 10 e 100 Hz, selezionando un ciclo di 60 secondi ogni 21
a partire dal primo dei 2.205 disponibili. Ogni ciclo contiene 43.680 misure.

- Il [generatore della traccia](../examples/telemetry_replay/trace.rs)
  ricostruisce i tempi dalle frequenze di campionamento e scala i valori
  a interi in milionesimi, verificando la precisione.
- Gli arrivi sono ricostruiti. Nel secondo scenario 457.895 misure sono
  ritardate di 10 ms–10 s. Per 45.552 misure si scrive inizialmente un
  valore maggiorato di un'unità e lo si corregge dopo altri 10 ms–10 s.
  Il ciclo viene chiuso dopo tutte le correzioni. Non ci sono riscritture
  di cicli già chiusi.
- Dopo ogni gruppo di 256 scritture, anche parziale, si leggono fino a 100
  posizioni dello stesso canale fino all'istante dell'ultima misura scritta.
  Conteggio e somma vengono confrontati con un vettore indipendente, per
  17.955 interrogazioni con arrivi regolari e 18.165 con perturbazioni.
- A parità di ordine, entrambi producono gli stessi 39.271.680 byte. Dopo
  il cronometro ogni file viene riletto e confrontato byte per byte con
  l'archivio atteso dai dati originali. Il file usa bitmap e interi a 64 bit.
- macOS ARM64, Rust 1.96.1, release, un thread, un riscaldamento e poi
  ordine alternato. La lettura dei file di origine, la preparazione della
  traccia e la verifica finale sono escluse. Le 16 ripetizioni usano la
  stessa traccia. La prova non misura concorrenza, recupero dopo crash,
  prestazioni Parquet o transazioni HTAP.

## Riproduzione

Dalla radice del progetto, con i file di origine estratti in una directory
temporanea, si possono generare le tre serie di risultati.

```bash
set -e
d=$(mktemp -d)
curl -fLSs 'https://archive.ics.uci.edu/static/public/447/condition+monitoring+of+hydraulic+systems.zip' -o "$d/uci.zip"
echo "24128aad2ee45eea7e6b63ebbd9992cdf25d0483a2cebefbfc13bc69079af1f2  $d/uci.zip" | shasum -a 256 -c -
unzip -q "$d/uci.zip" -d "$d/uci"
cargo test --locked --example telemetry_replay --example hybrid_grid
cargo build --locked --release --example telemetry_replay
bin=target/release/examples/telemetry_replay
"$bin" "$d/uci" --rounds 16 --stride 21 > "$d/test105.csv"
"$bin" "$d/uci" --rounds 16 --stride 21 --plain > "$d/without105.csv"
"$bin" "$d/uci" --rounds 12 --stride 45 > "$d/check49.csv"
echo "$d"
```

I CSV locali sono in `benchmarks/results/`, esclusa da Git, con nomi
`telemetry_replay_105_20261217.csv`, `telemetry_replay_plain_105_20261217.csv`
e `telemetry_replay_49_20261217.csv`. Le tabelle usano la mediana di
`total_ms` per arrivi, ordine e strategia. La colonna `mixed_ms` isola
inserimenti, letture e conversioni durante il ciclo prima della chiusura.
