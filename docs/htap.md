# HTAP con una griglia a coordinate dirette

Prova del 18 dicembre 2026 su macOS ARM64, Rust 1.96.1 in release e DuckDB 2.0.1.

> **Aggiornamento del 21 dicembre.** I dati sotto descrivono il codice del
> 18 dicembre. La [patch sui gruppi Parquet](htap-review.md#correzione-dei-filtri-applicata)
> ha risolto il caso del nuovo massimo. Le [controprove successive](review-generale-2026-12-21/verifica.md)
> documentano altri difetti di lettura e recupero e rivedono la scelta della griglia.

**Decisione**. Terrei la griglia diretta per i dati recenti dei sensori. Il
primo problema da risolvere è rendere visibili tutte le modifiche di una
scrittura in un solo passaggio e mantenere stabile la vista dei lettori.
Il vantaggio di velocità della suddivisione adattiva resta da dimostrare.

## Che cosa vede una query durante un aggiornamento

La [prova di isolamento](../examples/htap_atomic.rs) impone un vincolo facile
da verificare. Una chiamata a `update_rows` aumenta 63 saldi di un'unità e
sottrae 63 all'ultimo. La somma prima e dopo vale sempre zero. Qualunque
sottoinsieme proprio e non vuoto delle modifiche produce un risultato errato.

- **Scrittura parzialmente visibile**. Su 64 celle distinte, 24 letture su
  24 hanno restituito somme impossibili, fra cui −9 e +50. Sono tre esecuzioni
  con quattro trasferimenti per ciascuna delle due griglie, fissa e adattiva.
  Il lettore parte dopo aver visto la prima modifica nel registro. È una prova
  mirata a riprodurre il difetto, senza valore di stima della frequenza in uso
  normale. A fine scrittura e alla riapertura il totale era esatto.
- **Vista precedente alla compattazione**. Lo stesso esecutore, creato quando
  il primo saldo valeva 0, legge 0 dopo i quattro trasferimenti e 4 dopo
  `compact`. Il cambiamento si è ripetuto in tutti e sei i casi. Un lettore
  che richiede uno snapshot stabile deve continuare a vedere 0.
- **Filtro sul nuovo valore**. Con una correzione superiore al massimo
  originale di Parquet, `WHERE v = nuovo_valore` trova zero righe. Dopo
  `compact` ne trova una, come previsto. Il [test](../examples/htap/persistent.rs)
  si ripete da solo con `--suite predicate --strict`.

Il [catalogo](../src/catalog/version_catalog.rs) espone l'identificativo
della transazione quando lo assegna. La [scrittura](../src/write/batch_insert.rs)
registra poi separatamente le modifiche per cella. In lettura,
[l'esecutore](../src/query/direct_executor.rs) filtra le modifiche in base a
quell'identificativo e usa ancora le statistiche dei gruppi Parquet prima di
applicarle. Conviene pubblicare il lotto una sola volta, mantenere la versione
dei file necessaria a ogni lettore e scartare gruppi solo quando le statistiche
restano valide dopo le correzioni.

## Dati e carico

Il [benchmark](../examples/htap_bench.rs) usa 174.720 misure di 17 sensori
da [Condition Monitoring of Hydraulic Systems](https://doi.org/10.24432/C5CW21)
di N. Helwig, E. Pignanelli e A. Schütze, UCI, [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/).
Il [caricatore](../examples/telemetry_replay/hydraulic.rs) conserva le frequenze
originali e scala i valori in milionesimi. Si concatenano i cicli 0, 552,
1104 e 1656. Le correzioni sono simulate con seme 42. Tre su quattro scelgono
una misura dell'ultimo ciclo, una su quattro può toccare l'intera base.

Uno scrittore incrementa di un'unità il valore di una misura, poi lo rilegge
per chiave. Un altro thread ripete `SUM(v)` su tutta la tabella. La somma
serve a verificare la coerenza di valori in unità fisiche diverse. Deve
corrispondere a uno stato possibile fra l'inizio e la fine della query.
Questo controllo da solo può perdere errori che si compensano. Per questo
la prova sui 64 saldi è separata.

## Tempi con scritture e analisi simultanee

Mediane dei p50 di tre ripetizioni, in **millisecondi**. L'ultima colonna
è il tempo mediano dello scrittore per tutte le 64 correzioni e le 64
riletture. La preparazione, la riapertura e la compattazione sono escluse.

| Sistema | Aggiornamento | Rilettura | Somma | Scrittore |
|---|---:|---:|---:|---:|
| ChunkDB, fissa larga | 9,737 | 2,620 | 27,596 | 813,556 |
| ChunkDB, adattiva | 9,742 | 2,266 | 29,708 | 814,803 |
| ChunkDB, fissa fine | 10,366 | 2,307 | 34,396 | 845,611 |
| DuckDB persistente | 0,352 | 0,244 | 0,292 | 42,822 |
| Prototipo in RAM con WAL, fissa raggruppata | 3,985 | < 0,001 | 0,023 | 248,292 |
| Prototipo in RAM con WAL, adattiva | 3,975 | < 0,001 | 0,023 | 248,235 |

Per [ChunkDB](../examples/htap/persistent.rs) il rettangolo iniziale copre
8 sensori e 4.096 intervalli di tempo oppure 1.024 nella griglia fine.
La versione adattiva parte dalla prima e divide le celle oltre 8.192 righe.
Si ottengono rispettivamente 18, 72 e 36 celle. Tutte le riletture puntuali
e le verifiche di ogni riga dopo riapertura, con e senza compattazione,
sono riuscite nelle 18 prove. Nessuna somma fuori dai limiti durante le
correzioni singole.

**Lo stato delle correzioni pesa più della forma dei blocchi.** Con lo
scrittore fermo e gli stessi valori logici, la somma sulla griglia adattiva
richiede **51,13 ms con 64 correzioni pendenti e 4,82 ms dopo la compattazione**.
Ciascuna fase comprende una riapertura, il controllo dei dati, una somma
di riscaldamento e 12 somme cronometrate. Con modifiche pendenti l'adattiva
è la più veloce delle tre, contro 69,70 ms della fissa larga e 54,41 ms
della fine. Dopo la compattazione la fissa larga impiega 3,99 ms e la fine
6,96 ms. Il lettore con correzioni carica anche colonne aggiuntive e
[riapplica gli aggiornamenti](../src/write/patch_apply.rs). Queste misure
comprendono l'intero percorso di lettura.

Il [controllo DuckDB](../benchmarks/htap_duckdb.py) usa una tabella persistente
con chiave primaria e SQL in autocommit. L'input esportato è identico.
I tempi comprendono le chiamate Python. ChunkDB riceve righe Arrow già
preparate e scrive l'intera riga. DuckDB aggiorna la sola misura. Il pool Rayon e DuckDB sono
configurati con due thread ciascuno. Le differenze di API,
riscaldamento e persistenza limitano il confronto a questo carico.

## Che cosa guadagna la griglia diretta

Il [prototipo](../examples/htap/direct.rs) calcola il rettangolo da sensore
e tempo. I blocchi sparsi contengono posizioni ordinate e valori.
Un blocco da 8 × 256 passa ad array con bitmap a 1.664 posizioni occupate.
La griglia adattiva parte da blocchi 8 × 1.024 e li divide in quattro oltre
2.048 posizioni. Il controllo fisso raggruppato usa la stessa directory
con tutti i blocchi già divisi. Entrambe le varianti scelgono fra forma
densa e sparsa. Il confronto isola il valore di cambiare **le dimensioni**.

Con 8.192 correzioni in RAM e nove ripetizioni, lo scrittore in modalità
mista impiega 61,63 ms sulla griglia fissa a un livello, 20,79 ms sulla
fissa raggruppata e 25,68 ms sull'adattiva. Il controllo raggruppato
copia meno riferimenti rispetto alla versione a un livello. L'adattiva
riduce i blocchi occupati da 282 a 142, con 93 blocchi densi in entrambi
i casi. Il numero di blocchi da solo non misura i byte risparmiati.
Nella replica più breve di tre prove i tempi delle ultime due varianti si
invertono, con 32,49 ms per la fissa raggruppata e 30,48 ms per l'adattiva.

Il [prototipo con WAL](../examples/htap/logged.rs) sincronizza un record per
l'intera operazione e pubblica con un unico scambio la nuova directory
immutabile. I lettori possono trattenere la precedente. Su ciascuna
geometria sono stati eseguiti altri 32 trasferimenti, ognuno tra 64
rettangoli distinti, con la stessa regola dei saldi. Tutte le 5.645 somme
sull'adattiva e le 4.853 sulla fissa erano corrette. Per ciascuna variante,
32 scansioni hanno attraversato la fine di una scrittura.
Tutti i valori e le posizioni assenti sono stati verificati dopo la
riapertura. Il prototipo conserva l'intera base in RAM e ricostruisce
tutto dal registro. Mancano il consolidamento in Parquet, un limite alla
crescita del registro e prove con più scrittori o interruzioni improvvise.

Durante la [prova di inserimento continuo](../examples/htap/live.rs) sono
stati caricati 342 lotti fino a 512 misure. ChunkDB scarica il buffer ogni
64 lotti. In tre ripetizioni dedicate, la griglia persistente adattiva è
cresciuta da 3 a 36 celle con 18 suddivisioni per prova. Tutte le 2.889
somme erano compatibili con un prefisso di lotti completi. Anche le 2.201
somme della griglia diretta adattiva in RAM hanno superato il controllo.

## Riproduzione

Preparare i file UCI seguendo [le istruzioni per la telemetria](telemetry-replay.md#riproduzione)
fino all'estrazione in `$d/uci`. Usare un ambiente Python con DuckDB 2.0.1.

```bash
export RAYON_NUM_THREADS=2
cargo test --locked
cargo test --locked --example htap_bench --example htap_atomic --example telemetry_replay --example hybrid_grid
cargo build --locked --release --example htap_bench --example htap_atomic
bin=target/release/examples/htap_bench
"$bin" "$d/uci" --rounds 3 --writes 64 --ram-writes 8192 --export "$d/input" > "$d/all.csv" 2> "$d/all.log"
"$bin" "$d/uci" --suite ram --rounds 9 --ram-writes 8192 > "$d/ram.csv" 2> "$d/ram.log"
python3 benchmarks/htap_duckdb.py "$d/input" --rounds 3 > "$d/duck.csv"
for i in 1 2 3; do
    "$bin" "$d/uci" --suite live 2> "$d/live-$i.log"
    target/release/examples/htap_atomic > "$d/atomic-$i.txt"
done
```

Per controllare i difetti separatamente, eseguire ciascun comando seguente.
Entrambi hanno restituito codice 1 sul motore in prova. Senza `--strict`
le sonde stampano le anomalie e lasciano completare la raccolta dei tempi.

```bash
target/release/examples/htap_atomic --strict
"$bin" "$d/uci" --suite predicate --strict
```

I risultati locali in `benchmarks/results/htap_20261218/` sono esclusi da
Git. I CSV riportano i percentili in microsecondi e `writer_ms` in
millisecondi. Per la tabella si usano le righe `mixed` di `all.csv` e
`duck.csv`. Il numero di scansioni che attraversano il completamento di
una scrittura misura la sovrapposizione delle chiamate lato client.
