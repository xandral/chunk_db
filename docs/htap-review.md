# ChunkDB e HTAP. Quale problema vale la pena risolvere

Revisione del 20 dicembre 2026 di [htap.md](htap.md), del [design](design.md)
e delle prove di telemetria. Ho assunto che la priorità sia ottenere qualcosa
che un utilizzatore possa provare su un impianto. In fondo propongo anche
un percorso per chi vuole fare ricerca sul motore.

> **Aggiornamento del 21 dicembre.** La [verifica delle revisioni](review-generale-2026-12-21/verifica.md)
> estende la prova di interruzione a scritture già confermate e identifica
> un caso di cache incoerente dopo una lettura concorrente. I due casi
> di filtro e cache risolti sotto riguardano il filtraggio dei gruppi Parquet.

## Decisione

**Metterei in pausa l'integrazione HTAP e le nuove regole di split.**
Terrei il motore come banco di prova. Per sbloccare il progetto separerei
tre decisioni. Quale garanzia deve avere il lettore? Quale richiesta è
importante per l'utente? Quale struttura la soddisfa al costo minore?
Un aggiornamento atomico serve con qualsiasi layout. La somma dell'intera
tabella dice poco sull'utilità dei rettangoli per chi indaga un allarme.

Dedicherei il prossimo ciclo a un registratore di allarmi locale che
risponda a due domande.

1. Quali campioni aveva a disposizione il sistema quando è scattato l'allarme?
2. Che cosa sappiamo oggi di quegli stessi dieci secondi, dopo ritardi e correzioni?

La differenza potrebbe aiutare a spiegare un allarme. Se basta conservare i campioni
di alcuni eventi, si può risolvere il problema copiando solo quelle finestre.
La necessità di versionare l'intero archivio va verificata con chi lo usa.
La [correzione dei filtri](#correzione-dei-filtri-applicata) è ora nel motore.
Per la libreria Rust il prossimo passo è garantire che un lotto sia visibile
e recuperabile per intero. Poi studierei [quanto costa leggere i dati corretti](#dove-investire-se-lobiettivo-è-la-ricerca-sul-motore).

Condivido la priorità data alla correttezza da [htap.md](htap.md#che-cosa-vede-una-query-durante-un-aggiornamento).
Sospenderei invece la scelta della griglia per i dati recenti. Le prove
confrontano tre sistemi con proprietà diverse.

| Sistema | Evidenza utile | Cosa resta da dimostrare |
|---|---|---|
| [Motore persistente](../src/api/database.rs) | Gestisce Parquet, patch, split e compattazione | Un lotto visibile e recuperabile per intero, con letture stabili |
| [Griglia diretta](../examples/htap/direct.rs) | Lo scambio di una radice immutabile conserva le vecchie viste in RAM | Un vantaggio della geometria a parità di pubblicazione, memoria e durabilità |
| [Lettore dello storico](telemetry-history.md) | Accesso rapido a finestre brevi su dati già chiusi | Risposta completa durante acquisizione, correzioni e passaggio allo storico |

## Il prossimo passo che sceglierei

Ho provato la versione minima in [alarm.py](../examples/htap/alarm.py).
DuckDB è l'unico archivio. Una transazione salva l'allarme e copia le misure
disponibili nella finestra `[23000, 24000)` in centesimi di secondo. Un'altra
applica le 64 correzioni e inserisce una misura trattenuta apposta. Due
connessioni eseguono operazioni intercalate in un ordine controllato.

| Vista degli stessi dieci secondi | Campioni | Campioni già presenti con valore cambiato |
|---|---:|---:|
| Registrazione al momento dell'allarme | 7.279 | 0 |
| Lettura iniziata prima delle correzioni e tenuta aperta oltre il commit | 7.279 | 0 |
| Nuova lettura dopo il commit | 7.280 | 8 |

Dopo chiusura e riapertura, entrambe le versioni e le nove differenze
coincidono riga per riga con il riferimento calcolato dai CSV. Ho verificato
anche le 174.720 righe correnti. L'allarme e gli incrementi di un milionesimo
sono simulati. Copiare finestre ha un costo proporzionale alla frequenza
degli allarmi e alla loro durata, specialmente se si sovrappongono.
La copia registra ciò che era
visibile alla cattura. Se l'allarme viene deciso prima, bisogna fissare la
vista già al momento della decisione o salvare i campioni usati dalla regola.

**Prima decisione con un utilizzatore.** Prendere un allarme già avvenuto e
ricostruire il lavoro fatto per spiegarlo. Verificare se serve la doppia
vista, quale decisione cambierebbe, quanto ritardo è tollerabile e se due
misure con lo stesso sensore e tempo sono eventi distinti. Se nessuno usa
la differenza fra le due viste, abbandonare questa ipotesi di prodotto.
Il [servizio esistente](telemetry.md) conserva i duplicati. La griglia
sovrascrive lo slot. Se i duplicati sono legittimi serve un ID stabile del
campione per indirizzare la correzione. La formula
`tick × 32 + sensore` appartiene alla prova con 17 canali.

**Prima consegna.** Una richiesta per registrare l'allarme e una per vedere
la differenza fra originale e corrente, con righe arrivate in ritardo,
correzioni e buchi evidenziati. Un solo archivio persistente, importazione
ritentabile senza duplicazioni accidentali, esportazione Parquet per le
analisi. Proverei prima con DuckDB. L'attuale [servizio](../examples/telemetry/service.py)
è una base per l'interfaccia, ma oggi accoda soltanto e blocca durante il flush.

**Quando costruire altro.** Concordare sul dispositivo reale il limite per
il 99° percentile del tempo di risposta, il ritardo ammesso prima della
conferma delle scritture, la memoria e la durata di conservazione richiesta.
Riprodurre arrivi a ritmo fissato, finestre da 1 e 10 s su uno o tutti
i canali, correzioni su dati già archiviati,
ritentativi e riavvio. Misurare dal client, includendo materializzazione,
attese e manutenzione. Confrontare tutte le righe con un riferimento.

- Se il percorso semplice rispetta i vincoli, consegnarlo e fermare il lavoro
  su un nuovo formato.
- Se falliscono solo le letture recenti, provare una cache limitata e
  ricostruibile. Confrontare serie e griglia fissa sullo stesso flusso. Una
  cache in ritardo deve far leggere dalla base autorevole. Vietare risultati
  composti da due versioni diverse.
- Riaprire gli split solo se la griglia fissa supera un limite e l'adattiva
  lo rispetta ripetutamente, includendo le conversioni e cambiando ordine
  degli ID, frequenze e ritardi.

## Problemi osservati prima della correzione

La tabella riporta le prove iniziali. I casi «Filtro dopo correzione» e
«Cache» sono ora risolti. I 102 test ordinari e i 15 test dei quattro
esempi indicati in [htap.md](htap.md#riproduzione) passavano già prima
della modifica. Il comando `cargo test --example htap_atomic`
esegue **zero test**. Gli invarianti di quell'esempio si controllano eseguendo il binario.

| Prova | Risultato osservato | Conseguenza |
|---|---|---|
| [64 saldi](../examples/htap_atomic.rs#L64-L112) | 30 letture parziali su 32 nelle quattro esecuzioni conservate (8, 8, 8 e 6). La vecchia vista passa da 0 a 4 dopo `compact` | Un lettore può combinare parti di due stati |
| [Arresto del processo](../examples/htap_counterexamples.rs#L107-L148) | Su 16 saldi a somma zero, alla riapertura trovo somme come +3 e −15. Errore nelle 19 interruzioni mirate conservate | Anche il recupero può conservare solo una parte del lotto |
| [Filtro dopo correzione](../examples/htap/persistent.rs#L190-L204) | Cercando il nuovo massimo si trovano 0 righe prima di `compact` e 1 dopo | Una misura che supera la soglia può sfuggire alla ricerca |
| [Cache](../examples/htap_counterexamples.rs#L57-L75) | Dati 10 e 20, correggo 10 in 11. Una ricerca di 999 è giustamente vuota. Poi, senza filtri, `count()` dà 0 e `sum("v")` dà 31. Leggendo prima l'intera cella si ottengono 2 e 31 | L'ordine di due letture cambia il risultato, anche con un solo thread |
| [Flush del buffer](../examples/htap_counterexamples.rs#L77-L89) | Lo stesso esecutore, creato prima di un inserimento, legge 10 prima del flush e 45 dopo | Il difetto della vista precedente riguarda anche gli inserimenti |
| [Cambio di partizione](../examples/htap_counterexamples.rs#L91-L105) | L'update da 10 a 35 è rifiutato. Seguendo il consiglio del [README](../README.md#limitations), cancello e reinserisco la stessa chiave in un altro intervallo. Restano 0 righe anche dopo `compact` e riapertura | Va ritirata questa raccomandazione per chi riusa lo stesso ID |

Le due prove concorrenti cercano apposta il momento sfavorevole. Il processo
figlio termina mentre il registro contiene parte delle modifiche, senza
alterare i file. Il lotto in corso può essere interamente assente o presente.
In entrambi i casi la somma deve essere zero. Questi risultati dimostrano
un difetto di atomicità. Non stimano la frequenza in esercizio né provano la
perdita di un lotto già confermato dopo un blackout.

### Correzione dei filtri applicata

La [patch](htap-filter-fix.patch) è stata applicata al progetto.
Se ci sono modifiche visibili, il [lettore](../src/query/direct_executor.rs#L415-L484)
conserva tutti i gruppi Parquet della cella, ricostruisce le righe
e solo allora applica il filtro. Prima, una ricerca poteva riempire la
cache con un sottoinsieme anche quando trovava un risultato. In una tabella
da 8.193 righe con una cancellazione, la ricerca dell'ultimo valore lasciava
**una riga visibile su 8.192** alla lettura successiva.

I [quattro test di regressione](../tests/pending_patch_filter.rs) fallivano
sul codice originale e ora passano nel progetto insieme ai 117 test esistenti.
Coprono il nuovo massimo, un filtro vuoto, un filtro su un solo gruppo di
righe dopo una cancellazione e una proiezione con filtro su un altro gruppo
di colonne. Passa anche la prova UCI sul massimo. La soluzione può leggere
più dati. Rimangono i problemi di pubblicazione, recupero, identità e viste
aperte durante le riscritture.

### Problemi ancora aperti

- **Pubblicazione e recupero.** Il [contatore](../src/catalog/version_catalog.rs#L83-L97)
  avanza prima della scrittura. [Update](../src/write/batch_insert.rs#L315-L344)
  e [delete](../src/api/database.rs#L243-L269) registrano separatamente ogni
  coppia `(level, row_bucket)`. Il [WAL](../src/write/patch_wal.rs#L92-L104)
  sincronizza ogni record. Spostare il contatore a fine ciclo lascerebbe
  sul disco prefissi validi di lotti incompleti.
- **Registro danneggiato.** Il [replay](../src/write/patch_wal.rs#L137-L157)
  si ferma sia su un record troncato in coda sia su un checksum errato
  all'interno del registro. L'[apertura](../src/write/patch_log.rs#L44-L85)
  riscrive subito ciò che ha letto. Un errore in mezzo può quindi far
  scartare anche record integri successivi. In quel caso fermerei l'apertura
  segnalando la posizione e conserverei il file per il recupero.
- **Viste.** L'[esecutore](../src/api/database.rs#L207-L230) fissa un numero.
  La [ricerca dei file](../src/query/pruning.rs#L87-L92) consulta il catalogo
  corrente e la [compattazione](../src/write/compaction.rs#L113-L152) rimuove
  le patch. Per garantire lo snapshot descritto nel design occorre trattenere
  insieme base, modifiche e topologia fino al rilascio, anche durante il GC.
- **Identità.** Il [delete](../src/write/patch_apply.rs#L89-L96) opera per ID.
  La nuova riga finisce nella base e la cancellazione precedente si applica
  anche a lei. Servono un'identità distinta per la nuova riga o una regola
  esplicita che rifiuti il riuso prima di confermare l'operazione.

## Quanto vale davvero la griglia

Nei [risultati del 18 dicembre](htap.md#tempi-con-scritture-e-analisi-simultanee)
lo scrittore impiega 814,8 ms sull'adattiva persistente e 42,8 ms su DuckDB
per 64 correzioni e 64 riletture. La somma mediana richiede 29,71 e 0,292 ms.
Il prototipo diretto con WAL arriva a 0,023 ms per la somma e 248,2 ms per
lo scrittore. Sono percorsi diversi per API, colonne, sincronizzazione e
stato residente. Il prototipo [ricostruisce anche la base dal log](../examples/htap/logged.rs#L36-L79).
All'apertura [riscrive](../src/write/patch_log.rs#L44-L85) le voci vive
[sincronizzandole una per volta](../src/write/patch_wal.rs#L110-L131).
La scansione veloce lascia aperto il costo di ripartenza.

**La prova delle correzioni non misura il beneficio di suddividere in corsa.**
I blocchi sono costruiti prima del cronometro. Si aggiornano solo coordinate
già occupate. La prova `live` verifica somme durante la crescita, senza
misurare la latenza delle finestre d'allarme. Inoltre il lettore ripete
`SUM` finché lo scrittore termina. A scrittori più lenti corrispondono più
occasioni di lettura. La somma di grandezze fisiche diverse è utile per
controllare la coerenza, ma può nascondere errori che si compensano.

### Quanto costa dividere i blocchi durante l'acquisizione

Ho caricato le 174.720 misure in 342 lotti da 512 o meno. Dopo ogni lotto
con dieci secondi disponibili nello stesso ciclo ho estratto tutte le triple
sensore, istante e valore in un vettore riutilizzabile, senza ordinarle.
Ho verificato ogni riga e la molteplicità. In una seconda traccia ho ritardato
circa un campione su dieci di 10 ms–10 s. Sono 285 finestre per giro regolare
e 284 con ritardi. Ho aggiunto gli iteratori solo nella copia sperimentale.

| Arrivi e griglia | p95 inserimento lotto, µs | p95 lettura 10 s, µs |
|---|---:|---:|
| Regolari, fissa raggruppata | 11,9 / 12,1 | 15,0 / 14,9 |
| Regolari, adattiva | 19,9 / 20,0 | 14,6 / 14,8 |
| Con ritardi, fissa raggruppata | 17,0 / 17,3 | 14,0 / 14,6 |
| Con ritardi, adattiva | 23,8 / 23,6 | 14,4 / 14,7 |

Ogni coppia riporta due sessioni, ciascuna con la mediana dei p95 di
12 giri dopo un riscaldamento. Scritture e letture alternate su un thread
in RAM, senza WAL. Dei 342 lotti regolari, **24 causano uno split**.
Per questi stessi 24 lotti l'inserimento mediano passa da 6,9 µs sulla
fissa a circa 20 µs sull'adattiva. Per gli altri è circa 6,5 µs su entrambe.
Anche le serie per sensore alla frequenza nativa descritte sotto leggono
le finestre regolari in circa 15 µs al p95. Con quattro minuti di dati
residenti e 728 misure al secondo di tempo simulato, **manca una ragione
prestazionale per imporre la griglia** a un'applicazione.

**Il tempo di attesa può dominare.** Se l'applicazione aspettasse di avere
512 campioni prima di pubblicarli, ai ritmi regolari della traccia il
campione mediano aspetterebbe già 350 ms e il p95 sarebbe 670 ms. Con lotti
da 64 il p95 sarebbe 80 ms. È un calcolo sugli istanti simulati, prima
di qualsiasi costo del database. Nel servizio fisserei sia una dimensione
massima sia un tempo massimo, misurando dal momento di arrivo.

### Stessi dati, numeri di sensore diversi

Il [caricatore](../examples/telemetry_replay/hydraulic.rs) assegna gli ID
0–6 ai sette canali da 100 Hz. Il gruppo 0–7 contiene 170.400 misure su
174.720 e riceve 8.009 correzioni su 8.192. Qui la fissa raggruppata e
l'adattiva finiscono per usare gli stessi blocchi densi.

| Misura sulla griglia diretta | Fissa raggruppata | Adattiva |
|---|---:|---:|
| Blocchi occupati dopo il carico | 282 | 142 |
| Blocchi densi | 93 | 93 |
| Heap a fine carico, byte | 1.655.656 | 1.643.904 |
| Heap dopo 8.192 correzioni con vista iniziale aperta, byte | 3.252.634 | 3.251.210 |
| Heap a fine carico rinumerando i canali, byte | 2.931.576 | 2.914.936 |

Il risparmio iniziale è **0,71%**. Nel controllo sintetico ho mantenuto
gli stessi tempi e frequenze e rinumerato i canali con `(2 × id) mod 17`.
I blocchi densi scendono a zero e l'heap iniziale dell'adattiva sale del 77%.
Nel caricamento a lotti con gli stessi ID rinumerati, i lotti che causano
divisioni passano da 24 a 46. Conviene quindi includere anche l'ordine
dei sensori nel confronto, per esempio raggruppandoli per frequenza.
Contano le capacità allocate dei vettori sparsi. Dopo le correzioni e il
rilascio della vecchia vista la differenza si riduce. Il 77% riguarda
il caricamento. Ho misurato i byte richiesti all'allocatore con il
[contatore del progetto](../examples/hybrid_grid/memory.rs), escludendo input,
stack, overhead dell'allocatore e WAL.

### Una serie per sensore

Ho confrontato le due griglie con pagine da 256 campioni per canale, bitmap
di presenza e pubblicazione di una radice immutabile. Il controllo usa la
frequenza nota di ciascun canale. Ammette buchi e correzioni, richiede tempi
allineati e una sola misura per posizione. Ho verificato ogni coordinata,
incluse quelle assenti, nella vista originale e in quella finale.

| In RAM senza WAL | Heap iniziale, MiB | Scrittore da solo, ms | Scrittore con lettore, ms | p95 somma completa con lettore, µs |
|---|---:|---:|---:|---:|
| Fissa raggruppata | 1,58 | 19,50 / 18,78 | 23,13 / 18,38 | 47,4 / 43,0 |
| Adattiva | 1,57 | 19,19 / 18,83 | 28,03 / 14,46 | 45,5 / 38,0 |
| Serie alla frequenza nativa | 1,38 | 5,92 / 5,80 | 16,85 / 11,71 | 92,9 / 80,6 |
| Serie con uno slot ogni 10 ms per tutti | 3,21 | 5,88 / 6,08 | 16,27 / 11,08 | 158,2 / 152,8 |

Ogni coppia riporta due sessioni, ciascuna con 12 giri misurati dopo un
riscaldamento, ordine ruotato, mediana dei tempi o dei p95. Ogni giro comprende
8.192 correzioni singole con rilettura. Il tempo dello scrittore misto è
variabile, persino l'ordine delle due griglie cambia. La serie semplice è
competitiva in scrittura. La griglia ha un p95 migliore sulla somma.
Cambiano anche la dimensione delle pagine copiate e la directory.
Resta una ragione per studiare la griglia se le letture multicanale sono
critiche, ma va misurata la richiesta reale.

Nella [prova dello storico](telemetry-history.md) su tutti i canali per 10 s,
la mediana della griglia è migliore di DuckDB nativo (0,397 contro 0,661 ms)
e il p95 è peggiore (1,584 contro 0,863 ms). In una prova separata i semplici
file indicizzati vincono sulle rispettive specialità. Prima di scegliere un
formato serve sapere quale ritardo è accettabile durante un allarme.

## Dove investire se l'obiettivo è la ricerca sul motore

La domanda più promettente è quanto costi rendere visibili poche correzioni
su una base colonnare immutabile conservando letture selettive e coerenti.
La geometria può rimanere fissa mentre si risponde. I quattro campi della
prova HTAP con un solo valore e un solo gruppo di colonne lasciano aperta
la [tesi sulle tabelle larghe](design.md#2-scopo-e-confini).

La traccia ha 64 ID distinti su 174.720 righe (0,037%). Il codice
[raggruppa le correzioni per bucket di riga](../src/write/batch_insert.rs#L320-L342).
Con `id = tick × 32 + sensore` e `chunk_rows = 4096 × 32`, l'asse di riga
replica l'intervallo temporale iniziale. Le 64 correzioni toccano tutti e sei
i bucket. Ogni rettangolo dello stesso bucket riceve la stessa lista di
patch da esaminare. [Ogni update](../src/write/patch_apply.rs#L49-L87)
ricostruisce un insieme degli ID della base. Ho letto gli ID dai file
Parquet. Solo **18 file su 36** contengono una delle 64 righe corrette.
La compattazione ne ha riscritti **36 su 36**.
Anche la [validazione di un update](../src/write/batch_insert.rs#L457-L490)
legge i file del gruppo di colonne zero del bucket. La [ricerca in lettura](../src/query/pruning.rs#L87-L92)
parte ancora da tutte le coordinate.

Ho isolato i costi in una copia temporanea, con la stessa griglia adattiva,
64 scritture singole, lettore fermo durante le scritture e scrittore fermo
durante la misura della somma. Ogni cella con patch conserva tutti i gruppi
Parquet fino alla ricostruzione. Per `SUM(v)` senza filtri questa precauzione
lascia invariati i gruppi scelti. Ogni sessione riporta la mediana di tre
p50, ciascuno su 12 somme dopo riapertura, verifica e riscaldamento.

| Variante sperimentale | Somma con 64 correzioni, ms | Replica, ms |
|---|---:|---:|
| Lettura di controllo | 49,47 | 50,45 |
| Bloom disabilitati | 49,63 | 49,48 |
| Proiezione delle sole colonne necessarie | 42,89 | 43,33 |
| Un passaggio sulla base con mappa ID → ultima correzione | 11,66 | 11,64 |
| Mappa e proiezione | **7,16** | **7,06** |

Il guadagno di circa 7 volte riguarda questa somma a scrittore fermo.
Un terzo controllo con lo script completo ha dato 49,82 e 7,00 ms.
Ho confrontato i valori completi prima e dopo la compattazione. La variante
usa aggiornamenti di righe intere, un solo gruppo di colonne e ID univoci.
Va estesa e verificata con cancellazioni, patch parziali, valori nulli e
snapshot distinti. Queste ottimizzazioni restano sperimentali e sono
separate dalla correzione dei filtri già applicata.

**Spazio.** I metadati dei 36 file attivi attribuiscono 37.749.384 dei
40.389.642 byte ai Bloom (93,46%). Disabilitandoli restano 2.639.520 byte.
Il [writer](../src/storage/parquet_writer.rs#L47-L61) li aggiunge e il
lettore corrente non li consulta. Questo conferma il problema di dimensionamento
su questa configurazione. Il 98,4% storico del [design](design.md#12-verifica-e-interpretazione-delle-misure)
riguarda un altro esperimento.

**Lotti.** In una prova separata sul motore originale, 64 chiamate a
`update_rows` richiedono 662 e 670 ms nelle due sessioni. Passando tutte le
righe insieme bastano 39 e 39 ms, con sei record WAL. Sono tempi delle sole
scritture, senza letture intercalate. Cambiano anche le occasioni di conferma
e il lavoro di validazione. Non si può attribuire il guadagno al solo disco.

### Ordine di lavoro per questa strada

Per verificare la tesi sul layout seguirei [P0 e P1 del design](design.md#11-sequenza-di-lavoro-e-criteri-di-avanzamento).
Una volta sistemate le misure, raggrupperei più celle in un solo Parquet
su dati immutabili. Confronterei anche un file ordinato per sensore e tempo,
uno per tempo e sensore e una griglia fissa, con lo stesso lettore e lo
stesso budget di spazio. Il packing può ridurre le aperture di file.
L'atomicità richiede una prova separata.

Se si sceglie la strada delle correzioni concorrenti, partirei così.

1. **Rendere affidabili i risultati.** Inserire in CI i casi deterministici
   di cache, filtro e identità. Rifiutare operazioni ambigue prima del WAL.
   Conservare la griglia fissa e disabilitare i Bloom inutilizzati nelle prove.
2. **Limitare il contratto.** Una tabella, un coordinatore per tutte le
   mutazioni, una base immutabile e correzioni di valori a chiave invariata.
   Preparare un lotto validato, sincronizzare un record completo, pubblicare
   una sola radice con versione e delta, poi confermare. Un lettore conserva
   la radice iniziale. Iniettare arresti deterministici prima e dopo ciascun
   confine di persistenza, anche fra sincronizzazione e risposta.
3. **Misurare il costo a regime.** Unire le correzioni visibili per ID,
   leggere solo le colonne necessarie, fissare limiti a memoria e registro.
   Aggiungere checkpoint e recupero dei file per raggiungibilità prima di
   dichiarare il percorso utilizzabile. Verificare la stessa finestra durante
   flush, compattazione, GC e riavvio. Rimandare il resto del [design](design.md#11-sequenza-di-lavoro-e-criteri-di-avanzamento)
   finché questo caso non offre un vantaggio misurabile.

## Riproduzione

macOS ARM64, Rust 1.96.1, release, Rayon a due thread per il motore. La prova
di allarme usa Python 3.13 e DuckDB 2.0.1. Ho usato i dati UCI già estratti e i
CSV locali del 18 dicembre per i confronti storici. I risultati nuovi sono
del 20 dicembre. Dalla radice del progetto, verificare la correzione dei
filtri senza il dataset con i quattro test di regressione.

```bash
export RAYON_NUM_THREADS=2
cargo test --locked --release --test pending_patch_filter
```

Le due sonde seguenti controllano anche i problemi ancora aperti e possono
terminare con codice 1. Eseguirle separatamente.

```bash
cargo run --locked --release --example htap_counterexamples -- --strict
cargo run --locked --release --example htap_atomic -- --strict
```

Per la [prova UCI](telemetry-replay.md#riproduzione) usare la directory
estratta in `$d/uci` e [un ambiente con DuckDB](telemetry.md#prova-sui-file).
L'esportazione richiede un nome di directory nuovo. Con `--diff` la demo
stampa gli otto cambiamenti e il campione tardivo, in unità di milionesimi.
La prova `predicate --strict` ora termina con codice 0 e riporta
`expected=1 pending=1 compacted=1`.

```bash
out=$(mktemp -d)
cargo run --locked --release --example htap_bench -- "$d/uci" --suite export --writes 64 --export "$out/input"
"${py:-python3.13}" examples/htap/alarm.py "$out/input" --diff
cargo run --locked --release --example htap_bench -- "$d/uci" --suite predicate --strict
```

La sonda di arresto segnala un esito inconcludente se lo scrittore termina
prima dell'interruzione. È una sonda mirata, da affiancare a test deterministici.
I CSV, i log, la replica e il codice dei confronti sperimentali sono locali
in `benchmarks/results/htap_review_20261220/`, esclusi da Git come gli altri
risultati. Per riprodurre le misure storiche `run.py` ricostruisce il lettore
precedente alla correzione esclusivamente nella copia temporanea.

```bash
r=benchmarks/results/htap_review_20261220
python3 "$r/run.py" "$d/uci" "$out/replica"
python3 "$r/summary.py" "$out/replica"
```
