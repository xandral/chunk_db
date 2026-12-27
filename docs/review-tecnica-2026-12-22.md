# ChunkDB · Review tecnica del 22 dicembre 2026

> **Aggiornamento dopo le correzioni.** Le sezioni seguenti documentano lo stato osservato prima degli interventi. Ora passano le 12 prove della review, comprese le migrazioni da `0b63847`, e le 29 verifiche del giorno precedente. La suite ordinaria include [11 nuovi test di regressione](../tests/recovery_contract.rs) e passa in debug e release con 151 test su 151. Il lotto di 16 righe ha prodotto 4 file in tutte le 32 ripetizioni, con le stesse righe dopo la riapertura.
>
> Prima di aggiornare, [copiare l'intera directory a database fermo](../README.md#chunkdb). Alla prima apertura il motore verifica gli ID Snowflake dei file attivi e del buffer. Se trova duplicati attivi, directory condivise o un WAL mancante, ferma l'apertura. La correzione previene nuove perdite nei casi provati. Per recuperare dati già sovrascritti serve una copia precedente.

**Proseguirei con un pilota di diagnosi degli allarmi, mantenendo una copia indipendente dei dati. Bloccherei il rilascio come archivio primario e la migrazione automatica.** Ho riprodotto tre sequenze in cui una riga diventa illeggibile, viene sovrascritta o perde una modifica confermata. La prima passa dalle normali API su un volume che ignora le maiuscole, la seconda riguarda archivi preesistenti e la terza richiede l'API avanzata del registro delle modifiche (WAL).

Sul fronte prestazioni sceglierei prima la dimensione dei lotti. Nell'esperimento sull'allarme, 64 correzioni già disponibili richiedono **15,23 ms insieme e 582,98 ms separate** sulla griglia adattiva. A parità di griglia iniziale, gli split migliorano alcune letture su dati sbilanciati, con costi di costruzione e spazio importanti. Con UUID la griglia larga era già sufficiente in tutte le prove eseguite.

[Difetti riprodotti](#difetti-riprodotti) · [Allarme](#un-allarme-sul-motore-rust) · [Griglia](#quanto-vale-la-griglia-adattiva) · [Manutenzione](#costi-di-manutenzione) · [Prossimi passi](#ordine-di-intervento) · [Riproduzione](#riproduzione)

## Difetti riprodotti

Le priorità qui indicano il rischio per il rilascio e sono indipendenti dalle fasi P0–P4 del [design](design.md#11-sequenza-di-lavoro-e-criteri-di-avanzamento). Ogni prova usa una directory temporanea. Gli [esiti](review-tecnica-2026-12-22/esiti.txt) distinguono i controlli riusciti dai contratti violati.

### 1. Bloccante · Il GC di una tabella cancella file attivi di un'altra

Sul volume di prova `Misure` e `misure` identificano la stessa directory. Creo entrambe, scrivo 10 e 20 e tengo aperto un lettore della prima. `collect_garbage("misure", Duration::ZERO)` elimina un file. Sia il lettore già aperto sia una nuova lettura di `Misure` dopo il riavvio ricevono `NotFound`. La seconda tabella restituisce ancora 20. Con due directory distinte il controllo passa.

La [validazione](../src/config/table_config.rs#L121-L131) controlla la forma del nome. La [creazione](../src/api/database.rs#L144-L162) distingue le stringhe nel catalogo e riusa la directory restituita dal filesystem. Il [GC](../src/api/database.rs#L356-L394) protegge solo i file correnti e le viste del nome richiesto. Un'età minima più alta rinvia la cancellazione.

**Precauzione immediata** — sospendere il GC sulle tabelle che condividono la directory e controllare anche gli archivi spostati tra volumi. **Correzione proposta** — assegnare una directory per ID fisico univoco. Intanto rifiutare gli alias in creazione, apertura e GC verificando l'identità della directory sul volume. Il solo confronto tra stringhe minuscole è insufficiente. [Prova](review-tecnica-2026-12-22/prove.rs#L49-L81) e [controllo](review-tecnica-2026-12-22/prove.rs#L252-L280).

### 2. Bloccante per la migrazione · Un ID generato può sostituire una riga precedente

Ho compilato un [generatore](review-tecnica-2026-12-22/crea_legacy.rs) sul commit `0b63847`. In una tabella con strategia `Snowflake` scrive esplicitamente `(__row_id=0, v=10)`. Il motore attuale apre l'archivio e legge 10. Gli chiedo di inserire 20 omettendo l'ID.

| Origine e operazione | Dopo la chiamata riuscita | Dopo flush e riapertura |
|---|---|---|
| Vecchio Parquet, insert diretto | `(0,20)` | `(0,20)` |
| Vecchio WAL, insert diretto | `(0,20)` | `(0,20)` |
| Vecchio Parquet, insert nel buffer | `(0,10), (0,20)` | `(0,20)` |
| Vecchio ID generato, insert diretto | `(0,10), (1,20)` | `(0,10), (1,20)` |

Nel commit precedente, `get_or_generate_row_ids` restituiva l'ID esplicito senza avanzare il contatore (`src/write/batch_insert.rs`, righe 1206–1220). Oggi la [riserva](../src/write/batch_insert.rs#L916-L925) copre i nuovi inserimenti espliciti. La [riapertura](../src/api/database.rs#L112-L130) carica il [contatore persistito](../src/catalog/version_catalog.rs#L65-L76) senza riconciliarlo con i dati preesistenti. Il [buffer](../src/write/batch_insert.rs#L350-L370) presume nuovi gli ID generati e il [merge](../src/write/batch_insert.rs#L279-L290) conserva l'ultima riga per ID. La sostituzione intenzionale con ID esplicito nella stessa cella è ammessa dall'API. Qui il chiamante aveva richiesto un ID nuovo.

**Precauzione immediata** — preservare la directory intera a database fermo prima del primo avvio, incluso il WAL. Evitare ID automatici sugli archivi interessati fino alla verifica. **Correzione proposta** — migrazione offline in una nuova directory, con verifica di ID, valori e molteplicità. Riconciliare il contatore globale con tutte le tabelle Snowflake, inclusi i buffer recuperati, controllare duplicati e overflow e impedire che un ID generato possa fare un upsert. [Prove](review-tecnica-2026-12-22/prove.rs#L102-L151) e [controllo su archivi nuovi](review-tecnica-2026-12-22/prove.rs#L229-L250).

### 3. Bloccante per l'API avanzata · Un vecchio riferimento può sostituire il WAL corrente

Conservo `db.patch_log().clone()`, rilascio `db` e riapro lo stesso percorso. Un aggiornamento confermato porta il valore da 10 a 35. Il `checkpoint()` sul vecchio riferimento restituisce successo. La nuova sessione legge 35 in memoria, ma dopo la riapertura torna 10. Il checkpoint eseguito dalla sessione corrente conserva 35. Un solo processo, nessuna modifica esterna ai file.

[L'API](../src/api/database.rs#L280-L283) espone un `Arc<PatchLog>` che può sopravvivere al lock del catalogo. Il [checkpoint](../src/write/patch_log.rs#L109-L121) riscrive la propria mappa e il [rename](../src/write/patch_wal.rs#L98-L124) sostituisce il percorso attivo anche se appartiene a un'altra sessione.

**Precauzione immediata** — rilasciare tutti i riferimenti al registro prima di riaprire l'archivio. **Correzione proposta** — esporre diagnostica in sola lettura e vincolare ogni scrittore WAL, incluso `PatchLog::with_wal`, alla proprietà esclusiva della directory per l'intera durata del riferimento. Accettabili sia il rifiuto della seconda apertura sia quello del checkpoint obsoleto. [Prova](review-tecnica-2026-12-22/prove.rs#L207-L227) e [controllo](review-tecnica-2026-12-22/prove.rs#L282-L296).

### Altri tre difetti

| Priorità | Evidenza e impatto | Intervento |
|---|---|---|
| Alta · ID esplicito estremo | [Lotto respinto](review-tecnica-2026-12-22/prove.rs#L83-L100) con ID `[0, u64::MAX]`, dove 0 è già presente. La [riserva](../src/write/batch_insert.rs#L918-L925) precede il controllo dei conflitti. Il [contatore globale](../src/catalog/version_catalog.rs#L600-L623) arriva al massimo. Su un'altra tabella falliscono sia l'insert diretto sia quello nel buffer dopo il riavvio. | Rifiutare estremi non rappresentabili prima di persistere. Coordinare controllo dei conflitti e prenotazione, oppure separare gli spazi per ID assegnati e forniti. |
| Alta · Ripristino incompleto | Dopo un update 10 → 35 ho [escluso deliberatamente il WAL](review-tecnica-2026-12-22/prove.rs#L176-L205) a database chiuso. L'[apertura](../src/write/patch_wal.rs#L42-L48) crea un file vuoto e restituisce 10 senza errore. Ripristinando il file originale torna 35. È un test di backup incompleto, distinto da un crash ordinario. | Separare creazione e apertura. Registrare l'identità e la generazione del WAL atteso, verificare la completezza del backup e fermarsi se manca un componente necessario. |
| Media · Schema inutilizzabile | [Una chiave primaria Int16](review-tecnica-2026-12-22/prove.rs#L153-L174) viene [ammessa e inferita](../src/config/table_config.rs#L350-L370) come `SingleColumn`. Il [primo insert](../src/write/batch_insert.rs#L1396-L1422) fallisce. | Unificare i tipi ammessi per schema, generazione e verifica. Coprire anche le altre larghezze piccole con prove di creazione, inserimento e aggiornamento. |

## Cosa resta valido delle ultime analisi

Ho esaminato la copia di lavoro, comprese le modifiche locali successive a `0b63847`. Le 51 impronte dei file della [verifica serale del 21 dicembre](review-generale-2026-12-21/esiti-correzioni.txt#L221-L271) coincidono. La [review iniziale](review-generale-2026-12-21.md), le sue [controprove](review-generale-2026-12-21/verifica.md) e i problemi storici descritti in [HTAP](htap.md) vanno letti insieme alle [correzioni successive](review-generale-2026-12-21/correzioni.md).

- **Confermato sul codice attuale.** Suite Rust con funzionalità predefinite, 140/140 sia debug sia release. Le 25 prove precedenti e le quattro controprove passano in release. Le sonde `htap_atomic` e `htap_counterexamples` in modalità rigorosa non hanno mostrato trasferimenti parziali, perdita di modifiche o cambiamenti della vista iniziale dopo compattazione e GC. Due delle 29 prove sono misure. Gli scenari di interruzione sono già inclusi nella suite.
- **Ragione tecnica.** [Un record WAL per chiamata](../src/write/patch_log.rs#L140-L160), [Parquet sincronizzati](../src/storage/parquet_writer.rs#L172-L181), [pubblicazione delle versioni e ritiro delle modifiche nello stesso lotto](../src/catalog/version_catalog.rs#L387-L445), [file e modifiche fissati insieme per il lettore](../src/query/direct_executor.rs#L49-L56). I [filtri](../src/query/direct_executor.rs#L167-L215) evitano di scartare gruppi Parquet con statistiche superate dalle correzioni.
- **Confine della garanzia.** Una chiamata su una tabella con `ChunkDb`. Una vista esiste finché vive l'esecutore. Il contatore assegna ID prima della pubblicazione e manca una transazione mista di aggiornamento e inserimento. I [21 scenari di uscita](../src/write/crash_tests.rs) coprono l'interruzione del processo. Blackout, errori del dispositivo e limiti di RAM restano da verificare.
- **Ricalcolo dei dati del 21.** Nelle 180 righe del [CSV](review-generale-2026-12-21/confronto-motore.csv), 4.608 aggiornamenti, zero somme fuori intervallo. Con 64 modifiche pendenti il p50 di `SUM` sull'adattiva passa da 50,89 a 4,21 ms. La fissa larga scende da 70,86 a 4,03 ms, la fine da 54,09 a 5,37 ms. Nella rilettura puntuale dopo scrittura i p95 sono 1,26, 2,80 e 1,19 ms rispettivamente. Sono mediane di sei percentili per configurazione. Il miglioramento riguarda il motore nel suo insieme. Il [percorso delle patch](../src/write/patch_apply.rs#L118-L170) ora fa una passata sulla base e la geometria è già costruita all'inizio della misura.

## Un allarme sul motore Rust

La [proposta di prodotto](htap-review.md#il-prossimo-passo-che-sceglierei) ha una domanda concreta. Quali campioni aveva a disposizione il sistema alla segnalazione e quali sono cambiati dopo? Ho ripreso la finestra di [`alarm.py`](../examples/htap/alarm.py) sul percorso persistente Rust. I valori sono **sintetici**. Ho mantenuto i 17 canali, le frequenze, le 174.720 coordinate, il seme 42 e la finestra di dieci secondi `[23000,24000)`. Un campione del sensore 16 arriva in ritardo sul bordo iniziale.

In tutte le **36 esecuzioni della prima serie** ho conservato una vista e copiato la finestra in una tabella separata. Dopo 64 correzioni la vista nuova legge 7.279 righe con otto valori cambiati. Dopo l'arrivo tardivo ne legge 7.280. Le viste precedenti restano esatte dopo compattazione e GC. Dopo riapertura coincidono sia le 174.720 righe correnti sia le 7.279 della copia originale. La copia esplicita rende possibile il confronto storico. Una vista lasciata aperta da sola non sopravvive al processo.

| Griglia | File attivi di partenza | Copia finestra, ms | 1 chiamata con 64 righe, ms | 64 chiamate singole, ms | Compattazione e primo GC, ms |
|---|---:|---:|---:|---:|---:|
| Fissa larga | 18 | 20,11 | 14,57 | 574,70 | 133,25 |
| Adattiva | 36 | 21,29 | 15,23 | 582,98 | 178,35 |
| Fissa fine | 72 | 19,56 | 19,18 | 599,00 | 172,60 |

[Codice](review-tecnica-2026-12-22/allarme.rs) e [36 misure](review-tecnica-2026-12-22/allarme.csv). Sei giri per modalità, ordine delle geometrie ruotato e modalità alternate. Mediane di sei esecuzioni per gli update e di dodici per copia e manutenzione. La copia comprende apertura della vista, lettura, concatenazione e inserimento in una tabella già creata. Occupa 144.129 byte Parquet. Gli update hanno input Arrow già pronti e nessuna rilettura intermedia. Il WAL dopo gli update occupa 10.399 byte in un lotto e 94.976 con chiamate singole.

Ho ripetuto l'intera prova in una [seconda serie di 36 esecuzioni](review-tecnica-2026-12-22/allarme-ripetizione.csv). Tutti i valori verificati, conteggi e byte coincidono. Sull'adattiva la mediana delle correzioni è stata 14,11 ms in un lotto e 583,14 ms con chiamate singole.

**Il risultato dipende dal contratto di conferma.** Un solo lotto riduce controlli ripetuti e sincronizzazioni. Se ogni misura deve essere confermata subito, occorre includere l'attesa di formazione del lotto. Questa prova intercala le operazioni in modo controllato, senza carico concorrente. A differenza della transazione mista dell'esempio DuckDB, qui le correzioni e l'arrivo tardivo producono due stati osservabili. Prima di proporlo come registro di decisioni servono almeno identificativo dell'evento, istante di decisione, regola e versione, input effettivi e gestione dei ritentativi.

### Dove vedo valore

Il caso più promettente è la lettura di **finestre brevi per entità e tempo** su un dispositivo con risorse limitate. Occorre distinguere i tre percorsi già presenti.

| Percorso | Evidenza utile | Cosa manca |
|---|---|---|
| Motore Parquet in `src/` | Scritture durevoli e viste per tabella nei casi verificati. Il test di allarme sopra funziona con una copia mirata. | Proprietà esclusiva del WAL, identità sicura, budget di manutenzione e verifica sotto carico. |
| [Griglia diretta](hybrid-grid.md) e [storico compatto](telemetry-replay.md) | Bitmap e valori ordinati per tempo sono un buon punto di partenza per coordinate discrete. Nello [storico](telemetry-history.md) a 1 s su tutti i canali la mediana è 0,182 ms contro 0,577 di DuckDB nativo. | Si leggono file chiusi di un formato specializzato. La prova non include scritture concorrenti o il motore Parquet. |
| [Servizio di telemetria](telemetry.md) e [allarme Python](../examples/htap/alarm.py) | Riferimenti semplici per la semantica applicativa. DuckDB gestisce persistenza e query del servizio. | Manca un confronto recente con lo stesso client, le stesse garanzie e l'intero costo di risposta. |

Ho riaccoppiato le finestre del CSV storico locale per seme, richiesta e coordinate in modalità `reads`. A 1 s la griglia risulta più rapida in 180/180 coppie, a 10 s in 150/180, a 60 s in 3/36. **A 10 s la mediana favorevole nasconde un p95 peggiore**, 1,584 contro 0,863 ms. A 60 s anche la mediana favorisce DuckDB, 0,931 contro 1,787 ms. I file binari ordinati per una sola dimensione restano controlli importanti. Non estenderei questi risultati a un database HTAP generalista.

## Quanto vale la griglia adattiva

### Dimensionamento dei file

Ho rieseguito il [benchmark del repository](../examples/decisive_layout_benchmark.rs) in profilo `full`. Tutti i [60 conteggi](review-tecnica-2026-12-22/layout.csv) coincidono. Con 500.000 righe, UUID e distribuzione uniforme, aggiorno il [verdetto storico](decisive-tests-and-verdict.md) come segue. I MiB riguardano solo i Parquet attivi.

| Configurazione originale del benchmark | File attivi | MiB storici | MiB attuali | Righe massime per file ChunkDB |
|---|---:|---:|---:|---:|
| Fissa rettangolare | 5.600 | 11.379,36 | 180,06 | 191 |
| Adattiva | 224 | 571,41 | 124,63 | 3.909 |
| Parquet ordinato per tempo | 1 | 112,59 | 112,59 | — |

Il [writer](../src/storage/parquet_writer.rs#L32-L66) ora stima i valori distinti dei Bloom dal limite effettivo del gruppo. La vecchia penalità in byte è in gran parte superata. Restano 5.600 aperture potenziali e il lettore corrente usa coordinate e statistiche. Prima di investire in nuovi indici misurerei il costo di mantenere Bloom inutilizzati.

Per il sensore con indice 0, proiettando un solo valore, il p50 dell'adattiva è 0,923 ms contro 12,328 del Parquet ordinato. Per l'1% del tempo i valori diventano 3,305 contro 1,054 ms. Per il 10% del tempo con tutte le colonne sono 54,109 contro 24,740 ms. Sono indicazioni di selettività. Il [percorso Parquet](../examples/decisive_layout_benchmark.rs#L822-L907) riceve i gruppi già selezionati e conta le righe. [ChunkDB](../examples/decisive_layout_benchmark.rs#L591-L607) pianifica, materializza i risultati e può usare due thread. Cambiano anche la colonna interna e le dimensioni dei gruppi. Questo confronto non stima un vantaggio tra motori equivalenti.

### Controllo a parità di griglia iniziale

Il benchmark originale [cambia anche la larghezza iniziale](../examples/decisive_layout_benchmark.rs#L530-L552). Ho ripetuto i quattro carichi usando per entrambe le configurazioni la base larga e variando solo `max_cell_rows` tra disattivato e 20.000. Con la stessa selezione ho verificato separatamente i valori e la loro molteplicità, comprese tutte le colonne e gli ID per le query larghe. **160 verifiche su 160 riuscite.** [Metodo](review-tecnica-2026-12-22/layout.rs) e [dati](review-tecnica-2026-12-22/controllo.csv).

| ID ordinato, fissa larga → adattiva | Uniforme | Zipf 1,15 |
|---|---:|---:|
| File attivi | 32 → 64 o 68 | 32 → 256 |
| Massimo di righe per file | 24.414 → 12.800 | 110.216 → 14.663 |
| Creazione e caricamento, s | 1,56 → 3,28 | 1,50 → 7,70 |
| 1% del tempo, un valore, ms | 12,38 → 7,43 | 9,30 → 3,36 |
| 10% del tempo, tutte le colonne, ms | 129,05 → 136,08 | 98,50 → 44,50 |
| Un sensore, un valore, ms | 0,46 → 0,46 | 6,24 → 3,00 |
| Scansione completa, ms | 144,60 → 154,31 | 153,04 → 188,79 |

Con UUID entrambe le griglie producono 224 file e **zero split** nelle due distribuzioni. Persino il file più grande sotto Zipf ha 17.797 righe, già sotto soglia. Con ID ordinati e Zipf il beneficio selettivo è concreto. Si paga con 488,15 MiB presenti prima del GC per 122,41 MiB attivi e con una scansione completa più lenta. Userei la fissa larga come riferimento e abiliterei gli split dove la distribuzione osservata li giustifica.

**Ripetibilità.** Sul caso uniforme ordinato ho ottenuto 64 file tre volte e 68 una volta. Ho isolato il meccanismo con [16 righe e due celle](review-tecnica-2026-12-22/ordine.rs). La [lista di lavoro](../src/write/batch_insert.rs#L315-L338) proviene da una `HashMap`. Una cella ammette lo split locale, l'altra richiede quello [per riga che coinvolge entrambe](../src/write/batch_insert.rs#L1251-L1309). Su 32 archivi identici ho osservato 15 volte quattro file e 17 volte sei. Nella sola copia temporanea ho dato precedenza alla cella che impone la divisione per riga. Sono risultati quattro file in 32/32 prove. Invertendo l'ordine, sei in 32/32. Tutte le righe sono rimaste corrette alla riapertura. Definire una priorità stabile considerando l'intera fascia di righe e misurare anche le riscritture intermedie.

## Costi di manutenzione

Nel [test di spazio](review-tecnica-2026-12-22/manutenzione.rs) ho inserito 32.768 righe di otto colonne in quattro gruppi verticali. Per otto volte ho modificato un solo attributo delle stesse quattro righe, compattato e lanciato il GC a età zero. Ho verificato la versione corrente a ogni giro, ogni lettore conservato e i valori alla riapertura. [36 osservazioni](review-tecnica-2026-12-22/ingombri.csv).

| Viste trattenute, una per versione | File attivi | File presenti dopo l'ottavo GC | Byte Parquet presenti | File eliminati dopo il rilascio |
|---:|---:|---:|---:|---:|
| 0 | 32 | 32 | 2.341.321 | 0 |
| 1 | 32 | 48 | 3.511.967 | 16 |
| 8 | 32 | 160 | 11.706.569 | 128 |

- **Lettori lunghi.** Il sistema [protegge le versioni lette](../src/catalog/version_catalog.rs#L245-L263). La crescita dipende dalle versioni distinte ancora raggiungibili. Un lettore fermo sulla prima trattiene gli stessi 16 file, otto viste diverse ne trattengono 128. Esporre età della vista più vecchia, byte attivi, trattenuti e recuperabili.
- **Riscritture.** Ogni ciclo riscrive 16 file per circa 1,17 MB. Dodici sono identici byte per byte ai precedenti, 878.836 byte a ciclo. La [compattazione](../src/write/compaction.rs#L166-L201) considera modificato ogni gruppo dove trova l'ID. Provare una maschera delle colonne cambiate e conservare i riferimenti dei gruppi invariati, mantenendo i controlli di allineamento e la pubblicazione atomica.
- **Registro condiviso.** Con una sola riga pendente in un'altra tabella, il WAL cresce da 2.359 a 77.887 byte mentre resta una voce viva. Alla riapertura torna a 2.359. Senza quella riga torna a zero dopo ogni ciclo. Il [troncamento](../src/write/patch_log.rs#L123-L132) richiede che la mappa globale sia vuota e il [replay](../src/write/patch_wal.rs#L42-L48) legge tutto il file. Aggiungere una soglia in byte per il checkpoint e misurare memoria e durata del riavvio.

## Ordine di intervento

1. **Rendere consegnabile il codice verificato.** All'inizio della review c'erano 26 file tracciati modificati e 53 non tracciati. Fra questi ultimi ci sono [aggregate.rs](../src/query/aggregate.rs), richiesto da [query/mod.rs](../src/query/mod.rs#L1), [crash_tests.rs](../src/write/crash_tests.rs), richiesto da [write/mod.rs](../src/write/mod.rs#L17-L18), e i test di contratto. Una consegna basata sul solo `git diff` sarebbe incompleta. Verificare su un checkout pulito e in CI. Aggiornare le frasi obsolete sui lettori in [CLAUDE.md](../CLAUDE.md#L71-L78) e sui Bloom in [design.md](design.md#12-verifica-e-interpretazione-delle-misure).
2. **Chiudere i sei casi di correttezza.** Portare le [prove](review-tecnica-2026-12-22/prove.rs) nella suite quando corrette, includendo volumi sensibili e insensibili alle maiuscole, vecchi archivi e ripristini incompleti. Il pilota deve conservare valori, identità e molteplicità dopo riapertura, compattazione e GC. Conservare una copia ripristinabile indipendente.
3. **Misurare un allarme reale prima del nuovo formato.** Concordare durata, ritardi, periodo di conservazione e tempi massimi. Usare richieste a ritmo fissato, finestre da 1 e 10 secondi, scrittore attivo, lettori lunghi, ritentativi e riavvio. Confrontare DuckDB persistente, fissa larga e adattiva sullo stesso dispositivo con uguali risultati e garanzie di conferma. Registrare p95/p99 dal client, attesa per aprire la vista, latenza di conferma, RAM massima, spazio di picco e tempo di ripartenza.
4. **Ottimizzare secondo il costo osservato.** La [cattura della vista](../src/api/database.rs#L222-L242) aspetta lo scrittore, [copia tutte le coordinate](../src/catalog/version_catalog.rs#L245-L257) e il [pruning](../src/query/pruning.rs#L103-L114) le ricopia. Anche una correzione puntuale [cerca gli ID nei file del gruppo zero](../src/write/batch_insert.rs#L564-L617). L'allocatore e il WAL hanno sincronizzazioni comuni alle tabelle. [LIMIT](../src/query/query_builder.rs#L76-L117) arriva dopo la materializzazione. Prima misurerei queste attese e il numero di file aperti. Se incidono, proverei directory per fascia, aggregazioni incrementali e gestione esplicita dell'I/O bloccante.
5. **Tenere separata la ricerca sul formato.** Proverei il raggruppamento di più celle in segmenti Parquet immutabili, come nel passo P1 del design, se aperture e metadati restano dominanti. Userei la stessa partizione logica, lo stesso lettore e dataset oltre RAM. Se prevalgono le riscritture, darei precedenza ai delta per colonna. Passerei a un nuovo formato transazionale solo dopo un beneficio ripetibile rispetto alla soluzione più semplice che soddisfa il caso d'uso.

## Riproduzione

Dalla radice del progetto, con Git, Python 3.12 o successivo, Rust e dipendenze disponibili in locale. Il [programma](review-tecnica-2026-12-22/riproduci.py) copia il codice in directory temporanee separate e usa Cargo con `--locked --offline`. Per `prove` serve il commit `0b63847` in locale. Per `misure` scegliere una directory di output inesistente.

```bash
python3 docs/review-tecnica-2026-12-22/riproduci.py suite
python3 docs/review-tecnica-2026-12-22/riproduci.py prove
python3 docs/review-tecnica-2026-12-22/riproduci.py ordine
python3 docs/review-tecnica-2026-12-22/riproduci.py misure --out /tmp/risultati-chunkdb-20261222
```

Eseguire i comandi separatamente. Per replicare la seconda serie dell'allarme usare `allarme` con un'altra directory di output. **`prove` restituisce 101 sul codice esaminato** perché gli assert esprimono il comportamento desiderato. Quattro controlli passano e otto casi falliscono, di cui tre sulla stessa migrazione. Su un volume che distingue le maiuscole può passare anche la prova sui nomi. `ordine` esegue il codice originale e due varianti solo nella copia temporanea. Le frequenze originali possono cambiare. Per limitare `misure` a una parte usare `allarme`, `spazio` o `layout` con `--out`.

**Metodo e limiti.** macOS ARM64, Rust e Cargo 1.96.1, Arrow e Parquet 53.4.1, due thread Rayon, funzionalità predefinite. Tempi in release, cache del sistema libera. Nel confronto dei layout ho usato 512 sensori, 32 bucket hash, 32 colonne di valori e un solo gruppo verticale, compressione Snappy. Gruppi di righe fino a 8.192 in ChunkDB e 20.000 nel Parquet ordinato. Nel controllo le larghezze iniziali sono 524.288 per ID ordinati e `u64::MAX` per UUID con intervalli temporali di 80.000. Quattro giri in ordine AB, BA, BA, AB, una lettura di riscaldamento e sette cronometrate per interrogazione. La tabella usa la mediana dei quattro p50. Con sette campioni il p95 calcolato dall'esempio coincide con il massimo. I byte dei file sono dimensioni logiche e non misurano il traffico del dispositivo.

I dataset UCI e l'ambiente DuckDB della prova precedente non erano disponibili. Ho ricalcolato i risultati storici dai CSV locali senza rieseguire la prova UCI, il servizio Python o la funzionalità facoltativa `duckdb-benchmark`. I due CSV storici `decisive_full_phase3.csv` e `telemetry_history_20261218.csv` in `benchmarks/results/` sono esclusi da Git. Gli [esiti](review-tecnica-2026-12-22/esiti.txt) ne registrano le impronte. Le nuove misure sono allegate e riproducibili senza UCI.
