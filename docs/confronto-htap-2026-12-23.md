# ChunkDB a confronto con DuckDB, SQLite e PostgreSQL

> **Correzione del 28 dicembre 2026.** Tre confronti con DuckDB in questo
> rapporto non erano alla pari. I numeri sotto restano quelli misurati allora, ma
> i due vantaggi di ChunkDB su spazio e finestra di dieci secondi non reggono.
>
> - **Spazio.** Dei 42,0 MiB di DuckDB quasi tutto è l'indice della chiave
>   primaria. Senza chiave gli stessi dati occupano 6,3 MiB, contro i 16,0 di
>   ChunkDB.
> - **Finestra di dieci secondi.** 1,20 contro 1,66 ms comprende la conversione
>   delle righe in oggetti Python. Il solo motore impiega 0,64 ms, DuckDB fra 0,62
>   e 0,65: è un pareggio.
> - **Scritture.** Qui era DuckDB a essere avvantaggiato. Con
>   `fsync_mode=STANDARD` su macOS non forza lo svuotamento della cache del disco,
>   come fa invece ChunkDB. Con `fsync_mode=FULL` una correzione passa da circa 0,3
>   a 4–5 ms e l'aggiunta di 73 righe da circa 2,8 a 7,5–7,8 ms.
>
> Il codice è cambiato dopo questo rapporto. Le misure aggiornate sono nelle
> [note della versione 0.6](release-0.6-robustness.md).

**Terrei ChunkDB come candidato per un archivio locale di telemetria, con griglia fissa. Per un carico HTAP che alterna correzioni e scansioni globali sceglierei DuckDB tra le configurazioni provate.** Su 1.048.320 campioni, ChunkDB fissa restituisce 7.280 righe in 1,20 ms di mediana a caldo e occupa 16,01 MiB dopo l'importazione. DuckDB impiega 1,66 ms e occupa 42,01 MiB. Se il client chiede solo la somma della stessa finestra, DuckDB passa in vantaggio. Sulla somma dell'intero archivio il divario sale a circa 29 volte a favore di DuckDB.

Il risultato cambia anche quando si scrive. Con 40 letture e 10 lotti di correzioni al secondo, il p95 delle letture arriva a 34,14 ms sulla fissa e 10,72 ms su DuckDB. I tempi includono la coda. A 120 lotti al secondo la fissa completa il 61,8% delle scritture entro i tre secondi di carico e finisce le altre dopo. Il p95 delle sole letture non renderebbe visibile questo ritardo.

**La prima modifica che proverei è evitare di riscrivere il buffer su Parquet per ogni correzione.** Nella prova dedicata, lo svuotamento del buffer assorbe circa nove decimi del tempo combinato. Misurerei una modifica circoscritta a questo percorso prima di investire in altri split o in un nuovo formato.

[Letture](#letture-a-caldo) · [Scritture](#scritture-seriali) · [HTAP](#letture-e-scritture-contemporanee) · [Spazio](#importazione-spazio-e-manutenzione) · [Allarmi](#allarmi-durante-lacquisizione) · [Diagnosi](#quanto-costa-svuotare-il-buffer) · [Concorrenza](#più-scrittori-e-ripartenza) · [Metodo](#come-leggere-la-prova) · [Riproduzione](#riproduzione-e-dati)

## Letture a caldo

Mediane in millisecondi, 150 richieste per cella sulla taglia da 1.048.320 righe. Le finestre restituiscono le quattro colonne di tutti i campioni senza vincolo di ordinamento. La ricerca per ID restituisce il valore di una misura. La somma del singolo canale riguarda un sensore da 100 Hz per dieci secondi.

| Motore | Per ID | 1 s, 728 righe | 10 s, 7.280 righe | Somma singolo canale | Somma 10 s | Somma 60 s | Somma globale |
|---|---:|---:|---:|---:|---:|---:|---:|
| ChunkDB fissa | 0,348 | 0,474 | 1,202 | 0,503 | 0,524 | 1,205 | 14,490 |
| ChunkDB adattiva | 0,466 | 0,615 | **1,156** | 0,402 | 0,531 | 1,268 | 16,613 |
| DuckDB | 0,355 | 0,599 | 1,661 | 0,595 | **0,486** | **0,509** | **0,497** |
| SQLite | **0,010** | 0,424 | 4,064 | **0,214** | 0,589 | 7,353 | 35,052 |
| PostgreSQL | 0,086 | **0,271** | 2,061 | 0,578 | 0,552 | 2,862 | 24,833 |

Confrontando le stesse finestre di dieci secondi, la fissa è più rapida di DuckDB in 146/150 coppie e l'adattiva in 143/150. Il p95 è 1,58 ms per la fissa, 1,60 ms per l'adattiva e 2,07 ms per DuckDB. La fissa vince solo 59/150 confronti sulla somma di dieci secondi e 0/150 sulle somme globali. Il vantaggio riguarda il percorso che consegna le righe al client Python. Non si può attribuirlo interamente al formato su disco.

**Effetto della taglia.** Passando da 174.720 a 1.048.320 righe la mediana sulla finestra di dieci secondi passa da 1,18 a 1,20 ms per la fissa e da 1,63 a 1,66 ms per DuckDB. La somma globale passa da 2,38 a 14,49 ms per la fissa e da 0,28 a 0,50 ms per DuckDB. Due taglie entrambe residenti in memoria lasciano aperta la questione della crescita oltre la RAM.

## Scritture seriali

Tempi di servizio mediani per chiamata in ms su 1.048.320 righe. I lotti sono già disponibili. Ogni aggiornamento e inserimento è seguito da una lettura puntuale verificata, cronometrata a parte. Le cancellazioni riguardano campioni inseriti durante l'acquisizione.

| Motore | Correggi 1 | Correggi 64 | Rileggi dopo 64 | Inserisci 256 | Cancella 364 |
|---|---:|---:|---:|---:|---:|
| ChunkDB fissa | 8,648 | 13,470 | 1,851 | 8,515 | 8,582 |
| ChunkDB adattiva | 9,129 | 13,642 | 1,389 | 8,492 | 8,599 |
| DuckDB | 0,345 | 2,930 | 0,288 | 10,000 | 5,660 |
| SQLite | **0,045** | **0,439** | **0,008** | **0,636** | **0,689** |
| PostgreSQL | 0,114 | 1,515 | 0,069 | 3,045 | 1,453 |

Per isolare il costo delle conferme ho confrontato le prime 64 chiamate con il primo lotto sugli stessi 64 ID, dopo manutenzione. La mediana dei cinque totali sulla fissa è **583,17 ms** con conferme singole e **19,65 ms** con una conferma. La tabella usa tutti i lotti da 64, compresi quelli successivi al primo. Il prezzo di attendere l'arrivo dei dati va valutato a parte.

## Letture e scritture contemporanee

Ogni coppia riporta il **p95 lettura / p95 scrittura**, in ms dall'arrivo previsto alla risposta, su 1.048.320 righe. I lotti di correzione hanno 64 righe. Il carico ordinario comprende una somma dell'intera base ogni cinque letture. Per ogni motore e colonna ci sono 600 letture, 1.200 con due lettori, e da 150 a 1.800 scritture.

| Motore | 10 lotti/s | 10 lotti/s, due lettori | 60 lotti/s | 120 lotti/s | Acquisizione e correzioni |
|---|---:|---:|---:|---:|---:|
| ChunkDB fissa | 34,14 / 25,98 | 32,04 / 24,07 | 41,43 / 31,23 | 39,94 / **1.803,49** | 51,91 / 63,47 |
| ChunkDB adattiva | 35,17 / 28,66 | 40,87 / 24,88 | 45,37 / 33,73 | 47,47 / **2.062,59** | 46,43 / 63,33 |
| DuckDB | 10,72 / 17,45 | 10,09 / 17,40 | 7,57 / 8,26 | 7,67 / 7,47 | 10,73 / 17,44 |
| SQLite | 52,51 / 6,43 | 53,58 / 6,59 | 306,67 / 5,71 | 51,83 / 3,44 | 50,98 / 6,02 |
| PostgreSQL | 36,63 / 7,82 | 33,61 / 8,63 | 34,49 / 6,14 | 34,19 / 4,23 | 35,99 / 7,35 |

Il **ritardo dello scrittore** è il limite più evidente. A 60 lotti/s arrivano entro fine carico 898/900 conferme per la fissa, 897/900 per l'adattiva e 900/900 per gli altri tre. A 120 lotti/s scendono a 1.112/1.800, 1.053/1.800, 1.800/1.800 per DuckDB e PostgreSQL, 1.790/1.800 per SQLite. Tutte le chiamate si concludono. Per smaltire la coda servono altri 1,82 s sulla fissa e 2,17 s sull'adattiva, mediane di cinque prove. Anche sulla taglia piccola la fissa completa solo 1.363/1.800 lotti entro fine carico. Questi sono picchi di tre secondi. Non stimano la portata sostenibile per ore.

Sul picco la fissa ha un p95 del servizio di scrittura di 16,00 ms, contro 1.803,49 ms comprendendo l'attesa. Il tempo per acquisire la vista di lettura sale da 0,05 ms al p95 nel controllo senza scrittore a 13,62 ms sotto il picco. La [cattura della vista](../src/api/database.rs) e la [scrittura](../src/write/batch_insert.rs) condividono il lock di tabella. La cattura comprende anche le copie dei metadati. Questo dato aiuta a orientare una profilazione, senza isolare il tempo del solo lock.

**Variabilità.** Il p95 aggregato di SQLite a 60 lotti/s include un quarto giro anomalo. In quel giro otto scansioni hanno superato 100 ms di servizio e il p95 dell'attesa in coda è stato 340 ms. Negli altri quattro giri i p95 di risposta erano fra 51 e 55 ms. Anche la fissa a 10 lotti/s oscilla fra 31 e 88 ms al p95. Ho mantenuto tutte le osservazioni. Le differenze fra percentili vicini e gli apparenti miglioramenti ad alte frequenze vanno letti insieme ai tempi di servizio e alla variabilità del sistema.

## Importazione, spazio e manutenzione

Mediane di cinque prove su 1.048.320 righe. Il tempo iniziale va dalla creazione alla fine del caricamento con indici e manutenzione. Il massimo campionato è il maggiore fra i punti di controllo della singola prova. La riapertura con modifiche pendenti avviene dopo il carico da 60 lotti/s. La prima somma è cronometrata separatamente.

| Motore | Pronto, s | Iniziale, MiB | Max campionato, MiB | Riapertura, ms | Prima somma, ms | Manutenzione dopo 120 lotti/s, ms |
|---|---:|---:|---:|---:|---:|---:|
| ChunkDB fissa | 1,98 | 16,01 | 25,15 | 53,93 | 29,30 | 668,19 |
| ChunkDB adattiva | 5,93 | 16,58 | 47,18 | 51,12 | 32,61 | 1.335,78 |
| DuckDB | 0,42 | 42,01 | 48,40 | 13,69 | 1,24 | 13,78 |
| SQLite | 1,73 | 44,20 | 128,17 | 0,55 | 40,67 | 14,81 |
| PostgreSQL | 2,38 | 124,98 | 129,72 | 2,08 | 30,32 | 337,01 |

La fissa richiede **il 62% di spazio iniziale in meno di DuckDB** in queste configurazioni. L'adattiva produce 213 file attivi contro 108 della fissa e raggiunge il massimo campionato durante il caricamento, prima del primo GC. Il suo piccolo vantaggio mediano sui dieci secondi non basta a giustificare in questo caso il triplo del tempo di caricamento e circa il doppio del tempo di compattazione dopo il picco.

Per gli embedded ho sommato le lunghezze dei file, inclusi registro e file ausiliari presenti. Per PostgreSQL ho misurato la relazione con i suoi indici, senza il WAL condiviso e il resto del cluster. Gli indici aggiuntivi di SQLite e PostgreSQL hanno un costo. Il massimo campionato non rileva tutti i transitori. La manutenzione svolge operazioni diverse per ciascun motore. ChunkDB compatta e rimuove i file superati, SQLite tronca il WAL, DuckDB esegue un checkpoint e PostgreSQL esegue VACUUM, ANALYZE e checkpoint. La memoria di picco registrata nei CSV comprende client, modello di controllo e risultati trattenuti ed esclude il processo server di PostgreSQL. Non è adatta a classificare la sola memoria dei motori.

## Allarmi durante l'acquisizione

Per distinguere la lettura dello storico dal servizio in linea, ho dedicato una seconda serie agli embedded. Ogni prova parte da 1.048.320 righe e aggiunge 21.840 campioni in 30 secondi, con 10 conferme al secondo e un arrivo tardivo al secondo. Un lettore chiede 40 volte al secondo le righe dell'ultimo secondo, quelle degli ultimi dieci secondi e due somme sui dieci secondi, distribuite in parti uguali. Qui non ci sono scansioni globali durante il carico. Le richieste seguono il tempo del segnale, includendo il tratto più recente.

Le tre politiche usano gli stessi campioni. La prima esegue solo gli inserimenti. La seconda corregge otto valori appena arrivati ogni mezzo secondo. La terza aspetta dieci gruppi di correzioni prima di confermarli insieme. Per quest'ultima la latenza di ogni gruppo parte dal suo arrivo originale. Il confronto include SQLite con `fullfsync` attivo come controllo sul costo di sincronizzazione. C'è una sola prova di 30 secondi per combinazione, quindi i confronti piccoli sono indicativi.

Sono passate tutte le 15 prove, con 22.830 richieste. Ogni prova con correzioni cambia gli stessi 480 campioni. Per ciascun motore lo stato finale con conferma immediata coincide con quello della politica raggruppata. La tabella riporta il **p95 in ms**. Le prime tre colonne misurano il lettore sulle tre politiche. Le due successive riguardano il carico con correzioni immediate. L'ultima include l'attesa per formare il lotto.

| Motore | Letture senza correzioni | Letture con correzioni immediate | Letture con correzioni raggruppate | Conferma inserimento | Conferma correzione immediata | Conferma correzione raggruppata |
|---|---:|---:|---:|---:|---:|---:|
| ChunkDB fissa | 13,21 | 69,14 | 14,42 | 54,00 | 102,28 | 4.607,90 |
| ChunkDB adattiva | 13,53 | 93,37 | 15,77 | 86,60 | 147,73 | 4.632,68 |
| DuckDB | 11,22 | 10,80 | 11,33 | 17,39 | 12,34 | 4.511,30 |
| SQLite | 16,99 | 16,17 | 16,86 | 8,42 | 6,09 | 4.503,39 |
| SQLite con `fullfsync` | 16,48 | 16,92 | 15,83 | 16,24 | 10,78 | 4.509,47 |

Per la sola finestra di **dieci secondi**, il vantaggio di ChunkDB a carico fermo si perde già durante l'acquisizione. Senza correzioni la fissa impiega 14,87 ms al p95 contro 12,94 ms di DuckDB. Con correzioni immediate si passa a 65,86 e 12,40 ms. Attivare `fullfsync` su SQLite quasi raddoppia il tempo di conferma degli inserimenti in questa prova. Il confronto dipende anche dalle scelte di sincronizzazione.

Con correzioni immediate si osservano **115 letture su 1.200 sopra 50 ms sulla fissa e 175 su 1.200 sull'adattiva**. La soglia equivale a due intervalli fra richieste di lettura. In tutti questi casi, l'arrivo previsto cadeva tra inizio e fine di una chiamata di aggiornamento. Nella serie con soli inserimenti nessuna delle due griglie supera 50 ms. Il confronto usa gli orari delle chiamate del client, senza attribuire tutto il ritardo al lock.

La [funzione di aggiornamento](../src/write/batch_insert.rs#L414-L419) prende il lock della tabella e richiama `flush_hot_locked` prima di controllare il posizionamento e registrare la modifica. Nella prova con correzioni immediate, le letture che si sovrappongono a un update durante l'esecuzione spendono una mediana di 72,2 ms sulla fissa e 89,7 ms sull'adattiva per ottenere la vista. Le richieste accodate possono subire il ritardo anche quando cominciano a essere eseguite dopo la fine dell'aggiornamento.

**Il raggruppamento sposta il costo.** Sulla fissa, raggruppare porta le letture sopra 50 ms da 115 a 14 e abbassa il p95 a 14,42 ms. Restano un p99 di 60,31 ms e un p95 di 4,61 secondi per la conferma delle correzioni. Sull'adattiva i valori sono 92,97 ms e 4,63 secondi. Il lotto grande è utile quando i dati sono già disponibili insieme. Formarlo aspettando decine di misure può rendere tardivo un allarme.

## Quanto costa svuotare il buffer

Ho riprodotto i 300 lotti di acquisizione e le 60 correzioni immediate direttamente in Rust, senza attese programmate né lettori concorrenti. Per ciascuna griglia due esecuzioni su archivi nuovi alternano il percorso ordinario e una chiamata esplicita a `flush_hot_buffer` appena prima di `update_rows`. Nella seconda esecuzione inverto il percorso assegnato a ciascuna delle 60 posizioni. Le quattro riaperture hanno restituito esattamente le 1.070.160 righe previste.

| Griglia | Update ordinario, ms | Flush esplicito, ms | Update dopo flush, ms | Totale esplicito, ms | Quota di tempo del flush |
|---|---:|---:|---:|---:|---:|
| Fissa | 82,91 | 71,74 | 10,20 | 81,91 | 87,60% |
| Adattiva | 97,98 | 93,55 | 11,38 | 103,92 | 89,58% |

I tempi sono mediane su 60 misure per percorso e griglia. La quota è la somma dei tempi di flush divisa per la somma dei totali del percorso esplicito. **Anticipare il flush non elimina la spesa.** L'esperimento mostra dove si concentra il lavoro. I 10–11 ms residui non sono una promessa di latenza per una futura versione.

Per un pilota terrei la griglia fissa come riferimento, DuckDB come controllo esterno e una copia indipendente delle misure. Proverei ad applicare una correzione alla riga ancora nel buffer conservando la conferma nel WAL, una sola versione visibile per lettore e una riscrittura differita. Ripeterei le stesse prove sui tempi di lettura e conferma, sul lavoro rimasto da smaltire, sulle viste e sul recupero. Il criterio utile è abbassare il ritardo durante l'acquisizione a parità di dati recuperati, senza spostarlo sulla coda delle correzioni o sulla compattazione.

## Più scrittori e ripartenza

Per misurare la concorrenza fra scrittori ho mantenuto fisso il lavoro totale su 174.720 righe. Ogni prova esegue **256 trasferimenti**. Ogni trasferimento incrementa una misura nel primo minuto e decrementa una nell'ultimo in un'unica chiamata. Le chiavi sono disgiunte. Ogni client invia la richiesta successiva appena torna la precedente. Un lettore calcola la somma globale senza pause. La tabella mostra le mediane di tre prove per configurazione. Il p95 è calcolato prima per singola prova.

| Motore | Trasferimenti/s, 1 scrittore | Trasferimenti/s, 4 scrittori | p95 con 1, ms | p95 con 4, ms |
|---|---:|---:|---:|---:|
| ChunkDB fissa | 112,90 | 107,65 | 10,07 | 72,02 |
| ChunkDB adattiva | 113,71 | 108,03 | 10,06 | 47,01 |
| DuckDB | 1.462,36 | 3.557,18 | 0,85 | 1,56 |
| SQLite | 9.215,80 | 5.250,88 | 0,14 | 0,24 |
| SQLite con `fullfsync` | 229,73 | 204,61 | 5,07 | 5,05 |

Tutti i 7.680 trasferimenti sono stati confermati. Nessuna delle 5.102 scansioni sovrapposte alle scritture ha osservato una somma parziale. Le righe corrispondono dopo ogni riapertura. Sono prove brevi con quantità diverse di letture, per esempio 31 in tutto su SQLite standard e 838 sulla fissa. Il test mostra bene il costo della contesa sulla singola tabella di ChunkDB. Le quattro code condividono la stessa capacità di scrittura. Il confronto SQLite mostra anche perché contano i dettagli di sincronizzazione. Con quattro scrittori e `fullfsync`, il p99 per chiamata arriva a 368 ms pur con p95 di 5 ms.

In una prova indipendente ho interrotto il processo client con `os._exit` dopo la conferma di un aggiornamento di 64 righe, di una cancellazione successiva di 64 righe oppure di un inserimento successivo di 256 campioni. Su entrambe le griglie, DuckDB e SQLite standard, **36/36 uscite** hanno superato la verifica integrale alla riapertura e dopo la manutenzione seguita da una seconda riapertura. Sono tre semi per ciascuna sequenza e configurazione. Non ho interrotto il server PostgreSQL per simulare un crash, né tolto alimentazione al computer.

## Come leggere la prova

Il test usa il motore persistente Rust nella copia di lavoro successiva alla [review del 22 dicembre](review-tecnica-2026-12-22.md). Le griglie in RAM degli esempi precedenti sono escluse. Un unico client Python chiama le API native di ChunkDB, DuckDB e SQLite nello stesso processo. PostgreSQL gira su un server locale dedicato, raggiunto tramite socket Unix.

Le letture di finestre restituiscono tutte le tuple `(id, sensor, tick, v)` al client. Il tempo include la conversione in oggetti Python. Le somme restituiscono un singolo intero. I controlli di correttezza e l'ordinamento dei risultati sono fuori dal cronometro. Per le scritture il client parte da righe pronte e misura preparazione dei parametri o del lotto Arrow, chiamata e conferma. Per l'importazione iniziale tutti partono dallo stesso CSV.

### Dati e configurazioni

Le misure sono quelle di N. Helwig, E. Pignanelli e A. Schütze, [Condition Monitoring of Hydraulic Systems](https://doi.org/10.24432/C5CW21), UCI, [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/). Ho selezionato 4 e 24 cicli, mantenendo le frequenze dei 17 canali. Ho accostato i cicli su un asse temporale sintetico, convertito i valori in interi esatti in milionesimi e assegnato `id = tick × 32 + sensor`. Ogni tick dura 10 ms. Ci sono 728 campioni al secondo. Le richieste, i ritardi e le correzioni di un milionesimo sono simulati. I campioni aggiunti provengono da un ciclo separato.

| Configurazione | Percorso usato |
|---|---|
| ChunkDB fissa | ID derivato da `id`, fasce di 131.072 ID, intervalli di 4.096 tick e 8 sensori, un gruppo di colonne |
| ChunkDB adattiva | Stessa partizione iniziale, split sopra 8.192 righe per cella |
| DuckDB 2.0.1 | Tabella nativa persistente, chiave primaria, ordine di ingresso temporale, due thread, `fsync_mode=STANDARD` |
| SQLite 3.54.0 | `INTEGER PRIMARY KEY`, indici `(tick)` e `(sensor,tick)`, WAL, `synchronous=FULL`, cache da 64 MiB per connessione |
| PostgreSQL 14.18 | Chiave primaria e stessi indici temporali di SQLite, 256 MiB di buffer condivisi, JIT disattivato, al massimo un worker parallelo oltre al processo della query |

Mac Apple M1 Pro, 8 core, 16 GiB, macOS 15.7.3. Rust 1.96.1 in release, due thread Rayon, Python 3.13.4, psycopg 3.3.10. I dati entrano in memoria. La cache del sistema operativo resta attiva. Le configurazioni sono scelte di prova e cambiano il costo di importazione, le prestazioni delle query e lo spazio.

Ogni chiamata aggiorna una tabella con un solo scrittore. ChunkDB riceve la riga intera e scrive nel WAL. DuckDB e PostgreSQL aggiornano la sola misura con una istruzione per lotto. SQLite usa una transazione esplicita per lotto. Gli inserimenti correnti di ChunkDB usano `insert_buffered`. Altrettante righe vengono inserite in una transazione sulle basi SQL. La prova misura le conferme osservate dal client. Non certifica la stessa resistenza a un blackout. PostgreSQL aveva `fsync=on`, `synchronous_commit=on` e [`open_datasync`](https://www.postgresql.org/docs/14/runtime-config-wal.html). Il controllo aggiuntivo SQLite attiva [`fullfsync`](https://www.sqlite.org/pragma.html#pragma_fullfsync) su macOS.

### Carichi e controlli

Le **50 esecuzioni** della serie principale hanno prodotto 101.400 eventi cronometrati, di cui 62.400 letture, 38.100 scritture e 900 operazioni amministrative. Delle 36.000 letture con scrittore attivo, 10.827 si sono sovrapposte ad almeno una chiamata di scrittura. Nessun risultato è uscito dall'insieme delle versioni ammesse. Sono passati 600 confronti integrali, inclusi quelli dopo manutenzione e riapertura. Il programma ha verificato che ciascun gruppo di cinque configurazioni abbia elaborato lo stesso piano, con le stesse somme e gli stessi conteggi ai punti di controllo.

Il programma alterna la taglia iniziale, ruota i motori ed esegue un processo e un archivio nuovi per ogni combinazione. Ogni processo misura nell'ordine importazione, letture a caldo, controllo senza scrittore, aggiornamenti seriali, prove concorrenti, cancellazioni e inserimenti. Una fase di manutenzione separa i carichi di modifica. Gli aggiornamenti si cumulano durante la singola prova. Le richieste sono abbinate per seme e ordine fra motori.

| Fase nel CSV | Letture/s | Scritture offerte al secondo |
|---|---:|---|
| `control` | 40 | Nessuna |
| `normal` | 40 | 10 lotti da 64 correzioni |
| `dual` | 80 | 10 lotti da 64, due lettori da 40 richieste/s |
| `stress` | 40 | 60 lotti da 64 |
| `burst` | 40 | 120 lotti da 64 |
| `stream` | 40 | 10 inserimenti per 728 campioni complessivi, più 2 lotti da 8 correzioni |

Ogni fase concorrente offre richieste per tre secondi. Ogni lettore alterna cinque richieste in parti uguali. Sono la somma globale, la somma su dieci secondi per tutti i sensori e per un canale veloce, e la restituzione delle righe di uno e dieci secondi. Il 75% delle scelte per le correzioni riguarda l'ultimo minuto della base. Il resto pesca nell'intera base. Durante l'acquisizione un campione al secondo arriva con 400 ms di ritardo.

Gli arrivi sono programmati con un orologio monotono, con una variazione deterministica sugli istanti di lettura. Ogni client ha la propria coda e termina tutte le chiamate anche se supera il tempo assegnato. La latenza concorrente va dall'arrivo previsto alla risposta e comprende risveglio del processo, attesa in coda, driver e motore. Nei test seriali parte dalla chiamata effettiva. Il p95 è il valore in posizione `ceil(0,95 × N)` sui tempi ordinati delle richieste. I CSV riportano anche il p99 per gruppi di almeno 100 richieste e l'intervallo dei p95 delle singole ripetizioni. I percentili delle diverse componenti non sono additivi.

Per ogni lettura concorrente il programma ricostruisce le versioni compatibili con gli orari delle scritture. Include tutti i lotti già confermati prima della chiamata ed esclude quelli iniziati dopo la risposta. Confronta la somma o le righe complete con almeno una di queste versioni. Un'altra vista resta aperta dall'inizio alla fine della fase e deve conservare le stesse righe. Le verifiche integrali confrontano identità, valori, molteplicità e somma anche dopo la riapertura con modifiche pendenti. Per PostgreSQL si riapre una connessione al server acceso.

Una somma corretta può nascondere errori che si compensano. Per questo il programma verifica anche l'intero contenuto a intervalli regolari e include prove negative sul verificatore. Rimangono fuori gli aggiornamenti concorrenti sulla stessa chiave, transazioni tra tabelle, join, distribuzione su più macchine, recupero da guasti fisici e dataset oltre la RAM. I tempi riguardano il percorso client misurato su questo computer.

## Riproduzione e dati

[Istruzioni e comandi](../benchmarks/comparison/README.md) · [Adattatori](../benchmarks/comparison/engines.py) · [Interfaccia Rust](../benchmarks/comparison/chunk.rs) · [Generatore](../benchmarks/comparison/workload.py) · [Controllo concorrente](../benchmarks/comparison/trial.py) · [Prova allarmi](../benchmarks/comparison/live.py)

Serie principale · [Latenze](confronto-htap-2026-12-23/latenze.csv) · [Carico per ripetizione](confronto-htap-2026-12-23/carico.csv) · [Importazione e spazio](confronto-htap-2026-12-23/costi.csv) · [Misure complete compresse](confronto-htap-2026-12-23/richieste.csv.gz) · [Versioni, sorgenti e controlli](confronto-htap-2026-12-23/esecuzioni.json)

Prove embedded · [Allarmi](confronto-htap-2026-12-23/allarmi/latenze.csv) · [Eventi degli allarmi](confronto-htap-2026-12-23/allarmi/richieste.csv.gz) · [Scrittori](confronto-htap-2026-12-23/concorrenza/scrittori.csv) · [Trasferimenti e scansioni](confronto-htap-2026-12-23/concorrenza/scrittori.csv.gz) · [Uscite improvvise](confronto-htap-2026-12-23/concorrenza/riavvio.csv)

Diagnosi · [Sorgente Rust](../examples/htap_flush.rs) · [Tempi separati per correzione](confronto-htap-2026-12-23/concorrenza/flush.csv)
