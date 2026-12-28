# ChunkDB — documento di design

Data: 2026-09-05. Stato: proposta di riferimento per l'evoluzione del prototipo.

Questo documento spiega ChunkDB da zero: il problema, l'idea, il funzionamento
e il percorso di implementazione. Non richiede di conoscere la conversazione
da cui nasce o il codice. Le sezioni 1–8 descrivono il progetto proposto, la 9
fotografa il prototipo esistente, le successive guidano implementazione e prove.
I nomi delle nuove strutture e API sono indicativi, non funzionalità già
disponibili né un formato binario stabile. Le note di release e
`architecture-evolution.md` restano documenti storici.

## 1. Dal problema all'idea

Un motore di storage è la parte di un database che decide come conservare,
ritrovare e modificare i dati. ChunkDB vuole essere una libreria embedded:
l'applicazione la usa nel proprio processo, senza avviare un server separato.
Il suo oggetto principale è una tabella, composta da righe e colonne tipizzate.

Consideriamo una tabella di misure:

| Riga | Sensore | Ora | Temperatura | Pressione |
|---|---|---|---:|---:|
| 1000 | A | 10:00 | 21 | 1010 |
| 1001 | A | 10:01 | 22 | 1011 |
| 1002 | B | 10:00 | 19 | 1009 |

Un'applicazione potrebbe aggiungere continuamente righe, correggere una sola
temperatura, leggere tutte le misure di A in un intervallo oppure calcolare
una media su milioni di righe. Sono accessi diversi agli stessi dati.

Conservare insieme i valori di ogni riga favorisce il recupero della riga
intera. Conservare insieme i valori di ogni colonna permette alle analisi di
leggere soltanto gli attributi richiesti e di comprimerli per tipo. In entrambi
i casi la posizione fisica e la granularità delle letture contano: per leggere
pochi valori si può essere costretti a caricare e decodificare molti altri.

### 1.1 L'ispirazione dei chunk

Un array bidimensionale è una griglia con posizioni numeriche. Zarr la divide
in chunk, cioè blocchi che raccolgono rettangoli della griglia. Sapendo quali
coordinate interessano, si possono individuare i blocchi da leggere. L'idea di
ChunkDB è applicare un indirizzamento per regioni ai dati tabellari.

Nell'esempio, una regione potrebbe raccogliere le misure di un gruppo di
sensori in un intervallo temporale; un gruppo di colonne potrebbe contenere
temperatura e pressione. Una ricerca su A tra le 10:00 e le 11:00 esamina le
regioni compatibili, senza leggere necessariamente tutta la tabella.

Una dimensione **range** divide un valore ordinabile in intervalli, come le
ore. Una dimensione **hash** applica una funzione deterministica a una chiave
per assegnarla a uno tra più contenitori, detti bucket. Un bucket hash può
contenere sensori diversi: individuarlo riduce i candidati, poi occorre
controllare il valore effettivo del sensore.

### 1.2 Perché una griglia di file non basta

Le dimensioni si intersecano. Se un milione di righe si distribuisce
uniformemente tra 100 bucket di sensori e 100 intervalli, ogni intersezione
contiene in media soltanto 100 righe. Con un file per intersezione si possono
ottenere 10.000 file piccoli. Lo sbilanciamento aggiunge regioni molto piene e
altre quasi vuote. Ogni file comporta metadati, aperture e altri costi.

Dividere una regione piena, operazione detta **split**, controlla le regioni
grandi ma non riempie quelle già piccole. Un albero registra le suddivisioni:
i nodi interni descrivono come separare lo spazio, le foglie sono le regioni
finali. Per cercare dati si percorrono i rami compatibili con la richiesta.

La proposta separa quindi due decisioni: quali dati appartengono a una regione
logica e quali blocchi condividono un file fisico. Il **packing** è questo
raggruppamento fisico. Consente di indirizzare una piccola regione senza
riservarle un file intero.

### 1.3 Dati consolidati e modifiche recenti

La base consolidata conserva i dati in blocchi compressi. Dove le posizioni
sono regolari e occupate si possono usare coordinate implicite: rappresentazione
**densa**. Dove sono presenti soltanto alcune posizioni si registrano gli ID
espliciti e si usano indici per trovarli: rappresentazione **sparsa**.

Per correggere la temperatura della riga 1001 da 22 a 23, il motore registra
inizialmente una modifica separata, detta **delta**. La **hot table** raccoglie
in memoria queste modifiche recenti. Le letture combinano base e delta per
ottenere il valore aggiornato. Periodicamente il **flush** trasferisce i delta
su disco e la **compaction** li incorpora in nuovi blocchi consolidati.

La memoria non basta per la durabilità: prima di confermare una scrittura si
registra l'operazione in un **WAL**, un giornale persistente usato per ricostruire
lo stato dopo un arresto. **Commit** significa che un batch di modifiche viene
accettato come un'unità; **snapshot** significa che una lettura vede uno stato
coerente fissato, anche mentre arrivano nuove scritture. Conservare le versioni
necessarie a questi lettori è il ruolo del **MVCC**, controllo della concorrenza
basato su più versioni.

La directory indica dove sono i blocchi. Un **manifest** è una descrizione
versionata dei file, dello schema e degli indici che formano uno stato dello
storage. Serve a pubblicare una nuova organizzazione completa e a conservare
quella precedente finché qualche lettore ne ha bisogno.

## 2. Scopo e confini

ChunkDB esplora uno storage embedded per tabelle larghe, letture selettive su
poche dimensioni e aggiornamenti localizzati. La tesi è mantenere celle logiche
indirizzabili, scegliendo rappresentazioni dense o sparse e raggruppando i
blocchi in segmenti fisici capienti. Le modifiche recenti vivono in delta
separati dalla base consolidata.

Il valore open source può essere una libreria utilizzabile e un esperimento
riproducibile sui compromessi di questo layout. La combinazione di strutture
note non dimostra originalità scientifica; prestazioni, semplicità d'uso e
qualità dell'implementazione devono essere valutate su carichi dichiarati.

Il primo carico di riferimento è una tabella di misure con identità della riga,
entità/sensore, tempo e molte colonne valore. Si provano distribuzioni uniformi
e sbilanciate, chiavi ordinate e UUID, correzioni di poche colonne e letture
entità + intervallo temporale. I dati sintetici servono a isolare gli effetti;
un dataset reale dovrà confermare l'utilità.

Il primo motore transazionale previsto è locale, usato da un solo processo,
con lettori concorrenti e un coordinatore che serializza i batch di scrittura.
Ogni batch modifica una sola tabella, anche attraverso più regioni e gruppi di
colonne. Gli snapshot sono letture fissate all'apertura. SQL generale,
transazioni interattive read-modify-write, commit tra più tabelle, distribuzione
e time travel arbitrario sono estensioni successive.

«Una base più delta» evita due copie complete permanenti, una per righe e una
per colonne. WAL, indici, versioni trattenute e output temporanei della
compaction occupano comunque spazio. HTAP significa servire operazioni
transazionali e analisi nello stesso sistema: è un obiettivo da misurare dopo
la correttezza transazionale, non una proprietà ottenuta dalla sola hot table.

## 3. Identità, coordinate e versioni

La cella relazionale ha identità logica `(TableId, RowId, ColumnId)`. Un valore
storico aggiunge la versione di commit. Questo non impone un cubo fisico
`riga × colonna × transazione`.

- `RowId` è un identificatore interno stabile, assegnato dal motore e non
  riutilizzato dopo un commit. Una tabella può non avere primary key; due righe
  con gli stessi valori restano distinte.
- Una primary key opzionale è un vincolo e un indice `chiave completa → RowId`.
  Un hash può accelerare il confronto, ma non sostituire la verifica di
  uguaglianza. Gli ID ottenuti oggi da hash a 64 bit richiedono una migrazione.
- `ColumnId` e `TableId` sono stabili; i nomi sono metadati. I gruppi di colonne
  definiscono il layout fisico, non l'identità del valore.
- Le dimensioni hash/range sono attributi scelti per il routing. Non sono
  necessariamente chiavi uniche e non rendono denso il loro prodotto cartesiano.
- `CSN` (Commit Sequence Number) è il numero ordinato di un commit pubblicato. `Generation` identifica
  una versione fisica del manifest. Flush e compaction cambiano generazione
  senza creare una nuova modifica logica.
- Assenza di una riga, `NULL` (valore mancante) in una colonna e cancellazione transazionale sono
  tre stati distinti, rappresentati rispettivamente da occupazione, validità e
  tombstone, cioè un marcatore di cancellazione. Una patch omessa significa
  «invariato», non `NULL`. Una bitmap è una sequenza di bit che segnala, per
  ciascuna posizione, presenza o validità.

Nel primo contratto le chiavi applicative e le dimensioni di partizionamento
sono immutabili per una riga. Un update che le cambia fallisce prima del WAL.
La futura rilocazione richiederà rimozione dalla regione sorgente, inserimento
nella destinazione e aggiornamento degli indici nello stesso commit.

## 4. Architettura dello storage

```mermaid
flowchart TD
    Q[Query con ReadView fissata] --> D[Directory delle regioni]
    D --> B[Base consolidata]
    D --> U[Delta persistenti e hot table]
    B --> A[Blocchi densi]
    B --> S[Blocchi sparsi indicizzati]
    A --> M[Ricostruzione alla versione visibile]
    S --> M
    U --> M
    M --> F[Filtri e proiezione finale]
```

### 4.1 Regione, blocco e segmento

La regione è una foglia logica del partizionamento adattivo. Un blocco è
un'unità di codifica/lettura di una regione e di un gruppo di colonne. Un
segmento è un file immutabile che contiene più blocchi. Una regione può avere
più blocchi; regioni diverse possono condividere un segmento.

La dimensione dei segmenti si controlla in byte, con limiti alle righe e ai
metadati. Il numero di righe da solo non descrive il costo di stringhe o tabelle
larghe. Accorpare file non significa necessariamente accorpare regioni logiche.

### 4.2 Rappresentazione densa

«Denso» significa occupazione elevata di un dominio locale finito e regolare,
con una corrispondenza non ambigua tra coordinate e posizioni. Non significa
semplicemente «molte righe nel bucket».

Il primo candidato è un intervallo di `RowId`: `slot = row_id - first_row_id`,
colonne allineate agli slot e bitmap di presenza distinta dalle bitmap `NULL`.
Per esempio, 100 righe nell'intervallo `[1000, 1100)` sono dense; ID dispersi
non diventano densi perché vengono ordinati. Una chiave applicativa UUID può
comunque essere associata a un `RowId` interno compatto: la densità riguarda
il dominio effettivamente codificato. Si usa questa codifica solo se valori,
buchi e bitmap costano meno della variante sparsa.

Una codifica multidimensionale a stride può essere aggiunta per domini discreti
espliciti. Una rimappatura arbitraria delle chiavi richiede un indice e il suo
costo va contato. Il calcolo individua uno slot logico: compressione e valori
a lunghezza variabile richiedono ancora la directory delle pagine e decodifica;
non si promette un offset di byte calcolabile per ogni valore.

### 4.3 Rappresentazione sparsa e alberi

Il blocco sparso contiene soltanto le righe presenti, con `RowId` espliciti,
valori colonnari e ordinamento dichiarato. Gli indici ad albero individuano
regioni e intervalli nei blocchi; non assegnano un file a ogni punto sparso.
Anche dati sparsi e freddi si conservano in segmenti immutabili compatti.

Si distinguono tre accessi: routing dei predicati tramite l'albero delle
regioni; localizzazione di una riga tramite `RowId → regione/blocco`; ricerca
interna nel blocco tramite ID ordinati e indici di pagina. Il prototipo può
usare mappe ordinate in memoria e indici ordinati persistiti; un B+tree paginato
è un'evoluzione se i metadati superano il budget RAM. Nessuna di queste scelte
garantisce costo costante per predicati multidimensionali arbitrari.

### 4.4 Hot table e delta persistenti

La hot table contiene operazioni committate per riga, con CSN e colonne
modificate. Ha un indice per `RowId` e un indice conservativo delle regioni
interessate. Insert, update parziali e tombstone condividono questo livello.

Quando supera i limiti di memoria viene congelata e scaricata in delta
immutabili indicizzati. Un flush di delta non deve riscrivere subito la base.
I lettori combinano i delta in memoria e su disco usando le stesse regole.
Limiti di memoria, byte pendenti e numero di delta producono backpressure,
cioè rallentamento o rifiuto esplicito delle scritture quando il motore non
riesce a smaltirle. Non si ammette crescita illimitata in attesa della compaction.

Una regione densa può essere hot; una regione sparsa può essere cold. Densità
decide la codifica, frequenza delle modifiche influenza quando consolidare.

### 4.5 Directory e formato iniziale

La directory comune descrive base, delta e regioni presenti solo nell'hot.
Per ogni regione registra confini, gruppo/schema, blocchi, statistiche e
copertura delle versioni. I riferimenti fisici non dipendono dai nomi file
derivati dalle coordinate.

```text
BlockRef  = { segment_id, row_groups, eventuale_intervallo_righe, encoding }
Region    = { confini, schema_version, base_csn, gruppi, delta_refs, stats }
Manifest  = { format_version, generation, persisted_csn,
              schemi, topologia, regioni, indici, contatori }
ReadView  = { visible_csn, manifest_fissato, riferimenti_hot_fissati }
```

`base_csn` indica fino a quale commit la regione è stata consolidata; il
manifest mantiene i delta successivi. `persisted_csn` è il più alto prefisso
di commit interamente rappresentato in file durevoli, anche solo come delta.
Indici di localizzazione e primary key devono riflettere lo stesso stato,
direttamente o tramite delta, oppure essere ricostruibili senza ambiguità.

Arrow rappresenta dati tipizzati per colonne in memoria; Parquet è un formato
colonnare su disco. Un row group Parquet raccoglie un insieme di righe e,
al suo interno, separa i dati delle colonne in pagine. Arrow IPC è il formato
di scambio/serializzazione usato per conservare i batch Arrow dei delta.

Per il primo esperimento si usa un Parquet per segmento e gruppo di colonne,
con directory `(regione, gruppo) → row group`. Separare inizialmente i row
group tra celle isola il costo dei file; non elimina i metadati dei row group
piccoli. Una seconda variante condivide row group tra celle e registra gli
intervalli di righe, misurando la lettura aggiuntiva. La codifica densa con ID
impliciti viene introdotta solo dopo questo confronto.

Il layout persistente proposto è:

```text
database/
  CURRENT                    # riferimento al manifest durevole
  manifests/<generation>     # schema, indici/directory e riferimenti ai dati
  segments/<id>.parquet       # base immutabile, più blocchi per file
  deltas/<id>                # operazioni ordinate e metadati di versione
  wal/<sequence>.log          # transazioni non ancora coperte dal checkpoint
```

I delta riusano Arrow IPC per valori tipizzati; la cornice esterna registra
versione del formato, operazioni, CSN, lunghezze e checksum. Il manifest può
essere uno snapshot completo all'inizio, poi un insieme di pagine immutabili
con radice condivisa. Tutti i formati interni hanno versione esplicita,
controlli delle lunghezze e degli offset e identificativi non riutilizzati.
Un formato sconosciuto o dati corrotti causano errore esplicito.

### 4.6 Un esempio completo

La riga 1001 dell'esempio iniziale è nella base al commit 10, con temperatura
22 e pressione 1011. Una query apre lo snapshot S10. Arriva poi il commit 11,
che cambia soltanto la temperatura in 23: il WAL conserva l'operazione e la
hot table la rende visibile alle nuove query.

S10 continua a vedere `(22, 1011)`. Una nuova query S11 vede `(23, 1011)`,
recuperando la pressione dalla base. Il flush salva il delta su disco senza
cambiare questi risultati. La compaction incorpora il commit 11 in un nuovo
blocco e pubblica un nuovo manifest: S10 conserva i riferimenti necessari alla
vecchia versione; i nuovi lettori possono usare la nuova base.

Se il commit 12 cancella la riga, le nuove query la considerano assente,
mentre S11 continua a vederla. Quando gli snapshot precedenti vengono chiusi,
la garbage collection può liberare i file che nessuno usa più. Lo stesso
ciclo vale per una base densa o sparsa: cambia il layout, non la semantica.

## 5. Letture e correttezza del pruning

Il pruning è l'esclusione di blocchi che non possono soddisfare una query.
Le statistiche min/max permettono, per esempio, di saltare un blocco i cui
tempi sono tutti fuori dall'intervallo richiesto. Un Bloom filter è un piccolo
indice probabilistico: può dimostrare l'assenza di un valore, mentre una
risposta «forse presente» richiede comunque la lettura. La proiezione sceglie
le colonne da restituire; il filtro sceglie le righe.

1. Acquisire una `ReadView` coerente e registrarla tra i lettori attivi.
2. Cercare regioni compatibili nei metadati della base e dei delta, includendo
   regioni che esistono soltanto nell'hot. Risolvere una chiave applicativa
   contro l'indice visibile nella stessa vista.
3. Localizzare i blocchi, raggruppare accessi allo stesso segmento e leggere
   le colonne di output, filtro e ricostruzione necessarie.
4. Applicare in ordine di commit soltanto operazioni con
   `region.base_csn < op.csn <= view.visible_csn`, relative alla base fissata.
   Una regione senza base parte da CSN 0. Un update modifica soltanto le
   colonne indicate; una cancellazione elimina la riga.
5. Allineare i gruppi di colonne sullo stesso insieme di `RowId`, versione e
   presenza; applicare filtri e proiezione finale dopo la ricostruzione.
6. Restituire batch in streaming; rilasciare la vista a fine stream o su drop.

Pruning e Bloom devono poter escludere soltanto risultati impossibili. Esempio:
base `x=1`, delta `x=100`, query `x>50`. Le statistiche della sola base non
possono eliminare quella riga. Nel primo motore, una regione con delta visibili
disabilita il pruning sui valori della base; si ricostruisce prima di filtrare.
Le dimensioni immutabili conservano il proprio pruning. Un'ottimizzazione
successiva userà statistiche conservative su base e delta.

Un lookup può consultare prima l'hot, ma una patch parziale non sostituisce le
altre colonne della base. I Bloom riducono letture negative; non ricostruiscono
versioni e non risolvono catene troppo lunghe di aggiornamenti.

La cache di blocchi usa riferimenti fisici immutabili. Una cache di risultati
ricostruiti include generazione, CSN, schema e proiezione: non può essere
riutilizzata in uno snapshot precedente senza una prova di compatibilità.

## 6. Scritture e commit

L'unità pubblica è un `WriteBatch` atomico su una tabella. Contiene insert,
update per colonne e delete. La prima versione rifiuta operazioni multiple
sullo stesso `RowId` nel batch, update/delete di righe assenti e violazioni di
schema o chiave. Insert e upsert non sono sinonimi; un eventuale upsert avrà
un'API esplicita. Le allocazioni di ID sono registrate nel WAL e nei checkpoint.

Il coordinatore esegue:

1. Sotto serializzazione dei writer, validare il batch contro l'ultimo stato
   committato e preparare strutture di memoria, indici e CSN successivo.
2. Appendere nel WAL una transazione completa: intestazione, payload delle
   operazioni e record di commit con conteggio/checksum. Il checksum permette
   di rilevare alterazioni del record. Sincronizzare il WAL con `fsync`, cioè
   richiedere la persistenza oltre i buffer del processo/sistema operativo;
   alla creazione/rotazione sincronizzare anche i metadati di directory.
3. Installare tutte le operazioni e pubblicare insieme indici hot e nuovo
   `visible_csn`, tramite una breve sezione critica condivisa con l'acquisizione
   degli snapshot. Nessun lettore può vedere un sottoinsieme del batch.
4. Restituire il CSN solo dopo durabilità e pubblicazione.

Il contatore allocato non è il watermark visibile. Se il processo cade dopo il
commit durevole e prima della risposta, il risultato per il chiamante è incerto:
la transazione può essere recuperata. Una futura chiave di idempotenza può
gestire retry applicativi; il solo replay idempotente non lo garantisce.
Un errore di I/O che lascia incerto il WAL blocca nuovi commit fino al recovery.

La serializzazione copre batch di scrittura, non rende serializzabile una
sequenza applicativa «leggi, calcola, scrivi» svolta fuori dal coordinatore.

## 7. Snapshot, flush, recovery e garbage collection

### 7.1 Invarianti

- Una `ReadView` mantiene insieme manifest/topologia, CSN e riferimenti ai run
  hot necessari; fissare soltanto il numero di transazione non basta.
- Un run è un insieme di operazioni conservato in memoria o in un file. Per
  ogni vista vale `base_csn <= persisted_csn <= visible_csn`: inizialmente si
  consolida solo ciò che è già coperto da un checkpoint durevole.
- I batch committati sono immutabili. I run appendibili filtrano per CSN e non
  rimuovono dati necessari ai lettori che ne conservano un riferimento.
- Nella vista corrente ogni operazione ha una copertura definita: incorporata
  nella base oppure presente nei delta/hot. Flush e compaction non causano
  doppia applicazione né perdita di operazioni.
- Un file viene pubblicato dopo la sua sincronizzazione. Un file pubblicato
  rimane immutabile. Topologia, gruppi di colonne e indici cambiano insieme.
- Vecchie viste continuano a usare vecchi file e run. Non si associa mai un
  vecchio CSN a un manifest futuro che ne abbia già eliminato la storia.

Gli snapshot valgono finché il loro handle rimane aperto. Riaprire il database
recupera lo stato corrente committato; richiedere in seguito un CSN arbitrario
non è supportato dal primo formato.

### 7.2 Flush e checkpoint

Un checkpoint stabilisce quanto del WAL è già rappresentato completamente
nei file dello storage. Il watermark è il numero di commit che marca quel
confine; cutoff indica il limite scelto per una singola operazione di lavoro.

Il primo checkpoint copre un prefisso completo di commit del database, fino a
`F`, senza spezzare transazioni. Congela i run interessati; le nuove scritture
continuano in altri run. Persistendo quel prefisso come delta si può avanzare
il checkpoint senza consolidare tutte le regioni nella base.

1. Scrivere delta/segmenti e indici temporanei, chiuderli, sincronizzarli e
   installarli con nomi definitivi; sincronizzare le directory interessate.
2. Costruire e sincronizzare un nuovo manifest che copra ogni operazione fino
   a `F`, mantenendo i riferimenti precedenti ancora necessari.
3. Sotto coordinamento della pubblicazione, verificare che la generazione di
   partenza sia valida. Sostituire `CURRENT` tramite file temporaneo sincronizzato,
   rename atomico e sincronizzazione della directory.
4. Pubblicare in memoria la nuova vista, conservando tutti i commit `> F`
   arrivati durante il lavoro. I vecchi lettori trattengono i propri run.
5. Solo adesso rimuovere il prefisso WAL coperto da `persisted_csn = F`.

Inizialmente lavora un solo publisher di manutenzione. Il coordinatore dei
commit protegge il cambio finale, non l'intera costruzione dei file. Un flush
di alcune sole regioni non autorizza ad avanzare il watermark globale.

### 7.3 Compaction, split e merge

La compaction legge una vista fissata e sceglie un cutoff C non superiore al
suo `persisted_csn`; per consolidare dati più recenti esegue prima un flush.
Per ciascuna regione incorpora tutte le operazioni tra il vecchio `base_csn`
e C, senza buchi e per tutti i gruppi di colonne. Scrive nuovi blocchi e
registra `base_csn = C`. Nel merge di regioni con cutoff diversi sceglie C
almeno pari al maggiore e porta tutte le sorgenti a quel punto. Uno split
assegna lo stesso cutoff ai figli. I run condivisi
con altre regioni restano referenziati finché contengono operazioni necessarie;
la copertura regionale evita di riapplicarne la parte già consolidata.

Split e merge sono riscritture dello stesso tipo. Nuovi confini, blocchi di
tutti i gruppi e indici vengono pubblicati in una generazione unica. I delta
mantengono identità logiche e attributi di routing, non soltanto una vecchia
coordinata fisica: quelli successivi al cutoff devono essere instradati secondo
la nuova topologia durante la pubblicazione. Gli snapshot precedenti
continuano a usare la propria topologia.

Un tombstone può sparire dalla nuova base solo dopo aver assorbito tutte le
versioni precedenti coperte, evitando che una riga cancellata ricompaia. La
vecchia generazione conserva ciò che serve ai suoi lettori. Una compaction
non deve incrementare il CSN logico né eliminare aggiornamenti arrivati dopo
il proprio cutoff.

### 7.4 Recovery e GC

All'apertura si acquisisce il lock esclusivo del database, si valida `CURRENT`
e il suo manifest, poi si riproducono soltanto transazioni WAL complete con
CSN superiore al watermark persistito. Indici, contatori e stato hot devono
essere ricostruibili. Una coda incompleta viene troncata al confine valido
prima di appendere; corruzione interna o file referenziati mancanti producono
un errore, non un recupero silenzioso con perdita di dati.

| Punto di arresto | Stato da recuperare |
|---|---|
| WAL senza transazione completa | Nessuna operazione parziale visibile |
| Commit WAL durevole, risposta non inviata | Batch intero recuperato; esito incerto per il chiamante |
| File nuovi, `CURRENT` ancora precedente | Vecchio manifest più WAL; nuovi file orfani |
| Nuovo `CURRENT`, vecchio WAL ancora presente | Replay solo oltre `persisted_csn` |
| Vecchio lettore durante compaction | Vecchia vista completa fino al rilascio |

GC elimina solo file non raggiungibili da `CURRENT`, viste attive o lavori di
manutenzione registrati. Età minima e nome file non sono prove di sicurezza.
Il rilascio degli snapshot permette il recupero dello spazio; metriche e budget
rendono visibile quanto un lettore lungo trattiene. Non si invalidano snapshot
silenziosamente per rispettare un limite di spazio.

## 8. Politica adattiva e limiti di risorse

All'inizio le regole sono esplicite e deterministiche: target di byte per
segmento, limiti di blocco, occupazione densa, byte delta e budget di lavoro
in background. Il packing raggruppa blocchi compatibili per schema/gruppo e
vicinanza nelle letture; può unire celle sparse senza cambiare il routing.

La scelta denso/sparso confronta costi stimati o codifiche di campione, inclusi
ID, bitmap, pagine e indici. Le soglie per cambiare rappresentazione hanno
isteresi: il guadagno atteso deve ripagare la riscrittura e superare un margine,
evitando oscillazioni dopo piccoli cambiamenti.

Uno split serve quando migliora capacità o selettività; una compaction serve
anche senza split. Il feedback del workload potrà scegliere assi e tempi di
consolidamento dopo che il packing avrà un vantaggio misurato. Non si promette
una soglia universale di densità o write amplification.

Il motore espone budget per hot table, cache, directory, query in corso, delta
per regione e I/O di manutenzione. Metriche minime: RAM per componente, byte
letti/scritti, file aperti, profondità dei delta, spazio live/temporaneo/trattenuto
dagli snapshot, tempo di routing, latenza e attese dei writer. Le query in
streaming e il consolidamento per blocchi devono rispettare questi budget.

## 9. Stato reale del prototipo

Il progetto già presente è una libreria Rust: Rust è il linguaggio di
implementazione, Arrow/Parquet gestiscono i dati colonnari e sled è il database
chiave-valore locale usato come catalogo. Questa tabella descrive funzionalità
esistenti, da distinguere dal contratto proposto nelle sezioni precedenti.

| Area | Presente nel codice | Confine attuale |
|---|---|---|
| Formato | Arrow, Parquet, gruppi di colonne | Un file per coordinata/gruppo/versione; nessun packing |
| Routing | `LevelMap`, `DimensionMap`, split row/hash/range e merge tra fratelli | Celle base indipendenti non accorpabili; nessuna codifica densa/sparsa distinta |
| Scritture recenti | Un record WAL per chiamata su più celle, con checksum e sincronizzazione; correzioni e cancellazioni raggiungono anche le righe nel buffer | Il buffer è per tabella e richiede ID nuovi |
| Update/delete | Patch a riga intera e cancellazioni per `__row_id`, applicate in un passaggio per gruppo | Un cambio di cella richiede due operazioni separate |
| Query | Pruning, filtri Arrow anche con OR, join verticale e proiezioni sulle patch | Enumera le coordinate della tabella e materializza i risultati in memoria |
| Versioni | `create_executor` conserva le versioni dei file, le patch e il buffer della stessa vista | Lo snapshot vale per un esecutore e una tabella, senza storico riapribile |
| Manutenzione | File sincronizzati, pubblicazione atomica nel catalogo, GC manuale che conserva i file dei lettori | Una vista non attende lo scrittore; gli scrittori della stessa tabella si attendono fra loro |
| Bloom filter | Solo sulle dimensioni hash, dimensionati in base alle righe del gruppo Parquet | Il lettore usa coordinate e statistiche Parquet |
| Lettori esterni | `manifest.json` elenca i file correnti di ogni tabella | Buffer e correzioni in sospeso entrano nei file con `compact` |
| Formato su disco | Il file `FORMAT` fa rifiutare i database più recenti della libreria | Nessuna conversione fra formati ancora scritta |

`LevelMap` descrive le suddivisioni sulla dimensione della riga; `DimensionMap`
quelle locali su hash/range. Il routing è il procedimento che assegna una
riga alla regione o individua le regioni da cercare. Un catalogo latest-only
registra soltanto la versione più recente di ogni coordinata.

Riferimenti: [API](../src/api/database.rs), [catalogo](../src/catalog/version_catalog.rs),
[routing](../src/partitioning/dimension_map.rs), [inserimento](../src/write/batch_insert.rs),
[patch](../src/write/patch_log.rs), [WAL](../src/write/patch_wal.rs),
[lettore](../src/query/direct_executor.rs), [writer Parquet](../src/storage/parquet_writer.rs).

Le [prove sul motore corretto](review-generale-2026-12-21/correzioni.md)
coprono interruzioni del processo, letture concorrenti, persistenza e confronto
con le righe di ingresso. Restano da verificare la perdita di alimentazione e i
guasti del dispositivo. L'API di transazione mista della sezione seguente resta
una proposta.

## 10. API e mappa di implementazione

Superficie prevista, da introdurre separatamente dall'API attuale:

```text
db.write_batch(table, operations) -> Commit { csn, inserted_row_ids }
db.snapshot()                    -> Snapshot
snapshot.get(table, row_id, columns) -> row | absent
snapshot.scan(table, filter, columns) -> stream<RecordBatch>
db.flush()                       -> checkpoint report
db.compact(table, budget)         -> maintenance report
db.stats()                       -> storage/query/maintenance metrics
```

I filtri dichiarano gli operatori supportati e mantengono semantica SQL dei
`NULL` dove applicabile; gli operatori non supportati falliscono esplicitamente.
Ordine delle righe non garantito senza una richiesta specifica. Lo schema è
fisso nella prima versione di una tabella; versioni e ID stabili preparano
evoluzioni successive senza introdurre ora `ALTER TABLE`.

| Modulo | Intervento previsto |
|---|---|
| `partitioning/*` | Riutilizzare formule/topologie, esporre visita delle sole regioni compatibili |
| `storage/chunk_coord.rs` | Conservare identità logica, separare localizzazione fisica |
| Nuovi `storage/segment*`, `storage/directory*` | Segment writer/reader, BlockRef, indice regione/blocco, codifiche |
| `storage/parquet_writer.rs` | Dimensionare Bloom, consentire più celle per segmento e gruppi controllati |
| Nuovi `catalog/manifest*`, `concurrency/read_view*` | Manifest versionati, publisher e riferimenti dei lettori |
| `write/patch_log.rs`, `patch_wal.rs` | Transazioni WAL complete, delta per attributi e hot table indicizzata |
| Nuovo coordinatore in `write/*` | Validazione batch, CSN committato e pubblicazione atomica |
| `write/compaction.rs`, `auto_compaction.rs` | Flush di delta, copertura delle versioni, riscrittura con budget |
| `query/*` | Lettura da ReadView, overlay corretto, streaming e pruning sicuro |
| `api/database.rs` | Nuove API, diagnostica, GC per raggiungibilità e apertura esclusiva |

Sled può restare un supporto per metadati/indici ricostruibili, ma non può
costituire una seconda autorità latest-only indipendente dal manifest. La
scelta concreta di persistervi pagine della directory deve rispettare le stesse
radici versionate e lo stesso protocollo di pubblicazione.

Il nuovo formato usa una versione distinta dal legacy. La prima migrazione
sarà offline verso una directory nuova, con controllo di valori, ID e schema;
l'origine rimane disponibile. Il reader non deve interpretare automaticamente
un vecchio `tx_id` come CSN committato. Nessuna conversione in-place implicita.

## 11. Sequenza di lavoro e criteri di avanzamento

| Passo | Risultato verificabile | Condizione per avanzare |
|---|---|---|
| P0 — misure affidabili | Bloom corretti/disabilitati, confronto dei valori, contabilità dello spazio | Risultati riproducibili con configurazioni dichiarate |
| P1 — packing offline | Variante immutabile nello stesso benchmark, directory e segmenti Parquet | Un compromesso utile tra selettività, scansioni, spazio e metadati |
| P2 — storage versionato | ReadView, WAL transazionale, delta persistenti, manifest, checkpoint e GC | Correttezza dopo crash e con lettori durante riscritture |
| P3 — codifiche e aggiornamenti | Denso/sparso, patch per colonne e manutenzione limitata | Vantaggio misurato includendo costo delle conversioni |
| P4 — uso esterno | API/documentazione stabili per una release, workload reale e integrazione Arrow | Esempio riproducibile utile a un utilizzatore indipendente |

P1 è un esperimento su dati immutabili, non una dimostrazione transazionale.
Può riusare l'attuale benchmark senza sostituire il write path. Se il packing
non conserva un vantaggio utile, si rivedono granularità e ordinamento prima
di sviluppare P2. Il passaggio a P3 non obbliga a usare la codifica densa in
tutte le tabelle. Ogni passo deve poter essere revisionato in cambiamenti
piccoli, con documentazione dello stato implementato aggiornata.

## 12. Verifica e interpretazione delle misure

### Evidenza disponibile

Il [benchmark decisivo](../examples/decisive_layout_benchmark.rs) confronta
reticolo fisso, griglia adattiva e lettore Arrow di un Parquet ordinato.
Le misure storiche sono warm, con dati in RAM e un solo gruppo di colonne;
verificano i conteggi, non l'uguaglianza completa dei risultati.
`candidate_compressed_bytes` è una stima dai metadati, non I/O misurato.
L'esempio DuckDB è un confronto distinto.

Il writer usa Parquet 53.4.1 con NDV, stima del numero di valori distinti,
di default pari a 1.000.000 e probabilità
di falso positivo 0,05: circa 1 MiB per Bloom. Il baseline non li scrive.
Per il caso UUID uniforme, i CSV locali riportano 5.600 file e 11.379,36 MiB;
due Bloom per file spiegano per calcolo 11.200 MiB, circa il 98,4%. Per la
griglia adattiva, 448 dei 571,41 MiB sono spiegabili allo stesso modo.
Sono attribuzioni da codice e misure storiche, non risultati di una prova
corretta già eseguita. Il numero di file e gli altri costi restano da misurare.

### Prove richieste

- Confrontare tutte le colonne richieste e la molteplicità delle righe con un
  modello semplice di riferimento, normalizzando l'ordine. Includere `NULL`,
  patch parziali, delete, chiavi duplicate e ID senza primary key.
- Verificare invarianti di routing, confini negativi, split/merge, directory,
  cambi di codifica e allineamento tra gruppi.
- Eseguire sequenze di write/flush/compact/scan e fault injection in ogni
  confine durevole. Verificare transazioni multicella tutte-o-niente, riapertura,
  code WAL interrotte e vecchi snapshot durante GC.
- Coprire esplicitamente update che cambiano un predicato, regioni solo hot,
  delete seguito da consolidamento e commit arrivati durante il flush.
- Misurare UUID/Zipf e timestamp uniforme, query puntuali, entità+tempo,
  range e scansioni larghe; provare più gruppi di colonne e dati oltre RAM.
- Dichiarare cache, hardware, versioni, compressione, configurazione dei Bloom,
  ordinamento e row group. Misurare separatamente payload, Bloom, footer/indici,
  WAL, file obsoleti e spazio di picco. Separare I/O effettivo da stime.
- Per il confronto di layout mantenere il più possibile comune il percorso
  di lettura; per confronti di motore includere un baseline configurato per lo
  stesso workload e verificare che i risultati abbiano la stessa semantica.
- Misurare scritture sostenute, latenza di coda e p95/p99 con campioni sufficienti,
  includendo flush e consolidamento. Dichiarare numeratore/denominatore della
  write amplification: WAL e riscritture non vanno nascosti.

Il gate prestazionale è un compromesso scelto per il workload, non «vincere
ogni query». Budget e regressioni ammesse si fissano prima della prova.
Le vecchie soglie, inclusa write amplification < 1,5×, non sono garanzie del
progetto e richiedono una definizione/motivazione sperimentale.

Per riprodurre il punto di partenza, prima delle modifiche P0:

```bash
cargo test
cargo run --release --example decisive_layout_benchmark -- \
  --profile quick --output benchmarks/results/decisive_before_p0.csv
```

Scegliere un percorso di output nuovo per ogni prova, conservando configurazione
e revisioni del codice. La scrittura di questo documento non ha rieseguito test
o benchmark e non ha modificato il motore.

## 13. Apertura del progetto e decisioni residue

Una prima release aperta deve offrire installazione ed esempio minimi, limiti
espliciti, benchmark riproducibili, formato versionato e un percorso per
segnalare problemi e contribuire. Servono CI sulle verifiche essenziali e un
elenco breve di attività indipendenti, ricavato dai passi P0–P4.

Alla data di questo documento non risultano una licenza nel repository né
metadati `license` in `Cargo.toml`: la scelta spetta al titolare e non viene
effettuata da questo design. La novità algoritmica e l'adozione restano da
dimostrare; il valore del lavoro comprende anche risultati negativi affidabili.

Restano da scegliere mediante prototipi: taglia dei segmenti/blocchi, soglia e
codifica densa, indici paginati quando la directory supera RAM, budget dei delta
e integrazione con un consumatore Arrow. Sono parametri o estensioni; atomicità,
identità stabile, visibilità e protezione degli snapshot sono invarianti.

I precedenti delimitano il contributo senza sostituire le prove:

- [Zarr sharding](https://zarr-specs.readthedocs.io/en/latest/v3/codecs/sharding-indexed/index.html)
  separa chunk accessibili da oggetti fisici, raggruppandoli con un indice interno.
- [TileDB](https://www.vldb.org/pvldb/vol10/p349-papadopoulos.pdf) descrive frammenti
  densi/sparsi, aggiornamenti sparsi su array densi e consolidamento.
- [L-Store](https://arxiv.org/abs/1601.04084) studia un motore unificato per
  transazioni e analisi con staging e consolidamento consistente delle versioni.

La tesi specifica da verificare in ChunkDB è la combinazione di routing per
regioni, packing, scelta della codifica e costo di manutenzione per il carico
embedded dichiarato, con una implementazione leggibile e confrontabile.
