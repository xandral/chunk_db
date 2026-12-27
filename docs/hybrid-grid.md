# Griglia a coordinate dirette e densità locale

La [prova successiva su dati di sensori idraulici](telemetry-replay.md)
verifica quanto rimane del vantaggio quando si limita la memoria e si
includono letture e salvataggio.

Revisione del 17 dicembre 2026 dell'[esperimento Rust](../examples/hybrid_grid.rs).
Nel caso misto, scegliere un array denso o un B-tree per blocco risparmia il
**45,46% di heap** rispetto agli array sempre densi. Una bitmap con indice
di rango e valori compatti risparmia il **48,78%** usando lo stesso formato
in tutti i blocchi occupati. La differenza più grande nelle scritture si
ottiene cambiando **quando** si passa all'array.

I rettangoli di questa prova hanno dimensioni fisse. Cambia la rappresentazione
del contenuto. Ridisegnare i confini dei rettangoli in base alla densità resta
un esperimento distinto.

## Struttura provata

Il dominio è una griglia di 512 sensori per 4.096 istanti discreti.
Ogni posizione può contenere un intero a 64 bit oppure essere assente.
È una prova sull'occupazione di coordinate univoche. Non ci sono valori SQL
`NULL` o misure duplicate alla stessa coordinata. Lo zero è un valore valido.

Ogni blocco di 16 sensori × 256 istanti contiene 4.096 posizioni. Con divisioni
intere, la formula individua il blocco e la posizione locale.

```text
blocco = (sensore / 16) * 16 + istante / 256
slot   = (sensore % 16) * 256 + istante % 256
```

La directory diretta usa un vettore con una voce per blocco. I blocchi vuoti
non allocano dati. Per separare il costo della directory dal costo della
rappresentazione interna, una variante usa un secondo B-tree per trovare i blocchi
non vuoti. Anche in quel caso i confini sono regolari e noti.

| Nome nel CSV | Directory | Dentro un blocco occupato |
|---|---|---|
| Dense | Diretta | Array di valori e bitmap di presenza |
| Tree | Diretta | BTreeMap con chiavi locali a 16 bit |
| Hybrid | Diretta | Array denso oppure BTreeMap |
| IndexedHybrid | BTreeMap | Come Hybrid |
| Sorted | Diretta | Due vettori paralleli di posizioni ordinate e valori |
| HybridSorted | Diretta | Array denso oppure vettori ordinati |
| Ranked | Diretta | Bitmap, contatori di bit per parola e valori compatti |

Gli ibridi passano all'array dal 75% di occupazione in su e tornano alla
rappresentazione sparsa al 50% o meno. Fra le due soglie conservano la
rappresentazione precedente. Sono scelte sperimentali per evitare conversioni
ripetute, da ricalibrare al variare delle dimensioni di chiavi e valori.

In [Ranked](../examples/hybrid_grid/ranked.rs) un bit indica se una coordinata
è presente. Per trovare l'indice nel vettore dei valori si somma il numero
di bit impostati nelle parole precedenti, precalcolato, a quelli che precedono
la posizione nella parola corrente. Inserire una coordinata può richiedere
di spostare valori e di aggiornare i contatori successivi.

## Verifica delle misure originali

La verifica ha coperto le 90 righe di misure sulla griglia e le 15 sui cicli,
con una replica del codice originale sugli stessi tre semi. Nel caso misto il rapporto
tra i tempi di Tree e Hybrid per una lettura riuscita per valore era 8,35×
e nella replica 8,32×. I byte di heap coincidono. Il rapporto riguardava
solo quel campionamento e quel termine di confronto.

C'era un effetto d'ordine. Nei tre scenari con la stessa occupazione in tutti
i blocchi, le due modalità di campionamento hanno la stessa distribuzione
teorica. La seconda serie risultava più rapida in 54 confronti su 54.
Ora l'ordine si inverte a ogni giro e le tabelle confrontano le due serie
quando ciascuna viene eseguita **per prima**. Negli stessi tre scenari la
lettura per blocco è più rapida in 55 casi su 105. Se si confronta invece la
stessa traccia nelle due posizioni, la seconda è più rapida 104 volte su 105
per valore e 102 su 105 per blocco. È una misura dell'effetto dell'ordine,
senza isolamento della causa hardware.

## Letture su blocchi con occupazione diversa

In Mixed, 256 blocchi contengono 204 valori e 256 ne contengono 3.892.
Le posizioni sono casuali. I tempi indicano nanosecondi per operazione,
tranne la somma completa, espressa in millisecondi.

| Variante | MiB | Per valore | Per blocco | Assenza | Somma di 128 istanti | Somma completa, ms | Incremento |
|---|---:|---:|---:|---:|---:|---:|---:|
| Dense | 16,27 | 11,72 | 12,31 | 2,19 | 93,12 | 0,2387 | 7,63 |
| Tree | 12,66 | 103,45 | 87,39 | 45,90 | 309,45 | 1,0539 | 88,54 |
| Hybrid | 8,88 | 13,11 | 30,05 | 38,35 | 108,16 | 0,1639 | 7,41 |
| IndexedHybrid | 8,88 | 48,40 | 62,12 | 67,09 | 154,74 | 0,1701 | 38,19 |
| Sorted | 10,02 | 36,86 | 34,87 | 9,15 | 117,84 | 0,1299 | 24,59 |
| HybridSorted | 8,65 | 11,78 | 15,84 | 7,92 | 63,84 | 0,1138 | 5,38 |
| Ranked | 8,34 | 12,74 | 12,04 | 2,20 | 56,66 | 0,1061 | 4,82 |

- **Per valore** estrae una coordinata tra quelle presenti. Circa il 95%
  cade nei blocchi densi. Gli incrementi usano una traccia indipendente
  con la stessa distribuzione e modificano solo valori già presenti.
- **Per blocco** sceglie prima un blocco non vuoto con probabilità uniforme
  e poi un suo valore. Il peso dei blocchi densi scende al 50%. Il rapporto
  Tree/Hybrid passa da 7,89× a 2,91×. Il tempo di Hybrid è fra 2,37 e 2,51
  volte quello di Ranked nei cinque semi. Per valore i tempi delle due
  varianti si sovrappongono, con intervalli osservati di 12,89–14,01 ns
  e 12,60–13,12 ns rispettivamente.
- **Assenza** campiona coordinate senza valore. Circa il 95% cade nei blocchi
  sparsi. Si verifica la presenza, senza leggere un valore.
- La **somma** usa anche le posizioni azzerate degli array densi.
  Ricostruire le righe con le relative coordinate avrebbe un costo diverso.

### Conti della memoria

Nella build misurata la directory diretta riserva 48 byte per blocco,
anche vuoto. Nel caso misto, con 1.048.576 valori, i byte di heap dopo
il caricamento ordinato si ricostruiscono così.

| Formato | Calcolo in byte | Totale |
|---|---|---:|
| Dense | 512 × (48 + 4.096 × 8 + 512) | 17.063.936 |
| Hybrid | 512 × 48 + 256 × 33.280 + 256 × 2.976 | 9.306.112 |
| Ranked | 512 × (48 + 512 + 128) + 1.048.576 × 8 | 8.740.864 |

I 2.976 byte per albero con 204 voci sono misurati nella build Rust locale.
La bitmap occupa 512 byte e i 64 contatori di Ranked occupano 128 byte.
Per un blocco con `n` valori e vettori di capacità esatta, escludendo la
directory comune, Sorted richiede `10n` byte, Ranked `640 + 8n` e Dense
33.280. Sorted e Ranked si equivalgono a **320 valori** (7,81% del blocco).
Ranked e Dense si equivalgono a **4.080 valori** (99,61%).

Quindi scegliere per ogni blocco il minimo in byte fra questi tre formati
darebbe in Mixed 8.681.472 byte, appena 59.392 byte (**0,68%**) in meno
di Ranked da solo. È una stima aritmetica per questi dati e questi formati.
Le soglie di convenienza in tempo possono essere diverse.

### A parità di numero di valori conta la distribuzione

| Scenario | Occupazione | Valori | MiB Hybrid | MiB Ranked | Per valore Hybrid, ns | Per valore HybridSorted, ns | Per valore Ranked, ns |
|---|---|---:|---:|---:|---:|---:|---:|
| Sparse | Ogni blocco circa 5% | 104.448 | 1,48 | 1,13 | 43,06 | 10,29 | 4,54 |
| Uniform | Ogni blocco 50% | 1.048.576 | 12,68 | 8,34 | 99,51 | 36,83 | 12,48 |
| Mixed | Metà circa 5%, metà circa 95% | 1.048.576 | 8,88 | 8,34 | 13,11 | 11,78 | 12,74 |
| Dense | Ogni blocco circa 95% | 1.992.704 | 16,27 | 15,54 | 12,59 | 12,52 | 14,51 |
| Islands | Solo 8 blocchi su 512, circa 5% ciascuno | 1.632 | 0,046 | 0,041 | 32,00 | 7,05 | 2,85 |

Confrontando Hybrid e IndexedHybrid si misura il costo della directory.
Entrambi calcolano l'ID del blocco dalle coordinate. In Mixed la ricerca
nel B-tree esterno porta il tempo per valore da 13,11 a 48,40 ns.
In Islands riduce l'heap da 48.384 a 24.440 byte e il tempo sale da 32,00
a 38,91 ns. Questa prova non include un k-d tree.

## Quando conviene espandere il blocco per le scritture

Ogni [ciclo](../examples/hybrid_grid/transitions.rs) usa un singolo blocco
in RAM. Si inseriscono singolarmente nuove coordinate e poi si eliminano
le stesse, nello stesso ordine. Il ciclo include le conversioni ed esclude
la preparazione iniziale, la ricerca nella directory e i controlli.

- **random** parte da 1.024 coordinate casuali e ne aggiunge 2.560 in ordine
  casuale, passando dal 25% all'87,5% di occupazione, poi torna al 25%.
- **append** ha le stesse quantità e usa un prefisso iniziale seguito da
  posizioni crescenti contigue. La cancellazione riparte dall'inizio della
  parte aggiunta. Per misurare la sola crescita si guardi la colonna degli
  inserimenti, che esclude l'eventuale conversione.
- **sparse32** parte da 204 coordinate e aggiunge 32 posizioni casuali,
  poi le rimuove. Il blocco resta sotto il 6% di occupazione.

Hybrid e HybridSorted valutano le soglie dopo gli inserimenti e dopo le
cancellazioni. HotTree e HotSorted partono rispettivamente dagli stessi
alberi e vettori, ma si espandono **prima** della prima scrittura.
Mantengono l'array per il ciclo e ricompattano il risultato alla fine.
Si tratta di una simulazione locale con un solo blocco attivo.

| Variante | Ciclo random, µs | Solo inserimenti append, µs | Ciclo append, µs | Ciclo sparse32, µs |
|---|---:|---:|---:|---:|
| Dense | 12,79 | 6,38 | 12,79 | 0,21 |
| Tree | 368,75 | 110,79 | 192,44 | 4,33 |
| Hybrid | 233,50 | 110,06 | 148,54 | 4,33 |
| Sorted | 972,12 | 59,62 | 576,08 | 3,33 |
| HybridSorted | 516,02 | 56,21 | 73,46 | 3,33 |
| Ranked | 740,25 | 17,12 | 394,67 | 2,50 |
| HotTree | 32,54 | 6,42 | 25,79 | 6,37 |
| HotSorted | 24,06 | 6,38 | 18,09 | 4,54 |

Nel ciclo casuale grande, a parità di B-tree iniziale e finale, anticipare
l'espansione riduce il tempo di un fattore **7,18** (da 7,09 a 7,21 sui
singoli semi). Si evita di fare tutti
gli inserimenti nel formato sparso. HotSorted fa ancora meglio, mentre
Dense è il riferimento più rapido se c'è memoria per mantenere l'array.
In sparse32, HotTree costa più di Hybrid. I due scenari cambiano sia il
numero di scritture sia l'occupazione iniziale, quindi da qui non si ricava
una soglia generale per la conversione. Anche un'unione ordinata in blocco
o una verifica più frequente della densità potrebbero cambiare i risultati.

## Quanto è originale l'idea

| Precedente | Punto in comune | Differenza rispetto al test |
|---|---|---|
| [Goil e Choudhary, 1998](https://www.eecs.northwestern.edu/~sgoil/sc98/node2.html) | Blocchi multidimensionali con rappresentazione locale densa o sparsa | La codifica sparsa BESS conserva gli indici in forma compatta |
| [LAB-tree, VLDB 2011, §4.2](https://www.vldb.org/pvldb/vol4/p1075-zhang.pdf#page=4) | Conversione automatica bidirezionale tra coppie indice-valore e array a indici impliciti | L'albero esterno organizza le coordinate linearizzate e la foglia può cambiare formato quando si riempie |
| [B-Trees Are Back, SIGMOD 2025, §3.5](https://www.cs.cit.tum.de/fileadmin/w00cfj/dis/papers/btrees-are-back.pdf#page=4) e [codice degli autori](https://github.com/m-mueller678/btree24) | Foglie specializzate con accesso per offset per chiavi dense, anche con bitmap | Ricerca attraverso un albero, con diversi formati di foglia |
| [Oracle Essbase 12.2.1](https://docs.oracle.com/cd/E66975_01/doc.1221/essbase_db/dstalloc.html) | Compressione per blocco, anche con coppie indice-valore sotto il 3% di densità | Espansione in cache dei blocchi compressi su disco |
| [Apache SystemDS, MatrixBlock](https://systemds.apache.org/docs/3.4.0/api/java/org/apache/sysds/runtime/matrix/data/MatrixBlock.html#examSparsity()) | Rivalutazione del formato sparso o denso in memoria | Conta i valori numericamente diversi da zero. Qui uno zero misurato è distinto dall'assenza |
| [Apache Lucene, DocValues](https://lucene.apache.org/core/9_11_1/core/org/apache/lucene/codecs/lucene90/Lucene90DocValuesFormat.html) | Offset, bitmap con rango o presenza totale per blocco di identificatori | Segmenti di documenti con ID monodimensionali |
| [Apache TsFile, pagine di valori allineati](https://tsfile.apache.org/UserGuide/latest/FileFormat/DataPages/) | Bitmap di presenza e flusso dei soli valori non nulli in una serie temporale | Formato di pagina con asse dei tempi condiviso. La specifica non implica l'indice di rango di Ranked |

La griglia di Hybrid calcola il rettangolo direttamente e mette l'albero
**dentro** il singolo rettangolo sparso. È una differenza concreta rispetto
a LAB-tree. Anche espandere dati sparsi in un array per elaborarli era
una pratica descritta da [Goil e Choudhary nel 1998](https://www.eecs.northwestern.edu/~sgoil/sc98/node2.html).
La ricerca di fonti tecniche non dimostra l'unicità della
combinazione e non costituisce una ricerca di anteriorità brevettuale.

## Riproduzione

Dalla radice del progetto si può eseguire una prova rapida con
`cargo run --release --locked --example hybrid_grid`. Per acquisire i CSV,
il binario scrive le letture sullo standard output e i cicli sullo standard
error. Il comando seguente crea una cartella nuova a ogni esecuzione.

```bash
cargo test --locked --example hybrid_grid
cargo build --release --locked --example hybrid_grid
mkdir -p benchmarks/results
out=$(mktemp -d benchmarks/results/hybrid.XXXXXX)
for seed in 42 73 123 217 372
do
  target/release/examples/hybrid_grid --profile full --seed "$seed" \
    > "$out/points-$seed.csv" 2> "$out/cycles-$seed.csv"
done
echo "$out"
```

Esecuzione locale su macOS ARM64, Rust 1.96.1, release, un thread. Per ogni
variante e scenario il profilo completo effettua un giro di riscaldamento e
14 misurati, ruotando l'ordine delle sette varianti. Ogni giro esegue 131.072
operazioni per tipo di accesso puntuale, 8.192 finestre di 128 istanti e
una somma completa. Le tracce si ripetono. Le colonne `hit_ns` e
`block_hit_ns` riportano le mediane dei sette lotti in prima posizione.
Le colonne con suffisso `_second_ns` riportano le altre sette misure
aggregate allo stesso modo. Le altre metriche usano tutti i 14 lotti.

I cicli hanno un riscaldamento e 224 ripetizioni per variante e scenario.
Su ogni gruppo di otto ripetizioni, ogni variante occupa ciascuna posizione
e segue direttamente ogni altra variante una volta. Si calcola la mediana
dei totali dei cicli, che può differire dalla somma delle mediane parziali.
Le tabelle riportano la mediana dei cinque risultati per metrica.
I fattori sono rapporti fra mediane. I due CSV finali locali sono
`benchmarks/results/hybrid_grid_balanced_points_20261217.csv` (175 righe)
e `benchmarks/results/hybrid_grid_balanced_cycles_20261217.csv` (120 righe).
La directory dei risultati è esclusa da Git.

Il [contatore di memoria](../examples/hybrid_grid/memory.rs) misura l'heap
richiesto e ancora allocato subito dopo il caricamento ordinato. Include
directory, capacità dei vettori, bitmap e nodi degli alberi. Esclude stack,
overhead dell'allocatore, picchi di conversione, dati di riferimento e
tracce. Durante le conversioni si paga anche il costo del contatore.
Ogni coordinata, le finestre e la somma sono verificate contro dati di
riferimento prima e dopo gli aggiornamenti. I cicli controllano ogni
posizione dopo la fase di inserimento e dopo quella di cancellazione.

## Cosa resta da dimostrare

L'esperimento usa dati sintetici e il B-tree di Rust. Il motore persistente
di ChunkDB rimane invariato. Non sono stati misurati un B+tree paginato,
la compressione su disco, le scritture concorrenti, le transazioni HTAP
o la competitività rispetto a DuckDB e Parquet.

Il caso con un unico blocco sempre disponibile misura solo il possibile
guadagno locale. La [prova su dati idraulici](telemetry-replay.md) include
la selezione dei blocchi, le espulsioni, la ricompattazione, la scrittura
su file e letture intercalate. Restano da verificare i ritardi osservati
in un impianto e le correzioni allo storico già chiuso.
