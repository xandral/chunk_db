//! One transactional client and a concurrent analytic client. See benchmarks/README.md.
use clap::{Parser, ValueEnum};
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::{
    atomic::{AtomicUsize, Ordering::SeqCst},
    Barrier,
};
use std::time::Instant;

#[path = "telemetry_replay/hydraulic.rs"]
mod hydraulic;
#[path = "htap/live.rs"]
mod live;
#[path = "htap/persistent.rs"]
mod persistent;
#[path = "htap/ram.rs"]
mod ram;

const CHANNELS: usize = 17;
const TICKS: usize = 6000;
type Row = (usize, usize, i64); // sensor, tick, value
fn key(s: usize, t: usize) -> i64 {
    (t * 32 + s) as i64
}

#[derive(Clone, Copy, ValueEnum, PartialEq)]
enum Suite {
    All,
    Persistent,
    Predicate,
    Ram,
    Logged,
    Export,
    Live,
}
#[derive(Parser)]
struct Args {
    /// UCI hydraulic text files.
    data: PathBuf,
    #[arg(long, default_value_t = 3)]
    rounds: usize,
    #[arg(long, default_value_t = 64)]
    writes: usize,
    #[arg(long, default_value_t = 4096)]
    ram_writes: usize,
    #[arg(long, value_enum, default_value = "all")]
    suite: Suite,
    /// New directory for the DuckDB control input.
    #[arg(long)]
    export: Option<PathBuf>,
    /// Also fail on a wrong result in the changed-value predicate probe.
    #[arg(long)]
    strict: bool,
}

struct Work {
    ticks: usize,
    base: Vec<Row>,
    ops: Vec<Row>,
    initial: i64,
}

impl Work {
    fn new(data: &Path, n: usize) -> Self {
        // Four independent cycles spread over the input. Preserve native rates.
        let cycles = hydraulic::load(data, 552);
        let ticks = cycles.len() * TICKS;
        let mut base = Vec::new();
        for (i, c) in cycles.iter().enumerate() {
            assert_eq!(c.id, 552 * i);
            base.extend(
                c.samples
                    .iter()
                    .map(|s| (s.sensor, i * TICKS + s.tick, s.value)),
            );
        }
        let initial = base.iter().map(|r| r.2).sum();
        let mut state = base.clone();
        let mut seed = 42u64;
        let mut ops = Vec::with_capacity(n);
        for i in 0..n {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            // 75% of corrections hit the most recent cycle.
            let k = if i % 4 == 0 {
                seed as usize % state.len()
            } else {
                state.len() - 1 - seed as usize % 43680
            };
            state[k].2 += 1;
            ops.push(state[k]);
        }
        Self {
            ticks,
            base,
            ops,
            initial,
        }
    }

    fn export(&self, dir: &Path, n: usize) {
        std::fs::create_dir(dir).unwrap();
        for (name, rows) in [("base.csv", &self.base[..]), ("ops.csv", &self.ops[..n])] {
            let mut out = BufWriter::new(std::fs::File::create(dir.join(name)).unwrap());
            writeln!(out, "id,sensor,tick,v").unwrap();
            for &(s, t, v) in rows {
                writeln!(out, "{},{s},{t},{v}", key(s, t)).unwrap();
            }
            out.flush().unwrap();
        }
    }

    fn expected(&self, n: usize) -> Vec<Row> {
        let mut rows = self.base.clone();
        for &(s, t, v) in &self.ops[..n] {
            let i = rows.binary_search_by_key(&(t, s), |r| (r.1, r.0)).unwrap();
            assert_eq!(rows[i].2 + 1, v);
            rows[i].2 = v;
        }
        rows
    }
}

trait Engine: Sync {
    fn write(&self, index: usize, change: Row);
    fn point(&self, s: usize, t: usize) -> i64;
    fn sum(&self) -> i64;
}

#[derive(Default)]
struct Log {
    writes: Vec<u64>,
    reads: Vec<u64>,
    scans: Vec<u64>,
    advanced: usize,
    invalid: usize,
    writer_ns: u64,
}

fn elapsed(t: Instant) -> u64 {
    t.elapsed().as_nanos() as u64
}
fn p(xs: &[u64], n: usize) -> f64 {
    if xs.is_empty() {
        return 0.;
    }
    let mut sorted = xs.to_vec();
    sorted.sort_unstable();
    if n == 50 && sorted.len().is_multiple_of(2) {
        return (sorted[sorted.len() / 2 - 1] as f64 + sorted[sorted.len() / 2] as f64) / 2000.;
    }
    sorted[(xs.len() * n).div_ceil(100) - 1] as f64 / 1000.
}
impl Log {
    fn print(&self, layout: &str, round: usize, mode: &str) {
        println!(
            "{layout},{round},{mode},{},{},{},{},{},{:.3},{:.3},{:.3},{:.3},{:.3},{:.3},{:.3}",
            self.writes.len(),
            self.reads.len(),
            self.scans.len(),
            self.advanced,
            self.invalid,
            p(&self.writes, 50),
            p(&self.writes, 95),
            p(&self.reads, 50),
            p(&self.reads, 95),
            p(&self.scans, 50),
            p(&self.scans, 95),
            self.writer_ns as f64 / 1e6
        );
    }
}

// Also release the reader if a write or the immediate read-back panics.
struct Stop<'a>(&'a AtomicUsize, usize);
impl Drop for Stop<'_> {
    fn drop(&mut self) {
        self.0.store(self.1, SeqCst);
    }
}

fn stable_scans(db: &impl Engine, expected: i64, layout: &str, round: usize, mode: &str) {
    let mut baseline = Log::default();
    for _ in 0..12 {
        let start = Instant::now();
        let value = db.sum();
        baseline.scans.push(elapsed(start));
        assert_eq!(value, expected);
    }
    baseline.print(layout, round, mode);
}

fn measure(db: &impl Engine, w: &Work, n: usize, layout: &str, round: usize, mixed: bool) {
    assert_eq!(db.sum(), w.initial);
    if !mixed {
        stable_scans(db, w.initial, layout, round, "sum_only");
    }
    let started = AtomicUsize::new(0);
    let done = AtomicUsize::new(0);
    let barrier = Barrier::new(if mixed { 2 } else { 1 });
    let mut out = std::thread::scope(|scope| {
        let reader = mixed.then(|| {
            scope.spawn(|| {
                let mut log = Log::default();
                barrier.wait();
                loop {
                    let lo = done.load(SeqCst);
                    let start = Instant::now();
                    let sum = db.sum();
                    let ns = elapsed(start);
                    let completed = done.load(SeqCst);
                    let hi = started.load(SeqCst);
                    log.scans.push(ns);
                    log.advanced += usize::from(completed > lo);
                    // Each completed correction raises the global checksum by exactly one.
                    if !(lo as i64..=hi as i64).contains(&(sum - w.initial)) {
                        log.invalid += 1;
                    }
                    if completed == n {
                        break;
                    }
                }
                log
            })
        });
        let mut writes = Vec::with_capacity(n);
        let mut reads = Vec::with_capacity(n);
        barrier.wait();
        let _stop = Stop(&done, n);
        let all = Instant::now();
        for (i, &change @ (s, t, v)) in w.ops[..n].iter().enumerate() {
            started.store(i + 1, SeqCst);
            let start = Instant::now();
            db.write(i, change);
            writes.push(elapsed(start));
            done.store(i + 1, SeqCst);
            let start = Instant::now();
            let got = db.point(s, t);
            reads.push(elapsed(start));
            assert_eq!(got, v, "read after write at ({s},{t})");
        }
        let writer_ns = elapsed(all);
        let scans = reader.map(|h| h.join().unwrap()).unwrap_or_default();
        Log {
            writes,
            reads,
            writer_ns,
            ..scans
        }
    });
    let mode = if mixed { "mixed" } else { "writer_only" };
    if mixed && out.advanced == 0 {
        eprintln!("WARNING no confirmed overlap in {layout} round {round}");
    }
    if db.sum() != w.initial + n as i64 {
        out.invalid += 1;
    }
    out.print(layout, round, mode);
    assert_eq!(out.invalid, 0, "unexpected range for global checksum");
}

fn main() -> std::process::ExitCode {
    let args = Args::parse();
    assert!(args.rounds > 0 && args.writes > 0 && args.ram_writes > 0);
    let work = Work::new(&args.data, args.writes.max(args.ram_writes));
    if let Some(dir) = &args.export {
        work.export(dir, args.writes);
    }
    if args.suite == Suite::Export {
        assert!(args.export.is_some());
        return std::process::ExitCode::SUCCESS;
    }
    eprintln!(
        "rows={} ticks={} initial={} rayon={}",
        work.base.len(),
        work.ticks,
        work.initial,
        rayon::current_num_threads()
    );
    println!("layout,round,mode,updates,points,sums,spanning_commits,invalid,update_p50_us,update_p95_us,point_p50_us,point_p95_us,sum_p50_us,sum_p95_us,writer_ms");
    if matches!(args.suite, Suite::All | Suite::Persistent) {
        persistent::run(&work, args.rounds, args.writes);
    }
    let predicate_ok = !matches!(
        args.suite,
        Suite::All | Suite::Persistent | Suite::Predicate
    ) || persistent::changed_predicate(&work);
    if matches!(args.suite, Suite::All | Suite::Ram) {
        ram::run(&work, args.rounds, args.ram_writes);
    }
    if matches!(args.suite, Suite::All | Suite::Logged) {
        ram::logged_run(&work, args.rounds, args.writes);
    }
    if matches!(args.suite, Suite::All | Suite::Live) {
        let invalid = persistent::live(&work) + ram::live(&work);
        assert_eq!(invalid, 0, "a query during growth saw an invalid sum");
    }
    if !predicate_ok && args.strict {
        std::process::ExitCode::FAILURE
    } else {
        std::process::ExitCode::SUCCESS
    }
}
