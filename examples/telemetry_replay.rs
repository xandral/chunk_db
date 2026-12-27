//! Replay UCI hydraulic cycles with a fixed storage heap budget. See docs/telemetry-replay.md.
use clap::Parser;
use std::io::{BufWriter, Read, Seek, Write};
use std::path::PathBuf;
use std::time::{Duration, Instant};

#[path = "telemetry_replay/history.rs"]
mod history;
#[path = "telemetry_replay/hydraulic.rs"]
mod hydraulic;
#[path = "hybrid_grid/memory.rs"]
mod memory;
#[allow(dead_code)] // Only point reads and writes are needed from the shared microbenchmark.
#[path = "hybrid_grid/ranked.rs"]
mod ranked;
#[path = "telemetry_replay/store.rs"]
mod store;
#[path = "telemetry_replay/trace.rs"]
mod trace;
use store::Store;
use trace::{Sample, Trace, BATCH};

const SLOTS: usize = 16 * 256;
const TICKS: usize = 6000;
const CHANNELS: usize = 17;
const PAGES: usize = TICKS.div_ceil(256) * CHANNELS.div_ceil(16);
const WINDOW: usize = 100;
const HEAP_CAP: usize = 512 * 1024;

#[derive(Clone, Copy, Debug)]
enum Order {
    Time,
    Sensor,
}
impl Order {
    fn address(self, sensor: usize, tick: usize) -> (usize, usize) {
        let block = (tick / 256) * CHANNELS.div_ceil(16) + sensor / 16;
        let slot = match self {
            Self::Time => (tick % 256) * 16 + sensor % 16,
            Self::Sensor => (sensor % 16) * 256 + tick % 256,
        };
        (block, slot)
    }
}

#[derive(Parser)]
struct Args {
    /// Directory containing the 17 UCI hydraulic sensor text files.
    data: PathBuf,
    /// Use one cycle in this many, starting with the first.
    #[arg(long, default_value_t = 45)]
    stride: usize,
    /// Measured repetitions per strategy, after warmup. Must be even.
    #[arg(long, default_value_t = 12)]
    rounds: usize,
    /// Disable the fast path for ordered writes in both strategies.
    #[arg(long)]
    plain: bool,
    /// Archive sampled cycles in a new directory and serve historical reads on stdin.
    #[arg(long)]
    history: Option<PathBuf>,
}

#[derive(Debug)]
struct ResultRow {
    peak: usize,
    promotions: usize,
    evictions: usize,
    total: Duration,
    mixed: Duration,
}

fn run<const HOT: bool, const APPEND: bool>(
    traces: &[Trace],
    order: Order,
    expected: &[u8],
) -> std::io::Result<ResultRow> {
    let mut file = tempfile::tempfile()?;
    let (mut promotions, mut evictions) = (0, 0);
    let mut mixed = Duration::ZERO;
    memory::start_peak();
    let start = Instant::now();
    {
        let mut writer = BufWriter::with_capacity(8192, &mut file);
        for trace in traces {
            let from = Instant::now();
            let mut store = Store::new();
            let mut seq = 0;
            assert_eq!(trace.writes.len().div_ceil(BATCH), trace.answers.len());
            for (group, answer) in trace.writes.chunks(BATCH).zip(&trace.answers) {
                for &s in group {
                    store.write::<HOT, APPEND>(order, s, seq);
                    seq += 1;
                }
                assert_eq!(store.query(order, *group.last().unwrap()), *answer);
            }
            mixed += from.elapsed();
            promotions += store.promotions;
            evictions += store.evictions;
            store.seal(&mut writer)?;
        }
        writer.flush()?;
    }
    file.sync_data()?;
    let total = start.elapsed();
    let peak = memory::end_peak();
    assert!(peak <= HEAP_CAP, "peak {peak} exceeds {HEAP_CAP}");
    // Verify every serialized coordinate and value, including holes, after synchronization.
    file.rewind()?;
    let mut buf = [0u8; 8192];
    for chunk in expected.chunks(buf.len()) {
        file.read_exact(&mut buf[..chunk.len()])?;
        assert!(&buf[..chunk.len()] == chunk, "archive differs from source");
    }
    assert_eq!(file.read(&mut buf)?, 0);
    Ok(ResultRow {
        peak,
        promotions,
        evictions,
        total,
        mixed,
    })
}

fn main() -> std::io::Result<()> {
    let args = Args::parse();
    assert!(args.stride > 0 && args.rounds > 0 && args.rounds.is_multiple_of(2));
    let cycles = trace::load(&args.data, args.stride);
    if let Some(dir) = args.history {
        return history::serve(&dir, cycles);
    }
    println!("arrivals,order,strategy,round,cycles,samples,delayed,corrections,queries,promotions,evictions,heap_cap,peak_bytes,archive_bytes,mixed_ms,total_ms,append");
    for disturbed in [false, true] {
        let name = if disturbed { "delayed" } else { "ordered" };
        let traces: Vec<_> = cycles.iter().map(|c| c.replay(disturbed)).collect();
        let samples: usize = cycles.iter().map(|c| c.samples.len()).sum();
        let late: usize = traces.iter().map(|t| t.late).sum();
        let corrections: usize = traces.iter().map(|t| t.corrections).sum();
        let queries: usize = traces.iter().map(|t| t.answers.len()).sum();
        for order in [Order::Time, Order::Sensor] {
            let mut expected = Vec::new();
            for c in &cycles {
                c.expected(order, &mut expected);
            }
            for round in 0..=args.rounds {
                for hot in [round % 2 == 1, round % 2 == 0] {
                    let r = match (hot, args.plain) {
                        (true, false) => run::<true, true>(&traces, order, &expected),
                        (false, false) => run::<false, true>(&traces, order, &expected),
                        (true, true) => run::<true, false>(&traces, order, &expected),
                        (false, true) => run::<false, false>(&traces, order, &expected),
                    }?;
                    if round > 0 {
                        let strategy = if hot { "adaptive" } else { "compact" };
                        println!("{name},{order:?},{strategy},{round},{},{samples},{late},{corrections},{queries},{},{},{HEAP_CAP},{},{},{:.3},{:.3},{}",cycles.len(),r.promotions,r.evictions,r.peak,expected.len(),r.mixed.as_secs_f64()*1000.,r.total.as_secs_f64()*1000.,!args.plain);
                    }
                }
            }
        }
    }
    Ok(())
}

#[cfg(test)]
#[path = "telemetry_replay/tests.rs"]
mod tests;
