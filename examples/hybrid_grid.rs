//! Single-threaded, in-memory test of coordinate addressing and local occupancy.
//! See docs/hybrid-grid.md for the workload, controls and limitations.
#[path = "hybrid_grid/grid.rs"]
mod grid;
#[path = "hybrid_grid/memory.rs"]
mod memory;

use clap::{Parser, ValueEnum};
use grid::{Grid, Layout, Point, HEIGHT, SLOTS, TICKS, WIDTH};
use std::hint::black_box;
use std::time::Instant;

#[derive(Clone, Copy, ValueEnum)]
enum Profile {
    Quick,
    Full,
}

#[derive(Parser)]
#[command(about = "Dense coordinate arrays and sparse B-trees on the same grid. CSV on stdout.")]
struct Args {
    #[arg(long, value_enum, default_value = "quick")]
    profile: Profile,
    #[arg(long, default_value_t = 42)]
    seed: u64,
}

const WINDOW: usize = 128;

#[derive(Clone, Copy, Debug)]
enum Scenario {
    Islands,
    Sparse,
    Uniform,
    Mixed,
    Dense,
}

struct Rng(u64);

impl Rng {
    fn next(&mut self, n: usize) -> usize {
        // SplitMix64. Never use these generated IDs to choose the representation.
        self.0 = self.0.wrapping_add(0x9e3779b97f4a7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d049bb133111eb);
        ((z ^ (z >> 31)) % n as u64) as usize
    }

    fn shuffle<T>(&mut self, data: &mut [T]) {
        for i in (1..data.len()).rev() {
            data.swap(i, self.next(i + 1));
        }
    }
}

struct Workload {
    blocks: Vec<Vec<(u16, i64)>>,
    // Independent sensor-major reference. Zero is distinct from an absent reading.
    truth: Vec<Option<i64>>,
    hits: Vec<Point>,
    block_hits: Vec<Point>,
    updates: Vec<Point>,
    misses: Vec<Point>,
    windows: Vec<Point>,
    rows: usize,
}

impl Workload {
    fn new(scenario: Scenario, sensors: usize, probes: usize, seed: u64) -> Self {
        let mut rng = Rng(seed);
        let n = sensors * TICKS / SLOTS;
        let low = SLOTS / 20;
        let mut counts: Vec<_> = (0..n)
            .map(|i| match scenario {
                Scenario::Islands => {
                    if i % 64 == 0 {
                        low
                    } else {
                        0
                    }
                }
                Scenario::Sparse => low,
                Scenario::Uniform => SLOTS / 2,
                Scenario::Dense => SLOTS - low,
                Scenario::Mixed if i < n / 2 => low,
                Scenario::Mixed => SLOTS - low,
            })
            .collect();
        rng.shuffle(&mut counts);
        let mut truth = vec![None; sensors * TICKS];
        let mut blocks = Vec::with_capacity(n);
        let mut slots: Vec<_> = (0..SLOTS as u16).collect();
        for (id, &count) in counts.iter().enumerate() {
            rng.shuffle(&mut slots);
            let mut rows = Vec::with_capacity(count);
            for &slot in &slots[..count] {
                let sensor = (id / (TICKS / WIDTH)) * HEIGHT + slot as usize / WIDTH;
                let tick = (id % (TICKS / WIDTH)) * WIDTH + slot as usize % WIDTH;
                let value = rng.next(2001) as i64 - 1000;
                let previous = truth[sensor * TICKS + tick].replace(value);
                assert!(previous.is_none());
                rows.push((slot, value));
            }
            rows.sort_unstable_by_key(|r| r.0);
            blocks.push(rows);
        }
        // Sampling rows favors busy blocks. Also sample nonempty blocks uniformly.
        // Generate all traces before timing, with replacement.
        let occupied: Vec<_> = truth
            .iter()
            .enumerate()
            .filter_map(|(i, v)| v.map(|_| i))
            .collect();
        let hits = (0..probes)
            .map(|_| {
                let i = occupied[rng.next(occupied.len())];
                Point {
                    sensor: i / TICKS,
                    tick: i % TICKS,
                }
            })
            .collect();
        let nonempty: Vec<_> = (0..n).filter(|&i| !blocks[i].is_empty()).collect();
        let block_hits = (0..probes)
            .map(|_| {
                let id = nonempty[rng.next(nonempty.len())];
                let slot = blocks[id][rng.next(blocks[id].len())].0 as usize;
                Point {
                    sensor: id / (TICKS / WIDTH) * HEIGHT + slot / WIDTH,
                    tick: id % (TICKS / WIDTH) * WIDTH + slot % WIDTH,
                }
            })
            .collect();
        let mut misses = Vec::with_capacity(probes);
        while misses.len() < probes {
            let i = rng.next(truth.len());
            if truth[i].is_none() {
                misses.push(Point {
                    sensor: i / TICKS,
                    tick: i % TICKS,
                });
            }
        }
        let windows = (0..probes / 16)
            .map(|_| Point {
                sensor: rng.next(sensors),
                tick: rng.next(TICKS - WINDOW + 1),
            })
            .collect();
        let updates = (0..probes)
            .map(|_| {
                let i = occupied[rng.next(occupied.len())];
                Point {
                    sensor: i / TICKS,
                    tick: i % TICKS,
                }
            })
            .collect();
        Self {
            blocks,
            updates,
            truth,
            hits,
            block_hits,
            misses,
            windows,
            rows: counts.iter().sum(),
        }
    }

    fn check(&self, grid: &Grid) {
        for (i, &expected) in self.truth.iter().enumerate() {
            let p = Point {
                sensor: i / TICKS,
                tick: i % TICKS,
            };
            assert_eq!(grid.get(p), expected, "{p:?}");
        }
        for &p in &self.windows {
            let start = p.sensor * TICKS + p.tick;
            assert_eq!(
                grid.window_sum(p, WINDOW),
                self.truth[start..start + WINDOW]
                    .iter()
                    .flatten()
                    .sum::<i64>(),
                "{p:?}"
            );
        }
        assert_eq!(grid.sum(), self.truth.iter().flatten().sum::<i64>());
    }
}

fn time<T>(f: impl FnOnce() -> T) -> (f64, T) {
    let start = Instant::now();
    let result = black_box(f());
    (start.elapsed().as_nanos() as f64, result)
}

fn median(mut values: Vec<f64>) -> f64 {
    values.sort_unstable_by(f64::total_cmp);
    let n = values.len();
    (values[(n - 1) / 2] + values[n / 2]) * 0.5
}

struct Trial {
    layout: Layout,
    grid: Grid,
    heap_bytes: usize,
    samples: Vec<[f64; 6]>,
}

impl Trial {
    fn new(layout: Layout, w: &Workload) -> Self {
        let before = memory::live_bytes();
        let grid = Grid::build(layout, &w.blocks);
        let heap_bytes = memory::live_bytes() - before;
        w.check(&grid);
        Self {
            layout,
            grid,
            heap_bytes,
            samples: Vec::new(),
        }
    }

    fn run(&mut self, w: &Workload, round: usize) {
        let grid = black_box(&mut self.grid);
        let probes = w.hits.len() as f64;
        let read =
            |points: &[Point]| time(|| points.iter().map(|&p| grid.get(p).unwrap()).sum::<i64>()).0;
        // Odd measured rounds start with row-weighted hits. Even rounds
        // start with block-weighted hits. Keep both positions for the audit.
        let (hit_ns, block_hit_ns) = if round % 2 == 1 {
            (read(&w.hits), read(&w.block_hits))
        } else {
            let block_hit_ns = read(&w.block_hits);
            (read(&w.hits), block_hit_ns)
        };
        let (miss_ns, found) = time(|| w.misses.iter().filter(|&&p| grid.get(p).is_some()).count());
        assert_eq!(found, 0);
        let (window_ns, _) = time(|| {
            w.windows
                .iter()
                .map(|&p| grid.window_sum(p, WINDOW))
                .sum::<i64>()
        });
        let (scan_ns, _) = time(|| grid.sum());
        let (update_ns, ()) = time(|| {
            for &p in &w.updates {
                grid.increment(p);
            }
        });
        if round != 0 {
            self.samples.push([
                hit_ns / probes,
                block_hit_ns / probes,
                miss_ns / probes,
                window_ns / w.windows.len() as f64,
                scan_ns / 1e6,
                update_ns / probes,
            ]);
        }
    }
}

fn bench(scenario: Scenario, sensors: usize, probes: usize, rounds: usize, seed: u64) {
    let mut w = Workload::new(scenario, sensors, probes, seed);
    let mut trials = Layout::ALL.map(|layout| Trial::new(layout, &w));
    // Each store receives exactly the same mutations, including the warm-up.
    for round in 0..=rounds {
        for i in 0..trials.len() {
            let index = (round + i) % trials.len();
            trials[index].run(&w, round);
        }
        for p in &w.updates {
            *w.truth[p.sensor * TICKS + p.tick].as_mut().unwrap() += 1;
        }
    }
    for trial in trials {
        w.check(&trial.grid);
        let split = |column: usize, first: usize| {
            median(
                trial
                    .samples
                    .iter()
                    .skip(first)
                    .step_by(2)
                    .map(|v| v[column])
                    .collect(),
            )
        };
        let hit = split(0, 0);
        let block_hit = split(1, 1);
        let hit_second = split(0, 1);
        let block_hit_second = split(1, 0);
        let [miss, window, scan, update] = std::array::from_fn(|i| {
            median(trial.samples.iter().map(|metrics| metrics[i + 2]).collect())
        });
        println!(
            "{seed},{scenario:?},{:?},{},{},{},{},{probes},{rounds},{hit:.2},{block_hit:.2},{miss:.2},{window:.2},{scan:.4},{update:.2},{hit_second:.2},{block_hit_second:.2}",
            trial.layout, w.rows, w.blocks.len(), trial.grid.dense_count(), trial.heap_bytes
        );
    }
}

fn main() {
    let args = Args::parse();
    let (sensors, probes, rounds) = match args.profile {
        Profile::Quick => (64, 16_384, 6),
        Profile::Full => (512, 131_072, 14),
    };
    println!("seed,scenario,layout,rows,blocks,dense_blocks,heap_bytes,probes,rounds,hit_ns,block_hit_ns,miss_ns,window_ns,scan_ms,update_ns,hit_second_ns,block_hit_second_ns");
    for scenario in [
        Scenario::Sparse,
        Scenario::Uniform,
        Scenario::Mixed,
        Scenario::Dense,
        Scenario::Islands,
    ] {
        bench(scenario, sensors, probes, rounds, args.seed);
    }
    grid::measure_transitions(args.seed, rounds);
}
