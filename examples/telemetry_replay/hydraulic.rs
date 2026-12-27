//! Shared loader for the UCI hydraulic bench.
use super::{CHANNELS, TICKS};
use std::io::{BufRead, BufReader};
use std::path::Path;

const SENSORS: [&str; CHANNELS] = [
    "PS1", "PS2", "PS3", "PS4", "PS5", "PS6", "EPS1", "FS1", "FS2", "TS1", "TS2", "TS3", "TS4",
    "VS1", "CE", "CP", "SE",
];

#[derive(Clone, Copy, Debug)]
pub struct Sample {
    pub sensor: usize,
    pub tick: usize,
    pub value: i64,
}

pub struct Cycle {
    pub id: usize,
    pub samples: Vec<Sample>,
}

pub fn load(dir: &Path, stride: usize) -> Vec<Cycle> {
    let mut cycles: Vec<_> = (0..2205)
        .step_by(stride)
        .map(|id| Cycle {
            id,
            samples: Vec::with_capacity(43680),
        })
        .collect();
    for (sensor, name) in SENSORS.iter().enumerate() {
        let step = match sensor {
            0..=6 => 1,
            7 | 8 => 10,
            _ => 100,
        };
        let file = std::fs::File::open(dir.join(format!("{name}.txt"))).expect("UCI sensor file");
        let mut lines = BufReader::new(file).lines().step_by(stride);
        for cycle in &mut cycles {
            let line = lines.next().expect("missing cycle").unwrap();
            let start = cycle.samples.len();
            for (i, col) in line.split_ascii_whitespace().enumerate() {
                let x = col.parse::<f64>().unwrap() * 1_000_000.;
                assert!((x - x.round()).abs() < 0.00001, "loss of precision: {col}");
                cycle.samples.push(Sample {
                    sensor,
                    tick: i * step,
                    value: x.round() as i64,
                });
            }
            assert_eq!(
                cycle.samples.len() - start,
                TICKS / step,
                "{name} cycle {}",
                cycle.id
            );
        }
    }
    for cycle in &mut cycles {
        cycle.samples.sort_unstable_by_key(|s| (s.tick, s.sensor));
    }
    cycles
}
