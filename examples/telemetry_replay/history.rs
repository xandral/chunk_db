//! Historical reads from the compact replay format and an indexed series per sensor.
//! Tick = sampled cycle ordinal * 6000 + local tick. Requests stay within one cycle.
use super::{trace::Cycle, Order, Store, CHANNELS, PAGES, SLOTS, TICKS};
use std::fs::File;
use std::io::{self, BufRead, BufWriter, Read, Seek, SeekFrom, Write};
use std::path::Path;
use std::time::Instant;

const GROUPS: usize = CHANNELS.div_ceil(16);
const WORDS: usize = SLOTS / 64;
const BINS: usize = TICKS.div_ceil(256);
type Row = [i64; 3];

struct Archive {
    file: File,
    offsets: Vec<u64>,
    buffer: Vec<u8>,
}

fn word(bytes: &[u8], i: usize) -> u64 {
    u64::from_le_bytes(bytes[i * 8..i * 8 + 8].try_into().unwrap())
}

impl Archive {
    // The existing grid file has no on-disk index. Rebuild offsets from
    // presence bits when opening it, without retaining any sample values.
    fn open_grid(path: &Path, cycles: usize) -> io::Result<Self> {
        let mut file = File::open(path)?;
        let mut offsets = vec![0];
        let mut bits = [0u8; WORDS * 8];
        for _ in 0..cycles * PAGES {
            file.read_exact(&mut bits)?;
            let n: u32 = (0..WORDS).map(|w| word(&bits, w).count_ones()).sum();
            offsets.push(file.seek(SeekFrom::Current(i64::from(n) * 8))?);
        }
        assert_eq!(*offsets.last().unwrap(), file.metadata()?.len());
        Ok(Self {
            file,
            offsets,
            buffer: Vec::new(),
        })
    }

    fn slice(&mut self, start: usize, end: usize) -> io::Result<&[u8]> {
        let lo = self.offsets[start];
        self.buffer.resize((self.offsets[end] - lo) as usize, 0);
        self.file.seek(SeekFrom::Start(lo))?;
        self.file.read_exact(&mut self.buffer)?;
        Ok(&self.buffer)
    }

    fn grid(&mut self, order: Order, q: Window) -> io::Result<Vec<Row>> {
        let mut rows = Vec::new();
        for bin in q.lo / 256..q.hi.div_ceil(256) {
            for group in 0..GROUPS {
                if q.sensor.is_some_and(|s| s / 16 != group) {
                    continue;
                }
                let page = q.cycle * PAGES + bin * GROUPS + group;
                let data = self.slice(page, page + 1)?;
                let mut rank = 0;
                for w in 0..WORDS {
                    let bits = word(data, w);
                    let mut visible = bits;
                    if let Some(s) = q.sensor {
                        match order {
                            Order::Time => visible &= 0x0001_0001_0001_0001u64 << (s % 16),
                            Order::Sensor if w / 4 != s % 16 => visible = 0,
                            _ => {}
                        }
                    }
                    while visible != 0 {
                        let bit = visible.trailing_zeros() as usize;
                        let slot = w * 64 + bit;
                        let (row, col) = match order {
                            Order::Time => (slot % 16, slot / 16),
                            Order::Sensor => (slot / 256, slot % 256),
                        };
                        let tick = bin * 256 + col;
                        if (q.lo..q.hi).contains(&tick) {
                            let i = rank + (bits & ((1u64 << bit) - 1)).count_ones() as usize;
                            rows.push([
                                (group * 16 + row) as i64,
                                (q.cycle * TICKS + tick) as i64,
                                word(data, WORDS + i) as i64,
                            ]);
                        }
                        visible &= visible - 1;
                    }
                    rank += bits.count_ones() as usize;
                }
            }
        }
        Ok(rows)
    }

    fn series(&mut self, q: Window) -> io::Result<Vec<Row>> {
        let mut rows = Vec::new();
        for s in 0..CHANNELS {
            if q.sensor.is_some_and(|id| id != s) {
                continue;
            }
            let i = (q.cycle * CHANNELS + s) * BINS;
            let data = self.slice(i + q.lo / 256, i + q.hi.div_ceil(256))?;
            for r in data.chunks_exact(10) {
                let t = u16::from_le_bytes([r[0], r[1]]) as usize;
                if (q.lo..q.hi).contains(&t) {
                    rows.push([
                        s as i64,
                        (q.cycle * TICKS + t) as i64,
                        i64::from_le_bytes(r[2..].try_into().unwrap()),
                    ]);
                }
            }
        }
        Ok(rows)
    }

    fn chronological(&mut self, q: Window) -> io::Result<Vec<Row>> {
        let i = q.cycle * BINS;
        let data = self.slice(i + q.lo / 256, i + q.hi.div_ceil(256))?;
        let mut rows = Vec::new();
        for r in data.chunks_exact(11) {
            let t = u16::from_le_bytes([r[0], r[1]]) as usize;
            let s = r[2] as usize;
            if (q.lo..q.hi).contains(&t) && q.sensor.is_none_or(|id| id == s) {
                rows.push([
                    s as i64,
                    (q.cycle * TICKS + t) as i64,
                    i64::from_le_bytes(r[3..].try_into().unwrap()),
                ]);
            }
        }
        Ok(rows)
    }
}

#[derive(Clone, Copy)]
struct Window {
    cycle: usize,
    lo: usize,
    hi: usize,
    sensor: Option<usize>,
}

fn build(dir: &Path, cycles: &[Cycle]) -> io::Result<()> {
    std::fs::create_dir(dir)?;
    for (name, order) in [("time.grid", Order::Time), ("sensor.grid", Order::Sensor)] {
        let mut out = BufWriter::new(File::create(dir.join(name))?);
        for c in cycles {
            let mut store = Store::new();
            for (seq, &sample) in c.samples.iter().enumerate() {
                store.write::<false, true>(order, sample, seq);
            }
            store.seal(&mut out)?;
        }
        out.flush()?;
    }
    let mut source = BufWriter::new(File::create(dir.join("source.csv"))?);
    let mut flat = BufWriter::new(File::create(dir.join("by_sensor.bin"))?);
    let mut idx = BufWriter::new(File::create(dir.join("by_sensor.idx"))?);
    let mut offset = 0u64;
    for (ordinal, c) in cycles.iter().enumerate() {
        let mut channels = vec![Vec::new(); CHANNELS];
        for s in &c.samples {
            writeln!(
                source,
                "{},{},{}",
                s.sensor,
                ordinal * TICKS + s.tick,
                s.value
            )?;
            channels[s.sensor].push(s);
        }
        for channel in channels {
            let mut iter = channel.into_iter().peekable();
            for bin in 0..BINS {
                idx.write_all(&offset.to_le_bytes())?;
                while iter.peek().is_some_and(|s| s.tick / 256 == bin) {
                    let s = iter.next().unwrap();
                    flat.write_all(&(s.tick as u16).to_le_bytes())?;
                    flat.write_all(&s.value.to_le_bytes())?;
                    offset += 10;
                }
            }
            assert!(iter.next().is_none());
        }
    }
    idx.write_all(&offset.to_le_bytes())?;
    source.flush()?;
    flat.flush()?;
    idx.flush()
}

fn chronological_file(dir: &Path, cycles: &[Cycle]) -> io::Result<Archive> {
    let path = dir.join("by_time.bin");
    let mut stream = BufWriter::new(File::create(&path)?);
    let mut offsets = vec![0];
    let mut pos = 0u64;
    for cycle in cycles {
        let mut samples = cycle.samples.iter().peekable();
        for bin in 0..BINS {
            while samples.peek().is_some_and(|s| s.tick / 256 == bin) {
                let s = samples.next().unwrap();
                stream.write_all(&(s.tick as u16).to_le_bytes())?;
                stream.write_all(&[s.sensor as u8])?;
                stream.write_all(&s.value.to_le_bytes())?;
                pos += 11;
            }
            offsets.push(pos);
        }
        assert!(samples.next().is_none());
    }
    stream.flush()?;
    let mut idx = BufWriter::new(File::create(dir.join("by_time.idx"))?);
    for p in &offsets {
        idx.write_all(&p.to_le_bytes())?;
    }
    idx.flush()?;
    Ok(Archive {
        file: File::open(path)?,
        offsets,
        buffer: Vec::new(),
    })
}

pub fn serve(dir: &Path, cycles: Vec<Cycle>) -> io::Result<()> {
    let n = cycles.len();
    build(dir, &cycles)?;
    let mut chronological = chronological_file(dir, &cycles)?;
    drop(cycles);
    let mut time = Archive::open_grid(&dir.join("time.grid"), n)?;
    let mut sensor = Archive::open_grid(&dir.join("sensor.grid"), n)?;
    let bytes = std::fs::read(dir.join("by_sensor.idx"))?;
    let mut series = Archive {
        file: File::open(dir.join("by_sensor.bin"))?,
        offsets: (0..bytes.len() / 8).map(|i| word(&bytes, i)).collect(),
        buffer: Vec::new(),
    };
    let mut out = BufWriter::new(io::stdout().lock());
    writeln!(out, "ready {n} {}", time.offsets.len() * 8)?;
    out.flush()?;
    for line in io::stdin().lock().lines() {
        let line = line?;
        let mut fields = line.split_whitespace();
        let layout = fields.next().unwrap();
        let mut ints = fields.map(|s| s.parse::<usize>().unwrap());
        let lo = ints.next().unwrap();
        let hi = ints.next().unwrap();
        let channel = ints.next();
        let cycle = lo / TICKS;
        assert!(
            lo < hi
                && hi <= (cycle + 1) * TICKS
                && cycle < n
                && channel.is_none_or(|s| s < CHANNELS)
        );
        let q = Window {
            cycle,
            lo: lo % TICKS,
            hi: hi - cycle * TICKS,
            sensor: channel,
        };
        let start = Instant::now();
        let rows = match layout {
            "grid_time" => time.grid(Order::Time, q)?,
            "grid_sensor" => sensor.grid(Order::Sensor, q)?,
            "series" => series.series(q)?,
            "chronological" => chronological.chronological(q)?,
            _ => panic!("unknown layout"),
        };
        let ns = start.elapsed().as_nanos();
        writeln!(out, "{ns} {}", rows.len())?;
        for row in rows {
            for v in row {
                out.write_all(&v.to_le_bytes())?;
            }
        }
        out.flush()?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Sample;

    #[test]
    fn both_orders_and_indexed_series_preserve_holes_edges_and_values() -> io::Result<()> {
        let tmp = tempfile::tempdir()?;
        let dir = tmp.path().join("history");
        let samples = [
            (0, 0, 13),
            (15, 63, 0),
            (16, 64, -1),
            (0, 255, 42),
            (0, 256, 43),
            (16, 256, 17),
            (15, 5999, -5),
        ]
        .into_iter()
        .map(|(sensor, tick, value)| Sample {
            sensor,
            tick,
            value,
        })
        .collect();
        let data = [
            Cycle {
                id: 0,
                samples: vec![],
            },
            Cycle { id: 21, samples },
        ];
        build(&dir, &data)?;
        let mut chronological = chronological_file(&dir, &data)?;
        let mut time = Archive::open_grid(&dir.join("time.grid"), 2)?;
        let mut sensor = Archive::open_grid(&dir.join("sensor.grid"), 2)?;
        let bytes = std::fs::read(dir.join("by_sensor.idx"))?;
        let mut flat = Archive {
            file: File::open(dir.join("by_sensor.bin"))?,
            offsets: (0..bytes.len() / 8).map(|i| word(&bytes, i)).collect(),
            buffer: Vec::new(),
        };
        for (lo, hi) in [
            (0, 1),
            (63, 65),
            (65, 255),
            (255, 256),
            (255, 257),
            (256, 257),
            (5999, 6000),
            (0, 6000),
        ] {
            for s in [None, Some(0), Some(15), Some(16)] {
                let q = Window {
                    cycle: 1,
                    lo,
                    hi,
                    sensor: s,
                };
                let mut want: Vec<_> = data[1]
                    .samples
                    .iter()
                    .filter(|v| s.is_none_or(|i| i == v.sensor) && (lo..hi).contains(&v.tick))
                    .map(|v| [v.sensor as i64, (TICKS + v.tick) as i64, v.value])
                    .collect();
                want.sort_unstable();
                for mut got in [
                    time.grid(Order::Time, q)?,
                    sensor.grid(Order::Sensor, q)?,
                    flat.series(q)?,
                    chronological.chronological(q)?,
                ] {
                    got.sort_unstable();
                    assert_eq!(got, want);
                }
            }
        }
        Ok(())
    }
}
