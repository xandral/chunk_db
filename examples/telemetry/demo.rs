//! A time-ordered, synthetic recording from 100 motors.

use std::sync::Arc;

use arrow::array::{ArrayRef, Float64Builder, Int64Builder, RecordBatch, StringBuilder};

const START_MS: i64 = 1_735_689_600_000; // 2025-01-01 00:00:00 UTC
const DURATION_MS: i64 = 600_000;
const BURST: std::ops::Range<i64> = 300_000..330_000;

pub fn recording(cycles: i64) -> super::Result<RecordBatch> {
    let mut samples = Vec::new();
    for motor in 1..=100 {
        let mut elapsed = 0;
        while elapsed < cycles * DURATION_MS {
            samples.push((elapsed, motor));
            elapsed += match motor {
                1 => 10,
                2 if BURST.contains(&(elapsed % DURATION_MS)) => 1,
                2 => 1_000,
                3..=12 => 250,
                _ => 1_500,
            };
        }
    }
    samples.sort_unstable();

    let mut sensor = StringBuilder::new();
    let mut timestamp = Int64Builder::new();
    let mut temperature = Float64Builder::new();
    let mut vibration = Float64Builder::new();
    let mut rpm = Float64Builder::new();
    let mut status = StringBuilder::new();
    for (elapsed, motor) in samples {
        let alarm = motor == 2 && BURST.contains(&(elapsed % DURATION_MS));
        let phase = (elapsed / 10 + motor * 17) % 100;
        sensor.append_value(format!("motor-{motor:03}"));
        timestamp.append_value(START_MS + elapsed);
        // Simulate occasional temperature dropouts without losing the other channels.
        temperature.append_option(
            ((elapsed + motor) % 97 != 0)
                .then_some(45.0 + (motor % 12) as f64 + phase as f64 / 100.0),
        );
        vibration.append_value((if alarm { 6.5 } else { 1.0 }) + phase as f64 / 100.0);
        rpm.append_value((if alarm { 1_380.0 } else { 1_480.0 }) + (phase % 20) as f64);
        status.append_value(if alarm { "alarm" } else { "ok" });
    }
    let batch = RecordBatch::try_from_iter([
        ("sensor", Arc::new(sensor.finish()) as ArrayRef),
        ("timestamp", Arc::new(timestamp.finish())),
        ("temperature_c", Arc::new(temperature.finish())),
        ("vibration_mm_s", Arc::new(vibration.finish())),
        ("rpm", Arc::new(rpm.finish())),
        ("status", Arc::new(status.finish())),
    ])?;
    Ok(batch)
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Int64Array, StringArray};
    use std::collections::HashMap;

    #[test]
    fn recording_has_skew_and_a_single_high_frequency_alarm() {
        let batch = recording(1).unwrap();
        let mut counts = HashMap::new();
        let mut previous = None;
        let mut alarms = 0;
        let missing = batch.column(2).null_count();
        let sensors = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let times = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let statuses = batch
            .column(5)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        for i in 0..batch.num_rows() {
            let id = sensors.value(i);
            let t = times.value(i) - START_MS;
            assert!((0..DURATION_MS).contains(&t));
            let key = (t, id.to_owned());
            assert!(previous.as_ref().is_none_or(|prev| prev < &key));
            previous = Some(key);
            *counts.entry(id.to_owned()).or_insert(0usize) += 1;
            let alarm = id == "motor-002" && BURST.contains(&t);
            assert_eq!(statuses.value(i) == "alarm", alarm);
            alarms += usize::from(alarm);
        }
        assert_eq!(counts.len(), 100);
        assert_eq!(counts.values().sum::<usize>(), 149_770);
        assert_eq!(counts["motor-001"], 60_000);
        assert_eq!(counts["motor-002"], 30_570);
        assert_eq!(counts["motor-100"], 400);
        assert_eq!(alarms, 30_000);
        assert!(missing > 0);
    }
}
