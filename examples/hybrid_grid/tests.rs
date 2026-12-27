use super::*;

#[test]
fn occupancy_is_distinct_from_zero_across_tiles_and_words() {
    let mut blocks = vec![vec![]; 2 * TICKS / WIDTH];
    blocks[0] = vec![(0, 0), (63, 5), (64, -2), (255, 7), (4095, 1)];
    blocks[1] = vec![(0, 8)];
    blocks[TICKS / WIDTH] = vec![(0, 21)];
    for layout in Layout::ALL {
        let mut grid = Grid::build(layout, &blocks);
        let point = |sensor, tick| Point { sensor, tick };
        assert_eq!(grid.get(point(0, 0)), Some(0));
        assert_eq!(grid.get(point(0, 1)), None);
        assert_eq!(grid.get(point(15, 255)), Some(1));
        assert_eq!(grid.get(point(16, 0)), Some(21));
        assert_eq!(grid.get(point(31, TICKS - 1)), None);
        assert_eq!(grid.window_sum(point(0, 63), 2), 3);
        assert_eq!(grid.window_sum(point(0, 255), 2), 15);
        assert_eq!(grid.window_sum(point(0, 256), 0), 0);
        assert_eq!(grid.window_sum(point(0, 0), TICKS), 18);
        grid.increment(point(0, 0));
        assert_eq!(grid.sum(), 41);
    }
}

#[test]
fn hysteresis_prevents_churn_and_roundtrip_preserves_every_slot() {
    for layout in [Layout::Hybrid, Layout::HybridSorted] {
        let mut b = Block::Empty;
        for i in 0..PROMOTE {
            b.change(layout, i as u16, Some(-(i as i64)));
        }
        assert!(b.rebalance(layout));
        assert!(matches!(b, Block::Dense(_)));
        b.change(layout, 0, Some(0));
        for i in (DEMOTE + 1)..PROMOTE {
            b.change(layout, i as u16, None);
        }
        assert!(!b.rebalance(layout));
        b.change(layout, DEMOTE as u16, None);
        assert!(b.rebalance(layout));
        assert!(!matches!(b, Block::Dense(_)));
        for i in 0..SLOTS {
            assert_eq!(b.get(i as u16), (i < DEMOTE).then_some(-(i as i64)));
        }
        for i in DEMOTE..(PROMOTE - 1) {
            b.change(layout, i as u16, Some(1));
        }
        assert!(!b.rebalance(layout));
        for i in (0..PROMOTE).rev() {
            b.change(layout, i as u16, None);
        }
        assert!(b.rebalance(layout));
        assert!(matches!(b, Block::Empty));
    }
}

#[test]
fn mixed_and_uniform_have_same_population_and_different_encodings() {
    use crate::{Scenario, Workload};
    let mixed = Workload::new(Scenario::Mixed, HEIGHT, 512, 7);
    let uniform = Workload::new(Scenario::Uniform, HEIGHT, 512, 7);
    assert_eq!(mixed.rows, uniform.rows);
    for layout in Layout::ALL {
        let grid = Grid::build(layout, &mixed.blocks);
        mixed.check(&grid);
        if matches!(
            layout,
            Layout::Hybrid | Layout::IndexedHybrid | Layout::HybridSorted
        ) {
            assert_eq!(grid.dense_count(), mixed.blocks.len() / 2);
            assert_eq!(Grid::build(layout, &uniform.blocks).dense_count(), 0);
        }
    }
}

#[test]
fn repeated_batches_preserve_values_and_mask_even_with_overwrites() {
    let mut rng = crate::Rng(7);
    let mut slots: Vec<_> = (0..SLOTS as u16).collect();
    let mut blocks = Layout::ALL.map(|layout| (layout, Block::Empty));
    let mut truth = vec![None; SLOTS];
    for threshold in [0, 100, 80, 60, 25, 45, 99, 1, 0] {
        rng.shuffle(&mut slots);
        for &slot in &slots {
            let v = (rng.next(100) < threshold).then(|| rng.next(101) as i64 - 50);
            truth[slot as usize] = v;
            for (layout, block) in &mut blocks {
                block.change(*layout, slot, v);
            }
        }
        for (layout, block) in &mut blocks {
            block.rebalance(*layout);
            for (i, &v) in truth.iter().enumerate() {
                assert_eq!(block.get(i as u16), v);
            }
            assert_eq!(block.sum(), truth.iter().flatten().sum::<i64>());
            assert_eq!(
                block.range_sum(1023, 3841),
                truth[1023..3841].iter().flatten().sum::<i64>()
            );
        }
    }
}
