#[path = "direct.rs"]
mod direct;
#[path = "logged.rs"]
mod logged;
use super::{measure, Engine, Row, Work};
use direct::Grid;
pub(super) use logged::run as logged_run;

struct Memory {
    grid: Grid,
    ticks: usize,
}
impl Engine for Memory {
    fn write(&self, _: usize, change: Row) {
        self.grid.commit(&[change]);
    }
    fn point(&self, s: usize, t: usize) -> i64 {
        self.grid.snapshot().get(s, t).unwrap()
    }
    fn sum(&self) -> i64 {
        self.grid.snapshot().sum(0, self.ticks)
    }
}

pub(super) fn run(w: &Work, rounds: usize, n: usize) {
    let expected = w.expected(n);
    let mut layouts = ["ram_fixed", "ram_adaptive", "ram_grouped"];
    for round in 1..=rounds {
        for layout in layouts {
            for mixed in [round % 2 == 0, round % 2 == 1] {
                let db = Memory {
                    grid: if layout == "ram_grouped" {
                        Grid::grouped(w.ticks)
                    } else {
                        Grid::new(w.ticks, layout == "ram_adaptive")
                    },
                    ticks: w.ticks,
                };
                db.grid.commit(&w.base);
                let old = db.grid.snapshot();
                let (leaves, splits, dense) = old.stats();
                assert_eq!(splits > 0, layout != "ram_fixed");
                assert!(dense > 0 && dense < leaves);
                measure(&db, w, n, layout, round, mixed);
                let now = db.grid.snapshot();
                assert_eq!(old.sum(0, w.ticks), w.initial);
                for (&(s, t, v), &(_, _, next)) in w.base.iter().zip(&expected) {
                    assert_eq!(old.get(s, t), Some(v));
                    assert_eq!(now.get(s, t), Some(next));
                }
                eprintln!("{layout} round={round} mixed={mixed} leaves={leaves} splits={splits} dense={dense} old_snapshot=ok");
            }
        }
        layouts.rotate_left(1);
    }
}

pub(super) fn live(w: &Work) -> usize {
    use super::live::{self, BATCH};
    let mut invalid = 0;
    for adaptive in [false, true] {
        let name = if adaptive {
            "ram_adaptive"
        } else {
            "ram_fixed"
        };
        let grid = Grid::new(w.ticks, adaptive);
        grid.commit(&w.base[..BATCH]);
        let old = grid.snapshot();
        invalid += live::check(
            name,
            w,
            |_, changes| grid.commit(changes),
            || Some(grid.snapshot().sum(0, w.ticks)),
        );
        let current = grid.snapshot();
        for &(s, t, v) in &w.base {
            assert_eq!(current.get(s, t), Some(v));
        }
        assert_eq!(
            old.sum(0, w.ticks),
            w.base[..BATCH].iter().map(|r| r.2).sum::<i64>()
        );
        let (leaves, splits, dense) = current.stats();
        assert_eq!(splits > 0, adaptive);
        eprintln!("growing {name} initial_leaves={} final_leaves={leaves} splits={splits} dense={dense} old_snapshot=ok",old.stats().0);
    }
    invalid
}
