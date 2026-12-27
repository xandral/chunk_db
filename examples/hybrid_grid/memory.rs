//! Requested heap bytes still live in this example. Take both snapshots on
//! a quiet, single-threaded path with input buffers allocated beforehand.
//! The count excludes allocator overhead, stack storage and direct OS mappings.

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering};

struct CountingSystem;

#[global_allocator]
static ALLOCATOR: CountingSystem = CountingSystem;
static LIVE: AtomicUsize = AtomicUsize::new(0);
static BASE: AtomicUsize = AtomicUsize::new(0);
// A disabled peak can never be exceeded, so only a relaxed load is needed.
static PEAK: AtomicUsize = AtomicUsize::new(usize::MAX);

pub fn live_bytes() -> usize {
    LIVE.load(Ordering::Relaxed)
}

/// Begin an isolated, single-threaded measurement after allocating the input.
#[allow(dead_code)] // The original grid example only takes live snapshots.
pub fn start_peak() {
    let base = live_bytes();
    BASE.store(base, Ordering::Relaxed);
    PEAK.store(base, Ordering::Relaxed);
}

/// Return the high-water mark above the baseline and stop tracking peaks.
#[allow(dead_code)]
pub fn end_peak() -> usize {
    let peak = PEAK.swap(usize::MAX, Ordering::Relaxed);
    assert_ne!(peak, usize::MAX, "call start_peak before end_peak");
    peak - BASE.load(Ordering::Relaxed)
}

fn add_live(size: usize) {
    let live = LIVE.fetch_add(size, Ordering::Relaxed).wrapping_add(size);
    if live > PEAK.load(Ordering::Relaxed) {
        PEAK.fetch_max(live, Ordering::Relaxed);
    }
}

// SAFETY: Every operation delegates to the same System allocator without
// changing the pointer or layout. Accounting uses only non-allocating atomics.
unsafe impl GlobalAlloc for CountingSystem {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        // SAFETY: The caller supplied a valid allocation layout.
        let ptr = unsafe { System.alloc(layout) };
        if !ptr.is_null() {
            add_live(layout.size());
        }
        ptr
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        // SAFETY: The caller supplied a valid allocation layout.
        let ptr = unsafe { System.alloc_zeroed(layout) };
        if !ptr.is_null() {
            add_live(layout.size());
        }
        ptr
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: The caller returns a live System allocation with its layout.
        unsafe { System.dealloc(ptr, layout) };
        LIVE.fetch_sub(layout.size(), Ordering::Relaxed);
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        // SAFETY: The caller guarantees a live allocation and a valid new size.
        let next = unsafe { System.realloc(ptr, layout, new_size) };
        // A failed resize leaves the original allocation live.
        if !next.is_null() {
            if new_size >= layout.size() {
                add_live(new_size - layout.size());
            } else {
                LIVE.fetch_sub(layout.size() - new_size, Ordering::Relaxed);
            }
        }
        next
    }
}
