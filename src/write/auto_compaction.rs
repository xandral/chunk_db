//! Compacts a table in the background, on a thread of its own: the library
//! needs no async runtime.
use futures::channel::oneshot;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::{Arc, Condvar, Mutex, Weak};
use std::thread::JoinHandle;
use std::time::Duration;

pub struct AutoCompactionConfig {
    pub max_patches_per_chunk: usize,
    pub max_total_patches: usize,
    pub check_interval: Duration,
}

impl Default for AutoCompactionConfig {
    fn default() -> Self {
        Self {
            max_patches_per_chunk: 50,
            max_total_patches: 500,
            check_interval: Duration::from_secs(30),
        }
    }
}

impl AutoCompactionConfig {
    /// `total` counts the pending changes of the table, `largest` those of its
    /// most affected cell.
    pub(crate) fn is_due(&self, total: usize, largest: usize) -> bool {
        total > 0 && (total >= self.max_total_patches || largest >= self.max_patches_per_chunk)
    }
}

#[derive(Default)]
struct Request {
    check: bool,
    stop: bool,
}

#[derive(Default)]
struct Shared {
    request: Mutex<Request>,
    wake: Condvar,
    last_error: Mutex<Option<String>>,
}

impl Shared {
    fn trigger(&self) {
        self.request.lock().unwrap().check = true;
        self.wake.notify_one();
    }

    fn stop(&self) {
        self.request.lock().unwrap().stop = true;
        self.wake.notify_one();
    }

    /// Sleep until the next check. False when the thread must end.
    fn wait(&self, interval: Duration) -> bool {
        let request = self.request.lock().unwrap();
        let (mut request, _) = self
            .wake
            .wait_timeout_while(request, interval, |request| !request.check && !request.stop)
            .unwrap();
        request.check = false;
        !request.stop
    }
}

/// Controls the background compaction of one table. Dropping it does not stop
/// the compaction, which ends with `shutdown` or when the database is closed.
pub struct CompactionHandle {
    shared: Arc<Shared>,
    /// The thread owns the sender and drops it on exit, even by a panic.
    alive: Weak<oneshot::Sender<()>>,
    done: oneshot::Receiver<()>,
}

impl CompactionHandle {
    /// A compaction that could not start.
    pub(crate) fn failed(error: String) -> Self {
        let handle = Self {
            shared: Arc::default(),
            alive: Weak::new(),
            done: oneshot::channel().1,
        };
        *handle.shared.last_error.lock().unwrap() = Some(error);
        handle
    }

    /// Failure of the most recent attempt. A successful retry clears it.
    pub fn last_error(&self) -> Option<String> {
        self.shared.last_error.lock().unwrap().clone()
    }

    /// Check the thresholds now instead of at the next interval.
    pub fn trigger_now(&self) {
        self.shared.trigger();
    }

    /// Stop, after waiting for a compaction in progress.
    pub async fn shutdown(self) {
        self.shared.stop();
        let _ = self.done.await;
    }

    pub fn is_running(&self) -> bool {
        self.alive.strong_count() > 0
    }
}

/// Kept by the database, which stops the thread when it is closed. Otherwise
/// the thread would keep the directory locked.
pub(crate) struct CompactionWorker {
    shared: Arc<Shared>,
    thread: Option<JoinHandle<()>>,
}

impl CompactionWorker {
    pub fn is_finished(&self) -> bool {
        self.thread.as_ref().is_none_or(JoinHandle::is_finished)
    }
}

impl Drop for CompactionWorker {
    fn drop(&mut self) {
        self.shared.stop();
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

/// Run `check` at every interval and on request. It returns `None` when there
/// was nothing to do.
pub(crate) fn start(
    interval: Duration,
    mut check: impl FnMut() -> Option<crate::Result<()>> + Send + 'static,
) -> std::io::Result<(CompactionHandle, CompactionWorker)> {
    let shared = Arc::new(Shared::default());
    let (sender, done) = oneshot::channel();
    let sender = Arc::new(sender);
    let handle = CompactionHandle {
        shared: shared.clone(),
        alive: Arc::downgrade(&sender),
        done,
    };
    let state = shared.clone();
    // An interval of zero would keep a processor busy.
    let interval = interval.max(Duration::from_millis(1));
    let thread = std::thread::Builder::new()
        .name("chunkdb-compact".into())
        .spawn(move || {
            while state.wait(interval) {
                let error = match catch_unwind(AssertUnwindSafe(&mut check)) {
                    Ok(None) => continue,
                    Ok(Some(Ok(()))) => None,
                    Ok(Some(Err(error))) => Some(error.to_string()),
                    Err(_) => Some("automatic compaction panicked".to_string()),
                };
                if let Some(message) = &error {
                    tracing::warn!(%message, "automatic compaction failed");
                }
                *state.last_error.lock().unwrap() = error;
            }
            // Release the table before announcing the end.
            drop(check);
            drop(sender);
        })?;
    let worker = CompactionWorker {
        shared,
        thread: Some(thread),
    };
    Ok((handle, worker))
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::executor::block_on;
    use std::sync::mpsc;
    use std::time::Instant;

    const NEVER: Duration = Duration::from_secs(3600);

    fn until(what: impl Fn() -> bool) {
        let start = Instant::now();
        while !what() {
            assert!(start.elapsed() < Duration::from_secs(20), "timed out");
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    #[test]
    fn test_config_default() {
        let config = AutoCompactionConfig::default();
        assert_eq!(config.max_patches_per_chunk, 50);
        assert_eq!(config.max_total_patches, 500);
        assert_eq!(config.check_interval, Duration::from_secs(30));
    }

    #[test]
    fn either_threshold_makes_a_compaction_due() {
        let config = AutoCompactionConfig {
            max_patches_per_chunk: 3,
            max_total_patches: 5,
            check_interval: NEVER,
        };
        for (total, largest, due) in
            [(0, 0, false), (4, 2, false), (3, 3, true), (5, 1, true), (9, 9, true)]
        {
            assert_eq!(config.is_due(total, largest), due, "{total} {largest}");
        }
        let always = AutoCompactionConfig { max_total_patches: 0, ..config };
        assert!(!always.is_due(0, 0));
    }

    #[test]
    fn a_failure_or_a_panic_is_reported_and_the_next_success_clears_it() {
        let (outcomes, next) = mpsc::channel::<Option<crate::Result<()>>>();
        let (handle, _worker) = start(NEVER, move || next.recv().unwrap()).unwrap();
        let attempt = |outcome| {
            outcomes.send(outcome).unwrap();
            handle.trigger_now();
        };
        assert!(handle.is_running() && handle.last_error().is_none());
        attempt(Some(Err(crate::ChunkDbError::Config("disk".into()))));
        until(|| handle.last_error().is_some_and(|error| error.contains("disk")));
        attempt(Some(Ok(())));
        until(|| handle.last_error().is_none());
        attempt(None);
        drop(outcomes); // From here on the check itself panics.
        until(|| {
            handle.trigger_now();
            handle.last_error().is_some_and(|error| error.contains("panicked"))
        });
        assert!(handle.is_running());
        block_on(handle.shutdown());
    }

    #[test]
    fn stopping_waits_for_the_compaction_in_progress() {
        for close in [false, true] {
            let (started, wait_start) = mpsc::channel();
            let (finish, wait_finish) = mpsc::channel();
            let (handle, worker) = start(NEVER, move || {
                started.send(()).unwrap();
                wait_finish.recv().unwrap();
                None
            })
            .unwrap();
            handle.trigger_now();
            wait_start.recv().unwrap();
            let stopped = std::thread::spawn(move || {
                if close {
                    drop(worker);
                    assert!(!handle.is_running());
                } else {
                    block_on(handle.shutdown());
                    drop(worker);
                }
            });
            std::thread::sleep(Duration::from_millis(30));
            assert!(!stopped.is_finished());
            finish.send(()).unwrap();
            stopped.join().unwrap();
        }
    }
}
