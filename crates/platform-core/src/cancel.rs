//! Stopping a run while it waits on its source (E37-7).
//!
//! A run is stopped at its next batch (E37-1). A source that is still working on its first rows,
//! such as a long query that sorts a large table, produces no batch to stop at. The run marks
//! its thread with [`enter`], and a source that waits for rows from a reader thread waits with
//! [`recv`], which notices the stop within a tenth of a second. The source can then cancel the
//! work on the server too.
use std::cell::RefCell;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{Receiver, RecvTimeoutError};
use std::time::Duration;

thread_local! {
    static STOP: RefCell<Option<Arc<AtomicBool>>> = const { RefCell::new(None) };
}

/// Marks this thread as doing a run that stops when `flag` is set, until the guard is dropped.
#[must_use]
pub fn enter(flag: Arc<AtomicBool>) -> Scope {
    let previous = STOP.with(|s| s.replace(Some(flag)));
    Scope { previous }
}

/// Puts back the thread's previous run when dropped.
pub struct Scope {
    previous: Option<Arc<AtomicBool>>,
}

impl Drop for Scope {
    fn drop(&mut self) {
        let previous = self.previous.take();
        STOP.with(|s| *s.borrow_mut() = previous);
    }
}

/// Whether this thread's run has been asked to stop.
#[must_use]
pub fn requested() -> bool {
    STOP.with(|s| {
        s.borrow()
            .as_ref()
            .is_some_and(|f| f.load(Ordering::Relaxed))
    })
}

/// Why [`recv`] returned without an item.
#[derive(Debug, PartialEq, Eq)]
pub enum Waited {
    /// The run was asked to stop.
    Stopped,
    /// The sender is gone: the reader finished.
    Done,
}

/// Waits for the next item like `receiver.recv()`, but returns [`Waited::Stopped`] within a tenth
/// of a second of this thread's run being asked to stop.
///
/// # Errors
/// [`Waited::Stopped`] or [`Waited::Done`].
pub fn recv<T>(receiver: &Receiver<T>) -> Result<T, Waited> {
    loop {
        if requested() {
            return Err(Waited::Stopped);
        }
        match receiver.recv_timeout(Duration::from_millis(100)) {
            Ok(item) => return Ok(item),
            Err(RecvTimeoutError::Timeout) => {}
            Err(RecvTimeoutError::Disconnected) => return Err(Waited::Done),
        }
    }
}

/// The diagnostic of a source stopped while it waited.
#[must_use]
pub fn stopped(source: &str) -> crate::Diagnostic {
    crate::Diagnostic::invalid(
        source,
        "the run was stopped while the source was still reading; the work on the server was cancelled",
    )
    .with_code("PLAT-CTL-006")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_wait_ends_when_the_run_is_stopped() {
        let (sender, receiver) = std::sync::mpsc::channel::<u8>();
        let flag = Arc::new(AtomicBool::new(false));
        let _run = enter(flag.clone());
        sender.send(7).unwrap();
        assert_eq!(recv(&receiver), Ok(7));
        let setter = {
            let flag = flag.clone();
            std::thread::spawn(move || {
                std::thread::sleep(Duration::from_millis(250));
                flag.store(true, Ordering::Relaxed);
            })
        };
        let started = std::time::Instant::now();
        assert_eq!(recv(&receiver), Err(Waited::Stopped));
        assert!(started.elapsed() < Duration::from_secs(2));
        setter.join().unwrap();
        drop(sender);
    }

    #[test]
    fn a_finished_reader_is_done_and_scopes_nest() {
        let (sender, receiver) = std::sync::mpsc::channel::<u8>();
        drop(sender);
        assert_eq!(recv(&receiver), Err(Waited::Done));
        let outer = Arc::new(AtomicBool::new(true));
        {
            let _outer = enter(outer);
            assert!(requested());
            {
                let _inner = enter(Arc::new(AtomicBool::new(false)));
                assert!(!requested());
            }
            assert!(requested());
        }
        assert!(!requested());
    }
}
