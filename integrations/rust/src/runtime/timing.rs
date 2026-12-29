//! Optional, task-local timings of driver awaits on the Preferences write path.
//! No input, SQL, owner, or connection identifiers are retained.
use std::{
    cell::RefCell,
    future::Future,
    time::{Duration, Instant},
};

/// Operation awaited on the instrumented Preferences path.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Step {
    /// Acquire a journal or recipient connection.
    Checkout,
    /// Prepare statements, including cache hits.
    Prepare,
    /// Load a journal document.
    Read,
    /// Open a transaction.
    Begin,
    /// Submit a write, including its pipelined transaction settings and any embedded lock.
    Write,
    /// Initialize and lock a missing preference in a separate round trip.
    Lock,
    /// Write the preference and its receipt.
    Apply,
    /// Wait for commit acknowledgement.
    Commit,
}

/// A completed or dropped await. This is not proof of a successful commit.
#[derive(Debug, Clone, Copy)]
pub struct Sample {
    /// Driver operation being timed.
    pub step: Step,
    /// Elapsed wall time observed by this task.
    pub elapsed: Duration,
}

tokio::task_local! {
    static SAMPLES: RefCell<Vec<Sample>>;
}

/// Scope this to a single operation. Child tasks do not inherit the recorder.
/// Includes scheduling and transport, not just time in PostgreSQL.
pub async fn capture<F: Future>(operation: F) -> (F::Output, Vec<Sample>) {
    SAMPLES
        .scope(RefCell::default(), async {
            let result = operation.await;
            (result, SAMPLES.with(RefCell::take))
        })
        .await
}

pub(super) struct Timer(Step, Instant);

impl Timer {
    pub(super) fn start(step: Step) -> Option<Self> {
        SAMPLES.try_with(|_| Self(step, Instant::now())).ok()
    }
}

impl Drop for Timer {
    fn drop(&mut self) {
        let sample = Sample {
            step: self.0,
            elapsed: self.1.elapsed(),
        };
        let _ = SAMPLES.try_with(|samples| samples.borrow_mut().push(sample));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn concurrent_scopes_do_not_mix() {
        async fn operation(step: Step) {
            let _timer = Timer::start(step);
            tokio::task::yield_now().await;
        }
        let (((), a), ((), b)) = tokio::join!(
            capture(operation(Step::Read)),
            capture(operation(Step::Commit))
        );
        assert!(matches!(a.as_slice(), [sample] if sample.step == Step::Read));
        assert!(matches!(b.as_slice(), [sample] if sample.step == Step::Commit));
        assert!(Timer::start(Step::Checkout).is_none());
    }
}
