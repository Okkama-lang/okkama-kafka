//! Bounded, interruptible waiting. Every blocking operation of this crate
//! waits in short slices and checks, between slices, whether the caller asked
//! to stop and whether its deadline passed. The caller's stop request is a
//! plain predicate, so this crate does not depend on the Okkama SDK.

use crate::failure::Failure;
use std::sync::mpsc;
use std::time::{Duration, Instant};

/// The longest single wait between two checks of the stop request.
pub const SLICE: Duration = Duration::from_millis(10);

/// A deadline and a stop request.
pub struct Limit<'a> {
    deadline: Option<Instant>,
    stop: &'a (dyn Fn() -> bool + Sync),
}

fn never() -> bool {
    false
}

impl<'a> Limit<'a> {
    /// `timeout` from now (`None`: no deadline); `stop` answers whether the caller gave up.
    pub fn new(timeout: Option<Duration>, stop: &'a (dyn Fn() -> bool + Sync)) -> Limit<'a> {
        Limit { deadline: timeout.map(|timeout| Instant::now() + timeout), stop }
    }

    /// Only a deadline.
    pub fn within(timeout: Duration) -> Limit<'static> {
        Limit { deadline: Some(Instant::now() + timeout), stop: &never }
    }

    pub fn stopped(&self) -> bool {
        (self.stop)()
    }

    pub fn expired(&self) -> bool {
        self.deadline.is_some_and(|deadline| Instant::now() >= deadline)
    }

    /// How long the next wait may take: a slice, or less near the deadline.
    pub fn slice(&self) -> Duration {
        match self.deadline {
            None => SLICE,
            Some(deadline) => deadline.saturating_duration_since(Instant::now()).min(SLICE),
        }
    }

    /// Ok while the operation may go on; the failure once it must end.
    pub fn check(&self, what: &str) -> Result<(), Failure> {
        if self.stopped() {
            return Err(Failure::cancelled(what));
        }
        if self.expired() {
            return Err(Failure::deadline(what));
        }
        Ok(())
    }

    /// Runs `work` on a helper thread and waits for it within this limit. When
    /// the limit ends first, the failure is returned and the helper finishes
    /// on its own; its result is dropped. Use it only for work that is safe to
    /// leave running (a commit or a close in librdkafka); the helper never
    /// reads the stop request, so nothing of the caller outlives the call.
    pub fn run<T: Send + 'static>(&self, what: &str, work: impl FnOnce() -> T + Send + 'static) -> Result<T, Failure> {
        let (sender, receiver) = mpsc::channel();
        std::thread::Builder::new()
            .name(format!("okkama-kafka-{what}"))
            .spawn(move || {
                let _ = sender.send(work());
            })
            .map_err(|error| {
                Failure::new(crate::Kind::Broker, "Thread", format!("{what}: no helper thread: {error}"))
            })?;
        loop {
            self.check(what)?;
            match receiver.recv_timeout(self.slice().max(Duration::from_millis(1))) {
                Ok(value) => return Ok(value),
                Err(mpsc::RecvTimeoutError::Timeout) => continue,
                Err(mpsc::RecvTimeoutError::Disconnected) => {
                    return Err(Failure::new(
                        crate::Kind::Broker,
                        "Panic",
                        format!("{what}: the helper thread failed"),
                    ));
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Kind;
    use std::sync::atomic::{AtomicBool, Ordering};

    #[test]
    fn a_deadline_ends_the_wait() {
        let limit = Limit::within(Duration::from_millis(30));
        let started = Instant::now();
        let failure = limit.run("sleep", || std::thread::sleep(Duration::from_secs(2))).unwrap_err();
        assert_eq!(failure.kind, Kind::Timeout);
        assert!(started.elapsed() < Duration::from_millis(500));
    }

    #[test]
    fn a_stop_request_ends_the_wait() {
        static STOP: AtomicBool = AtomicBool::new(false);
        let stop = || STOP.load(Ordering::SeqCst);
        let limit = Limit::new(None, &stop);
        let started = Instant::now();
        std::thread::spawn(|| {
            std::thread::sleep(Duration::from_millis(40));
            STOP.store(true, Ordering::SeqCst);
        });
        let failure = limit.run("sleep", || std::thread::sleep(Duration::from_secs(2))).unwrap_err();
        assert_eq!(failure.kind, Kind::Cancelled);
        assert!(started.elapsed() < Duration::from_millis(500));
    }

    #[test]
    fn finished_work_returns_its_value() {
        assert_eq!(Limit::within(Duration::from_secs(5)).run("add", || 2 + 2).unwrap(), 4);
    }

    #[test]
    fn slices_shrink_near_the_deadline() {
        let limit = Limit::within(Duration::from_millis(3));
        assert!(limit.slice() <= Duration::from_millis(3));
        std::thread::sleep(Duration::from_millis(5));
        assert!(limit.expired());
        assert_eq!(limit.slice(), Duration::ZERO);
    }
}
