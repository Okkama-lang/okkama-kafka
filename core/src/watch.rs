//! What librdkafka reports outside any single call: errors of the client as a
//! whole (a broker that cannot be reached, failed authentication). Waiting
//! loops read it to fail fast on errors that retrying cannot fix, and to say
//! what was going on when they time out.

use crate::failure::{Failure, Kind, kind_of};
use rdkafka::error::KafkaError;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};

#[derive(Default)]
pub struct Watch {
    count: AtomicU64,
    last: Mutex<Option<Failure>>,
    /// The latest error retrying cannot fix, with the count when it came.
    terminal: Mutex<Option<(u64, Failure)>>,
}

fn terminal(kind: Kind) -> bool {
    matches!(kind, Kind::Tls | Kind::Authentication | Kind::Fatal)
}

impl Watch {
    /// Records a client error. librdkafka's reason names brokers and
    /// mechanisms, never credentials.
    pub fn record(&self, error: &KafkaError, reason: &str) {
        let failure = match error.rdkafka_error_code() {
            Some(code) => Failure::new(kind_of(code), format!("{code:?}"), reason.to_owned()),
            None => Failure::new(Kind::Broker, "Unknown", reason.to_owned()),
        };
        let count = self.count.fetch_add(1, Ordering::SeqCst) + 1;
        if terminal(failure.kind) {
            *self.terminal.lock().unwrap_or_else(|poisoned| poisoned.into_inner()) = Some((count, failure.clone()));
        }
        *self.last.lock().unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(failure);
    }

    /// How many errors were recorded so far.
    pub fn mark(&self) -> u64 {
        self.count.load(Ordering::SeqCst)
    }

    /// The latest error, if one was recorded after `mark`.
    pub fn since(&self, mark: u64) -> Option<Failure> {
        if self.mark() == mark {
            return None;
        }
        self.last.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).clone()
    }

    /// An error recorded after `mark` that retrying will not fix: TLS,
    /// authentication, or a fatal client error.
    pub fn terminal_since(&self, mark: u64, what: &str) -> Option<Failure> {
        let guard = self.terminal.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        guard
            .as_ref()
            .filter(|(count, _)| *count > mark)
            .map(|(_, failure)| Failure { message: format!("{what}: {}", failure.message), ..failure.clone() })
    }

    /// A deadline failure that names the latest client error after `mark`.
    pub fn deadline(&self, mark: u64, what: &str) -> Failure {
        let mut failure = Failure::deadline(what);
        if let Some(last) = self.since(mark) {
            failure.message = format!("{} (last client error: {} {})", failure.message, last.code, last.message);
        }
        failure
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rdkafka::types::RDKafkaErrorCode;

    #[test]
    fn only_new_terminal_errors_count() {
        let watch = Watch::default();
        let mark = watch.mark();
        watch.record(&KafkaError::Global(RDKafkaErrorCode::AllBrokersDown), "1/1 brokers are down");
        assert!(watch.terminal_since(mark, "send").is_none());
        assert!(watch.deadline(mark, "send").message.contains("AllBrokersDown"));
        let later = watch.mark();
        assert!(watch.since(later).is_none());
        watch.record(&KafkaError::Global(RDKafkaErrorCode::Authentication), "SASL authentication error");
        watch.record(&KafkaError::Global(RDKafkaErrorCode::BrokerTransportFailure), "connect refused");
        let failure = watch.terminal_since(later, "send").expect("a later transport error does not hide it");
        assert_eq!(failure.kind, Kind::Authentication);
        assert!(failure.message.starts_with("send: "));
    }
}
