//! The producer: records go into librdkafka's bounded local queue and the
//! caller waits for each record's delivery report.
//!
//! Delivery semantics, exactly:
//!
//! - `Ok(Delivery)` means the broker acknowledged the record as configured by
//!   `acks` (with `Acks::None` nothing is acknowledged and the offset is unknown).
//! - A failure carries a [`Persistence`]: `NotWritten` when the record never
//!   left the client or the broker refused it, `MaybeWritten` when it may be in
//!   the topic anyway (a timeout after it was sent, a lost connection, or the
//!   caller stopped waiting).
//! - This crate never sends a record again by itself. Retrying inside
//!   librdkafka is safe only with the idempotent producer (the default), and
//!   only within one producer session. A program that sends a `MaybeWritten`
//!   record again may write it twice.
//! - When the caller stops waiting (cancellation, or its own deadline before
//!   `delivery_timeout`), the record stays queued in librdkafka and may still
//!   be written; it cannot be recalled one by one. Closing the producer purges
//!   what is still queued.

use crate::config::{Client, ProducerOptions};
use crate::failure::{Failure, Kind, Persistence};
use crate::wait::Limit;
use crate::watch::Watch;
use rdkafka::client::ClientContext;
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use rdkafka::message::{DeliveryResult, Header, Message, OwnedHeaders};
use rdkafka::producer::{BaseRecord, Producer as _, ProducerContext, PurgeConfig, ThreadedProducer};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, RwLock};
use std::time::Duration;

/// A record to send.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Record {
    pub topic: String,
    /// `None`: the partitioner chooses (by key hash, the Java client's
    /// murmur2; keyless records spread over partitions).
    pub partition: Option<i32>,
    pub key: Option<Vec<u8>>,
    pub payload: Option<Vec<u8>>,
    pub headers: Vec<(String, Option<Vec<u8>>)>,
    /// Create time in milliseconds since the Unix epoch; `None`: now.
    pub timestamp: Option<i64>,
}

/// Where an acknowledged record was written.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Delivery {
    pub partition: i32,
    /// `None` when the producer does not wait for acknowledgement.
    pub offset: Option<i64>,
}

/// One record's outcome.
pub type Outcome = Result<Delivery, Failure>;

/// The delivery report of one record, filled by librdkafka's thread.
#[derive(Debug, Default)]
struct Slot {
    outcome: Mutex<Option<Outcome>>,
    ready: Condvar,
}

impl Slot {
    fn fill(&self, outcome: Outcome) {
        *self.outcome.lock().unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(outcome);
        self.ready.notify_all();
    }

    /// The outcome, waiting at most `slice` for it.
    fn wait(&self, slice: Duration) -> Option<Outcome> {
        let guard = self.outcome.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        let (mut guard, _) = self
            .ready
            .wait_timeout_while(guard, slice, |outcome| outcome.is_none())
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard.take()
    }
}

struct Context {
    watch: Arc<Watch>,
}

impl ClientContext for Context {
    fn log(&self, _: rdkafka::config::RDKafkaLogLevel, _: &str, _: &str) {}

    fn error(&self, error: KafkaError, reason: &str) {
        self.watch.record(&error, reason);
    }
}

impl ProducerContext for Context {
    type DeliveryOpaque = Arc<Slot>;

    fn delivery(&self, result: &DeliveryResult<'_>, slot: Arc<Slot>) {
        slot.fill(match result {
            Ok(message) => Ok(Delivery {
                partition: message.partition(),
                offset: Some(message.offset()).filter(|offset| *offset >= 0),
            }),
            Err((error, message)) => Err(delivery_failure(error, persisted(message))),
        });
    }
}

/// Whether librdkafka knows the failed record was not written.
#[allow(unsafe_code)]
fn persisted(message: &rdkafka::message::BorrowedMessage<'_>) -> Persistence {
    use rdkafka::bindings::{rd_kafka_message_status, rd_kafka_msg_status_t};
    // SAFETY: the message is valid for the delivery callback, and
    // rd_kafka_message_status only reads its status field.
    match unsafe { rd_kafka_message_status(message.ptr()) } {
        rd_kafka_msg_status_t::RD_KAFKA_MSG_STATUS_NOT_PERSISTED => Persistence::NotWritten,
        _ => Persistence::MaybeWritten,
    }
}

/// The producer's fatal error, if it has one: it then refuses every record
/// and must be recreated.
fn fatal(producer: &ThreadedProducer<Context>, what: &str) -> Option<Failure> {
    producer.client().fatal_error().map(|(code, reason)| {
        let kind = match crate::failure::kind_of(code) {
            Kind::Broker | Kind::Timeout | Kind::Unreachable => Kind::Fatal,
            kind => kind,
        };
        Failure::new(
            kind,
            format!("{code:?}"),
            format!("{what}: the producer stopped for good ({reason}); create a new one"),
        )
    })
}

fn delivery_failure(error: &KafkaError, persistence: Persistence) -> Failure {
    let failure = match error.rdkafka_error_code() {
        Some(code @ (RDKafkaErrorCode::PurgeQueue | RDKafkaErrorCode::PurgeInflight)) => {
            Failure::new(Kind::Closed, format!("{code:?}"), "send: the producer was closed before delivery")
        }
        _ => Failure::from_kafka("send", error),
    };
    failure.with_persistence(persistence)
}

/// A Kafka producer. Cloning the `Arc` shares it; it is thread-safe.
pub struct Producer {
    inner: RwLock<Option<ThreadedProducer<Context>>>,
    closed: AtomicBool,
    watch: Arc<Watch>,
    delivery_timeout: Duration,
}

impl Producer {
    /// Creates the producer. Brokers are contacted in the background, so an
    /// unreachable cluster shows only when the first record times out.
    pub fn new(client: &Client, options: &ProducerOptions) -> Result<Producer, Failure> {
        let config = options.config(client)?;
        let watch = Arc::new(Watch::default());
        let producer = config
            .create_with_context(Context { watch: watch.clone() })
            .map_err(|error| Failure::from_kafka("connect", &error))?;
        Ok(Producer {
            inner: RwLock::new(Some(producer)),
            closed: AtomicBool::new(false),
            watch,
            delivery_timeout: options.delivery_timeout,
        })
    }

    /// The longest a record can wait for its delivery report.
    pub fn delivery_timeout(&self) -> Duration {
        self.delivery_timeout
    }

    pub fn closed(&self) -> bool {
        self.closed.load(Ordering::SeqCst)
    }

    /// Sends one record and waits for its delivery report.
    pub fn send(&self, record: &Record, limit: &Limit<'_>) -> Outcome {
        let slot = self.enqueue(record, limit)?;
        self.settle(&slot, limit, self.watch.mark())
    }

    /// Sends records in order and waits for all their reports. Records of one
    /// partition keep their order. The outcomes are in input order.
    pub fn send_all(&self, records: &[Record], limit: &Limit<'_>) -> Vec<Outcome> {
        let mark = self.watch.mark();
        let mut slots = Vec::with_capacity(records.len());
        let mut stopped: Option<Failure> = None;
        for record in records {
            if let Some(failure) = &stopped {
                slots.push(Err(failure.clone()));
                continue;
            }
            match self.enqueue(record, limit) {
                Ok(slot) => slots.push(Ok(slot)),
                Err(failure) => {
                    if matches!(failure.kind, Kind::Timeout | Kind::Cancelled | Kind::Closed) {
                        stopped = Some(failure.clone());
                    }
                    slots.push(Err(failure));
                }
            }
        }
        slots
            .into_iter()
            .map(|slot| match slot {
                Ok(slot) => self.settle(&slot, limit, mark),
                Err(failure) => Err(failure),
            })
            .collect()
    }

    /// Puts the record in the local queue, waiting while the queue is full.
    fn enqueue(&self, record: &Record, limit: &Limit<'_>) -> Result<Arc<Slot>, Failure> {
        let not_written = |failure: Failure| failure.with_persistence(Persistence::NotWritten);
        if record.topic.is_empty() {
            return Err(not_written(Failure::options("send: the topic must be nonempty")));
        }
        let mut headers = OwnedHeaders::new_with_capacity(record.headers.len());
        for (key, value) in &record.headers {
            headers = headers.insert(Header { key, value: value.as_ref() });
        }
        let slot = Arc::new(Slot::default());
        let mark = self.watch.mark();
        loop {
            if self.closed() {
                return Err(not_written(Failure::closed("send")));
            }
            {
                let guard = self.inner.read().unwrap_or_else(|poisoned| poisoned.into_inner());
                let Some(producer) = guard.as_ref() else {
                    return Err(not_written(Failure::closed("send")));
                };
                let mut base = BaseRecord::<[u8], [u8], Arc<Slot>>::with_opaque_to(&record.topic, slot.clone())
                    .headers(headers.clone());
                if let Some(partition) = record.partition {
                    base = base.partition(partition);
                }
                if let Some(key) = &record.key {
                    base = base.key(key.as_slice());
                }
                if let Some(payload) = &record.payload {
                    base = base.payload(payload.as_slice());
                }
                if let Some(timestamp) = record.timestamp {
                    base = base.timestamp(timestamp);
                }
                match producer.send(base) {
                    Ok(()) => return Ok(slot),
                    Err((KafkaError::MessageProduction(RDKafkaErrorCode::QueueFull), _)) => {}
                    Err((error, _)) => {
                        let failure = fatal(producer, "send").unwrap_or_else(|| Failure::from_kafka("send", &error));
                        return Err(not_written(failure));
                    }
                }
            }
            // The queue is full: back-pressure until there is room.
            if let Some(failure) = self.watch.terminal_since(mark, "send") {
                return Err(not_written(failure));
            }
            if limit.expired() {
                return Err(not_written(self.watch.deadline(mark, "send (the local queue stayed full)")));
            }
            limit.check("send").map_err(not_written)?;
            std::thread::sleep(limit.slice().max(Duration::from_millis(1)));
        }
    }

    /// Waits for a queued record's report.
    fn settle(&self, slot: &Slot, limit: &Limit<'_>, mark: u64) -> Outcome {
        let maybe = |failure: Failure| failure.with_persistence(Persistence::MaybeWritten);
        let mut purged = false;
        loop {
            if let Some(outcome) = slot.wait(limit.slice().max(Duration::from_millis(1))) {
                return outcome.map_err(|failure| self.explained(failure, mark));
            }
            if !purged && self.watch.terminal_since(mark, "send").is_some() {
                // TLS or authentication failed: no record can go out. Purge
                // the queued ones so their reports say for sure they were not
                // written; records already in flight stay undecided.
                purged = true;
                let guard = self.inner.read().unwrap_or_else(|poisoned| poisoned.into_inner());
                if let Some(producer) = guard.as_ref() {
                    producer.purge(PurgeConfig::default().queue());
                }
            }
            if limit.stopped() {
                return Err(maybe(Failure::cancelled("send")));
            }
            if limit.expired() {
                return Err(maybe(self.watch.deadline(mark, "send")));
            }
        }
    }

    /// A purge the program did not ask for comes from a fatal error or from
    /// a TLS or authentication failure: report that instead.
    fn explained(&self, failure: Failure, mark: u64) -> Failure {
        if failure.kind != Kind::Closed || self.closed() {
            return failure;
        }
        let guard = self.inner.read().unwrap_or_else(|poisoned| poisoned.into_inner());
        let cause = guard.as_ref().and_then(|producer| fatal(producer, "send"));
        match cause.or_else(|| self.watch.terminal_since(mark, "send")) {
            Some(cause) => Failure { persistence: failure.persistence, ..cause },
            None => failure,
        }
    }

    /// Waits until every queued record has its report.
    pub fn flush(&self, limit: &Limit<'_>) -> Result<(), Failure> {
        let mark = self.watch.mark();
        loop {
            {
                let guard = self.inner.read().unwrap_or_else(|poisoned| poisoned.into_inner());
                let Some(producer) = guard.as_ref() else {
                    return Err(Failure::closed("flush"));
                };
                match producer.flush(limit.slice()) {
                    Ok(()) => return Ok(()),
                    Err(KafkaError::Flush(RDKafkaErrorCode::OperationTimedOut)) => {}
                    Err(error) => return Err(Failure::from_kafka("flush", &error)),
                }
            }
            if limit.expired() {
                return Err(self.watch.deadline(mark, "flush"));
            }
            limit.check("flush")?;
        }
    }

    /// Stops taking records, waits within `limit` for queued ones, then
    /// purges what is left: their senders get `Closed`, `NotWritten` for
    /// records still queued and `MaybeWritten` for records in flight. The
    /// client is destroyed on a helper thread. Calling it again does nothing.
    pub fn close(&self, limit: &Limit<'_>) -> Result<(), Failure> {
        if self.closed.swap(true, Ordering::SeqCst) {
            return Ok(());
        }
        let flushed = self.flush_queued(limit);
        let producer = self.inner.write().unwrap_or_else(|poisoned| poisoned.into_inner()).take();
        if let Some(producer) = producer {
            // Dropping purges, serves the reports and waits up to 500 ms.
            std::thread::spawn(move || drop(producer));
        }
        flushed
    }

    fn flush_queued(&self, limit: &Limit<'_>) -> Result<(), Failure> {
        let guard = self.inner.read().unwrap_or_else(|poisoned| poisoned.into_inner());
        let Some(producer) = guard.as_ref() else { return Ok(()) };
        let mark = self.watch.mark();
        loop {
            match producer.flush(limit.slice()) {
                Ok(()) => return Ok(()),
                Err(KafkaError::Flush(RDKafkaErrorCode::OperationTimedOut)) => {}
                Err(error) => return Err(Failure::from_kafka("close", &error)),
            }
            if limit.expired() {
                return Err(self.watch.deadline(mark, "close (records were purged)"));
            }
            limit.check("close")?;
        }
    }
}

impl Drop for Producer {
    fn drop(&mut self) {
        let producer = self.inner.get_mut().unwrap_or_else(|poisoned| poisoned.into_inner()).take();
        if let Some(producer) = producer {
            // Never block the dropping thread (it may be Okkama's VM thread).
            std::thread::spawn(move || drop(producer));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Acks;
    use rdkafka::mocking::MockCluster;

    fn options() -> ProducerOptions {
        ProducerOptions { delivery_timeout: Duration::from_secs(5), ..ProducerOptions::default() }
    }

    #[test]
    fn records_reach_the_mock_cluster() {
        let cluster = MockCluster::new(1).unwrap();
        cluster.create_topic("events", 3, 1).unwrap();
        let producer = Producer::new(&Client::new(cluster.bootstrap_servers()), &options()).unwrap();
        let record = Record {
            topic: "events".into(),
            key: Some(b"user-1".to_vec()),
            payload: Some(b"hello".to_vec()),
            headers: vec![("trace".into(), Some(b"abc".to_vec())), ("empty".into(), None)],
            ..Record::default()
        };
        let first = producer.send(&record, &Limit::within(Duration::from_secs(10))).unwrap();
        let second = producer.send(&record, &Limit::within(Duration::from_secs(10))).unwrap();
        assert_eq!(first.partition, second.partition, "one key, one partition");
        assert_eq!(second.offset.unwrap(), first.offset.unwrap() + 1);
        producer.close(&Limit::within(Duration::from_secs(5))).unwrap();
        let failure = producer.send(&record, &Limit::within(Duration::from_secs(1))).unwrap_err();
        assert_eq!((failure.kind, failure.persistence), (Kind::Closed, Some(Persistence::NotWritten)));
    }

    #[test]
    fn send_all_keeps_partition_order() {
        let cluster = MockCluster::new(1).unwrap();
        cluster.create_topic("ordered", 1, 1).unwrap();
        let producer = Producer::new(&Client::new(cluster.bootstrap_servers()), &options()).unwrap();
        let records: Vec<Record> =
            (0..50).map(|n| Record { topic: "ordered".into(), payload: Some(vec![n]), ..Record::default() }).collect();
        let outcomes = producer.send_all(&records, &Limit::within(Duration::from_secs(10)));
        let offsets: Vec<i64> = outcomes.into_iter().map(|outcome| outcome.unwrap().offset.unwrap()).collect();
        assert!(offsets.windows(2).all(|pair| pair[1] == pair[0] + 1), "{offsets:?}");
    }

    #[test]
    fn an_unreachable_cluster_times_out_without_writing() {
        // Nothing listens on port 9 of localhost.
        let producer = Producer::new(&Client::new("127.0.0.1:9"), &options()).unwrap();
        let record = Record { topic: "nowhere".into(), payload: Some(b"x".to_vec()), ..Record::default() };
        let failure = producer.send(&record, &Limit::within(Duration::from_millis(300))).unwrap_err();
        assert_eq!(failure.kind, Kind::Timeout);
        assert_eq!(failure.persistence, Some(Persistence::MaybeWritten), "it was queued, so it may still go out");
    }

    #[test]
    fn a_short_delivery_timeout_fails_as_not_written() {
        let opts = ProducerOptions { delivery_timeout: Duration::from_millis(200), ..options() };
        let producer = Producer::new(&Client::new("127.0.0.1:9"), &opts).unwrap();
        let record = Record { topic: "nowhere".into(), payload: Some(b"x".to_vec()), ..Record::default() };
        let failure = producer.send(&record, &Limit::within(Duration::from_secs(10))).unwrap_err();
        assert_eq!(failure.kind, Kind::Timeout);
        assert_eq!(failure.code, "MessageTimedOut");
        assert_eq!(failure.persistence, Some(Persistence::NotWritten), "never sent: librdkafka knows");
    }

    #[test]
    fn a_full_queue_pushes_back_until_the_deadline() {
        let opts = ProducerOptions { queue_records: 1, linger: Duration::from_secs(2), ..options() };
        let producer = Producer::new(&Client::new("127.0.0.1:9"), &opts).unwrap();
        let record = Record { topic: "nowhere".into(), payload: Some(b"x".to_vec()), ..Record::default() };
        let stop = || false;
        let first = producer.enqueue(&record, &Limit::new(Some(Duration::from_secs(1)), &stop));
        assert!(first.is_ok());
        let failure = producer.enqueue(&record, &Limit::within(Duration::from_millis(100))).unwrap_err();
        assert_eq!(failure.kind, Kind::Timeout);
        assert_eq!(failure.persistence, Some(Persistence::NotWritten));
        assert!(failure.message.contains("local queue"));
    }

    #[test]
    fn closing_purges_queued_records() {
        let producer = Arc::new(Producer::new(&Client::new("127.0.0.1:9"), &options()).unwrap());
        let record = Record { topic: "nowhere".into(), payload: Some(b"x".to_vec()), ..Record::default() };
        let sender = {
            let producer = producer.clone();
            std::thread::spawn(move || producer.send(&record, &Limit::within(Duration::from_secs(10))))
        };
        std::thread::sleep(Duration::from_millis(100));
        let started = std::time::Instant::now();
        assert_eq!(producer.close(&Limit::within(Duration::from_millis(100))).unwrap_err().kind, Kind::Timeout);
        let failure = sender.join().unwrap().unwrap_err();
        assert_eq!(failure.kind, Kind::Closed);
        assert!(failure.persistence.is_some());
        assert!(started.elapsed() < Duration::from_secs(2));
    }

    #[test]
    fn acks_none_has_no_offset() {
        let cluster = MockCluster::new(1).unwrap();
        cluster.create_topic("fast", 1, 1).unwrap();
        let opts = ProducerOptions { acks: Acks::None, idempotent: false, ..options() };
        let producer = Producer::new(&Client::new(cluster.bootstrap_servers()), &opts).unwrap();
        let record = Record { topic: "fast".into(), payload: Some(b"x".to_vec()), ..Record::default() };
        let delivery = producer.send(&record, &Limit::within(Duration::from_secs(10))).unwrap();
        assert_eq!(delivery.offset, None);
    }
}
