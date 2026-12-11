//! The consumer: a member of a consumer group that reads records and commits
//! offsets only when the program says so.
//!
//! Semantics, exactly:
//!
//! - At-least-once by default. Offsets never move by themselves
//!   (`enable.auto.commit` and `enable.auto.offset.store` are off). A record
//!   whose offset was not committed is read again after a restart, and by the
//!   new owner of its partition after a rebalance.
//! - `commit` stores "the next record to read" (offset + 1) for each
//!   partition and waits for the group coordinator's answer. A commit for a
//!   partition this member no longer owns is refused locally with
//!   `Rebalanced`, so it cannot overwrite the new owner's progress.
//! - A record handed out by `poll` stays handed out until the caller confirms
//!   it saw it (`seen`). When the caller stopped waiting before it got the
//!   record (a cancelled call whose result was discarded), the next `poll`
//!   returns the same record again, so no record is skipped silently.
//! - Committing a record before processing it gives at-most-once; there is no
//!   exactly-once (no transactions).

use crate::config::{Client, ConsumerOptions};
use crate::failure::{Failure, Kind};
use crate::wait::Limit;
use crate::watch::Watch;
use rdkafka::client::ClientContext;
use rdkafka::consumer::{BaseConsumer, CommitMode, Consumer as _, ConsumerContext, Rebalance};
use rdkafka::error::KafkaError;
use rdkafka::message::{Headers, Message as _};
use rdkafka::{Offset, Timestamp, TopicPartitionList};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

/// A record read from a topic.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Message {
    /// This consumer's running number for handed-out records, from 1.
    pub sequence: u64,
    pub topic: String,
    pub partition: i32,
    pub offset: i64,
    pub key: Option<Vec<u8>>,
    pub payload: Option<Vec<u8>>,
    pub headers: Vec<(String, Option<Vec<u8>>)>,
    /// Milliseconds since the Unix epoch, when the record has a timestamp.
    pub timestamp: Option<i64>,
}

/// A position to seek to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Position {
    Beginning,
    End,
    At(i64),
}

/// A partition of a topic.
pub type Partition = (String, i32);

#[derive(Default)]
struct Group {
    assigned: BTreeSet<Partition>,
    rebalances: u64,
}

struct Context {
    watch: Arc<Watch>,
    group: Mutex<Group>,
}

impl Context {
    fn group(&self) -> MutexGuard<'_, Group> {
        self.group.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

fn partitions(list: &TopicPartitionList) -> Vec<Partition> {
    list.elements().iter().map(|element| (element.topic().to_owned(), element.partition())).collect()
}

impl ClientContext for Context {
    fn log(&self, _: rdkafka::config::RDKafkaLogLevel, _: &str, _: &str) {}

    fn error(&self, error: KafkaError, reason: &str) {
        self.watch.record(&error, reason);
    }
}

impl ConsumerContext for Context {
    // Runs inside poll, before librdkafka applies the change: revoked
    // partitions stop counting as owned before anything else can happen.
    fn pre_rebalance(&self, _: &BaseConsumer<Self>, rebalance: &Rebalance<'_>) {
        let mut group = self.group();
        match rebalance {
            Rebalance::Revoke(list) => {
                for partition in partitions(list) {
                    group.assigned.remove(&partition);
                }
                group.rebalances += 1;
            }
            Rebalance::Assign(_) => {}
            Rebalance::Error(error) => self.watch.record(error, "rebalance failed"),
        }
    }

    fn post_rebalance(&self, _: &BaseConsumer<Self>, rebalance: &Rebalance<'_>) {
        if let Rebalance::Assign(list) = rebalance {
            let mut group = self.group();
            group.assigned.extend(partitions(list));
            group.rebalances += 1;
        }
    }
}

/// A consumer group member. Thread-safe; one task should read it at a time.
pub struct Consumer {
    inner: Arc<BaseConsumer<Context>>,
    /// Serializes `poll` and `close`.
    reader: Mutex<Reader>,
    closed: AtomicBool,
}

#[derive(Default)]
struct Reader {
    sequence: u64,
    /// The last record handed out, until the caller confirms it saw it.
    unseen: Option<Message>,
}

impl Consumer {
    /// Creates the member and subscribes it to `topics`. It joins the group
    /// during the first polls.
    pub fn new(client: &Client, options: &ConsumerOptions, topics: &[String]) -> Result<Consumer, Failure> {
        if topics.is_empty() || topics.iter().any(String::is_empty) {
            return Err(Failure::options("subscribe: at least one nonempty topic name is required"));
        }
        let config = options.config(client)?;
        let context = Context { watch: Arc::new(Watch::default()), group: Mutex::new(Group::default()) };
        let consumer: BaseConsumer<Context> =
            config.create_with_context(context).map_err(|error| Failure::from_kafka("connect", &error))?;
        let names: Vec<&str> = topics.iter().map(String::as_str).collect();
        consumer.subscribe(&names).map_err(|error| Failure::from_kafka("subscribe", &error))?;
        Ok(Consumer {
            inner: Arc::new(consumer),
            reader: Mutex::new(Reader::default()),
            closed: AtomicBool::new(false),
        })
    }

    fn watch(&self) -> &Watch {
        &self.inner.context().watch
    }

    pub fn closed(&self) -> bool {
        self.closed.load(Ordering::SeqCst)
    }

    /// Takes the reader lock within `limit`.
    fn reader(&self, limit: &Limit<'_>, what: &str) -> Result<MutexGuard<'_, Reader>, Failure> {
        loop {
            match self.reader.try_lock() {
                Ok(guard) => return Ok(guard),
                Err(std::sync::TryLockError::Poisoned(poisoned)) => return Ok(poisoned.into_inner()),
                Err(std::sync::TryLockError::WouldBlock) => {
                    limit.check(what)?;
                    std::thread::sleep(limit.slice().max(Duration::from_millis(1)));
                }
            }
        }
    }

    /// The next record, or `None` when none arrived within `limit`'s
    /// deadline. `seen` is the sequence number of the last record the caller
    /// received; a newer record handed out before is returned again.
    pub fn poll(&self, seen: u64, limit: &Limit<'_>) -> Result<Option<Message>, Failure> {
        let mark = self.watch().mark();
        let mut reader = self.reader(limit, "receive")?;
        if self.closed() {
            return Err(Failure::closed("receive"));
        }
        // A record the caller already saw is forgotten; a newer one comes again.
        if let Some(message) = reader.unseen.take()
            && message.sequence > seen
        {
            reader.unseen = Some(message.clone());
            return Ok(Some(message));
        }
        loop {
            if self.closed() {
                return Err(Failure::closed("receive"));
            }
            if let Some(failure) = self.watch().terminal_since(mark, "receive") {
                return Err(failure);
            }
            match self.inner.poll(limit.slice()) {
                Some(Ok(record)) => {
                    reader.sequence += 1;
                    let message = Message {
                        sequence: reader.sequence,
                        topic: record.topic().to_owned(),
                        partition: record.partition(),
                        offset: record.offset(),
                        key: record.key().map(<[u8]>::to_vec),
                        payload: record.payload().map(<[u8]>::to_vec),
                        headers: record
                            .headers()
                            .map(|headers| {
                                headers
                                    .iter()
                                    .map(|header| (header.key.to_owned(), header.value.map(<[u8]>::to_vec)))
                                    .collect()
                            })
                            .unwrap_or_default(),
                        timestamp: match record.timestamp() {
                            Timestamp::NotAvailable => None,
                            Timestamp::CreateTime(ms) | Timestamp::LogAppendTime(ms) => Some(ms),
                        },
                    };
                    reader.unseen = Some(message.clone());
                    return Ok(Some(message));
                }
                Some(Err(KafkaError::PartitionEOF(_))) => {}
                Some(Err(error)) => {
                    let failure = Failure::from_kafka("receive", &error);
                    // Unreachable brokers and rebalances are retried by librdkafka.
                    if matches!(
                        failure.kind,
                        Kind::UnknownTopic | Kind::Authorization | Kind::Authentication | Kind::Tls | Kind::Fatal
                    ) {
                        return Err(failure);
                    }
                }
                None => {}
            }
            if limit.stopped() {
                return Err(Failure::cancelled("receive"));
            }
            if limit.expired() {
                return Ok(None);
            }
        }
    }

    /// The partitions this member owns now.
    pub fn assignment(&self) -> Vec<Partition> {
        self.inner.context().group().assigned.iter().cloned().collect()
    }

    /// How many assignment changes this member has seen.
    pub fn rebalances(&self) -> u64 {
        self.inner.context().group().rebalances
    }

    /// Commits, for each partition, the offset after the highest given record
    /// (`(topic, partition, offset of the record)`), and waits for the answer.
    pub fn commit(&self, records: &[(String, i32, i64)], limit: &Limit<'_>) -> Result<(), Failure> {
        if self.closed() {
            return Err(Failure::closed("commit"));
        }
        let mut next: BTreeMap<Partition, i64> = BTreeMap::new();
        for (topic, partition, offset) in records {
            if *offset < 0 {
                return Err(Failure::options("commit: offsets are never negative"));
            }
            let entry = next.entry((topic.clone(), *partition)).or_insert(0);
            *entry = (*entry).max(offset + 1);
        }
        if next.is_empty() {
            return Ok(());
        }
        {
            let group = self.inner.context().group();
            if let Some((topic, partition)) = next.keys().find(|partition| !group.assigned.contains(*partition)) {
                return Err(Failure::new(
                    Kind::Rebalanced,
                    "NotAssigned",
                    format!(
                        "commit: {topic}[{partition}] is not assigned to this member (rebalanced or never owned); its records will be read again by its owner"
                    ),
                ));
            }
        }
        let mut list = TopicPartitionList::new();
        for ((topic, partition), offset) in &next {
            list.add_partition_offset(topic, *partition, Offset::Offset(*offset))
                .map_err(|error| Failure::from_kafka("commit", &error))?;
        }
        let consumer = self.inner.clone();
        let mark = self.watch().mark();
        match limit.run("commit", move || consumer.commit(&list, CommitMode::Sync)) {
            Ok(Ok(())) => Ok(()),
            Ok(Err(error)) => Err(Failure::from_kafka("commit", &error)),
            Err(failure) if failure.kind == Kind::Timeout => {
                Err(self.watch().deadline(mark, "commit (outcome unknown)"))
            }
            Err(failure) => Err(failure),
        }
    }

    /// The group's committed offset (the next record to read) for a partition.
    pub fn committed(&self, topic: &str, partition: i32, limit: &Limit<'_>) -> Result<Option<i64>, Failure> {
        let mut list = TopicPartitionList::new();
        list.add_partition(topic, partition);
        let consumer = self.inner.clone();
        let answer = limit
            .run("committed", move || consumer.committed_offsets(list, Duration::from_secs(30)))?
            .map_err(|error| Failure::from_kafka("committed", &error))?;
        Ok(answer.find_partition(topic, partition).and_then(|element| match element.offset() {
            Offset::Offset(offset) => Some(offset),
            _ => None,
        }))
    }

    /// Moves this member's position in an owned partition. A handed-out
    /// record of that partition is forgotten.
    pub fn seek(&self, topic: &str, partition: i32, position: Position, limit: &Limit<'_>) -> Result<(), Failure> {
        if self.closed() {
            return Err(Failure::closed("seek"));
        }
        if !self.inner.context().group().assigned.contains(&(topic.to_owned(), partition)) {
            return Err(Failure::new(
                Kind::NotAssigned,
                "NotAssigned",
                format!("seek: {topic}[{partition}] is not assigned to this member"),
            ));
        }
        let offset = match position {
            Position::Beginning => Offset::Beginning,
            Position::End => Offset::End,
            Position::At(offset) if offset >= 0 => Offset::Offset(offset),
            Position::At(_) => return Err(Failure::options("seek: offsets are never negative")),
        };
        let mut reader = self.reader(limit, "seek")?;
        if reader.unseen.as_ref().is_some_and(|message| message.topic == topic && message.partition == partition) {
            reader.unseen = None;
        }
        let consumer = self.inner.clone();
        let topic = topic.to_owned();
        limit
            .run("seek", move || consumer.seek(&topic, partition, offset, Duration::from_secs(10)))?
            .map_err(|error| Failure::from_kafka("seek", &error))
    }

    /// Leaves the group and stops, within `limit`. Uncommitted records go to
    /// the partitions' next owners. When the limit ends first, leaving
    /// continues on a helper thread and the failure says so. Calling it again
    /// does nothing.
    pub fn close(&self, limit: &Limit<'_>) -> Result<(), Failure> {
        if self.closed.swap(true, Ordering::SeqCst) {
            return Ok(());
        }
        let consumer = self.inner.clone();
        // Taking the reader lock waits for a running poll to see `closed`.
        let _reader = self.reader(limit, "close")?;
        limit.run("close", move || leave(&consumer)).and_then(|result| result)
    }
}

/// Leaves the group: revokes the assignment and waits until librdkafka is done.
fn leave(consumer: &BaseConsumer<Context>) -> Result<(), Failure> {
    consumer.close_queue().map_err(|error| Failure::from_kafka("close", &error))?;
    while !consumer.closed() {
        consumer.poll(Duration::from_millis(50));
    }
    Ok(())
}

impl Drop for Consumer {
    fn drop(&mut self) {
        let consumer = self.inner.clone();
        let closed = self.closed.swap(true, Ordering::SeqCst);
        // Never block the dropping thread (it may be Okkama's VM thread).
        std::thread::spawn(move || {
            if !closed {
                let _ = leave(&consumer);
            }
            drop(consumer);
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::producer::{Producer, Record};
    use crate::{ProducerOptions, Start};
    use rdkafka::mocking::MockCluster;

    fn fill(bootstrap: &str, topic: &str, count: u8) {
        let producer = Producer::new(&Client::new(bootstrap), &ProducerOptions::default()).unwrap();
        let records: Vec<Record> = (0..count)
            .map(|n| Record {
                topic: topic.into(),
                key: Some(vec![n % 3]),
                payload: Some(vec![n]),
                ..Record::default()
            })
            .collect();
        for outcome in producer.send_all(&records, &Limit::within(Duration::from_secs(10))) {
            outcome.unwrap();
        }
    }

    fn member(bootstrap: &str, group: &str, topic: &str) -> Consumer {
        // librdkafka's mock cluster does not end a session on LeaveGroup, so
        // a successor waits for the session timeout; keep it short here.
        let options = ConsumerOptions {
            start: Start::Earliest,
            session_timeout: Duration::from_secs(6),
            ..ConsumerOptions::new(group)
        };
        Consumer::new(&Client::new(bootstrap), &options, &[topic.to_owned()]).unwrap()
    }

    fn read(consumer: &Consumer, count: usize) -> Vec<Message> {
        let mut seen = 0;
        let mut messages = Vec::new();
        while messages.len() < count {
            let message =
                consumer.poll(seen, &Limit::within(Duration::from_secs(15))).unwrap().expect("a record within 15 s");
            seen = message.sequence;
            messages.push(message);
        }
        messages
    }

    #[test]
    fn committed_offsets_survive_a_restart() {
        let cluster = MockCluster::new(1).unwrap();
        cluster.create_topic("orders", 1, 1).unwrap();
        let bootstrap = cluster.bootstrap_servers();
        fill(&bootstrap, "orders", 10);
        let first = member(&bootstrap, "billing", "orders");
        let messages = read(&first, 4);
        assert_eq!(messages.iter().map(|m| m.offset).collect::<Vec<_>>(), vec![0, 1, 2, 3]);
        let last = &messages[3];
        first
            .commit(&[(last.topic.clone(), last.partition, last.offset)], &Limit::within(Duration::from_secs(10)))
            .unwrap();
        assert_eq!(first.committed("orders", 0, &Limit::within(Duration::from_secs(10))).unwrap(), Some(4));
        first.close(&Limit::within(Duration::from_secs(10))).unwrap();
        assert_eq!(first.poll(0, &Limit::within(Duration::from_millis(10))).unwrap_err().kind, Kind::Closed);

        let second = member(&bootstrap, "billing", "orders");
        assert_eq!(read(&second, 1)[0].offset, 4, "resumes after the committed record");
    }

    #[test]
    fn an_unseen_record_is_handed_out_again() {
        let cluster = MockCluster::new(1).unwrap();
        cluster.create_topic("jobs", 1, 1).unwrap();
        let bootstrap = cluster.bootstrap_servers();
        fill(&bootstrap, "jobs", 3);
        let consumer = member(&bootstrap, "workers", "jobs");
        let first = consumer.poll(0, &Limit::within(Duration::from_secs(15))).unwrap().unwrap();
        // The caller never got it (its call was cancelled): it asks again with seen = 0.
        let again = consumer.poll(0, &Limit::within(Duration::from_secs(1))).unwrap().unwrap();
        assert_eq!(again, first);
        let next = consumer.poll(again.sequence, &Limit::within(Duration::from_secs(5))).unwrap().unwrap();
        assert_eq!(next.offset, first.offset + 1);
    }

    #[test]
    fn seek_needs_an_owned_partition_and_rewinds() {
        let cluster = MockCluster::new(1).unwrap();
        cluster.create_topic("replay", 1, 1).unwrap();
        let bootstrap = cluster.bootstrap_servers();
        fill(&bootstrap, "replay", 5);
        let consumer = member(&bootstrap, "replayers", "replay");
        let failure =
            consumer.seek("other", 0, Position::Beginning, &Limit::within(Duration::from_secs(1))).unwrap_err();
        assert_eq!(failure.kind, Kind::NotAssigned);
        let messages = read(&consumer, 5);
        consumer.seek("replay", 0, Position::At(1), &Limit::within(Duration::from_secs(5))).unwrap();
        let again = consumer.poll(messages[4].sequence, &Limit::within(Duration::from_secs(10))).unwrap().unwrap();
        assert_eq!(again.offset, 1);
    }

    #[test]
    fn commits_for_foreign_partitions_are_refused() {
        let cluster = MockCluster::new(1).unwrap();
        cluster.create_topic("mine", 1, 1).unwrap();
        let bootstrap = cluster.bootstrap_servers();
        fill(&bootstrap, "mine", 1);
        let consumer = member(&bootstrap, "owners", "mine");
        read(&consumer, 1);
        let failure = consumer.commit(&[("mine".into(), 7, 0)], &Limit::within(Duration::from_secs(5))).unwrap_err();
        assert_eq!(failure.kind, Kind::Rebalanced);
        assert!(consumer.rebalances() >= 1);
        assert_eq!(consumer.assignment(), vec![("mine".to_owned(), 0)]);
    }

    #[test]
    fn an_empty_topic_list_is_refused() {
        let options = ConsumerOptions::new("g");
        assert!(Consumer::new(&Client::new("127.0.0.1:9"), &options, &[]).is_err());
    }

    #[test]
    fn polling_an_unreachable_cluster_ends_at_the_deadline() {
        let consumer = member("127.0.0.1:9", "nobody", "t");
        let started = std::time::Instant::now();
        assert_eq!(consumer.poll(0, &Limit::within(Duration::from_millis(200))).unwrap(), None);
        assert!(started.elapsed() < Duration::from_secs(1));
        let started = std::time::Instant::now();
        let _ = consumer.close(&Limit::within(Duration::from_millis(300)));
        assert!(started.elapsed() < Duration::from_secs(1), "close is bounded");
    }
}
