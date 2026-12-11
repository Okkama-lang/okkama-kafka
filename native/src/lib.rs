//! `kafka/native`: the ABI-1 surface of okkama-kafka. Thin glue over
//! okkama-kafka-core: settings in, states and flat values out, core failures
//! as `Failure { code: kind, message: "persistence|librdkafka code|text" }`,
//! which the Okkama wrapper (src/kafka.ok) turns into typed errors.
//!
//! Everything that waits is `#[native(blocking)]` with a trailing
//! `cancel: &Cancel`: an Okkama cancellation or `Within` limit releases the
//! caller within one 10 ms slice (docs/extensions.md, #1257). No helper thread
//! that reads the flag outlives a call.

use kafka_core::{
    Acks, Assignor, Client, Compression, ConsumerOptions, Limit, Mechanism, Position, ProducerOptions, Record, Sasl,
    Secret, Start, Tls,
};
use okkama_ext::{Cancel, Failure, Shared, extension, native, state};
use std::collections::BTreeMap;
use std::time::Duration;

/// A producer.
#[state(shared)]
struct Producer(kafka_core::Producer);

/// A consumer group member.
#[state(shared)]
struct Consumer(kafka_core::Consumer);

/// One received record.
#[state]
struct Message(kafka_core::Message);

fn fail(failure: kafka_core::Failure) -> Failure {
    let persistence = failure.persistence.map(|persistence| persistence.name()).unwrap_or("");
    Failure::new(failure.kind.name(), format!("{persistence}|{}|{}", failure.code, failure.message))
}

fn invalid(message: impl Into<String>) -> Failure {
    fail(kafka_core::Failure::options(message))
}

fn setting<'a>(settings: &'a BTreeMap<String, String>, name: &str) -> Option<&'a str> {
    settings.get(name).map(String::as_str).filter(|value| !value.is_empty())
}

fn millis(settings: &BTreeMap<String, String>, name: &str, default: Duration) -> Result<Duration, Failure> {
    match setting(settings, name) {
        None => Ok(default),
        Some(text) => text
            .parse::<u64>()
            .map(Duration::from_millis)
            .map_err(|_| invalid(format!("{name} must be a number of milliseconds"))),
    }
}

fn number(settings: &BTreeMap<String, String>, name: &str, default: u32) -> Result<u32, Failure> {
    match setting(settings, name) {
        None => Ok(default),
        Some(text) => text.parse().map_err(|_| invalid(format!("{name} must be a count"))),
    }
}

fn core<T>(result: Result<T, kafka_core::Failure>) -> Result<T, Failure> {
    result.map_err(fail)
}

/// The cluster settings: bootstrap, client_id, request_timeout_ms, tls
/// ("none" or "verify"), ca_file, client_certificate, client_key,
/// sasl_mechanism, sasl_user; the SASL password comes separately as bytes.
fn client(settings: &BTreeMap<String, String>, password: Vec<u8>) -> Result<Client, Failure> {
    let bootstrap = setting(settings, "bootstrap").ok_or_else(|| invalid("bootstrap is required"))?;
    let mut client = Client::new(bootstrap);
    if let Some(id) = setting(settings, "client_id") {
        client.client_id = id.to_owned();
    }
    client.request_timeout = millis(settings, "request_timeout_ms", client.request_timeout)?;
    client.tls = match setting(settings, "tls").unwrap_or("none") {
        "none" => None,
        "verify" => Some(Tls {
            ca_file: setting(settings, "ca_file").map(Into::into),
            client: match (setting(settings, "client_certificate"), setting(settings, "client_key")) {
                (Some(chain), Some(key)) => Some((chain.into(), key.into())),
                (None, None) => None,
                _ => return Err(invalid("a client certificate needs its key and the other way round")),
            },
        }),
        _ => return Err(invalid("tls must be none or verify")),
    };
    client.sasl = match setting(settings, "sasl_mechanism") {
        None => None,
        Some(mechanism) => Some(Sasl {
            mechanism: core(Mechanism::parse(mechanism))?,
            username: setting(settings, "sasl_user").unwrap_or("").to_owned(),
            password: core(Secret::from_utf8(password))?,
        }),
    };
    Ok(client)
}

fn timeout(ms: i64) -> Result<Option<Duration>, Failure> {
    match ms {
        0 => Ok(None),
        1..=86_400_000 => Ok(Some(Duration::from_millis(ms as u64))),
        _ => Err(invalid("a timeout must be 0 (none) or 1..86400000 ms")),
    }
}

// ---- producer ---------------------------------------------------------------

/// Creates a producer. Producer settings: acks (none, leader, all), idempotent
/// (true, false), linger_ms, delivery_timeout_ms, queue_records,
/// max_request_bytes, compression (none, gzip, snappy, lz4, zstd).
#[native(blocking)]
fn producer(settings: BTreeMap<String, String>, password: Vec<u8>) -> Result<Producer, Failure> {
    let client = client(&settings, password)?;
    let defaults = ProducerOptions::default();
    let options = ProducerOptions {
        acks: core(Acks::parse(setting(&settings, "acks").unwrap_or("all")))?,
        idempotent: match setting(&settings, "idempotent").unwrap_or("true") {
            "true" => true,
            "false" => false,
            _ => return Err(invalid("idempotent must be true or false")),
        },
        linger: millis(&settings, "linger_ms", defaults.linger)?,
        delivery_timeout: millis(&settings, "delivery_timeout_ms", defaults.delivery_timeout)?,
        queue_records: number(&settings, "queue_records", defaults.queue_records)?,
        max_request_bytes: number(&settings, "max_request_bytes", defaults.max_request_bytes)?,
        compression: core(Compression::parse(setting(&settings, "compression").unwrap_or("none")))?,
    };
    kafka_core::Producer::new(&client, &options).map(Producer).map_err(fail)
}

/// Sends records and waits for every delivery report, within timeout_ms (0:
/// the producer's delivery timeout and 5 s). Records are parallel arrays;
/// partition -1 lets the partitioner choose, timestamp -1 means now. Each
/// record's headers are the next header_counts[i] entries of the header
/// arrays. One text per record: "ok|partition|offset" (offset -1 when not
/// acknowledged) or "failed|kind|persistence|code|message".
#[allow(clippy::too_many_arguments)]
#[native(blocking)]
fn send(
    producer: Shared<Producer>,
    topics: Vec<String>,
    partitions: Vec<i64>,
    keyed: Vec<bool>,
    keys: Vec<Vec<u8>>,
    filled: Vec<bool>,
    payloads: Vec<Vec<u8>>,
    timestamps: Vec<i64>,
    header_counts: Vec<i64>,
    header_names: Vec<String>,
    header_present: Vec<bool>,
    header_values: Vec<Vec<u8>>,
    timeout_ms: i64,
    cancel: &Cancel,
) -> Result<Vec<String>, Failure> {
    let count = topics.len();
    if [partitions.len(), keyed.len(), keys.len(), filled.len(), payloads.len(), timestamps.len(), header_counts.len()]
        .iter()
        .any(|len| *len != count)
        || header_names.len() != header_present.len()
        || header_names.len() != header_values.len()
        || header_counts.iter().map(|n| usize::try_from(*n).unwrap_or(usize::MAX)).sum::<usize>() != header_names.len()
    {
        return Err(invalid("record arrays differ in length"));
    }
    let mut headers = header_names.into_iter().zip(header_present).zip(header_values);
    let mut records = Vec::with_capacity(count);
    let mut keys = keys.into_iter();
    let mut payloads = payloads.into_iter();
    for (index, topic) in topics.into_iter().enumerate() {
        let (key, payload) = (keys.next().unwrap_or_default(), payloads.next().unwrap_or_default());
        let partition = match partitions[index] {
            -1 => None,
            n @ 0..=2_147_483_647 => Some(n as i32),
            _ => return Err(invalid("a partition must be -1 or 0..2147483647")),
        };
        let timestamp = match timestamps[index] {
            -1 => None,
            n if n >= 0 => Some(n),
            _ => return Err(invalid("a timestamp must be -1 or milliseconds since 1970")),
        };
        let record_headers = (&mut headers)
            .take(header_counts[index] as usize)
            .map(|((name, present), value)| (name, present.then_some(value)))
            .collect();
        records.push(Record {
            topic,
            partition,
            key: keyed[index].then_some(key),
            payload: filled[index].then_some(payload),
            headers: record_headers,
            timestamp,
        });
    }
    let limit_ms = timeout(timeout_ms)?.unwrap_or(producer.0.delivery_timeout() + Duration::from_secs(5));
    let stop = || cancel.requested();
    let limit = Limit::new(Some(limit_ms), &stop);
    Ok(producer
        .0
        .send_all(&records, &limit)
        .into_iter()
        .map(|outcome| match outcome {
            Ok(delivery) => format!("ok|{}|{}", delivery.partition, delivery.offset.unwrap_or(-1)),
            Err(failure) => format!(
                "failed|{}|{}|{}|{}",
                failure.kind.name(),
                failure.persistence.map(|persistence| persistence.name()).unwrap_or("maybe_written"),
                failure.code,
                failure.message
            ),
        })
        .collect())
}

/// Waits until every queued record has its report.
#[native(blocking)]
fn flush(producer: Shared<Producer>, timeout_ms: i64, cancel: &Cancel) -> Result<(), Failure> {
    let stop = || cancel.requested();
    producer.0.flush(&Limit::new(timeout(timeout_ms)?, &stop)).map_err(fail)
}

/// Stops taking records, waits for queued ones within timeout_ms, purges the rest.
#[native(blocking)]
fn close_producer(producer: Shared<Producer>, timeout_ms: i64, cancel: &Cancel) -> Result<(), Failure> {
    let stop = || cancel.requested();
    producer.0.close(&Limit::new(timeout(timeout_ms)?, &stop)).map_err(fail)
}

/// Whether close was called.
#[native]
fn producer_closed(producer: &Producer) -> bool {
    producer.0.closed()
}

/// Releases the host reference; a producer nobody holds any more is
/// destroyed on a helper thread (queued records purged).
#[native(release)]
fn release_producer(producer: Shared<Producer>) {
    drop(producer);
}

// ---- consumer ---------------------------------------------------------------

/// Creates a group member subscribed to topics. Consumer settings: group,
/// start (earliest, latest), assignor (eager, cooperative),
/// session_timeout_ms, max_poll_interval_ms, read_committed (true, false).
#[native(blocking)]
fn consumer(settings: BTreeMap<String, String>, password: Vec<u8>, topics: Vec<String>) -> Result<Consumer, Failure> {
    let client = client(&settings, password)?;
    let group = setting(&settings, "group").ok_or_else(|| invalid("group is required"))?;
    let defaults = ConsumerOptions::new(group);
    let options = ConsumerOptions {
        start: core(Start::parse(setting(&settings, "start").unwrap_or("earliest")))?,
        assignor: core(Assignor::parse(setting(&settings, "assignor").unwrap_or("eager")))?,
        session_timeout: millis(&settings, "session_timeout_ms", defaults.session_timeout)?,
        max_poll_interval: millis(&settings, "max_poll_interval_ms", defaults.max_poll_interval)?,
        read_committed: setting(&settings, "read_committed").unwrap_or("true") == "true",
        ..defaults
    };
    kafka_core::Consumer::new(&client, &options, &topics).map(Consumer).map_err(fail)
}

/// The next record within wait_ms, or none. seen is the sequence of the last
/// record the caller received: a later one handed out before (to a call
/// that was cancelled) comes again.
#[native(blocking)]
fn poll(consumer: Shared<Consumer>, seen: i64, wait_ms: i64, cancel: &Cancel) -> Result<Option<Message>, Failure> {
    let wait = timeout(wait_ms)?.ok_or_else(|| invalid("wait must be positive"))?;
    let stop = || cancel.requested();
    let seen = u64::try_from(seen).map_err(|_| invalid("seen must not be negative"))?;
    Ok(consumer.0.poll(seen, &Limit::new(Some(wait), &stop)).map_err(fail)?.map(Message))
}

/// sequence, partition, offset, timestamp (-1 for none), has key (0/1), has payload (0/1).
#[native]
fn message_numbers(message: &Message) -> Vec<i64> {
    let m = &message.0;
    vec![
        i64::try_from(m.sequence).unwrap_or(i64::MAX),
        i64::from(m.partition),
        m.offset,
        m.timestamp.unwrap_or(-1),
        i64::from(m.key.is_some()),
        i64::from(m.payload.is_some()),
    ]
}

/// The topic.
#[native]
fn message_topic(message: &Message) -> String {
    message.0.topic.clone()
}

/// The key, or [] (see message_numbers for whether there is one).
#[native]
fn message_key(message: &Message) -> Vec<u8> {
    message.0.key.clone().unwrap_or_default()
}

/// The payload, or [] (see message_numbers for whether there is one).
#[native]
fn message_payload(message: &Message) -> Vec<u8> {
    message.0.payload.clone().unwrap_or_default()
}

/// Header names in order.
#[native]
fn message_header_names(message: &Message) -> Vec<String> {
    message.0.headers.iter().map(|(name, _)| name.clone()).collect()
}

/// Whether each header has a value.
#[native]
fn message_header_present(message: &Message) -> Vec<bool> {
    message.0.headers.iter().map(|(_, value)| value.is_some()).collect()
}

/// Header values in order ([] for none).
#[native]
fn message_header_values(message: &Message) -> Vec<Vec<u8>> {
    message.0.headers.iter().map(|(_, value)| value.clone().unwrap_or_default()).collect()
}

/// Releases the record.
#[native(release)]
fn release_message(message: &Message) {
    let _ = message;
}

/// Commits, per partition, the offset after the highest given record.
#[native(blocking)]
fn commit(
    consumer: Shared<Consumer>,
    topics: Vec<String>,
    partitions: Vec<i64>,
    offsets: Vec<i64>,
    timeout_ms: i64,
    cancel: &Cancel,
) -> Result<(), Failure> {
    if topics.len() != partitions.len() || topics.len() != offsets.len() {
        return Err(invalid("commit arrays differ in length"));
    }
    let records: Vec<(String, i32, i64)> = topics
        .into_iter()
        .zip(partitions)
        .zip(offsets)
        .map(|((topic, partition), offset)| {
            i32::try_from(partition).map(|partition| (topic, partition, offset)).map_err(|_| invalid("bad partition"))
        })
        .collect::<Result<_, _>>()?;
    let stop = || cancel.requested();
    consumer.0.commit(&records, &Limit::new(timeout(timeout_ms)?, &stop)).map_err(fail)
}

/// The group's committed offset for a partition (the next record to read).
#[native(blocking)]
fn committed(
    consumer: Shared<Consumer>,
    topic: &str,
    partition: i64,
    timeout_ms: i64,
    cancel: &Cancel,
) -> Result<Option<i64>, Failure> {
    let partition = i32::try_from(partition).map_err(|_| invalid("bad partition"))?;
    let stop = || cancel.requested();
    consumer.0.committed(topic, partition, &Limit::new(timeout(timeout_ms)?, &stop)).map_err(fail)
}

/// Moves the position in an owned partition: kind 0 beginning, 1 end, 2 offset.
#[native(blocking)]
fn seek(
    consumer: Shared<Consumer>,
    topic: &str,
    partition: i64,
    kind: i64,
    offset: i64,
    timeout_ms: i64,
    cancel: &Cancel,
) -> Result<(), Failure> {
    let partition = i32::try_from(partition).map_err(|_| invalid("bad partition"))?;
    let position = match kind {
        0 => Position::Beginning,
        1 => Position::End,
        2 => Position::At(offset),
        _ => return Err(invalid("unknown seek kind")),
    };
    let stop = || cancel.requested();
    consumer.0.seek(topic, partition, position, &Limit::new(timeout(timeout_ms)?, &stop)).map_err(fail)
}

/// Topics of the owned partitions, in order.
#[native]
fn assignment_topics(consumer: &Consumer) -> Vec<String> {
    consumer.0.assignment().into_iter().map(|(topic, _)| topic).collect()
}

/// Partition numbers of the owned partitions, in the same order.
#[native]
fn assignment_partitions(consumer: &Consumer) -> Vec<i64> {
    consumer.0.assignment().into_iter().map(|(_, partition)| i64::from(partition)).collect()
}

/// How many assignment changes this member has seen.
#[native]
fn rebalances(consumer: &Consumer) -> i64 {
    i64::try_from(consumer.0.rebalances()).unwrap_or(i64::MAX)
}

/// Whether close was called.
#[native]
fn consumer_closed(consumer: &Consumer) -> bool {
    consumer.0.closed()
}

/// Leaves the group within timeout_ms.
#[native(blocking)]
fn close_consumer(consumer: Shared<Consumer>, timeout_ms: i64, cancel: &Cancel) -> Result<(), Failure> {
    let stop = || cancel.requested();
    consumer.0.close(&Limit::new(timeout(timeout_ms)?, &stop)).map_err(fail)
}

/// Releases the host reference; a member nobody holds any more leaves its
/// group on a helper thread.
#[native(release)]
fn release_consumer(consumer: Shared<Consumer>) {
    drop(consumer);
}

extension!(
    "kafka/native",
    [
        producer,
        send,
        flush,
        close_producer,
        producer_closed,
        release_producer,
        consumer,
        poll,
        message_numbers,
        message_topic,
        message_key,
        message_payload,
        message_header_names,
        message_header_present,
        message_header_values,
        release_message,
        commit,
        committed,
        seek,
        assignment_topics,
        assignment_partitions,
        rebalances,
        consumer_closed,
        close_consumer,
        release_consumer
    ],
    states: [Producer, Consumer, Message]
);
