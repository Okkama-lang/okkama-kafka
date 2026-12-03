//! Integration tests against a real broker (scripts/kafka-up.sh). Without
//! one they pass as skipped, unless KAFKA_TEST_REQUIRED=1 (CI) makes a missing
//! broker a failure.

use kafka_core::{
    Acks, Assignor, Client, Consumer, ConsumerOptions, Kind, Limit, Mechanism, Message, Persistence, Position,
    Producer, ProducerOptions, Record, Sasl, Secret, Start, Tls,
};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const SASL_SSL: &str = "localhost:39093";
const SSL: &str = "localhost:39094";

/// The plaintext broker: KAFKA_TEST_BOOTSTRAP, by default scripts/kafka-up.sh's.
fn plain() -> String {
    std::env::var("KAFKA_TEST_BOOTSTRAP").unwrap_or_else(|_| "localhost:39092".into())
}

fn available() -> bool {
    let port = plain().rsplit_once(':').map(|(_, port)| port.to_owned()).unwrap();
    let address = format!("127.0.0.1:{port}").parse().unwrap();
    let up = std::net::TcpStream::connect_timeout(&address, Duration::from_secs(1)).is_ok();
    if !up && std::env::var("KAFKA_TEST_REQUIRED").as_deref() == Ok("1") {
        panic!("KAFKA_TEST_REQUIRED=1 but no broker on {} (run scripts/kafka-up.sh)", plain());
    }
    up
}

/// Whether the TLS and SASL listeners of scripts/kafka-up.sh are there
/// (KAFKA_TEST_SECURE=none for a plaintext-only broker such as Redpanda's).
fn secure_available() -> bool {
    std::env::var("KAFKA_TEST_SECURE").as_deref() != Ok("none")
}

macro_rules! require_broker {
    () => {
        if !available() {
            eprintln!("skipped: no broker on {}", plain());
            return;
        }
    };
}

macro_rules! require_secure_broker {
    () => {
        require_broker!();
        if !secure_available() {
            eprintln!("skipped: KAFKA_TEST_SECURE=none");
            return;
        }
    };
}

fn unique(prefix: &str) -> String {
    let nanos = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos();
    format!("{prefix}.{nanos}")
}

fn certs() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../.test/certs")
}

fn password() -> String {
    std::env::var("KAFKA_TEST_PASSWORD").unwrap_or_else(|_| "okkama-test-only".into())
}

fn secure(mechanism: Mechanism, user: &str, password: &str, ca: &str) -> Client {
    let mut client = Client::new(SASL_SSL);
    client.tls = Some(Tls { ca_file: Some(certs().join(ca)), client: None });
    client.sasl = Some(Sasl { mechanism, username: user.into(), password: Secret::new(password) });
    client
}

fn within(seconds: u64) -> Limit<'static> {
    Limit::within(Duration::from_secs(seconds))
}

fn producer(client: &Client) -> Producer {
    Producer::new(client, &ProducerOptions { delivery_timeout: Duration::from_secs(20), ..ProducerOptions::default() })
        .unwrap()
}

fn record(topic: &str, key: &str, payload: &str) -> Record {
    Record {
        topic: topic.into(),
        key: Some(key.as_bytes().to_vec()),
        payload: Some(payload.as_bytes().to_vec()),
        ..Record::default()
    }
}

fn member(client: &Client, group: &str, topic: &str) -> Consumer {
    let options = ConsumerOptions {
        start: Start::Earliest,
        session_timeout: Duration::from_secs(10),
        ..ConsumerOptions::new(group)
    };
    Consumer::new(client, &options, &[topic.to_owned()]).unwrap()
}

/// Reads `count` records, committing nothing.
fn read(consumer: &Consumer, count: usize, seconds: u64) -> Vec<Message> {
    let limit = within(seconds);
    let mut seen = 0;
    let mut messages = Vec::new();
    while messages.len() < count {
        match consumer.poll(seen, &limit).unwrap() {
            Some(message) => {
                seen = message.sequence;
                messages.push(message);
            }
            None => panic!("only {} of {count} records within {seconds} s", messages.len()),
        }
    }
    messages
}

fn text(bytes: &Option<Vec<u8>>) -> String {
    String::from_utf8(bytes.clone().unwrap_or_default()).unwrap()
}

#[test]
fn records_round_trip_with_keys_headers_and_order() {
    require_broker!();
    let topic = unique("okkama.t.round");
    let client = Client::new(&plain());
    let producer = producer(&client);
    let mut records = Vec::new();
    for n in 0..30 {
        let mut record = record(&topic, &format!("user-{}", n % 3), &format!("event-{n}"));
        record.headers = vec![("n".into(), Some(n.to_string().into_bytes())), ("none".into(), None)];
        records.push(record);
    }
    let outcomes = producer.send_all(&records, &within(30));
    let deliveries: Vec<_> = outcomes.into_iter().map(Result::unwrap).collect();
    for key in 0..3 {
        let partitions: std::collections::BTreeSet<i32> =
            deliveries.iter().skip(key).step_by(3).map(|delivery| delivery.partition).collect();
        assert_eq!(partitions.len(), 1, "one key, one partition");
    }

    let consumer = member(&client, &unique("okkama.g.round"), &topic);
    let messages = read(&consumer, 30, 30);
    for key in 0..3 {
        let numbers: Vec<i64> = messages
            .iter()
            .filter(|message| text(&message.key) == format!("user-{key}"))
            .map(|message| text(&message.payload).trim_start_matches("event-").parse().unwrap())
            .collect();
        assert_eq!(numbers.len(), 10);
        assert!(numbers.windows(2).all(|pair| pair[0] < pair[1]), "per-key order kept: {numbers:?}");
    }
    let first = messages.iter().find(|message| text(&message.payload) == "event-0").unwrap();
    assert_eq!(first.headers, vec![("n".to_owned(), Some(b"0".to_vec())), ("none".to_owned(), None)]);
    assert!(first.timestamp.is_some());
    consumer.close(&within(10)).unwrap();
    producer.close(&within(10)).unwrap();
}

#[test]
fn a_restarted_member_resumes_after_its_commit() {
    require_broker!();
    let topic = unique("okkama.t.resume");
    let group = unique("okkama.g.resume");
    let client = Client::new(&plain());
    let producer = producer(&client);
    let records: Vec<Record> = (0..10).map(|n| record(&topic, "same", &n.to_string())).collect();
    producer.send_all(&records, &within(30)).into_iter().for_each(|outcome| {
        outcome.unwrap();
    });

    let first = member(&client, &group, &topic);
    let messages = read(&first, 6, 30);
    let committed: Vec<_> = messages[..4].iter().map(|m| (m.topic.clone(), m.partition, m.offset)).collect();
    first.commit(&committed, &within(10)).unwrap();
    let partition = messages[0].partition;
    assert_eq!(first.committed(&topic, partition, &within(10)).unwrap(), Some(messages[3].offset + 1));
    first.close(&within(10)).unwrap();

    // A clean close leaves the group at once: the successor does not wait for
    // the session timeout (10 s here).
    let started = Instant::now();
    let second = member(&client, &group, &topic);
    let again = read(&second, 1, 30);
    assert_eq!(text(&again[0].payload), "4", "the two read but uncommitted records come again");
    assert!(started.elapsed() < Duration::from_secs(8), "rejoined after {:?}", started.elapsed());
    second.close(&within(10)).unwrap();
}

#[test]
fn a_second_member_takes_partitions_and_old_commits_are_refused() {
    require_broker!();
    let topic = unique("okkama.t.group");
    let group = unique("okkama.g.group");
    let client = Client::new(&plain());
    let producer = producer(&client);
    // Keys spread over all three partitions.
    let records: Vec<Record> = (0..60).map(|n| record(&topic, &format!("k{n}"), &n.to_string())).collect();
    producer.send_all(&records, &within(30)).into_iter().for_each(|outcome| {
        outcome.unwrap();
    });

    let first = member(&client, &group, &topic);
    let early = read(&first, 1, 30);
    assert_eq!(first.assignment().len(), 3);
    let second = member(&client, &group, &topic);

    // Both members poll until the group settles with partitions on both.
    let limit = within(40);
    let (mut seen_first, mut seen_second) = (early[0].sequence, 0);
    loop {
        if let Some(message) = first.poll(seen_first, &Limit::within(Duration::from_millis(200))).unwrap() {
            seen_first = message.sequence;
        }
        if let Some(message) = second.poll(seen_second, &Limit::within(Duration::from_millis(200))).unwrap() {
            seen_second = message.sequence;
        }
        if !first.assignment().is_empty() && !second.assignment().is_empty() {
            break;
        }
        assert!(!limit.expired(), "the group did not rebalance: {:?} / {:?}", first.assignment(), second.assignment());
    }
    assert!(first.rebalances() >= 3, "assign, revoke, assign: {}", first.rebalances());
    assert_eq!(first.assignment().len() + second.assignment().len(), 3);
    let moved = second.assignment()[0].clone();
    let failure = first.commit(&[(moved.0.clone(), moved.1, 0)], &within(10)).unwrap_err();
    assert_eq!(failure.kind, Kind::Rebalanced);
    first.close(&within(10)).unwrap();
    second.close(&within(10)).unwrap();
}

#[test]
fn seek_replays_and_skips() {
    require_broker!();
    let topic = unique("okkama.t.seek");
    let client = Client::new(&plain());
    let producer = producer(&client);
    let one_partition = |payload: &str| {
        let mut record = record(&topic, "k", payload);
        record.partition = Some(0);
        producer.send(&record, &within(30)).unwrap()
    };
    for n in 0..5 {
        one_partition(&n.to_string());
    }
    let consumer = member(&client, &unique("okkama.g.seek"), &topic);
    let messages = read(&consumer, 5, 30);
    consumer.seek(&topic, 0, Position::Beginning, &within(10)).unwrap();
    let replay = consumer.poll(messages[4].sequence, &within(10)).unwrap().unwrap();
    assert_eq!(replay.offset, 0);
    consumer.seek(&topic, 0, Position::End, &within(10)).unwrap();
    assert_eq!(consumer.poll(replay.sequence, &Limit::within(Duration::from_millis(500))).unwrap(), None);
    one_partition("5");
    let fresh = consumer.poll(replay.sequence, &within(10)).unwrap().unwrap();
    assert_eq!(text(&fresh.payload), "5");
    assert_eq!(consumer.seek(&topic, 9, Position::At(0), &within(1)).unwrap_err().kind, Kind::NotAssigned);
}

#[test]
fn sasl_scram_and_plain_over_verified_tls() {
    require_secure_broker!();
    let topic = unique("secure.t");
    for mechanism in [Mechanism::ScramSha512, Mechanism::ScramSha256, Mechanism::Plain] {
        let client = secure(mechanism, "okkama", &password(), "ca.pem");
        let producer = producer(&client);
        let delivery = producer.send(&record(&topic, "k", "secret-free payload"), &within(30)).unwrap();
        assert!(delivery.offset.is_some(), "{mechanism:?}");
        producer.close(&within(10)).unwrap();
    }
    let client = secure(Mechanism::ScramSha512, "okkama", &password(), "ca.pem");
    let consumer = member(&client, &unique("secure.g"), &topic);
    assert_eq!(read(&consumer, 3, 30).len(), 3);
    consumer.close(&within(10)).unwrap();

    let mut tls_only = Client::new(SSL);
    tls_only.tls = Some(Tls { ca_file: Some(certs().join("ca.pem")), client: None });
    producer(&tls_only).send(&record(&unique("okkama.t.tls"), "k", "v"), &within(30)).unwrap();
}

#[test]
fn a_wrong_password_fails_fast_and_is_never_shown() {
    require_secure_broker!();
    let wrong = "wrong-password-41b7";
    let client = secure(Mechanism::ScramSha512, "okkama", wrong, "ca.pem");
    let started = Instant::now();
    let failure = producer(&client).send(&record("secure.events", "k", "v"), &within(20)).unwrap_err();
    assert_eq!(failure.kind, Kind::Authentication, "{failure}");
    assert!(started.elapsed() < Duration::from_secs(10), "failed after {:?}", started.elapsed());
    assert!(!failure.to_string().contains(wrong));
    assert!(!format!("{failure:?}").contains(wrong));
    assert!(!format!("{client:?}").contains(wrong));

    let consumer = member(&client, "secure.g.wrong", "secure.events");
    let failure = consumer.poll(0, &within(20)).unwrap_err();
    assert_eq!(failure.kind, Kind::Authentication, "{failure}");
}

#[test]
fn an_untrusted_certificate_is_refused() {
    require_secure_broker!();
    let client = secure(Mechanism::ScramSha512, "okkama", &password(), "other-ca.pem");
    let failure = producer(&client).send(&record("secure.events", "k", "v"), &within(20)).unwrap_err();
    assert_eq!(failure.kind, Kind::Tls, "{failure}");
    assert_eq!(failure.persistence, Some(Persistence::NotWritten));
}

#[test]
fn a_reader_may_not_write() {
    require_secure_broker!();
    let client = secure(Mechanism::ScramSha512, "reader", &password(), "ca.pem");
    let failure = producer(&client).send(&record("secure.events", "k", "v"), &within(20)).unwrap_err();
    assert_eq!(failure.kind, Kind::Authorization, "{failure}");
    assert_eq!(failure.persistence, Some(Persistence::NotWritten));
}

#[test]
fn a_record_over_the_limit_is_refused_unwritten() {
    require_broker!();
    let options =
        ProducerOptions { max_request_bytes: 10_000, delivery_timeout: Duration::from_secs(10), ..Default::default() };
    let producer = Producer::new(&Client::new(&plain()), &options).unwrap();
    let mut big = record(&unique("okkama.t.big"), "k", "");
    big.payload = Some(vec![b'x'; 20_000]);
    let failure = producer.send(&big, &within(10)).unwrap_err();
    assert_eq!((failure.kind, failure.persistence), (Kind::TooLarge, Some(Persistence::NotWritten)), "{failure}");
}

#[test]
fn an_unknown_topic_is_reported_to_the_consumer() {
    require_broker!();
    let consumer = member(&Client::new(&plain()), &unique("okkama.g.none"), &unique("okkama.t.missing"));
    let failure = consumer.poll(0, &within(20)).unwrap_err();
    assert_eq!(failure.kind, Kind::UnknownTopic, "{failure}");
}

#[test]
fn cancellation_releases_the_caller_at_once() {
    require_broker!();
    static STOP: AtomicBool = AtomicBool::new(false);
    let stop = || STOP.load(Ordering::SeqCst);
    let consumer = member(&Client::new(&plain()), &unique("okkama.g.cancel"), "okkama.live");
    std::thread::spawn(|| {
        std::thread::sleep(Duration::from_millis(300));
        STOP.store(true, Ordering::SeqCst);
    });
    let started = Instant::now();
    // Reading from the end of an idle topic would wait for 60 s.
    let mut seen = 0;
    let failure = loop {
        match consumer.poll(seen, &Limit::new(Some(Duration::from_secs(60)), &stop)) {
            Ok(Some(message)) => seen = message.sequence,
            Ok(None) => panic!("the deadline came first"),
            Err(failure) => break failure,
        }
    };
    assert_eq!(failure.kind, Kind::Cancelled);
    assert!(started.elapsed() < Duration::from_secs(5), "released after {:?}", started.elapsed());
}

#[test]
fn a_concurrent_send_while_a_member_waits() {
    require_broker!();
    let topic = unique("okkama.t.concurrent");
    let client = Client::new(&plain());
    let producer = std::sync::Arc::new(producer(&client));
    producer.send(&record(&topic, "k", "first"), &within(30)).unwrap();
    let consumer = member(&client, &unique("okkama.g.concurrent"), &topic);
    let first = read(&consumer, 1, 30);
    let sender = {
        let producer = producer.clone();
        let topic = topic.clone();
        std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(500));
            producer.send(&record(&topic, "k", "second"), &within(30)).unwrap()
        })
    };
    let second = consumer.poll(first[0].sequence, &within(30)).unwrap().unwrap();
    assert_eq!(text(&second.payload), "second");
    sender.join().unwrap();
}

#[test]
fn acks_leader_without_idempotence_also_delivers() {
    require_broker!();
    let options = ProducerOptions { acks: Acks::Leader, idempotent: false, ..Default::default() };
    let producer = Producer::new(&Client::new(&plain()), &options).unwrap();
    assert!(producer.send(&record(&unique("okkama.t.acks"), "k", "v"), &within(30)).unwrap().offset.is_some());
}

#[test]
fn cooperative_members_share_a_topic() {
    require_broker!();
    let topic = unique("okkama.t.coop");
    let group = unique("okkama.g.coop");
    let client = Client::new(&plain());
    let producer = producer(&client);
    let records: Vec<Record> = (0..30).map(|n| record(&topic, &format!("k{n}"), &n.to_string())).collect();
    producer.send_all(&records, &within(30)).into_iter().for_each(|outcome| {
        outcome.unwrap();
    });
    let options = ConsumerOptions {
        assignor: Assignor::Cooperative,
        session_timeout: Duration::from_secs(10),
        ..ConsumerOptions::new(group)
    };
    let first = Consumer::new(&client, &options, std::slice::from_ref(&topic)).unwrap();
    let second = Consumer::new(&client, &options, std::slice::from_ref(&topic)).unwrap();
    let limit = within(40);
    // Read everything, then keep polling until the incremental rebalance has
    // settled: a cooperative revoke and the matching assign are separate steps.
    let (mut a, mut b, mut total) = (0, 0, 0);
    let settled = |first: &Consumer, second: &Consumer| {
        first.assignment().len() + second.assignment().len() == 3
            && !first.assignment().is_empty()
            && !second.assignment().is_empty()
    };
    while total < 30 || !settled(&first, &second) {
        if let Some(message) = first.poll(a, &Limit::within(Duration::from_millis(100))).unwrap() {
            a = message.sequence;
            total += 1;
        }
        if let Some(message) = second.poll(b, &Limit::within(Duration::from_millis(100))).unwrap() {
            b = message.sequence;
            total += 1;
        }
        assert!(!limit.expired(), "read {total} of 30; {:?} / {:?}", first.assignment(), second.assignment());
    }
}
