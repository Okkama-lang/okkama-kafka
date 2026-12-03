//! Broker restart recovery against the Docker broker of scripts/kafka-up.sh.
//! It restarts the container, so it runs on its own (CI runs it after the
//! other live tests) and only when KAFKA_RESTART_CONTAINER names the
//! container; without it the test passes as skipped.

use kafka_core::{Client, Consumer, ConsumerOptions, Limit, Producer, ProducerOptions, Record, Start};
use std::process::Command;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

fn within(seconds: u64) -> Limit<'static> {
    Limit::within(Duration::from_secs(seconds))
}

#[test]
fn producer_and_consumer_survive_a_broker_restart() {
    let Ok(container) = std::env::var("KAFKA_RESTART_CONTAINER") else {
        eprintln!("skipped: KAFKA_RESTART_CONTAINER is not set");
        return;
    };
    let nanos = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos();
    let topic = format!("okkama.t.restart.{nanos}");
    let group = format!("okkama.g.restart.{nanos}");
    let client = Client::new("localhost:39092");
    let options = ProducerOptions { delivery_timeout: Duration::from_secs(90), ..ProducerOptions::default() };
    let producer = Producer::new(&client, &options).unwrap();
    let record = |n: usize| Record {
        topic: topic.clone(),
        partition: Some(0),
        payload: Some(n.to_string().into_bytes()),
        ..Record::default()
    };
    let before: Vec<Record> = (0..20).map(record).collect();
    producer.send_all(&before, &within(60)).into_iter().for_each(|outcome| {
        outcome.unwrap();
    });

    let consumer_options = ConsumerOptions {
        start: Start::Earliest,
        session_timeout: Duration::from_secs(10),
        ..ConsumerOptions::new(&group)
    };
    let consumer = Consumer::new(&client, &consumer_options, std::slice::from_ref(&topic)).unwrap();
    let mut seen = 0;
    let mut payloads = Vec::new();
    let mut last = None;
    while payloads.len() < 10 {
        let message = consumer.poll(seen, &within(30)).unwrap().expect("a record before the restart");
        seen = message.sequence;
        payloads.push(String::from_utf8(message.payload.clone().unwrap()).unwrap());
        last = Some(message);
    }
    let last = last.unwrap();
    consumer.commit(&[(last.topic.clone(), last.partition, last.offset)], &within(10)).unwrap();

    // Restart the broker while records are being sent.
    let restarter = std::thread::spawn(move || {
        let status = Command::new("docker").args(["restart", "-t", "5", &container]).status().unwrap();
        assert!(status.success(), "docker restart failed");
    });
    std::thread::sleep(Duration::from_millis(500));
    let during: Vec<Record> = (20..40).map(record).collect();
    for outcome in producer.send_all(&during, &within(90)) {
        outcome.expect("the idempotent producer delivers across the restart");
    }
    restarter.join().unwrap();

    // The consumer goes on where it was, without gaps or duplicates.
    while payloads.len() < 40 {
        let message = consumer.poll(seen, &within(60)).unwrap().expect("a record after the restart");
        seen = message.sequence;
        payloads.push(String::from_utf8(message.payload.clone().unwrap()).unwrap());
    }
    let expected: Vec<String> = (0..40).map(|n| n.to_string()).collect();
    assert_eq!(payloads, expected);
    assert_eq!(consumer.poll(seen, &Limit::within(Duration::from_secs(2))).unwrap(), None, "no duplicates");
    consumer.commit(&[(topic.clone(), 0, 39)], &within(30)).unwrap();
    assert_eq!(consumer.committed(&topic, 0, &within(30)).unwrap(), Some(40));
    consumer.close(&within(10)).unwrap();
    producer.close(&within(10)).unwrap();
}
