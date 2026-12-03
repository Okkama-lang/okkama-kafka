//! okkama-kafka-core: the Kafka side of okkama-kafka, over rdkafka
//! (librdkafka). It knows nothing of Okkama; `native/` maps it onto the
//! Okkama ABI. See ../docs/design.md.

pub mod config;
pub mod consumer;
pub mod failure;
pub mod producer;
pub mod wait;
pub mod watch;

pub use config::{
    Acks, Assignor, Client, Compression, ConsumerOptions, Mechanism, ProducerOptions, Sasl, Secret, Start, Tls,
};
pub use consumer::{Consumer, Message, Partition, Position};
pub use failure::{Failure, Kind, Persistence};
pub use producer::{Delivery, Outcome, Producer, Record};
pub use wait::Limit;
