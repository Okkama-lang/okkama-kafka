//! Settings for producers and consumers, and their translation into
//! librdkafka properties. Only settings this crate knows are passed on, so a
//! caller cannot turn off certificate verification, enable debug logging or
//! auto-commit by accident.

use crate::failure::Failure;
use rdkafka::ClientConfig;
use std::fmt;
use std::path::PathBuf;
use std::time::Duration;

/// A secret text that never appears in `Debug` output.
#[derive(Clone, PartialEq, Eq)]
pub struct Secret(String);

impl Secret {
    pub fn new(text: impl Into<String>) -> Secret {
        Secret(text.into())
    }

    pub fn from_utf8(bytes: Vec<u8>) -> Result<Secret, Failure> {
        String::from_utf8(bytes).map(Secret).map_err(|_| Failure::options("the password must be UTF-8"))
    }

    fn expose(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for Secret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Secret(<redacted>)")
    }
}

/// TLS: the server's certificate is always verified against trusted roots,
/// and its name against the broker's host name.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Tls {
    /// PEM file of trusted roots; `None` uses the system's roots.
    pub ca_file: Option<PathBuf>,
    /// PEM client certificate chain and key, for mutual TLS.
    pub client: Option<(PathBuf, PathBuf)>,
}

/// SASL mechanisms; GSSAPI and OAUTHBEARER are not supported.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mechanism {
    Plain,
    ScramSha256,
    ScramSha512,
}

impl Mechanism {
    pub fn parse(text: &str) -> Result<Mechanism, Failure> {
        match text {
            "plain" => Ok(Mechanism::Plain),
            "scram_sha_256" => Ok(Mechanism::ScramSha256),
            "scram_sha_512" => Ok(Mechanism::ScramSha512),
            _ => Err(Failure::options("the SASL mechanism must be plain, scram_sha_256 or scram_sha_512")),
        }
    }

    fn property(self) -> &'static str {
        match self {
            Mechanism::Plain => "PLAIN",
            Mechanism::ScramSha256 => "SCRAM-SHA-256",
            Mechanism::ScramSha512 => "SCRAM-SHA-512",
        }
    }
}

/// SASL credentials. They are only ever sent inside TLS.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Sasl {
    pub mechanism: Mechanism,
    pub username: String,
    pub password: Secret,
}

/// Where the cluster is and how to talk to it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Client {
    /// Comma-separated `host:port` list of bootstrap brokers.
    pub bootstrap: String,
    /// The client id brokers see in their logs and quotas.
    pub client_id: String,
    pub tls: Option<Tls>,
    pub sasl: Option<Sasl>,
    /// How long one request to a broker may take.
    pub request_timeout: Duration,
}

impl Client {
    pub fn new(bootstrap: impl Into<String>) -> Client {
        Client {
            bootstrap: bootstrap.into(),
            client_id: "okkama-kafka".into(),
            tls: None,
            sasl: None,
            request_timeout: Duration::from_secs(30),
        }
    }

    fn apply(&self, config: &mut ClientConfig) -> Result<(), Failure> {
        let servers = self.bootstrap.trim();
        if servers.is_empty() {
            return Err(Failure::options("at least one bootstrap broker is required"));
        }
        for server in servers.split(',') {
            let server = server.trim();
            let port = server.rsplit_once(':').map(|(_, port)| port);
            if server.is_empty() || !port.is_some_and(|port| port.parse::<u16>().is_ok_and(|port| port > 0)) {
                return Err(Failure::options(format!("bootstrap broker {server:?} is not host:port")));
            }
        }
        if self.client_id.is_empty() {
            return Err(Failure::options("the client id must be nonempty"));
        }
        if self.sasl.is_some() && self.tls.is_none() {
            return Err(Failure::options("SASL credentials are only sent over TLS"));
        }
        config.set("bootstrap.servers", servers);
        config.set("client.id", &self.client_id);
        config.set("request.timeout.ms", millis(self.request_timeout, "request_timeout", 1, 900_000)?.to_string());
        let protocol = match (&self.tls, &self.sasl) {
            (None, None) => "plaintext",
            (Some(_), None) => "ssl",
            (Some(_), Some(_)) => "sasl_ssl",
            (None, Some(_)) => unreachable!("refused above"),
        };
        config.set("security.protocol", protocol);
        if let Some(tls) = &self.tls {
            config.set("enable.ssl.certificate.verification", "true");
            config.set("ssl.endpoint.identification.algorithm", "https");
            match &tls.ca_file {
                Some(path) => config.set("ssl.ca.location", path_text(path)?),
                None => config.set("ssl.ca.location", "probe"),
            };
            if let Some((certificate, key)) = &tls.client {
                config.set("ssl.certificate.location", path_text(certificate)?);
                config.set("ssl.key.location", path_text(key)?);
            }
        }
        if let Some(sasl) = &self.sasl {
            if sasl.username.is_empty() {
                return Err(Failure::options("the SASL user name must be nonempty"));
            }
            config.set("sasl.mechanism", sasl.mechanism.property());
            config.set("sasl.username", &sasl.username);
            config.set("sasl.password", sasl.password.expose());
        }
        Ok(())
    }
}

fn path_text(path: &std::path::Path) -> Result<&str, Failure> {
    path.to_str().filter(|text| !text.is_empty()).ok_or_else(|| Failure::options("file paths must be nonempty UTF-8"))
}

fn millis(value: Duration, name: &str, low: u128, high: u128) -> Result<u128, Failure> {
    let ms = value.as_millis();
    if ms < low || ms > high {
        return Err(Failure::options(format!("{name} must be {low}..{high} ms")));
    }
    Ok(ms)
}

/// How many acknowledgements a write waits for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Acks {
    /// None: the record counts as sent when it leaves the client.
    None,
    /// The partition leader wrote it.
    Leader,
    /// All in-sync replicas wrote it.
    All,
}

impl Acks {
    pub fn parse(text: &str) -> Result<Acks, Failure> {
        match text {
            "none" => Ok(Acks::None),
            "leader" => Ok(Acks::Leader),
            "all" => Ok(Acks::All),
            _ => Err(Failure::options("acks must be none, leader or all")),
        }
    }
}

/// Batch compression.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Compression {
    None,
    Gzip,
    Snappy,
    Lz4,
    Zstd,
}

impl Compression {
    pub fn parse(text: &str) -> Result<Compression, Failure> {
        match text {
            "none" => Ok(Compression::None),
            "gzip" => Ok(Compression::Gzip),
            "snappy" => Ok(Compression::Snappy),
            "lz4" => Ok(Compression::Lz4),
            "zstd" => Ok(Compression::Zstd),
            _ => Err(Failure::options("compression must be none, gzip, snappy, lz4 or zstd")),
        }
    }

    fn property(self) -> &'static str {
        match self {
            Compression::None => "none",
            Compression::Gzip => "gzip",
            Compression::Snappy => "snappy",
            Compression::Lz4 => "lz4",
            Compression::Zstd => "zstd",
        }
    }
}

/// Producer settings.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProducerOptions {
    pub acks: Acks,
    /// librdkafka's idempotent producer: retries inside the client never
    /// duplicate or reorder a partition's records. Needs `Acks::All`.
    pub idempotent: bool,
    /// How long records wait to form a batch.
    pub linger: Duration,
    /// How long a record may take from `send` to its delivery report,
    /// retries included (`delivery.timeout.ms`). After it, the record fails.
    pub delivery_timeout: Duration,
    /// Records the local queue holds before `send` waits for room.
    pub queue_records: u32,
    /// The largest record batch request, in bytes (`message.max.bytes`).
    pub max_request_bytes: u32,
    pub compression: Compression,
}

impl Default for ProducerOptions {
    fn default() -> ProducerOptions {
        ProducerOptions {
            acks: Acks::All,
            idempotent: true,
            linger: Duration::from_millis(5),
            delivery_timeout: Duration::from_secs(30),
            queue_records: 10_000,
            max_request_bytes: 1_000_000,
            compression: Compression::None,
        }
    }
}

impl ProducerOptions {
    pub fn config(&self, client: &Client) -> Result<ClientConfig, Failure> {
        if self.idempotent && self.acks != Acks::All {
            return Err(Failure::options("an idempotent producer needs acks all"));
        }
        let mut config = ClientConfig::new();
        client.apply(&mut config)?;
        let acks = match self.acks {
            Acks::None => "0",
            Acks::Leader => "1",
            Acks::All => "all",
        };
        config.set("acks", acks);
        config.set("enable.idempotence", if self.idempotent { "true" } else { "false" });
        if self.linger >= self.delivery_timeout {
            return Err(Failure::options("linger must be shorter than delivery_timeout"));
        }
        config.set("linger.ms", millis(self.linger, "linger", 0, 900_000)?.to_string());
        config.set("delivery.timeout.ms", millis(self.delivery_timeout, "delivery_timeout", 1, 900_000)?.to_string());
        if !(1..=10_000_000).contains(&self.queue_records) {
            return Err(Failure::options("queue_records must be 1..10000000"));
        }
        config.set("queue.buffering.max.messages", self.queue_records.to_string());
        if !(1000..=1_000_000_000).contains(&self.max_request_bytes) {
            return Err(Failure::options("max_request_bytes must be 1000..1000000000"));
        }
        config.set("message.max.bytes", self.max_request_bytes.to_string());
        config.set("compression.codec", self.compression.property());
        // The Java client's key hash, so both clients put a key in the same partition.
        config.set("partitioner", "murmur2_random");
        Ok(config)
    }
}

/// Where a group without a committed offset starts reading.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Start {
    Earliest,
    Latest,
}

impl Start {
    pub fn parse(text: &str) -> Result<Start, Failure> {
        match text {
            "earliest" => Ok(Start::Earliest),
            "latest" => Ok(Start::Latest),
            _ => Err(Failure::options("start must be earliest or latest")),
        }
    }
}

/// How a group spreads partitions over its members.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Assignor {
    /// Eager: every rebalance revokes all partitions first (range, then round robin).
    Eager,
    /// Cooperative sticky: a rebalance moves only the partitions that change owner.
    Cooperative,
}

impl Assignor {
    pub fn parse(text: &str) -> Result<Assignor, Failure> {
        match text {
            "eager" => Ok(Assignor::Eager),
            "cooperative" => Ok(Assignor::Cooperative),
            _ => Err(Failure::options("assignor must be eager or cooperative")),
        }
    }
}

/// Consumer settings.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConsumerOptions {
    pub group: String,
    pub start: Start,
    pub assignor: Assignor,
    /// A member that sends no heartbeat for this long leaves the group.
    pub session_timeout: Duration,
    /// A member that does not ask for records for this long leaves the group.
    pub max_poll_interval: Duration,
    /// Read only committed records of transactional producers.
    pub read_committed: bool,
}

impl ConsumerOptions {
    pub fn new(group: impl Into<String>) -> ConsumerOptions {
        ConsumerOptions {
            group: group.into(),
            start: Start::Earliest,
            assignor: Assignor::Eager,
            session_timeout: Duration::from_secs(45),
            max_poll_interval: Duration::from_secs(300),
            read_committed: true,
        }
    }

    pub fn config(&self, client: &Client) -> Result<ClientConfig, Failure> {
        if self.group.is_empty() {
            return Err(Failure::options("the consumer group must be nonempty"));
        }
        let mut config = ClientConfig::new();
        client.apply(&mut config)?;
        config.set("group.id", &self.group);
        // At-least-once: offsets move only when the program commits them.
        config.set("enable.auto.commit", "false");
        config.set("enable.auto.offset.store", "false");
        config.set("enable.partition.eof", "false");
        config.set(
            "auto.offset.reset",
            match self.start {
                Start::Earliest => "earliest",
                Start::Latest => "latest",
            },
        );
        config.set(
            "partition.assignment.strategy",
            match self.assignor {
                Assignor::Eager => "range,roundrobin",
                Assignor::Cooperative => "cooperative-sticky",
            },
        );
        let session = millis(self.session_timeout, "session_timeout", 1000, 3_600_000)?;
        config.set("session.timeout.ms", session.to_string());
        config.set("heartbeat.interval.ms", (session / 3).max(100).min(3000).to_string());
        config.set(
            "max.poll.interval.ms",
            millis(self.max_poll_interval, "max_poll_interval", 1000, 86_400_000)?.to_string(),
        );
        config.set("isolation.level", if self.read_committed { "read_committed" } else { "read_uncommitted" });
        Ok(config)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn secure() -> Client {
        let mut client = Client::new("broker-1:9093,broker-2:9093");
        client.tls = Some(Tls { ca_file: Some("/etc/ca.pem".into()), client: None });
        client.sasl = Some(Sasl {
            mechanism: Mechanism::ScramSha512,
            username: "app".into(),
            password: Secret::new("s3cr3t-value"),
        });
        client
    }

    #[test]
    fn secrets_never_print() {
        let client = secure();
        assert!(!format!("{client:?}").contains("s3cr3t"));
    }

    #[test]
    fn tls_always_verifies() {
        let config = ProducerOptions::default().config(&secure()).unwrap();
        assert_eq!(config.get("security.protocol"), Some("sasl_ssl"));
        assert_eq!(config.get("enable.ssl.certificate.verification"), Some("true"));
        assert_eq!(config.get("ssl.endpoint.identification.algorithm"), Some("https"));
        assert_eq!(config.get("sasl.mechanism"), Some("SCRAM-SHA-512"));
        assert_eq!(config.get("ssl.ca.location"), Some("/etc/ca.pem"));
    }

    #[test]
    fn sasl_needs_tls() {
        let mut client = secure();
        client.tls = None;
        let failure = ProducerOptions::default().config(&client).unwrap_err();
        assert!(failure.message.contains("only sent over TLS"));
    }

    #[test]
    fn idempotence_needs_acks_all() {
        let options = ProducerOptions { acks: Acks::Leader, ..ProducerOptions::default() };
        assert!(options.config(&Client::new("localhost:9092")).is_err());
        let options = ProducerOptions { acks: Acks::Leader, idempotent: false, ..ProducerOptions::default() };
        let config = options.config(&Client::new("localhost:9092")).unwrap();
        assert_eq!(config.get("acks"), Some("1"));
        assert_eq!(config.get("enable.idempotence"), Some("false"));
    }

    #[test]
    fn bootstrap_is_validated() {
        for bad in ["", "localhost", "localhost:0", "a:9092,,b:9092", "host:port"] {
            assert!(ProducerOptions::default().config(&Client::new(bad)).is_err(), "{bad:?}");
        }
        assert!(ProducerOptions::default().config(&Client::new("[::1]:9092")).is_ok());
    }

    #[test]
    fn consumers_never_auto_commit() {
        let config = ConsumerOptions::new("billing").config(&Client::new("localhost:9092")).unwrap();
        assert_eq!(config.get("enable.auto.commit"), Some("false"));
        assert_eq!(config.get("enable.auto.offset.store"), Some("false"));
        assert_eq!(config.get("auto.offset.reset"), Some("earliest"));
        assert_eq!(config.get("partition.assignment.strategy"), Some("range,roundrobin"));
        assert!(ConsumerOptions::new("").config(&Client::new("localhost:9092")).is_err());
    }

    #[test]
    fn names_parse() {
        assert_eq!(Acks::parse("all").unwrap(), Acks::All);
        assert!(Acks::parse("ALL").is_err());
        assert_eq!(Mechanism::parse("scram_sha_256").unwrap(), Mechanism::ScramSha256);
        assert!(Mechanism::parse("gssapi").is_err());
        assert_eq!(Compression::parse("zstd").unwrap(), Compression::Zstd);
        assert_eq!(Start::parse("latest").unwrap(), Start::Latest);
        assert_eq!(Assignor::parse("cooperative").unwrap(), Assignor::Cooperative);
    }
}
