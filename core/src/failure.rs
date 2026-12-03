//! Typed failures. Every failure has a [`Kind`] the caller can act on, the
//! librdkafka error name it came from (`code`), and a message. Messages come
//! from librdkafka's error texts and this crate's own sentences; neither ever
//! holds a password, a key, a payload or a header value.

use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use std::fmt;

/// What went wrong, as the caller needs to know it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    /// The settings are invalid; nothing was attempted.
    InvalidOptions,
    /// The operation did not finish within its time limit.
    Timeout,
    /// The caller asked to stop waiting.
    Cancelled,
    /// The producer or consumer was closed.
    Closed,
    /// No broker could be reached (DNS, TCP, broker going away).
    Unreachable,
    /// The TLS handshake failed: certificate verification, host name, protocol.
    Tls,
    /// SASL authentication failed or the mechanism is not enabled.
    Authentication,
    /// The principal may not use the topic, the group or the cluster.
    Authorization,
    /// The topic or partition does not exist.
    UnknownTopic,
    /// The message is larger than the producer or broker allows.
    TooLarge,
    /// The group rebalanced: the partition is no longer this member's.
    Rebalanced,
    /// The partition is not assigned to this consumer.
    NotAssigned,
    /// The client hit an unrecoverable error (for example a fenced idempotent
    /// producer) and must be recreated.
    Fatal,
    /// Any other error reported by the broker or the client.
    Broker,
}

impl Kind {
    /// The name used across the native boundary and in the Okkama module.
    pub fn name(self) -> &'static str {
        match self {
            Kind::InvalidOptions => "invalid_options",
            Kind::Timeout => "timeout",
            Kind::Cancelled => "cancelled",
            Kind::Closed => "closed",
            Kind::Unreachable => "unreachable",
            Kind::Tls => "tls",
            Kind::Authentication => "authentication",
            Kind::Authorization => "authorization",
            Kind::UnknownTopic => "unknown_topic",
            Kind::TooLarge => "too_large",
            Kind::Rebalanced => "rebalanced",
            Kind::NotAssigned => "not_assigned",
            Kind::Fatal => "fatal",
            Kind::Broker => "broker",
        }
    }
}

/// Whether a record that failed to send may still be in the topic.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Persistence {
    /// The record was certainly not written (it never left the client, or the
    /// broker refused it).
    NotWritten,
    /// The record may have been written: the request was sent and no answer
    /// came back, or the caller stopped waiting. Sending it again can
    /// duplicate it.
    MaybeWritten,
}

impl Persistence {
    /// The name used across the native boundary.
    pub fn name(self) -> &'static str {
        match self {
            Persistence::NotWritten => "not_written",
            Persistence::MaybeWritten => "maybe_written",
        }
    }
}

/// A failed operation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Failure {
    pub kind: Kind,
    /// The librdkafka error name (`MessageTimedOut`, `SaslAuthenticationFailed`, ...),
    /// or this crate's own (`Options`, `Cancelled`, `Closed`, `Deadline`).
    pub code: String,
    pub message: String,
    /// For sends only: whether the record may be in the topic anyway.
    pub persistence: Option<Persistence>,
}

impl Failure {
    pub fn new(kind: Kind, code: impl Into<String>, message: impl Into<String>) -> Failure {
        Failure { kind, code: code.into(), message: message.into(), persistence: None }
    }

    pub fn options(message: impl Into<String>) -> Failure {
        Failure::new(Kind::InvalidOptions, "Options", message)
    }

    pub fn cancelled(what: &str) -> Failure {
        Failure::new(Kind::Cancelled, "Cancelled", format!("{what}: the caller stopped waiting"))
    }

    pub fn deadline(what: &str) -> Failure {
        Failure::new(Kind::Timeout, "Deadline", format!("{what}: no result within the time limit"))
    }

    pub fn closed(what: &str) -> Failure {
        Failure::new(Kind::Closed, "Closed", format!("{what}: the client is closed"))
    }

    pub fn with_persistence(mut self, persistence: Persistence) -> Failure {
        self.persistence = Some(persistence);
        self
    }

    /// A failure from an rdkafka error, in the context `what` ("send", "commit", ...).
    pub fn from_kafka(what: &str, error: &KafkaError) -> Failure {
        match error {
            KafkaError::ClientConfig(_, description, key, _) => {
                // The value is never repeated: it may be a password.
                Failure::options(format!("{what}: setting {key} refused: {description}"))
            }
            KafkaError::ClientCreation(text) => Failure::options(format!("{what}: {text}")),
            KafkaError::Subscription(text) => {
                Failure::new(Kind::InvalidOptions, "Subscription", format!("{what}: {text}"))
            }
            KafkaError::Seek(text) => Failure::new(Kind::NotAssigned, "Seek", format!("{what}: {text}")),
            KafkaError::Nul(_) => Failure::options(format!("{what}: a text holds a NUL character")),
            other => match other.rdkafka_error_code() {
                Some(code) => Failure::from_code(what, code),
                None => Failure::new(Kind::Broker, "Unknown", format!("{what}: {other}")),
            },
        }
    }

    /// A failure from a librdkafka error code.
    pub fn from_code(what: &str, code: RDKafkaErrorCode) -> Failure {
        Failure::new(kind_of(code), format!("{code:?}"), format!("{what}: {code}"))
    }
}

impl fmt::Display for Failure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} ({}): {}", self.kind.name(), self.code, self.message)
    }
}

impl std::error::Error for Failure {}

/// The kind of a librdkafka error code.
pub fn kind_of(code: RDKafkaErrorCode) -> Kind {
    use RDKafkaErrorCode as C;
    match code {
        C::MessageTimedOut | C::OperationTimedOut | C::RequestTimedOut | C::TimedOutQueue => Kind::Timeout,
        C::BrokerTransportFailure
        | C::Resolve
        | C::AllBrokersDown
        | C::BrokerDestroy
        | C::BrokerNotAvailable
        | C::NetworkException
        | C::LeaderNotAvailable
        | C::CoordinatorNotAvailable => Kind::Unreachable,
        C::SSL => Kind::Tls,
        C::Authentication
        | C::SaslAuthenticationFailed
        | C::UnsupportedSASLMechanism
        | C::IllegalSASLState
        | C::UnacceptableCredential => Kind::Authentication,
        C::TopicAuthorizationFailed
        | C::GroupAuthorizationFailed
        | C::ClusterAuthorizationFailed
        | C::TransactionalIdAuthorizationFailed => Kind::Authorization,
        C::UnknownTopicOrPartition | C::UnknownTopic | C::UnknownPartition | C::InvalidTopic => Kind::UnknownTopic,
        C::MessageSizeTooLarge | C::InvalidMessageSize | C::MessageBatchTooLarge => Kind::TooLarge,
        C::RebalanceInProgress
        | C::IllegalGeneration
        | C::UnknownMemberId
        | C::FencedMemberEpoch
        | C::StaleMemberEpoch
        | C::AssignmentLost => Kind::Rebalanced,
        C::Fatal | C::Fenced | C::ProducerFenced | C::InvalidProducerEpoch | C::OutOfOrderSequenceNumber => Kind::Fatal,
        C::InvalidArgument | C::InvalidConfig | C::UnknownProtocol => Kind::InvalidOptions,
        C::State => Kind::NotAssigned,
        C::Interrupted => Kind::Cancelled,
        _ => Kind::Broker,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rdkafka::types::RDKafkaConfRes;

    #[test]
    fn codes_map_to_kinds() {
        assert_eq!(kind_of(RDKafkaErrorCode::MessageTimedOut), Kind::Timeout);
        assert_eq!(kind_of(RDKafkaErrorCode::AllBrokersDown), Kind::Unreachable);
        assert_eq!(kind_of(RDKafkaErrorCode::SSL), Kind::Tls);
        assert_eq!(kind_of(RDKafkaErrorCode::SaslAuthenticationFailed), Kind::Authentication);
        assert_eq!(kind_of(RDKafkaErrorCode::TopicAuthorizationFailed), Kind::Authorization);
        assert_eq!(kind_of(RDKafkaErrorCode::UnknownTopicOrPartition), Kind::UnknownTopic);
        assert_eq!(kind_of(RDKafkaErrorCode::MessageSizeTooLarge), Kind::TooLarge);
        assert_eq!(kind_of(RDKafkaErrorCode::IllegalGeneration), Kind::Rebalanced);
        assert_eq!(kind_of(RDKafkaErrorCode::ProducerFenced), Kind::Fatal);
        assert_eq!(kind_of(RDKafkaErrorCode::NotEnoughReplicas), Kind::Broker);
    }

    #[test]
    fn a_refused_setting_never_repeats_its_value() {
        let error = KafkaError::ClientConfig(
            RDKafkaConfRes::RD_KAFKA_CONF_INVALID,
            "Invalid value".into(),
            "sasl.password".into(),
            "hunter2-secret".into(),
        );
        let failure = Failure::from_kafka("connect", &error);
        assert_eq!(failure.kind, Kind::InvalidOptions);
        assert!(failure.message.contains("sasl.password"));
        assert!(!failure.message.contains("hunter2"), "{failure}");
        assert!(!format!("{failure:?}").contains("hunter2"));
    }

    #[test]
    fn code_names_are_stable() {
        let failure = Failure::from_code("send", RDKafkaErrorCode::MessageTimedOut);
        assert_eq!(failure.code, "MessageTimedOut");
        assert_eq!(failure.kind.name(), "timeout");
        assert_eq!(
            Failure::deadline("x").with_persistence(Persistence::MaybeWritten).persistence.unwrap().name(),
            "maybe_written"
        );
    }
}
