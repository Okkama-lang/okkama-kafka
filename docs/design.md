# Design

## Choosing the client

Kafka's wire protocol (record batches, idempotent sequence numbers, the group membership
protocol with its rebalances) is not something to write again in Okkama or in a thin adapter.
The package wraps an existing Rust client. Candidates, compared on 2026-12-04 with `cargo info`
and `cargo tree -e normal` (distinct crates in the normal dependency graph, TLS enabled):

| | rdkafka 0.40.0 (librdkafka 2.16.0) | rskafka 0.6.0 | kafka (kafka-rust) 0.10.0 |
|---|---|---|---|
| Implementation | Rust wrapper over the C library librdkafka (Confluent) | pure Rust, Tokio | pure Rust, blocking |
| Producer acks | 0, 1, all | per request | 0, 1, all |
| Idempotent producer | yes (`enable.idempotence`), also transactions | no | no |
| Delivery report per record | yes, with persistence status (not / possibly / persisted) | per batch request | per request |
| Consumer groups, rebalances | yes: eager and cooperative assignors, rebalance callbacks; KIP-848 too | **no** (README: "No support for offset tracking, consumer groups") | offsets can be committed for a group, but no group membership or rebalancing |
| Explicit offset commit | yes (sync and async, per partition) | no | yes |
| TLS | OpenSSL: CA file, client certificates, host name verification | rustls | OpenSSL |
| SASL PLAIN / SCRAM | yes (built in, SCRAM needs OpenSSL) | PLAIN, SCRAM, OAUTHBEARER | no |
| License | MIT (librdkafka: BSD-2-Clause) | MIT OR Apache-2.0 | MIT |
| Crates | 37 (most of the weight is C) | 91 | 40 |
| Build | compiles librdkafka from bundled sources; needs a C compiler, make and perl (OpenSSL) | Rust only | Rust plus system OpenSSL |

Only **rdkafka** meets the brief: consumer groups with rebalances, explicit commits, an
idempotent producer, SASL SCRAM and TLS. librdkafka is the reference non-Java client, used by
the Confluent clients for Python, Go, .NET and C/C++, so its delivery semantics are well known.

The cost is the C dependency. `rdkafka-sys` builds librdkafka 2.16.0 from the sources in the
crate with its own configure script (no CMake), and the `ssl-vendored` feature builds OpenSSL
from source; both are linked statically. A clean release build of the native library takes
about 45 s of wall time on a 12-core Apple M-series machine (176 s CPU) and needs `cc`, `make`
and `perl`. The library is about 9.5 MB on macOS arm64 and links only the system's libz,
libiconv and libSystem; it exports one symbol, `okkama_extension`, so the static OpenSSL cannot
clash with anything else in the process. Features used: `libz` (gzip, system zlib),
`ssl-vendored`, `zstd`; lz4 and snappy are built into librdkafka. Not enabled: GSSAPI
(Kerberos, needs Cyrus SASL), OAUTHBEARER/OIDC (needs curl).

## Layers

```
src/kafka.ok        Okkama: cluster, options, records, producer, consumer, typed errors (module kafka)
src/native.ok       Okkama: native declarations (module kafka/native)
native/src/lib.rs   SDK glue: settings maps in, states and flat values out
core/               rdkafka adapter: Producer, Consumer, Failure, Limit; no SDK dependency
```

`core` builds and tests on its own: unit tests against librdkafka's in-process mock cluster
and live tests against a real broker. That is also all hosted CI can build while the SDK is
unpublished (Okkama-lang/okkama#1238).

## Waiting and cancellation

Every call that waits is a `#[native(blocking)]` function with a trailing `cancel: &Cancel`
(SDK revision with Okkama-lang/okkama#1257). In `core` each waits in slices of at most 10 ms
and checks between slices whether the caller gave up (`Limit`: a deadline and a stop
predicate). An Okkama `Within`, `Before` or task cancellation therefore releases the caller
within about one slice. The host then discards the call's result.

What cancellation means, per operation:

| Operation | Local effect | Broker side |
|---|---|---|
| send | the caller stops waiting | the record stays in librdkafka's queue and may still be written until `delivery_timeout`; reported as `maybe_written` |
| receive (`next`, `receive`) | the caller stops waiting | nothing; a record fetched by the cancelled call is handed out again by the next call (`seen` sequence numbers) |
| commit | the caller stops waiting | the commit request may still complete; the committed offset is unknown until `committed` |
| seek, committed | the caller stops waiting | none that matters |
| close | the caller stops waiting | leaving the group continues on a helper thread |

Helper threads that outlive a call (commit, seek, committed, close) never read the
cancellation flag, as docs/extensions.md requires; they hold their own reference to the client.

## Delivery semantics

Producer:

- Default `acks` is `idempotent`: `acks=all` plus librdkafka's idempotent producer. librdkafka
  retries inside the client without duplicating or reordering a partition's records, for the
  life of the producer.
- This package never sends a record again. After a failure the caller learns whether the
  record may be in the topic: librdkafka's message status gives `not_written` (never sent, or
  refused) or `maybe_written`. Re-sending a `maybe_written` record is the program's decision and
  can duplicate it; there are no transactions and no exactly-once.
- The local queue is bounded (`queue_records`, 10000). When it is full, `send` waits for room
  within its time limit (back-pressure) instead of failing.
- A TLS or authentication failure purges the queued records, so their outcome is a definite
  `not_written`; records already sent to a broker stay undecided.
- `close` flushes for up to 10 s, then purges; purged records fail with `closed`.

Consumer:

- `enable.auto.commit` and `enable.auto.offset.store` are off. Offsets move only through
  `commit`, which stores offset + 1 per partition and waits for the coordinator.
- At-least-once: after a restart or a rebalance, every record after the last commit is read
  again. Committing before processing gives at-most-once.
- A commit for a partition this member does not own (revoked in a rebalance) is refused
  locally with `rebalanced`. In the classic group protocol the broker checks the member and
  generation of a commit but not which partitions it owns, so such a commit could overwrite the
  new owner's progress.
- Rebalance callbacks run inside `next`/`receive`. Revoked partitions stop counting as owned
  before the new assignment is applied. `max_poll_interval` (5 min) applies: a member that does
  not read for that long leaves the group.
- `close` leaves the group (LeaveGroup), so the next member takes over at once; dropping a
  consumer without `close` does the same on a helper thread.

## Errors

`core::Failure` has a kind (mapped from librdkafka's error codes), the code's name and a
message. Messages come from librdkafka's error strings and this package's sentences; they
never contain configuration values, payloads, keys or header values. A refused setting names
the property, never its value. Across the ABI a failure is `NativeFailure` with the kind as
`code()` and `persistence|code|text` as `message()`; `src/kafka.ok` turns it into `KafkaError`
or `KafkaUndelivered`.

Errors of the client as a whole (librdkafka's error callback) are recorded: TLS,
authentication and fatal errors end waiting calls at once instead of at their deadline, and a
deadline failure names the last client error. librdkafka's logging is discarded.
