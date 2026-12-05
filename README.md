# okkama-kafka

An Apache Kafka client for [Okkama](https://github.com/Okkama-lang/okkama). It is a Blade
package: the Okkama module `kafka` in `src/` and a native extension (C ABI 1, built with the
Okkama Rust SDK) that wraps [librdkafka](https://github.com/confluentinc/librdkafka) through the
Rust crate [rdkafka](https://crates.io/crates/rdkafka).

It has keyed producing with per-record delivery outcomes, consumer groups with explicit offset
commits and rebalances, seeking, TLS with certificate verification and SASL PLAIN/SCRAM.

Status: 0.1.0, work in progress on branch `work/kafka-package`. CI:
[Actions](https://github.com/Okkama-lang/okkama-kafka/actions/workflows/ci.yml). Building the
native library needs the unpublished Okkama Rust SDK, so CI cannot build or run it yet; see
[What CI can and cannot check](#what-ci-can-and-cannot-check).

## Requirements and compatibility

| Component | Version | Notes |
|---|---|---|
| Okkama / Blade | 0.7.2 (release archives) | Native extensions need ABI 1, which loads on Unix only. Verified on macOS arm64; see [Platforms](#platforms). |
| Native ABI | 1 (`OKKAMA_EXT_ABI`) | Matched exactly by the host. |
| Okkama Rust SDK | `okkama-ext` 0.1.0 at revision d79ec7cc4 or later (Okkama-lang/okkama#1238, #1257) | **Not published** (not on crates.io, not in a public repository). Needs `#[native(blocking)]` with `cancel: &Cancel` (#1257). |
| Rust | 1.97 or newer, edition 2024 | Blade runs `cargo build --release --locked`. |
| C toolchain | `cc`, `make`, `perl` | librdkafka 2.16.0 and OpenSSL are compiled from source and linked statically (about 45 s on a 12-core Apple M-series machine). |
| Client | rdkafka 0.40.0, librdkafka 2.16.0, OpenSSL 3 (vendored) | gzip, snappy, lz4 and zstd compression. |
| Broker | Apache Kafka 4.4.0 (KRaft), tested; Redpanda 26.3.1, plaintext tests | Other brokers librdkafka 2.16 supports should work but are not tested. |

## Installation

The SDK is not on crates.io yet. The package's `native/Cargo.toml` asks for it as it will be
published (`okkama-ext = "0.1.0"`) and ships no SDK code. Until it is published, the
*application* tells Cargo where an SDK copy is. From a clean checkout:

1. Install Okkama 0.7.2 from the [release page](https://github.com/Okkama-lang/okkama/releases/tag/v0.7.2):
   check the `.sha256`, run `./install.sh --prefix DIR`, put `DIR/bin` on `PATH`
   (`scripts/install-okkama.sh DIR` does all three).
2. Get an SDK copy: the crates `okkama-ext`, `okkama-ext-macros` and `okkama-ext-abi` of
   Okkama's `okkama-rs/crates` at `31325422a` (the SDK under MIT OR Apache-2.0, #1238, with
   #1257; Okkama PR #1342) or later, for example
   `git archive 31325422a okkama-rs/crates/okkama-ext okkama-rs/crates/okkama-ext-macros okkama-rs/crates/okkama-ext-abi`.
   From that revision on their `Cargo.toml` files state `edition`, `rust-version` and
   `license = "MIT OR Apache-2.0"` themselves, so a standalone copy builds as it is (older
   revisions inherit them from the Okkama workspace and are GPL-3.0-only). To build from the
   `.crate` files a release would publish instead, run `python3 tools/sdk/check.py OUT --commit
   31325422a` in that Okkama checkout, check the sha256 of `OUT/pkg/crates/*.crate`
   (`okkama-ext-abi-0.1.0.crate` `c533945a0625fbe190828c546fcd93926c19a720cbaece9ae8633aafdd38da04`,
   `okkama-ext-macros-0.1.0.crate` `b1371e19eeb31fb8c5aaf4041851a30177547e755dd6796b9afdad059e141f2b`,
   `okkama-ext-0.1.0.crate` `033bca715b17d61834896c485557afe2df77c81c0700fd43a541d7c9f2c2c4ff`),
   unpack the three and patch all three in step 3, not only `okkama-ext`.
3. In your project, depend on this package with a pinned version, allow its native code and
   point Cargo at the SDK:

   ```toml
   # blade.toml
   [dependencies]
   kafka = { path = "../okkama-kafka", version = "0.1.0" }   # or a git URL once tagged

   [native]
   allow = ["kafka"]
   ```

   ```toml
   # .cargo/config.toml in the project root (keep it out of version control)
   [patch.crates-io]
   okkama-ext = { path = "/ABSOLUTE/PATH/TO/SDK/okkama-ext" }
   ```

4. `blade sync` copies the package into `pkg/kafka` and records it in `blade.lock`; it runs no
   Cargo. `blade build` builds the native library with `cargo build --release --locked` into
   `target/native/kafka`, and `blade run` loads it. Import the module as
   `import "pkg/kafka/src/kafka" take ...;`.

`scripts/consumer-smoke.sh` does exactly this in a temporary directory from `git archive HEAD`.

## Quickstart

A broker for trying it: `scripts/kafka-up.sh` starts Apache Kafka 4.4.0 in Docker (KRaft,
single node) on `localhost:39092`, with TLS and SASL on `localhost:39093`, and creates the
topics used here. `scripts/kafka-down.sh --remove` removes it.

<!-- example: quickstart -->
```okkama
module app;

import "pkg/kafka/src/kafka" take KafkaCluster, KafkaRecord;
import "os/environment" take Environment;
import "io/stdout" take Stdout;

async main() is int {
    let cluster = KafkaCluster(Environment().maybe("KAFKA_BOOTSTRAP").text() else "localhost:9092");
    let out = Stdout();

    // Records with one key go to one partition, in order. send answers once
    // all in-sync replicas acknowledged the record.
    let producer = await cluster.producer();
    let delivery = await producer.send(
        KafkaRecord(topic: "quickstart", payload: "paid").keyed("order-7").headed("source", "checkout")
    );
    out.writeln("sent to partition ", delivery.partition());

    // A group member reads from its group's last commit; nothing is committed
    // until the program says so.
    let consumer = await cluster.consumer(group: "quickstart-readers", topics: ["quickstart"]);
    let message = await consumer.next() else panic "the consumer was closed";
    out.writeln("received ", message.key_text(), ": ", message.text());
    await consumer.commit(message);

    await consumer.close();
    await producer.close();
    0;
}
```

With the test broker, `KAFKA_BOOTSTRAP=localhost:39092 blade run` prints (the partition depends
only on the key and the topic's partition count, 3 here):

```text
sent to partition 1
received order-7: paid
```

CI runs this example through `blade sync/build/run` in a fresh project and compares the output
with `tests/readme/quickstart.out`.

### TLS and SASL

<!-- example: secure -->
```okkama
module app;

import "pkg/kafka/src/kafka" take KafkaCluster, KafkaRecord, KafkaTls, KafkaSasl, KafkaMechanism,
    KafkaUndelivered;
import "crypto/secret" take SecretBytes;
import "os/environment" take Environment;
import "io/stdout" take Stdout;

async main() is int {
    let env = Environment();
    // The broker's chain is verified against KAFKA_CA and its name against the
    // host; SCRAM credentials only ever go inside TLS.
    let cluster = KafkaCluster(
        env.text("KAFKA_SECURE_BOOTSTRAP"),
        KafkaTls(env.text("KAFKA_CA")),
        KafkaSasl(
            mechanism: KafkaMechanism.scram_sha_512,
            user: env.text("KAFKA_USER"),
            password: SecretBytes(env.text("KAFKA_PASSWORD"))
        )
    );
    let producer = await cluster.producer();
    let outcome = try {
        await producer.send(KafkaRecord(topic: "secure.events", payload: "signed in"));
        "delivered";
    }
    catch KafkaUndelivered.not_written(cause) {
        "not written: " + cause.text();
    }
    catch KafkaUndelivered.maybe_written(cause) {
        "maybe written: " + cause.text();
    };
    Stdout().writeln(outcome);
    await producer.close();
    0;
}
```

With the test broker (`KAFKA_SECURE_BOOTSTRAP=localhost:39093 KAFKA_CA=.test/certs/ca.pem
KAFKA_USER=okkama KAFKA_PASSWORD=okkama-test-only`) it prints `delivered`.

## The API in brief

| Object | Does |
|---|---|
| `KafkaCluster(bootstrap)`, `(bootstrap, KafkaTls)`, `(bootstrap, KafkaTls, KafkaSasl)` | where the brokers are and how to reach them; `identified(client_id)`, `limited(request_timeout)`; `producer(...)`, `consumer(...)` |
| `KafkaProducerOptions(acks:, linger:, delivery_timeout:, queue_records:, max_request_bytes:, compression:)` | producer settings, all with defaults |
| `KafkaRecord(topic:, payload:)` | a record; `keyed`, `placed(partition)`, `headed(name, value)`, `flagged(name)`, `stamped(millis)` |
| `KafkaProducer` | `send(record)` (a `KafkaDelivery`, or throws `KafkaUndelivered`), `send_all(records)` (one `KafkaOutcome` each), `flush()`, `close()` |
| `KafkaConsumerOptions(group:, start:, assignor:, session_timeout:, max_poll_interval:, isolation:)` | consumer settings |
| `KafkaConsumer` | `next()` (also for `for await`), `receive(wait)`, `commit(message)`, `commit(messages)`, `committed(topic, partition)`, `seek(topic, partition, KafkaPosition)`, `assignment()`, `rebalances()`, `close()` |
| `KafkaMessage` | `topic()`, `partition()`, `offset()`, `key()`, `key_text()`, `payload()`, `text()`, `header(name)`, `header_names()`, `timestamp()` |
| `KafkaError`, `KafkaUndelivered` | typed failures (below) |

`okkama man` shows the full documentation from `src/kafka.ok`.

## Delivery guarantees

**Producer.**

- `send` answers when the broker acknowledged the record as `KafkaAcks` asks. The default,
  `idempotent`, waits for all in-sync replicas and turns on librdkafka's idempotent producer:
  its internal retries never duplicate or reorder a partition's records within one producer.
  `all` and `leader` retry without that guarantee; `none` does not wait (no offset).
- A failed send throws `KafkaUndelivered`:
  - `not_written(cause)`: the record is certainly not in the topic (librdkafka's message status
    says it was never persisted: it never left the client, the broker refused it, or the queue
    was purged). Sending it again is safe.
  - `maybe_written(cause)`: it may be in the topic: a timeout after it was sent, a lost
    connection, or a call the program cancelled or limited with `Within`.
- **This package never sends a record twice by itself.** Retrying a `maybe_written` record is
  the program's decision and can duplicate it, even with the idempotent producer, which only
  covers librdkafka's own retries. There are no transactions and no exactly-once.
- `send_all` sends in order and reports each record; records of one partition keep their order.
- Back-pressure: at most `queue_records` (10000) records wait in the client. When the queue is
  full, `send` waits for room within its time limit and then fails `not_written`.
- Keys are hashed with murmur2, like the Java client, so both put a key in the same partition.

**Consumer.**

- At-least-once by default: offsets never move by themselves (auto-commit and auto offset store
  are off). `commit(message)` stores offset + 1 for its partition and waits for the group
  coordinator. After a restart or a rebalance, every record after the last commit is read
  again. Commit before processing for at-most-once.
- Rebalances happen inside `next`/`receive`. A partition that moved to another member is no
  longer this member's: committing one of its records fails with `rebalanced`, and the new
  owner reads its uncommitted records again. `assignment()` and `rebalances()` show the state.
- `seek` moves the position in a partition this member owns (`not_assigned` otherwise).
- A record fetched by a call that was then cancelled is handed out again by the next call, so
  cancelling a read never skips a record.
- `close` leaves the group at once, so another member takes the partitions without waiting for
  `session_timeout`. A member that reads nothing for `max_poll_interval` (5 min) is removed from
  the group by librdkafka.

## Timeouts and cancellation

Every waiting call can be cancelled or limited with `Within`/`Before`: the native call checks
the host's cancellation flag every 10 ms, so the caller is released at once. What happens
remotely:

| Call | Own limit | When cancelled |
|---|---|---|
| `send`, `send_all` | `delivery_timeout` (30 s) + 5 s | the caller stops waiting; the record stays queued and may still be written until `delivery_timeout` (`maybe_written`); one record cannot be recalled |
| `next` | none; bound it with `Within` | nothing remote; the fetched record comes again |
| `receive(wait)` | `wait` | as `next` |
| `commit`, `committed`, `seek` | `request_timeout` (30 s) + 5 s | the request may still complete: the committed offset is unknown until `committed` |
| `close` | 10 s | leaving the group continues in the background |

A TLS or authentication failure ends waiting calls at once, not at their deadline. An
unreachable broker does not: librdkafka keeps reconnecting until the limit, and the timeout
failure names the last connection error.

## Errors

`KafkaError` cases: `invalid_options(reason)`, `timed_out`, `closed`, `unreachable`, `tls`,
`authentication`, `authorization`, `unknown_topic`, `too_large`, `rebalanced`, `not_assigned`,
`fatal(operation, code, detail)` (the client must be created again) and
`broker(operation, code, detail)` for any other librdkafka error. Each names the
`KafkaOperation`. Send failures wrap a `KafkaError` in `KafkaUndelivered`, as described above.

## Security notes

- TLS always verifies the broker's certificate chain (against `KafkaTls(authority)` or the
  system's roots) and the broker's host name. There is no option to turn either off.
- SASL credentials are refused without TLS, so a password is never sent in the clear.
  Mechanisms: PLAIN, SCRAM-SHA-256, SCRAM-SHA-512.
- The password travels as `SecretBytes` and is exported only to hand it to librdkafka. It never
  appears in a settings map, an error, `Debug` output or a log: librdkafka's log output is
  discarded, error details are librdkafka's error texts, and a refused setting is named without
  its value. The tests check this with a wrong password.
- Errors never quote payloads, keys or header values.
- Mutual TLS: `KafkaTls(authority, certificate, key)` with PEM files.
- The native library is trusted code in the Okkama process, like every extension (see Okkama's
  docs/security-model.md).

## Limits and unsupported features

- No transactions and no exactly-once; no topic or ACL administration; no schema registry.
- SASL GSSAPI (Kerberos) and OAUTHBEARER are not built in.
- One consumer should be read by one task at a time; commits, seeks and `close` may come from
  others. Manual partition assignment (without a group) is not offered.
- A consumer subscribed to a topic that does not exist fails with `unknown_topic`; consumers do
  not create topics.
- `next` and `receive` hand out one record per call (one native call each).
- Static group membership, the KIP-848 consumer protocol and pause/resume are not exposed.

## Tests

| Suite | Needs | Runs |
|---|---|---|
| `okkama run -t src/kafka.ok` | released Okkama | module tests (options, records, error mapping) |
| `cargo test --manifest-path core/Cargo.toml --lib` | Rust, C toolchain | core unit tests, also against librdkafka's in-process mock cluster |
| `cargo test --manifest-path core/Cargo.toml --test live` | `scripts/kafka-up.sh` | round trip, keys, headers, ordering, groups and rebalances (eager and cooperative), commit and resume, seek, SASL PLAIN/SCRAM over TLS, a refused password, an untrusted CA, an ACL denial, too-large records, cancellation, concurrency |
| `KAFKA_RESTART_CONTAINER=okkama-kafka-test cargo test --manifest-path core/Cargo.toml --test restart` | the Docker broker | broker restart while sending: no loss, no duplicates, the consumer resumes |
| `okkama run -t --ext LIB tests/live.ok` | the native library (SDK) and the broker | the same scenarios end to end from Okkama, with `Within` and a concurrent task |
| `scripts/consumer-smoke.sh` | SDK, broker | README examples through `blade sync/build/run` in an independent project |

Set `KAFKA_TEST_REQUIRED=1` to make a missing broker a failure instead of a skip. For a second
broker, `scripts/redpanda-up.sh` starts Redpanda on `localhost:39192`; run the core live tests
with `KAFKA_TEST_BOOTSTRAP=localhost:39192 KAFKA_TEST_SECURE=none` (the TLS/SASL tests skip).

## What CI can and cannot check

The workflow (`.github/workflows/ci.yml`) has three jobs:

- **Okkama modules**: format, lint, check and module tests with the released Okkama 0.7.2
  (archive checked against its `.sha256`), and the README examples compiled in an independent
  Blade project.
- **Rust core**: rustfmt, clippy, unit tests, then the live and restart tests against Apache
  Kafka 4.4.0 started by `scripts/kafka-up.sh`.
- **Native library, Okkama end to end, Blade smoke**: needs the Rust SDK. It is not published,
  so this job **fails on purpose** with a `BLOCKED` message (Okkama-lang/okkama#1238) instead of
  showing a skipped integration as green. When the SDK is reachable (repository variable
  `OKKAMA_EXT_PATCH=git=URL,rev=REV`), it builds the library through Blade, runs both README
  examples and `tests/live.ok`.

Those blocked steps were run locally on macOS arm64; see [Platforms](#platforms).

## Platforms

| Platform | Status |
|---|---|
| macOS arm64 (Rust 1.97.1, Okkama 0.7.2) | everything above, including a clean external `blade sync/build/run` from a copied `pkg/kafka` |
| Linux x86_64 | Rust core and Okkama module jobs in hosted CI (Ubuntu 24.04). The native library, cross-built locally, passes `tests/live.ok` and both README examples with the released Linux Okkama in an emulated `linux/amd64` container; `blade build` on Linux was not run (rustc crashes under emulation) and needs the SDK in CI |

Details: [docs/verification.md](docs/verification.md).

## License

Licensed under either of

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE) or
  <https://www.apache.org/licenses/LICENSE-2.0>)
- MIT license ([LICENSE-MIT](LICENSE-MIT) or <https://opensource.org/licenses/MIT>)

at your option.

Unless you explicitly state otherwise, any contribution intentionally submitted for inclusion in
this package by you, as defined in the Apache-2.0 license, shall be dual licensed as above, without
any additional terms or conditions.

The native library is built from `native/` and `core/` together with the Rust crates pinned in
`native/Cargo.lock` and the Okkama Rust SDK. Those keep their own licenses, and whoever
distributes a built library has to follow them too. The SDK crates (`okkama-ext`,
`okkama-ext-abi`, `okkama-ext-macros`) are MIT OR Apache-2.0 from Okkama `31325422a` (#1238) on;
SDK revisions before it, such as d79ec7cc4, are GPL-3.0-only, and a distributed library built
with one of those may have to meet GPL-3.0 terms.

Dependencies linked into the native library include rdkafka (MIT), librdkafka
(BSD-2-Clause), OpenSSL (Apache-2.0) and zstd (BSD-3-Clause AND BSD-2-Clause).
