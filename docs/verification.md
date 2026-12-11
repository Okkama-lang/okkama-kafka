# Verification record

## 2026-12-11: Okkama 0.7.5 and `okkama-ext` 0.1.0 from crates.io

- **macOS arm64** (locally): released Okkama/Blade 0.7.5 (archive checked against its `.sha256`),
  the SDK from crates.io (`--locked`, a fresh `CARGO_HOME`), the broker from `scripts/kafka-up.sh`:
  format and check of the module, its module tests, `scripts/readme-examples.sh`,
  `scripts/consumer-smoke.sh` for `quickstart` and `secure` (independent project,
  `blade sync/build/run`, output compared, `--no-native` refused), and `tests/live.ok` through the
  library the smoke built: all passed.
- **Linux x86_64** (CI, native runner): the native job above now runs in hosted CI with the
  crates.io SDK, together with the Okkama modules and Rust core jobs, all green on Okkama 0.7.5
  ([runs](https://github.com/Okkama-lang/okkama-kafka/actions/workflows/ci.yml)).

The record below (2026-12-04) is the earlier verification with Okkama 0.7.2 and an unpublished SDK
copy.

What was run where, for 0.1.0 (2026-12-04). Hosted CI covers the Okkama modules and the Rust
core on Linux x86_64; everything that needs the native library was run locally, because the
Rust SDK is not published (Okkama-lang/okkama#1238).

Toolchain: released Okkama/Blade 0.7.2 (archives checked against their `.sha256`), Rust 1.97.1,
SDK `okkama-ext` 0.1.0 at d79ec7cc4 (with #1257), broker `apache/kafka:4.4.0` (KRaft, single
node, pinned by digest in `scripts/kafka-up.sh`) with PLAINTEXT, SSL and SASL_SSL listeners,
SCRAM users and ACLs.

## macOS arm64 (native)

| Check | Result |
|---|---|
| `okkama fmt --check`, `okkama lint`, `okkama check` of `src/` and `tests/live.ok` | clean |
| `okkama run -t src/kafka.ok` | 6 tests pass |
| core unit tests (`cargo test --lib`, librdkafka mock cluster) | 28 pass |
| core live tests (`--test live`) | 14 pass |
| broker restart (`--test restart`) | passes: 40 records, none lost or duplicated across `docker restart` |
| `okkama ext declare` of the library | matches `src/native.ok` |
| `okkama run -t --ext LIB tests/live.ok` | 9 pass, with the library built directly and with the one `blade build` built |
| `scripts/consumer-smoke.sh` for both README examples | clean external project from `git archive HEAD`: `blade sync`, `okkama check`, `blade build` (release, `--locked`), `blade run` output equal to `tests/readme/*.out`, `blade run --no-native` refused |

## Redpanda (second broker, plaintext only)

`scripts/redpanda-up.sh` starts `redpandadata/redpanda:v26.3.1` (dev container, pinned by
digest, auto-created topics with 3 partitions). With `KAFKA_TEST_BOOTSTRAP=localhost:39192
KAFKA_TEST_SECURE=none`, the 10 plaintext core live tests pass: round trip, ordering, eager and
cooperative groups, commit and resume, seek, too-large records, unknown topics, cancellation,
concurrency. TLS, SASL and ACLs were tested on Apache Kafka only.

## Linux x86_64 (Docker `linux/amd64` under emulation on the same host)

rustc crashes under qemu emulation (`uncaught target signal 11`), so the library was
cross-built in a native arm64 `rust:1.97-bookworm` container: `cargo build --release --locked
--target x86_64-unknown-linux-gnu` with the Debian cross gcc and `LIBZ_SYS_STATIC=1`
(librdkafka's configure and OpenSSL's build both take the cross compiler). The result is an ELF
x86-64 shared object. The released Linux Okkama 0.7.2 ran it in a `linux/amd64` container that
shares the broker container's network.

| Check | Result |
|---|---|
| `okkama ext declare` of the `.so` | 28 declarations, as `src/native.ok` |
| `okkama run -t --ext LIB tests/live.ok` | 9 pass (SASL/TLS included) |
| README quickstart and TLS/SASL example | same output as on macOS |
| `blade build` / `blade run` on Linux | **not done**: Blade runs Cargo, and rustc crashes under emulation. The CI job runs it natively once the SDK is reachable. |

The core's unit, live and restart tests run natively on x86_64 in hosted CI (ubuntu-24.04).

## Not verified

- Brokers other than Apache Kafka 4.4.0 and (plaintext only) Redpanda 26.3.1.
- Mutual TLS (client certificates) against a broker; the settings are passed through and
  unit-tested only.
- Linux arm64, and macOS x86_64.
