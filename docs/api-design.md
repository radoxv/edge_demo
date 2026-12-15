# API Design

## Core Principles

1. **Fail-closed configuration and policy split:** Every `Limits`, `RelayConfig`,
   `PageLimits`, `StagingConfig`, and TOML `Profile` rejects zero/unset values
   and missing keys rather than injecting hidden defaults.
2. **Caller-owned transactions:** `outbox.stage`, `outbox.begin_effect`,
   `outbox.claim`, `outbox.confirm`, and `outbox.recover` accept a caller-owned
   `mut tx storage.Transaction` so domain writes share the exact same MVCC and
   WAL commit boundary as outbox/inbox bookkeeping.
3. **Short transactions closed before I/O:** `RelayWorker.claim_next` commits and
   destroys its transaction before `publish_delivery` touches the network;
   `Delivery` owns its strings and payload beyond `GetResult.destroy()` and
   `Transaction.destroy()`.
4. **Canonical integrity commitments:** Every event, wire envelope (`EDEV`,
   `EDCF`), snapshot page (`EDPG`), window digest (`EDWN`), and logical identity
   digest (`EDLD`) uses SHA-256 over canonical length-prefixed big-endian fields.
5. **Non-blocking telemetry and honest sensing:** OTLP/HTTP export runs over a
   bounded queue with redacted secret keys and never blocks domain commits when
   the Collector is unavailable. Hardware energy reporting emits `null` rather
   than fabricating synthetic joules when no sensor is readable.
