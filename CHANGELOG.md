# Changelog

All notable changes to `radoxv/edge_demo` are documented in this file.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## 0.1.1

### Fixed

- `examples/basic/main.v`: Parse the explicit lab TOML profile in-memory via
  `pipeline.parse_profile_text` and assert `bi.version == edge_demo.version` so
  external consumers running the packaged example outside the repository working
  directory (including isolated release tarball smoke tests and clean-room BOM
  verticals) execute self-contained without requiring `profiles/lab.toml` in `cwd`.

## 0.1.0 - 2026-12-15

### Added

- Root module (`edge_demo.v`) with pinned version/BOM metadata, `radoxv.run.v1`
  schema identifier, and allocated error-code range `260000..261999`.
- `edge_demo.outbox` (`outbox/record.v`, `outbox/stage.v`, `outbox/inbox.v`,
  `outbox/relay.v`): unambiguous length-prefixed big-endian composite keys,
  canonical SHA-256 event digest and conflict detection, atomic MVCC quota
  contention, WAL record budget validation, receipt-before-`max_receipts`
  inbox redelivery (`begin_effect`), single-active-attempt stream `claim` with
  owned `Delivery`, attempt-correlated `confirm`, chunked stale-epoch `recover`,
  quota MVCC vacuum cadence helper, and post-fence `reconcile_after_fence`
  durability barrier.
- `edge_demo.relay` (`relay/tcp_loopback.v`, `relay/mqtt_tcp.v`,
  `relay/broker.v`, `relay/worker.v`): zero-leak cross-platform loopback TCP
  OASIS MQTT 5.0 `wire.mqtt.MqttProviderRef` implementing `CheckedPublishFn`
  and `PublishSize` exact framing, single-threaded deterministic
  `LoopbackBroker`, canonical `EDEV`/`EDCF` envelopes, singleton `RelayWorker`,
  and 6-cut fault injection (`check.fault`) + shrinking verification.
- `edge_demo.peers` (`peers/peers.v`): fail-closed metadata `plan` with
  `syncdata` `252011` (`err_unsafe_gc_horizon`) fallback to `.full_merge`,
  pinned-snapshot `export_pages`, durable `storage.Store`-backed out-of-order /
  duplicate / crash-resumable `StagingSession` performing one atomic causal
  merge preserving unpublished local writes, bounded staging memory enforcement,
  and membership-epoch-checked `gc_tombstones`.
- `edge_demo.pipeline` + `cmd/edge` CLI (`profiles/lab.toml`,
  `pipeline/profile.v`, `pipeline/telemetry_wire.v`, `pipeline/pipeline.v`,
  `cmd/edge/main.v`): fail-closed TOML profile loader, 10,000-event / 10-stream
  calibrated lab profile, separated measurement/reception/monotonic time,
  `flow.window` aggregation cross-checked against an independent offline oracle
  with deterministic window state reconstruction, redacted non-blocking
  `otlphttp` telemetry with Collector-down isolation, honest energy probing
  (`energy_source: null` when unavailable), and canonical `radoxv.run.v1` JSON
  verification manifest.
- Multi-process crash/restart harness (`tests/restart_driver.py`) verifying all
  6 forced-stop cuts + full-receiver `max_receipts` redelivery across all 4 GC
  combinations (`default`/`none` × sender/receiver) plus a 140-event
  external-broker vacuum trial (29/29 PASS), and 4 DRIFT contracts
  (`outbox-core`, `edge-relay`, `edge-peers`, `edge-e2e`; 24 cases, 114 killed
  mutants).
