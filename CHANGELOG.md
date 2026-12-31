# Changelog

All notable changes to `radoxv/edge_demo` are documented in this file.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

- Require 55% line coverage per executable library and CLI source file in Linux CI.

## 0.2.0

### Added

- `edge_demo` (`edge_demo.v`, `tools/compute_deps_digest.py`): separate `pinned_workflow_commit` from runtime consumer `bom_commit`, add optional compile-time `build_deps_digest` (`$d('edge_deps_digest', 'unknown')`) and deterministic `tools/compute_deps_digest.py` + unit tests.
- `edge_demo.pipeline` & `cmd/edge/main.v`: persist producer build/profile provenance (`PRO1`) alongside `RUN2` (backward-compatible with legacy 68-byte `RUN1` records), sample `lat_us` strictly on `.inserted` events (preventing `.duplicate` restarts from skewing percentiles), observe live pending quota on duplicate re-runs, expose additive `sample_count`, `latency_scope`, `peak_pending_bytes`, `run_meta_present`, `provenance` (`producer_*`, `profile_matched`, `build_matched`), tri-state `ReconstructStatus` (`not_checked`/`matched`/`mismatch`), and runtime `--bom-commit <ref>` on `edge verify`.
- `Makefile` & `tests/restart_driver.py`: add `make restart-check` and `make test-tools`; harden `restart_driver.py` with explicit fail-closed `--broker embedded|mosquitto`, `--vmodules`, global/per-subprocess timeouts, `require()` checks immune to `python3 -O`, `recv_bin` coverage on cut 1, and `run_meta_present` verification.
- `README.md`: replace the partial dependency snippet with a copyable verified ecosystem BOM bootstrap block (`41fda62`).

## 0.1.2

### Fixed

- `edge_demo.relay` (`relay/tcp_win_poll.h`, `relay/tcp_loopback.v`, `relay/mqtt_tcp.v`, `relay/broker.v`):
  switch loopback sockets to nonblocking I/O with strict monotonic deadlines, `EINTR`/`POLLNVAL`/`POLLERR` handling, checked pointer-width Winsock handles, balanced `WSAStartup`/`atexit(WSACleanup)`, single-deadline packet reads, `max_topic_bytes`, non-zero QoS 1 `packet_id`, strict MQTT 5.0 framing and UTF-8 filter checks, QoS 2 rejection, and clean socket teardown on error or cancellation.
- `edge_demo.pipeline` & `cmd/edge/main.v`: prevent `max_versions_per_key` unsigned underflow, enforce composed WAL/MQTT profile ceilings, validate OBSV declared length pre-commit in `rx_domain_effect_cb` and `verify_run`, guard sequence overflow and inbox parity, fix offline oracle length guard and partial-init teardown, and reject non-loopback `--broker` hosts and out-of-range `--cut` values.
- `tests/restart_driver.py` & test suites: replace blind sleeps with deterministic per-connection subscriber readiness synchronization and add regression and TSan stress tests.
- `AGENTS.md`: add canonical `upstream-v.md` and `Assertide` governance references.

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

## [Unreleased]


- **Tooling (`vlint.toml`):** enable `vlint 0.3.6` rules `mem-spawn-stack-addr-leak = "error"` (`vlang/v#35004`) and `mem-uninit-voidptr-hazard = "warn"` (76/76 rules).
- **CI (`v_deps`):** sync pinned dependency refs to v0.2.2 (storage), v0.4.2 (bench), v0.4.0 (inspect), v0.3.2 (observations).
