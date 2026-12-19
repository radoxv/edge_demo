# edge_demo

[![CI](https://img.shields.io/github/actions/workflow/status/radoxv/edge_demo/ci.yml?branch=main&label=CI&style=flat-square)](https://github.com/radoxv/edge_demo/actions/workflows/ci.yml)
![V 0.5.3](https://img.shields.io/badge/V-0.5.3-5D87BF?style=flat-square)
[![License: MIT](https://img.shields.io/badge/license-MIT-455A64?style=flat-square)](LICENSE)
[![Sponsor](https://img.shields.io/badge/sponsor-rad--ox-EA4AAA?style=flat-square&logo=githubsponsors)](https://github.com/sponsors/rad-ox)

Reproducible end-to-end Radox Edge reference consumer for V (`V 0.5.3`),
unifying transactional outbox/inbox staging, OASIS MQTT 5.0 loopback TCP relay,
CRDT peer anti-entropy synchronization, and deterministic telemetry windowing
with canonical `radoxv.run.v1` verification manifests.

- **Transactional outbox & deadlock-free inbox:** unambiguous length-prefixed big-endian composite keys, canonical SHA-256 conflict detection, atomic MVCC quota contention, receipt-before-quota redelivery (`begin_effect`), and post-fence WAL durability barriers.
- **OASIS MQTT 5.0 relay & 6-cut recovery:** concrete loopback TCP `MqttProviderRef` implementing `CheckedPublishFn`, exact `PublishSize` framing, epoch-guarded recovery, and verified 6-cut crash resilience across default GC and `-gc none`.
- **Full-state CRDT peer sync & reproducible pipeline:** pinned-snapshot paginated transfer with durable out-of-order staging and single atomic causal merge, event-time `flow.window` aggregation verified against an independent offline oracle, non-blocking redacted OTLP/HTTP telemetry, honest energy reporting, persisted producer/profile provenance, and replay-identical logical and window digests in `radoxv.run.v1` manifests.

## Installation

Compiler, static-analyzer, and DRIFT baselines are pinned in [`.v-version`](.v-version)
(**V 0.5.3**), [`tools/v-commit`](tools/v-commit), [`vlint.toml`](vlint.toml),
[`tools/drift/cli-version`](tools/drift/cli-version), and
[`.github/workflows/ci.yml`](.github/workflows/ci.yml).

### Recommended: verified ecosystem BOM bootstrap

`radoxv/edge_demo` has a 24-module transitive dependency closure. Install the
exact verified release tarballs from the organization Bill of Materials
([`ecosystem/versions.json`](https://github.com/radoxv/.github/blob/41fda62f453ea936ca1753de58ae71637ce2e967/ecosystem/versions.json))
using [`tools/bootstrap_vmodules.py`](https://github.com/radoxv/.github/blob/41fda62f453ea936ca1753de58ae71637ce2e967/tools/bootstrap_vmodules.py)
(see the [organization distribution guide](https://github.com/radoxv/.github/blob/main/README.md#ecosystem-bill-of-materials-bom-and-clean-room-smoke-test)):

```sh
git clone https://github.com/radoxv/.github.git radoxv-distribution
cd radoxv-distribution
git checkout 41fda62f453ea936ca1753de58ae71637ce2e967
python3 tools/bootstrap_vmodules.py --bom ecosystem/versions.json \
  --dest "$PWD/.vmodules-edge_demo" --modules edge_demo --source tarball --verify-v
export VMODULES="$PWD/.vmodules-edge_demo"
```

Run the CLI from a checkout of `radoxv/edge_demo` (injecting resolved dependency
provenance with `-d edge_deps_digest=...` and optionally supplying `--bom-commit`
at verification time):

```sh
DEPS_DIGEST="$(python3 tools/compute_deps_digest.py --vmodules "$VMODULES")"
v -d "edge_deps_digest=${DEPS_DIGEST}" -o .build/edge cmd/edge
.build/edge produce --seed 41 --count 10000 --store ./sender --profile profiles/lab.toml
.build/edge relay --store ./sender --receiver ./receiver --profile profiles/lab.toml
.build/edge consume --store ./receiver --profile profiles/lab.toml
.build/edge verify --sender ./sender --receiver ./receiver --profile profiles/lab.toml \
  --bom-commit 41fda62f453ea936ca1753de58ae71637ce2e967 --json
```

### Manual fallback (`v.mod`)

<details>
<summary>Direct dependency list for manual <code>v.mod</code> configuration</summary>

Exact tested refs for all 23 transitive dependencies live in
[`.github/workflows/ci.yml`](.github/workflows/ci.yml) and [`v.mod`](v.mod).

</details>

## Quick Start

Stage, claim, deliver, and confirm an event transactionally with `edge_demo.outbox`:

```v
module main

import base.context as bctx
import base.errors
import edge_demo.outbox
import storage

fn run() ! {
	cfg := storage.StoreConfig{
		page_size:             4096
		max_pages:             128
		max_wal_record_bytes:  8192
		max_wal_bytes:         262144
		max_keys:              128
		max_versions_per_key:  16
		max_active_snapshots:  8
		max_active_txs:        8
		max_savepoints_per_tx: 4
		max_key_bytes:         128
		max_value_bytes:       2048
		max_scan_rows:         128
		durability:            .memory_only
		checksum:              .crc32c
		recovery:              .truncate_corrupt_tail
		conflict_policy:       .first_committer_wins
		zero_on_free:          true
	}
	mut store := storage.open_memory(cfg)!
	defer {
		store.destroy()
	}
	ctx := bctx.background()
	opts := storage.TxOptions{
		access:     .read_write
		isolation:  .snapshot_isolation
		durability: .memory_only
	}
	lim := outbox.Limits{
		max_key_bytes:     128
		max_payload_bytes: 512
		max_pending:       16
		max_pending_bytes: 4096
		max_receipts:      16
	}
	mut pay := []u8{len: 4, cap: 4}
	pay[0] = `o`
	pay[1] = `k`
	pay[2] = `!`
	pay[3] = `1`
	defer {
		unsafe { pay.free() }
	}
	mut tx := store.begin(&ctx, opts)!
	ep := outbox.advance_epoch(mut tx)!
	ev := outbox.EventView{
		source:  'sensor-1'
		id:      'evt-001'
		stream:  's0'
		seq:     1
		payload: pay
	}
	assert outbox.stage(mut tx, ev, lim)! == .inserted
	mut del := outbox.claim(mut tx, 's0', ep, lim)!
	_ = tx.commit()!
	tx.destroy()
	defer {
		del.destroy()
	}
	att := del.attempt()!
	assert att.epoch == 1 && att.no == 1
}

fn main() {
	run() or {
		errors.destroy_error(err)
		exit(1)
	}
}
```

See [`examples/basic/main.v`](examples/basic/main.v) for an end-to-end
`produce` / `relay` / `consume` / `verify` plus CRDT `peers` example (verified
leak-free under `-gc none` with `make lsan`).

## Modules

| Module | Import | Summary |
| :--- | :--- | :--- |
| [edge_demo](docs/modules/edge_demo.md) | `import edge_demo` | Root version, pinned BOM commit metadata, `radoxv.run.v1` schema constant, and error-range validator |
| [outbox](docs/modules/outbox.md) | `import edge_demo.outbox` | Transactional `stage`, deadlock-free `begin_effect`, single-inflight `claim`, attempt-correlated `confirm`, chunked `recover`, and post-fence `reconcile_after_fence` |
| [relay](docs/modules/relay.md) | `import edge_demo.relay` | Concrete OASIS MQTT 5.0 loopback TCP `MqttProviderRef` (`CheckedPublishFn`), `LoopbackBroker`, canonical `EDEV`/`EDCF` envelopes, and `RelayWorker` |
| [peers](docs/modules/peers.md) | `import edge_demo.peers` | Fail-closed CRDT `plan`, pinned-snapshot `export_pages`, durable out-of-order `StagingSession`, atomic `apply_page`, and membership-checked `gc_tombstones` |
| [pipeline](docs/modules/pipeline.md) | `import edge_demo.pipeline` | Fail-closed TOML profile loader, separated measurement/reception time observations, `flow.window` + offline oracle + reconstruction, redacted OTLP/HTTP telemetry, honest energy probe, and `radoxv.run.v1` JSON formatter |
| [cmd/edge](docs/modules/cmd-edge.md) | `v -o edge cmd/edge` | Reproducible CLI entrypoint (`produce`, `relay`, `consume`, `verify --json`) |

## Documentation

- [Architecture & Import DAG](docs/architecture.md) · [API Design](docs/api-design.md)
- [Ownership, Lifetime & Concurrency](docs/ownership-lifetime.md) · [Mathematical Laws](docs/laws.md)
- [Behaviour Contracts (DRIFT)](docs/contract.md) · [Testing](docs/testing.md) · [Governance](docs/governance.md) · [Evidence](docs/evidence.md) · [Release Checklist](docs/release.md)

## Verification & Development

Pins live in [`.v-version`](.v-version), [`tools/v-commit`](tools/v-commit),
[`vlint.toml`](vlint.toml), [`tools/drift/cli-version`](tools/drift/cli-version),
and [`.github/workflows/ci.yml`](.github/workflows/ci.yml) (4 contracts / 24
cases). Install direct and transitive `radoxv` dependencies in `~/.vmodules`
or as sibling checkouts.

```sh
V_C_ERROR_BUG_REPORT_DISABLED=1 make check   # full local verification gate (includes lsan + tsan)
python3 tests/restart_driver.py              # 28 multi-process crash/restart trials across 4 GC combos
make package                                  # reproducible source archive and SHA256SUMS in .build/dist
```

<details>
<summary>Individual verification targets</summary>

```sh
make check-imports     # enforce acyclic DAG and strict dependency allow-list
make check-docs        # version parity, Markdown links, DRIFT counts, Quick Start check
make ext-probe         # external VMODULES consumer build (GC default and -gc none + LSan)
make fmt               # check V formatting
make vet               # reject v vet diagnostics across production, test, and example files
make test              # run native unit suites + example (GC default)
make lsan              # run native suites + example under -gc none + ASan/LSan/UBSan
make tsan              # run concurrent suites under -gc none + ThreadSanitizer
make lint              # run vlint against vlint.toml
make drift-check       # validate .drift/ config, profile, and contracts
make drift-gate        # run bridge suites + contract mutants + drift gate
make bridge-provenance # verify SHA-256 digests of vendored tools/drift/bridges/drift_v
```

</details>

## Community & Support

- Issues and pull requests: [github.com/radoxv/edge_demo](https://github.com/radoxv/edge_demo)
- Security reports: see [`.github/SECURITY.md`](.github/SECURITY.md)
- Sponsorship: [github.com/sponsors/rad-ox](https://github.com/sponsors/rad-ox)

## License

MIT — see [`LICENSE`](LICENSE).
