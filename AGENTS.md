# Repository Guidance — `radoxv/edge_demo`

## Architecture & Module Layers
- Layer 0: `edge_demo` (`edge_demo.v`) — version, BOM metadata, error range `260000..261999`.
- Layer 1: `edge_demo.outbox` (`260101..260199`), `edge_demo.peers` (`260301..260399`).
- Layer 2: `edge_demo.relay` (`260201..260299`) -> `edge_demo.outbox`.
- Layer 3: `edge_demo.pipeline` (`260401..260499`) -> `edge_demo`, `edge_demo.outbox`, `edge_demo.relay`.
- Entrypoints: `cmd/edge/main.v`, `examples/basic/main.v`.

## Non-Negotiable Invariants
- Preserve strict mechanism/policy separation: load all workload and sizing parameters from TOML profiles (`profiles/lab.toml`), failing closed on missing or unknown keys.
- Never concatenate composite storage keys with delimiters; always use unambiguous length-prefixed big-endian encoding and enforce `limits.max_key_bytes`.
- In `outbox.begin_effect`, ALWAYS look up existing receipt + SHA-256 digest BEFORE checking `max_receipts` so valid redeliveries drain sender quota even when the receiver is full.
- In `peers`, NEVER incrementally merge partial remote snapshot pages with a full remote DVV; stage all pages of a pinned generation durably and execute ONE atomic `LocalReplica.merge_staged_snapshot`.
- Keep all code 100% leak-free under `-gc none` ASan/LSan/UBSan (`make lsan`), race-free under ThreadSanitizer (`make tsan`), warning-free under `vlint --config vlint.toml --fail-on-warn --check-suppressions .`, and compatible with `v -os windows -check`.
- Never import `vlib/net` in production modules (causes `-gc none` LSan leaks in V 0.5.3 `rand__init`/`net__resolve_ipaddrs`); use `relay/tcp_loopback.v`.
- Never run `drift approve` without explicit owner consent.

## Ecosystem & Governance References
- For V compiler or `vlib` defects, workarounds, and upstream tracking, follow [upstream-v.md](https://github.com/radoxv/.github/blob/main/docs/upstream-v.md).
- For formal evidence-dossier verification of scoped completion, audit, or release claims, use [Assertide](https://github.com/rad-ox/assertide) (`action_authority: "none"`; never modifies `.drift/` or approves contracts on behalf of the owner).

## Verification Commands
```sh
V_C_ERROR_BUG_REPORT_DISABLED=1 make check
python3 tests/restart_driver.py
v -os windows -check cmd/edge
```
