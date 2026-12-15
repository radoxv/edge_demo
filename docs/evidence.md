# Verification Evidence

## 10,000-Event Deterministic Lab Profile (`profiles/lab.toml`, `seed = 41`)

Verified with `v -prod -gc none -o .build/edge_bench cmd/edge` across two
independent runs (`produce` → `relay` → `consume` → `verify --json`):

- **Counts:** `staged = 10000`, `rejected_pre_commit = 0`, `pending = 0`,
  `reconciling = 0`, `confirmed = 10000`, `applied = 10000`,
  `windows_emitted = 2001`, `late_events = 296`.
- **Producer staging latency (`bench.analysis`):** `p50 = 11.53 us`,
  `p95 = 17.85 us`, `p99 = 38.12 us`, `peak_bytes = 2560000`.
- **Wall-clock phase timings (Run 1, `fsync_data`):** `produce = 20.30 s`,
  `relay = 86.08 s`, `consume = 2.92 s`, `verify = 2.19 s`, `total = 111.49 s`.
- **Oracle & reconstruction parity:** `oracle_matched = true`,
  `reconstructed_matched = true` (live streaming window digest equals post-reopen
  reconstructed digest equals offline Euclidean oracle), `digest_matched = true`.
- **Replay logical digest parity (Run 1 == Run 2):**
  `11692f330bc3488526930e634a2fd56b97e742f307afd17657ad5af2acf072f7`.
- **Honest energy sensing:** `energy_source = null` when no hardware counter
  delta is measured.
- **Sanitizers & multi-process matrix:** `make lsan` (`0` leaks), `make tsan`
  (`0` data races), CLI `-gc none` ASan/LSan (`0` leaks), `tests/restart_driver.py`
  (`29/29` PASS including 140-event external-broker vacuum trial), and DRIFT
  mutation suite (`24/24` cases verified, `114/114` mutants killed, `0` survived).
