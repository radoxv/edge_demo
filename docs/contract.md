# Behaviour Contracts (DRIFT)

`radoxv/edge_demo` maintains 4 DRIFT behaviour contracts (24 total cases) under
`.drift/contracts/` using the shared `edge-demo-api@1` profile:

| Contract | Surface | Cases | Core Guarantees |
| :--- | :--- | ---: | :--- |
| `outbox-core.toml` | `edge_demo.outbox` | 8 | Unambiguous keys, SHA-256 conflicts, concurrent quota exclusion, WAL budget rejection, receipt-before-`max_receipts` redelivery, `Delivery` lifetime, stale-attempt neutrality, post-fence barrier |
| `edge-relay.toml` | `edge_demo.relay` | 6 | Loopback MQTT 5.0 `CheckedPublishFn`, cuts 1/3/4/5/6, full-receiver `max_receipts` ack correlation, terminal zero-resend |
| `edge-peers.toml` | `edge_demo.peers` | 5 | Fail-closed metadata checks, `252011` `.full_merge` fallback, out-of-order/duplicate/crash-resumable staged merge preserving local writes, staging byte budget, membership GC invalidation |
| `edge-e2e.toml` | `edge_demo.pipeline` | 5 | Fail-closed TOML profiles, deterministic replay logical & window digest parity, quota saturation pre-commit rejection, Collector-down redaction isolation, honest `null` energy probe |

Run `make drift-check` to validate contract schemas and `make drift-gate` to
execute the `-gc none` bridge tests and mutation suite. Owner approval via
`drift approve` is strictly reserved for the repository owner.
