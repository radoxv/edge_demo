# Security Policy

## Supported Versions

| Version | Supported |
| --- | --- |
| `0.1.x` | Yes |

## Reporting a Vulnerability

Do not disclose vulnerabilities in public issues, discussions, or pull requests.
Use one of these private channels:

1. [GitHub Private Vulnerability Reporting](https://github.com/radoxv/edge_demo/security/advisories/new).
2. Email `rad-ox@users.noreply.github.com` with `[SECURITY] edge_demo` in the subject.

Include the affected version, OS and architecture, V version (`v version`),
a minimal reproduction, and the impact and conditions needed to trigger it.

## Security Model and Verification

- **Strict acyclic dependency DAG.** Local imports follow a strict 4-layer
  acyclic DAG enforced by `python3 tools/check_imports.py`.
- **Loopback-only plaintext transport.** `edge_demo.relay`'s TCP provider binds
  strictly to `127.0.0.1` for local lab and test verification; production TLS
  sessions use `wire.TlsPolicy{ mode: .verify_strict }` over TLS-capable
  providers.
- **Fail-closed limits, integrity digests, and secret redaction.** All profiles,
  quotas, key/payload sizes, MQTT wire headers (`validate_inbound_fixed_header`),
  CRDT snapshot page digests, and OTLP queues fail closed. Outbound telemetry
  redacts sensitive keys (`password`, `token`, `secret`, `api_token`) via
  `observe.Redactor`.
- **Manual-memory and concurrency safety.** `make lsan` and `make tsan` compile
  and run all native test suites and examples under `-gc none` with
  ASan/LSan/UBSan (`0` leaks) and ThreadSanitizer (`0` data races).
- **Offline verification.** The Makefile exports
  `V_C_ERROR_BUG_REPORT_DISABLED=1` and `make bridge-provenance` validates the
  vendored DRIFT V bridge against `tools/drift/bridges/drift_v/PROVENANCE.sha256`.
