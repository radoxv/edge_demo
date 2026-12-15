# CLI `cmd/edge`

Command-line entrypoint (`cmd/edge/main.v`) exposing the four reproducible
Radox Edge subcommands backed by `edge_demo.pipeline` and `profiles/lab.toml`.

## Subcommands

- `edge produce --seed 41 --count 10000 --store ./sender [--profile profiles/lab.toml]`
- `edge relay --store ./sender --receiver ./receiver [--profile profiles/lab.toml]`
  (or `--broker 127.0.0.1:PORT` for external MQTT 5.0 broker mode)
- `edge consume --store ./receiver [--profile profiles/lab.toml]`
  (runs `flow.window` + offline equivalent oracle + deterministic reconstruction
  + redacted OTLP/HTTP flush, or active MQTT 5.0 broker consumer with `--broker`)
- `edge verify --sender ./sender --receiver ./receiver [--profile profiles/lab.toml] --json`
  (emits canonical `radoxv.run.v1` JSON manifest and verifies zero pending/reconciling
  events and exact logical digest parity)
