# Module `edge_demo.pipeline`

Layer-3 reproducible Radox Edge pipeline and CLI orchestration (`pipeline/*.v`,
`cmd/edge/main.v`, `profiles/lab.toml`, error codes `260401..260499`).

## Public Surface

- `Profile`, `load_profile`, `parse_profile_text` — fail-closed TOML profile
  loader enforcing mechanism/policy separation.
- `ObsRecord`, `encode_obs_payload`, `decode_obs_payload`,
  `generate_observation` — deterministic physical temperature readings
  (`observations.Observation[f64]`) separating measurement time (with controlled
  out-of-order and intentional late samples) from reception and monotonic time.
- `EnergyProbeResult`, `probe_energy_source` — honest hardware energy probing
  returning `.unavailable` (`energy_source: null`) when no sensor is readable.
- `TelemetryReport`, `emit_run_telemetry` — non-blocking redacted OTLP/HTTP
  trace/log export via `otlphttp` with Collector-down isolation.
- `produce_run`, `relay_run`, `consume_run` (`flow.window` + independent offline
  Euclidean oracle + deterministic state reconstruction), `verify_run`,
  `RunManifest`, and `format_manifest_json` (`radoxv.run.v1`).
