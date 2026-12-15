# Testing Strategy

## Native & Sanitizer Suites

- `make test`: Runs all native unit suites (`edge_demo_test.v`,
  `outbox/outbox_test.v`, `relay/relay_test.v`, `peers/peers_test.v`,
  `pipeline/pipeline_test.v`) plus `examples/basic` under default GC.
- `make lsan`: Compiles and runs every native test binary and `examples/basic`
  under `-gc none` with GCC ASan + LSan (`exitcode=23`) + UBSan (`0` leaks,
  `0` UB).
- `make tsan`: Compiles and runs all 5 suites under `-gc none` with GCC
  ThreadSanitizer (`setarch -R`, `halt_on_error=1`, `0` data races).
- `make ext-probe`: Verifies external `VMODULES` consumer compilation and
  execution across `edge_demo` + all 4 submodules + `flow.telemetry.SensorReadFn`
  under both default GC and `-gc none` + LSan.
- `v -os windows -check cmd/edge`: Cross-checks Windows Winsock2/file paths.

## Multi-Process Crash/Restart Matrix

`python3 tests/restart_driver.py` compiles `cmd/edge` under both default GC and
`-gc none` and executes 28 real multi-process crash/restart trials (all 6
forced-stop cuts plus full-receiver `max_receipts=1` redelivery × all 4
sender/receiver GC combinations) over real loopback MQTT 5.0 TCP (using system
`mosquitto` if present or an embedded Python MQTT 5.0 broker otherwise).
