# Module `edge_demo.relay`

Layer-2 OASIS MQTT 5.0 loopback TCP transport, deterministic loopback test
broker, and singleton relay worker (`relay/*.v`, error codes `260201..260299`).

## Public Surface

- `MqttTcpConfig`, `MqttTcpTransport` (`new_mqtt_tcp_transport`, `provider_ref`,
  `destroy`) implementing `wire.mqtt.MqttProviderRef` including
  `CheckedPublishFn`, exact `PublishSize` framing, `PUBACK`-gated `max_inflight`,
  interleaved full-duplex buffering, and pre-allocation
  `validate_inbound_fixed_header` validation.
- `new_loopback_mqtt_client`, `make_loopback_identity`.
- `BrokerConfig`, `LoopbackBroker` (`start_loopback_broker`, `port`,
  `routed_count`, `stop`, `destroy`) — single-threaded deterministic MQTT 5.0
  loopback TCP broker over `127.0.0.1:0`.
- `EventEnvelope` (`EDEV`) and `ConfirmEnvelope` (`EDCF`) codecs.
- `RelayConfig`, `StartupReport`, `ReceiverStepReport`, `RelayWorker` (`start`,
  `claim_next`, `process_confirm_message`), `publish_delivery`,
  `process_receiver_message`, and 6 canonical `check.fault` cut point constants.
