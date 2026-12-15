# Architecture & Import DAG

`radoxv/edge_demo` composes the Radox Edge stack into a strictly acyclic 4-layer
module graph enforced by `tools/check_imports.py`:

```text
Layer 3: edge_demo.pipeline  (profiles, observations, flow.window + oracle, otlphttp, energy, radoxv.run.v1)
              |
              +---> Layer 2: edge_demo.relay  (MQTT 5.0 loopback TCP provider, LoopbackBroker, RelayWorker)
              |                  |
              +------------------+---> Layer 1: edge_demo.outbox  (transactional stage/claim/confirm/recover/inbox)
              |
              +---> Layer 0: edge_demo        (version, BOM pin, manifest schema, error range)

Layer 1: edge_demo.peers     (CRDT plan, pinned-snapshot export_pages, durable StagingSession, GC epoch checks)

Entrypoints: cmd/edge/main.v, examples/basic/main.v
```

## Storage Key Namespace Partitioning

All persistent keys in `storage.Store` use strictly disjoint 1-byte namespace tags
with big-endian fixed/length-prefixed fields so range scans never collide:

| Tag | Owner | Layout |
| :--- | :--- | :--- |
| `0x01` | `outbox` | `0x01 \|\| u32_be(stream.len) \|\| stream \|\| u64_be(seq)` (event record) |
| `0x02` | `outbox` | `0x02 \|\| u32_be(source.len) \|\| source \|\| u32_be(id.len) \|\| id` (identity index) |
| `0x03` | `outbox` | `0x03 \|\| u32_be(ns.len) \|\| ns` (outbox quota counter) |
| `0x04` | `outbox` | `0x04 \|\| u32_be(source.len) \|\| source \|\| u32_be(id.len) \|\| id` (inbox receipt) |
| `0x05` | `outbox` | `0x05 \|\| u32_be(ns.len) \|\| ns` (persisted relay epoch) |
| `0x06` | `outbox` | `0x06 \|\| u32_be(ns.len) \|\| ns` (inbox receipt counter) |
| `0x07` | `outbox` | `0x07 \|\| u32_be(ns.len) \|\| ns` (post-fence durability barrier) |
| `0x08` | `outbox` | `0x08 \|\| u32_be(stream.len) \|\| stream` (stream inflight/cursor metadata) |
| `0x20..0x21` | `peers` | Durable multi-page snapshot staging metadata and `(generation, cursor)` pages |
| `0x30..0x33` | `pipeline` | Run metadata, reception-ordered domain records, window digest metadata, reception counter |

## Error-Code Allocation (`260000..261999`)

- `260001..260099`: `edge_demo`
- `260101..260199`: `edge_demo.outbox`
- `260201..260299`: `edge_demo.relay`
- `260301..260399`: `edge_demo.peers`
- `260401..260499`: `edge_demo.pipeline`
