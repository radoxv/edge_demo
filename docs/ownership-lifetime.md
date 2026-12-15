# Ownership, Lifetime & Concurrency

## `-gc none` Ownership Rules

- Every owning handle (`outbox.Delivery`, `relay.MqttTcpTransport`,
  `relay.LoopbackBroker`, `relay.EventEnvelope`, `relay.ConfirmEnvelope`,
  `peers.ExportedPages`, `pipeline.Profile`, `pipeline.RunManifest`) provides an
  idempotent `destroy()` method that zeroes pointers and lengths.
- Borrowed views (`outbox.EventView`, `peers.PageView`, `peers.PeerSummary`)
  never free underlying buffers and remain valid strictly until their owning
  parent is destroyed.
- Fixed 32-byte digests inside owning structs with `destroy()` are stored as
  four `u64` words rather than embedded `[32]u8` arrays to prevent V 0.5.3
  `-gc none` `memdup` receiver promotion leaks.
- `relay/tcp_loopback.v` uses direct POSIX/Winsock2 socket calls rather than
  `vlib/net` to guarantee 0-byte ASan/LSan/UBSan cleanliness under `-gc none`.

## Concurrency & ThreadSanitizer Discipline

- **Singleton store writer:** Each file-backed `storage.Store` directory holds
  an exclusive OS writer lock (`store.lock`); concurrent producers within one
  process share ref-counted handles via `Store.clone_handle()` and serialize
  conflicting quota writes under MVCC `first_committer_wins`.
- **Single-threaded loopback broker:** `LoopbackBroker` polls its listener and
  all connected sockets from one dedicated background thread with atomic stop
  and routed-message counters (`sync.stdatomic`), joined deterministically on
  `stop()`/`destroy()`.
- **Per-session transport lock:** `MqttTcpTransport` guards socket framing and
  interleaved inbound buffering behind a heap-pinned `sync.Mutex`.
