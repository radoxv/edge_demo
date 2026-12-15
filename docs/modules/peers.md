# Module `edge_demo.peers`

Layer-1 CRDT peer anti-entropy planner, pinned-snapshot paginated exporter,
durable full-state staging session, and membership-checked tombstone GC
(`peers/peers.v`, error codes `260301..260399`).

## Public Surface

- `Transfer` (`.unset`, `.delta`, `.merkle`, `.full_merge`), `PeerSummary`,
  `PageLimits`, `PageView`, `Receipt`, `ExportedPages`, `StagingConfig`,
  `StagingSession`.
- `summarize_replica(r) !PeerSummary` and `plan(local, remote, max_bytes) !Transfer`
  — fail-closed validation of `domain`, `schema_version`, `conflict_mode`, and
  `membership_epoch`, falling back to `.full_merge` on `syncdata` `252011`
  (`err_unsafe_gc_horizon`) and `.merkle` on oversized divergent deltas.
- `export_pages(local, limits) !ExportedPages` — immutable `pin_snapshot()`
  paginated export with per-page SHA-256 commitments.
- `apply_page(mut local, page, limits) !Receipt` and
  `StagingSession.apply_page(ctx, mut local, page, limits) !Receipt` — durable
  out-of-order and duplicate-safe `(generation, cursor)` staging with bounded
  byte budgets and one atomic `LocalReplica.merge_staged_snapshot` preserving
  unpublished local writes.
- `gc_tombstones(mut local, stable_horizon, expected_epoch) !syncdata.GcReport`
  — invalidates stale GC horizons across membership epoch changes with
  `err_unsafe_gc_horizon`.
