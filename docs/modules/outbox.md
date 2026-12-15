# Module `edge_demo.outbox`

Layer-1 transactional outbox & idempotent inbox (`outbox/*.v`, error codes
`260101..260199`).

## Public Surface

- `Limits`, `EventView`, `StageResult`, `EventState`, `Attempt`, `Delivery`,
  `QuotaSnapshot`, `ReceiptLookup`, `ReconcileResult`, `StateCounts`,
  `LogicalDigestSummary`
- `stage(mut tx, e, limits) !StageResult` — atomic event + identity + shared
  quota update with canonical SHA-256 conflict detection (`err_event_conflict`).
- `begin_effect(mut tx, e, limits) !StageResult` — checks existing receipt and
  SHA-256 digest strictly before `max_receipts` so valid redeliveries never
  deadlock a full receiver.
- `claim(mut tx, stream, epoch, limits) !Delivery` — enforces one active
  `inflight` attempt per stream with checked `u32` attempt-number increment and
  owned `Delivery` lifetime past `Transaction.destroy()`.
- `confirm(mut tx, a, source, id, digest) !` — requires exact `inflight` state,
  exact `(epoch, seq, no)`, and exact SHA-256 digest; stale confirms cause zero
  mutations and repeated terminal confirms are quota-neutral.
- `recover(mut tx, epoch, max_records) !int` — chunked reconciliation of
  stale-epoch `inflight` records back to `pending` preserving `attempt_no`.
- `advance_epoch`, `current_epoch`, `read_quota`, `read_inbox_count`,
  `lookup_receipt`, `vacuum_quota_if_due`, `check_wal_record_budget`,
  `verify_and_barrier`, `reconcile_after_fence`, `count_event_states`,
  `compute_outbox_logical_digest`, `compute_inbox_logical_digest`, `list_streams`.
