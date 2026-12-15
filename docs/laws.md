# Mathematical Laws & Invariants

1. **Key injectivity:** For any `(a1, b1) != (a2, b2)`,
   `encode_identity_key(a1, b1) != encode_identity_key(a2, b2)` because each
   segment is prefixed with its 32-bit big-endian byte length.
2. **Quota safety under concurrency:** Given 1 free pending slot and `N`
   concurrent `first_committer_wins` producers writing the shared `quota/default`
   key inside their domain transaction, at most `1` producer commits and every
   rejected producer leaves `0` domain mutations.
3. **Deadlock-free redelivery at full inbox:** For any already-recorded
   `(source, id)` with matching canonical SHA-256 digest,
   `begin_effect(tx, e, limits)` returns `.duplicate` even when
   `receipts_count == limits.max_receipts`, permitting attempt-correlated
   confirmation so sender pending quota drains to `0`.
4. **Attempt monotonicity & stale confirmation neutrality:** Each `claim`
   strictly increments `attempt.no` (`u32` checked) and binds `attempt.epoch`
   (`u64` checked). Any `confirm` with `state != inflight` or mismatching
   `(epoch, seq, no)` or `digest` performs `0` state changes and `0` quota
   decrements. Repeated terminal confirms for the winning attempt are
   quota-neutral.
5. **Single atomic CRDT full merge:** Multi-page snapshot transfers never merge
   partial pages against a full remote DVV. Local state stays at its pre-staging
   generation until all `total_pages` are durably committed and verified, at
   which point one atomic `merge_staged_snapshot` preserves all unpublished
   local writes and never resurrects compacted tombstones.
6. **Logical digest replay invariance:** The canonical SHA-256 over events
   sorted strictly by `(source, id)` is identical between sender and receiver
   and bit-identical across independent deterministic replays from the same
   seed, independent of arrival order, retries, or wall-clock time.
7. **Windowing oracle equivalence & reconstruction:** Streaming `flow.window`
   tumbling aggregates and late-event classifications match an independent
   offline Euclidean tumbling oracle and reconstruct bit-identically from
   persisted receiver records.
