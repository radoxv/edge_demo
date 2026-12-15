// Single-active-attempt stream claiming, attempt-correlated confirmation,
// chunked stale-epoch recovery, and post-fence durability barrier reconciliation.
module outbox

import base.context as bctx
import base.errors
import storage
import storage.pages

// current_epoch reads the persisted relay epoch (0 before first advance_epoch).
pub fn current_epoch(mut tx storage.Transaction) !u64 {
	ep_key := encode_ns_key(key_tag_epoch, default_namespace, 0)!
	defer {
		if ep_key.cap > 0 {
			unsafe { ep_key.free() }
		}
	}
	mut res := tx.get(ep_key) or { return map_storage_err(err) }
	defer {
		res.destroy()
	}
	if !res.is_found() {
		return 0
	}
	return decode_u64_record(res.value_view(), `E`, `P`, `R`, `1`)
}

// advance_epoch increments and persists the monotonic relay epoch with checked u64 overflow.
pub fn advance_epoch(mut tx storage.Transaction) !u64 {
	ep_key := encode_ns_key(key_tag_epoch, default_namespace, 0)!
	defer {
		if ep_key.cap > 0 {
			unsafe { ep_key.free() }
		}
	}
	mut cur := u64(0)
	mut res := tx.get(ep_key) or { return map_storage_err(err) }
	defer {
		res.destroy()
	}
	if res.is_found() {
		cur = decode_u64_record(res.value_view(), `E`, `P`, `R`, `1`)!
	}
	if cur == max_u64 {
		return errors.new_literal(err_overflow, .limit_exceeded, 'relay epoch u64 overflow')
	}
	next_ep := cur + 1
	ep_bytes := encode_u64_record(`E`, `P`, `R`, `1`, next_ep)
	defer {
		if ep_bytes.cap > 0 {
			unsafe { ep_bytes.free() }
		}
	}
	tx.put(ep_key, ep_bytes) or { return map_storage_err(err) }
	return next_ep
}

// claim transitions the lowest-sequence pending event in stream from pending -> inflight
// inside caller's short transaction, enforcing at most one active inflight attempt per stream
// and checked u32 attempt-number increment. The returned Delivery owns its payload and strings
// beyond GetResult.destroy() and Transaction.destroy().
pub fn claim(mut tx storage.Transaction, stream string, epoch u64, limits Limits) !Delivery {
	limits.validate()!
	if stream == '' {
		return errors.new_literal(err_invalid_event, .invalid_input, 'claim stream must be non-empty')
	}
	if epoch == 0 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'claim epoch must be positive')
	}
	// Fence claims against persisted active epoch so a stale worker can never claim
	// a never-attempted event after a newer worker advanced the epoch (Adv-M1).
	persisted_ep := current_epoch(mut tx)!
	if persisted_ep > epoch {
		return errors.new_literal(err_stale_attempt, .conflict, 'claim epoch is behind persisted relay epoch')
	}
	meta_key := encode_stream_meta_key(stream, limits.max_key_bytes)!
	defer {
		if meta_key.cap > 0 {
			unsafe { meta_key.free() }
		}
	}

	mut sm := StreamMetaRecord{}
	mut has_meta := false
	mut sm_res := tx.get(meta_key) or { return map_storage_err(err) }
	defer {
		sm_res.destroy()
	}
	if sm_res.is_found() {
		sm = decode_stream_meta_record(sm_res.value_view())!
		has_meta = true
		// Fast-path single active inflight check.
		if sm.has_inflight {
			inf_key := encode_event_key(stream, sm.inflight_seq, limits.max_key_bytes)!
			defer {
				if inf_key.cap > 0 {
					unsafe { inf_key.free() }
				}
			}
			mut inf_res := tx.get(inf_key) or { return map_storage_err(err) }
			defer {
				inf_res.destroy()
			}
			if inf_res.is_found() {
				mut inf_rec := decode_event_record(inf_res.value_view())!
				is_inf := inf_rec.state == ev_state_inflight
				inf_rec.destroy()
				if is_inf {
					return errors.new_literal(err_stream_inflight, .conflict, 'stream already has an active inflight attempt')
				}
			}
			sm.has_inflight = false
		}
	}

	// Fast O(1) probe at min_pending_seq when StreamMeta is present and not inflight.
	if has_meta {
		probe_key := encode_event_key(stream, sm.min_pending_seq, limits.max_key_bytes)!
		defer {
			if probe_key.cap > 0 {
				unsafe { probe_key.free() }
			}
		}
		mut p_res := tx.get(probe_key) or { return map_storage_err(err) }
		defer {
			p_res.destroy()
		}
		if p_res.is_found() {
			mut rec := decode_event_record(p_res.value_view())!
			if rec.state == ev_state_inflight {
				rec.destroy()
				return errors.new_literal(err_stream_inflight, .conflict, 'stream already has an active inflight attempt')
			}
			if rec.state == ev_state_pending {
				del := finalize_claim(mut tx, probe_key, meta_key, mut rec, sm, epoch) or {
					rec.destroy()
					return err
				}
				rec.destroy()
				return del
			}
			rec.destroy()
		}
	}

	// Fallback scan from start_seq..max_u64 to locate lowest pending event and verify 0 inflight.
	start_seq := if has_meta { sm.min_pending_seq } else { u64(0) }
	start_key := encode_event_key(stream, start_seq, limits.max_key_bytes)!
	defer {
		if start_key.cap > 0 {
			unsafe { start_key.free() }
		}
	}
	end_key := encode_event_key(stream, max_u64, limits.max_key_bytes)!
	defer {
		if end_key.cap > 0 {
			unsafe { end_key.free() }
		}
	}
	mut cur := tx.scan(storage.inclusive_bound(start_key), storage.inclusive_bound(end_key)) or {
		return map_storage_err(err)
	}
	defer {
		cur.destroy()
	}

	mut found_pending := false
	mut chosen_key := []u8{}
	mut chosen_rec := EventRecord{}
	defer {
		if chosen_key.cap > 0 {
			unsafe { chosen_key.free() }
		}
		chosen_rec.destroy()
	}

	for {
		mut row, ok := cur.next() or { return map_storage_err(err) }
		if !ok {
			break
		}
		mut rec := decode_event_record(row.value_view()) or {
			row.destroy()
			return err
		}
		if rec.state == ev_state_inflight {
			rec.destroy()
			row.destroy()
			return errors.new_literal(err_stream_inflight, .conflict, 'stream already has an active inflight attempt')
		}
		if !found_pending && rec.state == ev_state_pending {
			found_pending = true
			chosen_key = clone_bytes(row.key_view())
			chosen_rec = rec
		} else {
			rec.destroy()
		}
		row.destroy()
	}

	if !found_pending {
		return errors.new_literal(err_not_found, .not_found, 'no pending event available to claim in stream')
	}
	return finalize_claim(mut tx, chosen_key, meta_key, mut chosen_rec, sm, epoch)
}

fn finalize_claim(mut tx storage.Transaction, event_key []u8, meta_key []u8, mut rec EventRecord, sm_in StreamMetaRecord, epoch u64) !Delivery {
	if rec.attempt_no == max_u32 {
		return errors.new_literal(err_overflow, .limit_exceeded, 'event attempt number u32 overflow')
	}
	if rec.attempt_epoch > epoch {
		return errors.new_literal(err_stale_attempt, .conflict, 'claim epoch regressed below recorded event epoch')
	}
	next_no := rec.attempt_no + 1
	rec.state = ev_state_inflight
	rec.attempt_epoch = epoch
	rec.attempt_no = next_no

	ev_bytes := encode_event_record(&rec)!
	defer {
		if ev_bytes.cap > 0 {
			unsafe { ev_bytes.free() }
		}
	}
	mut sm := sm_in
	sm.has_inflight = true
	sm.inflight_seq = rec.seq
	sm.min_pending_seq = rec.seq
	sm_bytes := encode_stream_meta_record(sm)
	defer {
		if sm_bytes.cap > 0 {
			unsafe { sm_bytes.free() }
		}
	}
	tx.put(event_key, ev_bytes) or { return map_storage_err(err) }
	tx.put(meta_key, sm_bytes) or { return map_storage_err(err) }

	return Delivery{
		source_owned: clone_str_owned(rec.source)
		id_owned:     clone_str_owned(rec.id)
		stream_owned: clone_str_owned(rec.stream)
		payload:      clone_bytes(rec.payload)
		attempt_val:  Attempt{
			epoch: epoch
			seq:   rec.seq
			no:    next_no
		}
		d0:           rec.d0
		d1:           rec.d1
		d2:           rec.d2
		d3:           rec.d3
		initialized:  true
	}
}

// confirm validates exact state == inflight, exact (epoch, seq, no), and exact 32-byte
// SHA-256 digest before marking the event confirmed and decrementing pending quota.
// Stale attempt confirmations perform 0 mutations and 0 quota decrements.
// Repeated terminal confirmations matching the confirmed attempt are idempotent and quota-neutral.
pub fn confirm(mut tx storage.Transaction, a Attempt, source string, id string, digest []u8) ! {
	if !a.is_valid() {
		return errors.new_literal(err_stale_attempt, .conflict, 'invalid confirmation attempt token')
	}
	if source == '' || id == '' {
		return errors.new_literal(err_invalid_event, .invalid_input, 'confirm source and id must be non-empty')
	}
	if digest.len != 32 {
		return errors.new_literal(err_digest_mismatch, .invalid_input, 'confirm digest must be 32 bytes')
	}
	in_d0, in_d1, in_d2, in_d3 := pack_digest_slice_words(digest, 0)

	ident_key := encode_identity_key(source, id, max_i32)!
	defer {
		if ident_key.cap > 0 {
			unsafe { ident_key.free() }
		}
	}
	mut id_res := tx.get(ident_key) or { return map_storage_err(err) }
	defer {
		id_res.destroy()
	}
	if !id_res.is_found() {
		return errors.new_literal(err_not_found, .not_found, 'confirm identity not found')
	}
	mut id_rec := decode_identity_record(id_res.value_view())!
	defer {
		id_rec.destroy()
	}
	if !digest_words_equal(id_rec.d0, id_rec.d1, id_rec.d2, id_rec.d3, in_d0, in_d1, in_d2,
		in_d3) {
		return errors.new_literal(err_digest_mismatch, .conflict, 'confirm digest mismatch against identity record')
	}
	if id_rec.seq != a.seq {
		return errors.new_literal(err_stale_attempt, .conflict, 'confirm attempt seq mismatch')
	}

	event_key := encode_event_key(id_rec.stream, id_rec.seq, max_i32)!
	defer {
		if event_key.cap > 0 {
			unsafe { event_key.free() }
		}
	}
	mut ev_res := tx.get(event_key) or { return map_storage_err(err) }
	defer {
		ev_res.destroy()
	}
	if !ev_res.is_found() {
		return errors.new_literal(err_not_found, .not_found, 'confirm event record not found')
	}
	mut ev_rec := decode_event_record(ev_res.value_view())!
	defer {
		ev_rec.destroy()
	}
	if !digest_words_equal(ev_rec.d0, ev_rec.d1, ev_rec.d2, ev_rec.d3, in_d0, in_d1, in_d2,
		in_d3) {
		return errors.new_literal(err_digest_mismatch, .conflict, 'confirm digest mismatch against event record')
	}

	// Terminal confirmed state: exact matching attempt is idempotent & quota-neutral;
	// stale attempt fails closed with 0 state changes and 0 quota decrements.
	if ev_rec.state == ev_state_confirmed {
		if ev_rec.attempt_epoch == a.epoch && ev_rec.seq == a.seq && ev_rec.attempt_no == a.no {
			return
		}
		return errors.new_literal(err_stale_attempt, .conflict, 'stale confirmation for already confirmed event')
	}
	if ev_rec.state != ev_state_inflight {
		return errors.new_literal(err_stale_attempt, .conflict, 'cannot confirm non-inflight event')
	}
	if ev_rec.attempt_epoch != a.epoch || ev_rec.seq != a.seq || ev_rec.attempt_no != a.no {
		return errors.new_literal(err_stale_attempt, .conflict, 'stale attempt token in confirm')
	}

	// Read and decrement quota safely before writing confirmed state.
	quota_key := encode_ns_key(key_tag_quota, default_namespace, 0)!
	defer {
		if quota_key.cap > 0 {
			unsafe { quota_key.free() }
		}
	}
	mut q_res := tx.get(quota_key) or { return map_storage_err(err) }
	defer {
		q_res.destroy()
	}
	if !q_res.is_found() {
		return errors.new_literal(err_corrupt_record, .corrupt, 'missing outbox quota record on confirm')
	}
	q := decode_quota_record(q_res.value_view())!
	p_bytes := u64(ev_rec.payload.len)
	if q.pending_count == 0 || q.pending_bytes < p_bytes {
		return errors.new_literal(err_corrupt_record, .corrupt, 'outbox quota underflow on confirm')
	}
	new_confirmed := checked_add_u64(q.confirmed_count, 1)!
	new_q := QuotaSnapshot{
		pending_count:   q.pending_count - 1
		pending_bytes:   q.pending_bytes - p_bytes
		confirmed_count: new_confirmed
	}

	ev_rec.state = ev_state_confirmed
	ev_bytes := encode_event_record(&ev_rec)!
	defer {
		if ev_bytes.cap > 0 {
			unsafe { ev_bytes.free() }
		}
	}
	q_bytes := encode_quota_record(new_q)
	defer {
		if q_bytes.cap > 0 {
			unsafe { q_bytes.free() }
		}
	}
	tx.put(event_key, ev_bytes) or { return map_storage_err(err) }
	tx.put(quota_key, q_bytes) or { return map_storage_err(err) }

	// Clear stream inflight flag and advance min_pending_seq hint.
	meta_key := encode_stream_meta_key(ev_rec.stream, 0)!
	defer {
		if meta_key.cap > 0 {
			unsafe { meta_key.free() }
		}
	}
	mut sm := StreamMetaRecord{
		has_inflight:    false
		inflight_seq:    0
		min_pending_seq: if a.seq < max_u64 { a.seq + 1 } else { a.seq }
	}
	mut sm_res := tx.get(meta_key) or { return map_storage_err(err) }
	defer {
		sm_res.destroy()
	}
	if sm_res.is_found() {
		prev := decode_stream_meta_record(sm_res.value_view())!
		sm.has_inflight = false
		sm.inflight_seq = 0
		if a.seq == prev.min_pending_seq && a.seq < max_u64 {
			sm.min_pending_seq = a.seq + 1
		} else {
			sm.min_pending_seq = prev.min_pending_seq
		}
	}
	sm_bytes := encode_stream_meta_record(sm)
	defer {
		if sm_bytes.cap > 0 {
			unsafe { sm_bytes.free() }
		}
	}
	tx.put(meta_key, sm_bytes) or { return map_storage_err(err) }
}

// recover transitions up to max_records stale-epoch inflight records (attempt_epoch < epoch)
// back to pending, preserving attempt_no so previous attempt tokens remain permanently stale.
pub fn recover(mut tx storage.Transaction, epoch u64, max_records int) !int {
	return recover_bounded(mut tx, epoch, max_records, 0)
}

// recover_bounded transitions stale-epoch inflight records (attempt_epoch < epoch) back to
// pending subject to both max_records and max_wal_bytes (0 = unlimited bytes). Checks both
// StreamMeta and falls back to scanning event keys [0x01..0x02) so no inflight record can
// remain hidden behind missing or stale StreamMeta (Adv-M2, Adv-M4).
pub fn recover_bounded(mut tx storage.Transaction, epoch u64, max_records int, max_wal_bytes u64) !int {
	if epoch == 0 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'recover epoch must be positive')
	}
	if max_records <= 0 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'recover max_records must be positive')
	}
	persisted_ep := current_epoch(mut tx)!
	if persisted_ep > epoch {
		return errors.new_literal(err_stale_attempt, .conflict, 'recover epoch behind persisted relay epoch')
	}
	mut recovered := 0
	mut used_wal := u64(16) // KVTX header

	// Phase 1: Scan StreamMeta entries [0x08..0x09) for fast O(streams) recovery.
	mut sm_start := []u8{len: 1, cap: 1}
	sm_start[0] = key_tag_stream_meta
	mut sm_end := []u8{len: 1, cap: 1}
	sm_end[0] = u8(key_tag_stream_meta + 1)
	defer {
		unsafe {
			sm_start.free()
			sm_end.free()
		}
	}
	mut sm_cur := tx.scan(storage.inclusive_bound(sm_start), storage.exclusive_bound(sm_end)) or {
		return map_storage_err(err)
	}
	defer {
		sm_cur.destroy()
	}
	for recovered < max_records {
		mut row, ok := sm_cur.next() or { return map_storage_err(err) }
		if !ok {
			break
		}
		mut sm := decode_stream_meta_record(row.value_view()) or {
			row.destroy()
			return err
		}
		if !sm.has_inflight {
			row.destroy()
			continue
		}
		rk := row.key_view()
		if rk.len < 6 {
			row.destroy()
			return errors.new_literal(err_corrupt_record, .corrupt, 'corrupt stream meta key')
		}
		st_len_u := get_u32_be(rk, 1)
		if st_len_u == 0 || u64(rk.len - 5) != u64(st_len_u) {
			row.destroy()
			return errors.new_literal(err_corrupt_record, .corrupt, 'corrupt stream meta key length')
		}
		stream := decode_str_from(rk, 5, int(st_len_u))
		ev_key := encode_event_key(stream, sm.inflight_seq, max_i32) or {
			unsafe { stream.free() }
			row.destroy()
			return err
		}
		unsafe { stream.free() }

		mut ev_res := tx.get(ev_key) or {
			unsafe { ev_key.free() }
			row.destroy()
			return map_storage_err(err)
		}
		if ev_res.is_found() {
			mut ev_rec := decode_event_record(ev_res.value_view()) or {
				ev_res.destroy()
				unsafe { ev_key.free() }
				row.destroy()
				return err
			}
			ev_res.destroy()
			if ev_rec.state == ev_state_inflight {
				if ev_rec.attempt_epoch > epoch {
					ev_rec.destroy()
					unsafe { ev_key.free() }
					row.destroy()
					return errors.new_literal(err_stale_attempt, .conflict, 'recover epoch behind persisted inflight epoch')
				}
				if ev_rec.attempt_epoch < epoch {
					ev_rec.state = ev_state_pending
					ev_bytes := encode_event_record(&ev_rec) or {
						ev_rec.destroy()
						unsafe { ev_key.free() }
						row.destroy()
						return err
					}
					op_cost := u64(9 + ev_key.len + ev_bytes.len + 9 + rk.len + 21)
					if max_wal_bytes > 0 && recovered > 0
						&& (op_cost > max_wal_bytes || used_wal > max_wal_bytes - op_cost) {
						unsafe {
							ev_bytes.free()
							ev_key.free()
						}
						ev_rec.destroy()
						row.destroy()
						break
					}
					tx.put(ev_key, ev_bytes) or {
						unsafe { ev_bytes.free() }
						ev_rec.destroy()
						unsafe { ev_key.free() }
						row.destroy()
						return map_storage_err(err)
					}
					unsafe { ev_bytes.free() }
					sm.has_inflight = false
					sm.inflight_seq = 0
					if ev_rec.seq < sm.min_pending_seq {
						sm.min_pending_seq = ev_rec.seq
					}
					sm_bytes := encode_stream_meta_record(sm)
					tx.put(rk, sm_bytes) or {
						unsafe { sm_bytes.free() }
						ev_rec.destroy()
						unsafe { ev_key.free() }
						row.destroy()
						return map_storage_err(err)
					}
					unsafe { sm_bytes.free() }
					used_wal += op_cost
					recovered++
				}
			}
			ev_rec.destroy()
		} else {
			ev_res.destroy()
		}
		unsafe { ev_key.free() }
		row.destroy()
	}

	// Phase 2: Bidirectional event-index fallback when Phase 1 recovered 0 records,
	// repairing any inflight event whose StreamMeta was missing or inconsistent (Adv-M2).
	if recovered == 0 {
		mut ev_start := []u8{len: 1, cap: 1}
		ev_start[0] = key_tag_event
		mut ev_end := []u8{len: 1, cap: 1}
		ev_end[0] = u8(key_tag_event + 1)
		defer {
			unsafe {
				ev_start.free()
				ev_end.free()
			}
		}
		mut ev_cur := tx.scan(storage.inclusive_bound(ev_start), storage.exclusive_bound(ev_end)) or {
			return map_storage_err(err)
		}
		defer {
			ev_cur.destroy()
		}
		for recovered < max_records {
			mut row, ok := ev_cur.next() or { return map_storage_err(err) }
			if !ok {
				break
			}
			rv := row.value_view()
			if rv.len < 5 || rv[4] != ev_state_inflight {
				row.destroy()
				continue
			}
			mut ev_rec := decode_event_record(rv) or {
				row.destroy()
				return err
			}
			if ev_rec.attempt_epoch > epoch {
				ev_rec.destroy()
				row.destroy()
				return errors.new_literal(err_stale_attempt, .conflict, 'recover epoch behind persisted inflight epoch')
			}
			if ev_rec.attempt_epoch < epoch {
				ev_rec.state = ev_state_pending
				ev_bytes := encode_event_record(&ev_rec) or {
					ev_rec.destroy()
					row.destroy()
					return err
				}
				mk := encode_stream_meta_key(ev_rec.stream, 0) or {
					unsafe { ev_bytes.free() }
					ev_rec.destroy()
					row.destroy()
					return err
				}
				op_cost := u64(9 + row.key_view().len + ev_bytes.len + 9 + mk.len + 21)
				if max_wal_bytes > 0 && recovered > 0
					&& (op_cost > max_wal_bytes || used_wal > max_wal_bytes - op_cost) {
					unsafe {
						mk.free()
						ev_bytes.free()
					}
					ev_rec.destroy()
					row.destroy()
					break
				}
				tx.put(row.key_view(), ev_bytes) or {
					unsafe {
						mk.free()
						ev_bytes.free()
					}
					ev_rec.destroy()
					row.destroy()
					return map_storage_err(err)
				}
				unsafe { ev_bytes.free() }
				mut sm := StreamMetaRecord{
					has_inflight:    false
					inflight_seq:    0
					min_pending_seq: ev_rec.seq
				}
				mut sm_r := tx.get(mk) or {
					unsafe { mk.free() }
					ev_rec.destroy()
					row.destroy()
					return map_storage_err(err)
				}
				if sm_r.is_found() {
					prev := decode_stream_meta_record(sm_r.value_view()) or {
						sm_r.destroy()
						unsafe { mk.free() }
						ev_rec.destroy()
						row.destroy()
						return err
					}
					if prev.min_pending_seq < sm.min_pending_seq {
						sm.min_pending_seq = prev.min_pending_seq
					}
				}
				sm_r.destroy()
				sm_b := encode_stream_meta_record(sm)
				tx.put(mk, sm_b) or {
					unsafe {
						sm_b.free()
						mk.free()
					}
					ev_rec.destroy()
					row.destroy()
					return map_storage_err(err)
				}
				unsafe {
					sm_b.free()
					mk.free()
				}
				used_wal += op_cost
				recovered++
			}
			ev_rec.destroy()
			row.destroy()
		}
	}
	return recovered
}

// verify_and_barrier executes the Adv-C2 post-reopen reconciliation protocol on an
// already-reopened Store: verifies whether (source, id) survived with expected_digest,
// advances the epoch if requested, and commits a non-empty transactional durability
// barrier key so WAL sync health is proven before resuming publish/confirm.
pub fn verify_and_barrier(mut store storage.Store, ctx &bctx.Context, tx_opts storage.TxOptions, source string, id string, expected_digest []u8, limits Limits) !ReconcileResult {
	limits.validate()!
	if source == '' || id == '' {
		return errors.new_literal(err_invalid_event, .invalid_input, 'reconcile source and id must be non-empty')
	}
	if expected_digest.len != 32 {
		return errors.new_literal(err_digest_mismatch, .invalid_input, 'reconcile expected_digest must be 32 bytes')
	}
	exp_d0, exp_d1, exp_d2, exp_d3 := pack_digest_slice_words(expected_digest, 0)

	ident_key := encode_identity_key(source, id, limits.max_key_bytes)!
	defer {
		if ident_key.cap > 0 {
			unsafe { ident_key.free() }
		}
	}
	barrier_key := encode_ns_key(key_tag_barrier, default_namespace, limits.max_key_bytes)!
	defer {
		if barrier_key.cap > 0 {
			unsafe { barrier_key.free() }
		}
	}

	mut tx := store.begin(ctx, tx_opts) or { return map_storage_err(err) }
	defer {
		tx.destroy()
	}

	mut found := false
	mut matched := false
	mut state := EventState.unset

	mut id_res := tx.get(ident_key) or { return map_storage_err(err) }
	defer {
		id_res.destroy()
	}
	if id_res.is_found() {
		mut id_rec := decode_identity_record(id_res.value_view())!
		defer {
			id_rec.destroy()
		}
		ev_key := encode_event_key(id_rec.stream, id_rec.seq, limits.max_key_bytes)!
		defer {
			if ev_key.cap > 0 {
				unsafe { ev_key.free() }
			}
		}
		mut ev_res := tx.get(ev_key) or { return map_storage_err(err) }
		defer {
			ev_res.destroy()
		}
		if !ev_res.is_found() {
			return errors.new_literal(err_corrupt_record, .corrupt, 'identity record missing referenced event record')
		}
		mut ev_rec := decode_event_record(ev_res.value_view())!
		defer {
			ev_rec.destroy()
		}
		found = true
		state = event_state_from_byte(ev_rec.state)
		recomputed := compute_event_digest(EventView{
			source:  ev_rec.source
			id:      ev_rec.id
			stream:  ev_rec.stream
			seq:     ev_rec.seq
			payload: ev_rec.payload
		})!
		r0, r1, r2, r3 := pack_digest_words(recomputed)
		fields_ok := ev_rec.source == source && ev_rec.id == id && ev_rec.stream == id_rec.stream
			&& ev_rec.seq == id_rec.seq
		id_ok := digest_words_equal(id_rec.d0, id_rec.d1, id_rec.d2, id_rec.d3, exp_d0,
			exp_d1, exp_d2, exp_d3)
		ev_ok := digest_words_equal(ev_rec.d0, ev_rec.d1, ev_rec.d2, ev_rec.d3, exp_d0,
			exp_d1, exp_d2, exp_d3)
		recomp_ok := digest_words_equal(r0, r1, r2, r3, exp_d0, exp_d1, exp_d2, exp_d3)
		matched = fields_ok && id_ok && ev_ok && recomp_ok
	}

	// Advance epoch and write a non-empty barrier record to force a verified WAL sync.
	new_ep := advance_epoch(mut tx)!
	mut barrier_seq := u64(0)
	mut b_res := tx.get(barrier_key) or { return map_storage_err(err) }
	defer {
		b_res.destroy()
	}
	if b_res.is_found() {
		barrier_seq = decode_u64_record(b_res.value_view(), `B`, `A`, `R`, `1`)!
	}
	next_barrier := checked_add_u64(barrier_seq, 1)!
	b_bytes := encode_u64_record(`B`, `A`, `R`, `1`, next_barrier)
	defer {
		if b_bytes.cap > 0 {
			unsafe { b_bytes.free() }
		}
	}
	tx.put(barrier_key, b_bytes) or { return map_storage_err(err) }
	commit_ts := tx.commit() or { return map_storage_err(err) }

	return ReconcileResult{
		found:           found
		digest_matched:  matched
		state:           state
		barrier_commit:  commit_ts
		recovered_epoch: new_ep
	}
}

// reconcile_after_fence closes a fenced file-backed Store, reopens dir_path cleanly,
// verifies (source, id) + recomputed expected_digest, and commits a non-empty fsync
// durability barrier before replacing store in place (Adv-C2).
pub fn reconcile_after_fence(mut store storage.Store, ctx &bctx.Context, dir_path string, cfg storage.StoreConfig, durability pages.DurabilityMode, source string, id string, expected_digest []u8, limits Limits) !ReconcileResult {
	if durability != .fsync_data && durability != .fsync_full {
		return errors.new_literal(err_invalid_config, .invalid_input, 'post-fence durability barrier requires fsync_data or fsync_full')
	}
	store.close() or { errors.destroy_error(err) }
	store.destroy()
	mut reopened := storage.open_file(dir_path, cfg) or { return map_storage_err(err) }
	opts := storage.TxOptions{
		access:     .read_write
		isolation:  .snapshot_isolation
		durability: durability
	}
	res := verify_and_barrier(mut reopened, ctx, opts, source, id, expected_digest, limits) or {
		reopened.close() or { errors.destroy_error(err) }
		reopened.destroy()
		return err
	}
	store = reopened
	return res
}
