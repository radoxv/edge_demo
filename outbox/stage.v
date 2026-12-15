// Transactional outbox event staging, atomic quota accounting, and vacuum cadence.
module outbox

import base.context as bctx
import base.errors
import kernels.bytes as kbytes
import storage
import storage.pages

// begin_tx opens a read-write Snapshot Isolation transaction on store.
// All transactional outbox/inbox operations require Snapshot Isolation so
// read-modify-write quota and StreamMeta updates participate in first-committer-wins
// conflict detection (Read Committed must never be used with outbox mutations).
pub fn begin_tx(mut store storage.Store, ctx &bctx.Context, durability pages.DurabilityMode) !storage.Transaction {
	return store.begin(ctx, storage.TxOptions{
		access:     .read_write
		isolation:  .snapshot_isolation
		durability: durability
	}) or { return map_storage_err(err) }
}

// commit_tx commits tx and maps underlying storage errors into edge_demo.outbox error codes.
pub fn commit_tx(mut tx storage.Transaction) !u64 {
	return tx.commit() or { return map_storage_err(err) }
}

// stage atomically records e into tx's outbox together with its identity index and
// shared namespace quota key so concurrent first-committer-wins transactions contend
// on quota and never admit more events than limits allow.
// Returns .duplicate (0 mutations) for an identical (source, id, digest),
// err_event_conflict for a conflicting digest or colliding (stream, seq),
// and err_quota_exceeded before writing anything when quota limits are reached.
pub fn stage(mut tx storage.Transaction, e EventView, limits Limits) !StageResult {
	e.validate(limits)!
	event_key := encode_event_key(e.stream, e.seq, limits.max_key_bytes)!
	defer {
		if event_key.cap > 0 {
			unsafe { event_key.free() }
		}
	}
	ident_key := encode_identity_key(e.source, e.id, limits.max_key_bytes)!
	defer {
		if ident_key.cap > 0 {
			unsafe { ident_key.free() }
		}
	}
	quota_key := encode_ns_key(key_tag_quota, default_namespace, limits.max_key_bytes)!
	defer {
		if quota_key.cap > 0 {
			unsafe { quota_key.free() }
		}
	}
	meta_key := encode_stream_meta_key(e.stream, limits.max_key_bytes)!
	defer {
		if meta_key.cap > 0 {
			unsafe { meta_key.free() }
		}
	}

	dig := compute_event_digest(e)!
	d0, d1, d2, d3 := pack_digest_words(dig)

	// 1. Check existing identity (source, id) first for idempotent duplicate vs conflict.
	mut id_res := tx.get(ident_key) or { return map_storage_err(err) }
	defer {
		id_res.destroy()
	}
	if id_res.is_found() {
		mut existing := decode_identity_record(id_res.value_view())!
		defer {
			existing.destroy()
		}
		if digest_words_equal(existing.d0, existing.d1, existing.d2, existing.d3, d0, d1,
			d2, d3) {
			return .duplicate
		}
		return errors.new_literal(err_event_conflict, .conflict, 'event identity conflict with differing digest')
	}

	// 2. Reject colliding (stream, seq) occupied by a distinct event identity.
	mut ev_res := tx.get(event_key) or { return map_storage_err(err) }
	defer {
		ev_res.destroy()
	}
	if ev_res.is_found() {
		return errors.new_literal(err_event_conflict, .conflict, 'stream sequence slot already occupied by another event')
	}

	// 3. Enforce pending count and pending bytes quotas before writing any keys.
	mut q := QuotaSnapshot{}
	mut q_res := tx.get(quota_key) or { return map_storage_err(err) }
	defer {
		q_res.destroy()
	}
	if q_res.is_found() {
		q = decode_quota_record(q_res.value_view())!
	}
	new_pending := checked_add_u64(q.pending_count, 1)!
	new_bytes := checked_add_u64(q.pending_bytes, u64(e.payload.len))!
	if new_pending > limits.max_pending || new_bytes > limits.max_pending_bytes {
		return errors.new_literal(err_quota_exceeded, .limit_exceeded, 'outbox pending quota exceeded')
	}

	// 4. Encode and write event, identity, quota, and stream meta hint in one tx.
	rec := EventRecord{
		state:         ev_state_pending
		attempt_epoch: 0
		attempt_no:    0
		seq:           e.seq
		d0:            d0
		d1:            d1
		d2:            d2
		d3:            d3
		source:        e.source
		id:            e.id
		stream:        e.stream
		payload:       e.payload
	}
	ev_bytes := encode_event_record(&rec)!
	defer {
		if ev_bytes.cap > 0 {
			unsafe { ev_bytes.free() }
		}
	}
	id_bytes := encode_identity_record(e.stream, e.seq, d0, d1, d2, d3)
	defer {
		if id_bytes.cap > 0 {
			unsafe { id_bytes.free() }
		}
	}
	new_q := QuotaSnapshot{
		pending_count:   new_pending
		pending_bytes:   new_bytes
		confirmed_count: q.confirmed_count
	}
	q_bytes := encode_quota_record(new_q)
	defer {
		if q_bytes.cap > 0 {
			unsafe { q_bytes.free() }
		}
	}

	mut sm_res := tx.get(meta_key) or { return map_storage_err(err) }
	defer {
		sm_res.destroy()
	}
	mut sm := StreamMetaRecord{
		has_inflight:    false
		inflight_seq:    0
		min_pending_seq: e.seq
	}
	if sm_res.is_found() {
		sm = decode_stream_meta_record(sm_res.value_view())!
		if e.seq < sm.min_pending_seq {
			sm.min_pending_seq = e.seq
		}
	}

	// Always write meta_key on every inserted stage so concurrent stage + fallback-scan
	// claim transactions conflict under Snapshot Isolation first-committer-wins and
	// never strand a sequence-gap insertion (Adv-C1).
	sm_bytes := encode_stream_meta_record(sm)
	defer {
		if sm_bytes.cap > 0 {
			unsafe { sm_bytes.free() }
		}
	}

	tx.put(event_key, ev_bytes) or { return map_storage_err(err) }
	tx.put(ident_key, id_bytes) or { return map_storage_err(err) }
	tx.put(quota_key, q_bytes) or { return map_storage_err(err) }
	tx.put(meta_key, sm_bytes) or { return map_storage_err(err) }
	return .inserted
}

// read_quota returns the current committed/staged outbox QuotaSnapshot inside tx.
pub fn read_quota(mut tx storage.Transaction) !QuotaSnapshot {
	quota_key := encode_ns_key(key_tag_quota, default_namespace, 0)!
	defer {
		if quota_key.cap > 0 {
			unsafe { quota_key.free() }
		}
	}
	mut res := tx.get(quota_key) or { return map_storage_err(err) }
	defer {
		res.destroy()
	}
	if !res.is_found() {
		return QuotaSnapshot{}
	}
	return decode_quota_record(res.value_view())
}

// StateCounts summarizes persisted outbox event counts by lifecycle state.
pub struct StateCounts {
pub:
	pending   u64
	inflight  u64
	confirmed u64
}

// LogicalDigestSummary carries the count and canonical identity-ordered SHA-256
// digest over all events/receipts in a store (transport-order and clock independent).
pub struct LogicalDigestSummary {
pub:
	count u64
mut:
	d0 u64
	d1 u64
	d2 u64
	d3 u64
}

// digest unpacks the 32-byte canonical logical SHA-256 digest.
pub fn (s LogicalDigestSummary) digest() [32]u8 {
	return unpack_digest_words(s.d0, s.d1, s.d2, s.d3)
}

// digest_hex formats s's digest as a 64-character lowercase hex string.
// Caller owns the returned string and must free it under -gc none.
pub fn (s LogicalDigestSummary) digest_hex() string {
	d := s.digest()
	hex_chars := '0123456789abcdef'
	mut buf := []u8{len: 64, cap: 64}
	for i := 0; i < 32; i++ {
		b := d[i]
		buf[i * 2] = hex_chars[b >> 4]
		buf[i * 2 + 1] = hex_chars[b & 0x0f]
	}
	res := buf.bytestr()
	unsafe { buf.free() }
	return res
}

// count_event_states scans all outbox event records [0x01..0x02) and tallies states.
pub fn count_event_states(mut tx storage.Transaction) !StateCounts {
	mut s_key := []u8{len: 1, cap: 1}
	s_key[0] = key_tag_event
	mut e_key := []u8{len: 1, cap: 1}
	e_key[0] = u8(key_tag_event + 1)
	defer {
		unsafe {
			s_key.free()
			e_key.free()
		}
	}
	mut cur := tx.scan(storage.inclusive_bound(s_key), storage.exclusive_bound(e_key)) or {
		return map_storage_err(err)
	}
	defer {
		cur.destroy()
	}
	mut pending := u64(0)
	mut inflight := u64(0)
	mut confirmed := u64(0)
	for {
		mut row, ok := cur.next() or { return map_storage_err(err) }
		if !ok {
			break
		}
		v := row.value_view()
		if v.len < 5 || v[0] != `E` || v[1] != `V` || v[2] != `R` || v[3] != `1` {
			row.destroy()
			return errors.new_literal(err_corrupt_record, .corrupt, 'corrupt event record in state scan')
		}
		match v[4] {
			ev_state_pending { pending++ }
			ev_state_inflight { inflight++ }
			ev_state_confirmed { confirmed++ }
			else {
				row.destroy()
				return errors.new_literal(err_corrupt_record, .corrupt, 'unknown event state in scan')
			}
		}
		row.destroy()
	}
	return StateCounts{
		pending:   pending
		inflight:  inflight
		confirmed: confirmed
	}
}

fn compute_identity_tag_digest(mut tx storage.Transaction, tag u8, is_receipt bool) !LogicalDigestSummary {
	mut s_key := []u8{len: 1, cap: 1}
	s_key[0] = tag
	mut e_key := []u8{len: 1, cap: 1}
	e_key[0] = u8(tag + 1)
	defer {
		unsafe {
			s_key.free()
			e_key.free()
		}
	}
	mut cur := tx.scan(storage.inclusive_bound(s_key), storage.exclusive_bound(e_key)) or {
		return map_storage_err(err)
	}
	defer {
		cur.destroy()
	}
	// Chain canonical per-entry SHA-256 hashes in strict sorted (source, id) key order
	// so memory stays O(1) even for 10,000+ events under -gc none!
	mut acc := [32]u8{}
	mut seed_buf := []u8{len: 4, cap: 4}
	seed_buf[0] = `E`
	seed_buf[1] = `D`
	seed_buf[2] = `L`
	seed_buf[3] = `D`
	acc = kbytes.sha256(seed_buf)
	unsafe { seed_buf.free() }

	mut count := u64(0)
	for {
		mut row, ok := cur.next() or { return map_storage_err(err) }
		if !ok {
			break
		}
		rk := row.key_view()
		rv := row.value_view()
		if rk.len < 10 {
			row.destroy()
			return errors.new_literal(err_corrupt_record, .corrupt, 'corrupt identity/receipt key')
		}
		mut d0 := u64(0)
		mut d1 := u64(0)
		mut d2 := u64(0)
		mut d3 := u64(0)
		if is_receipt {
			mut rr := decode_receipt_record(rv) or {
				row.destroy()
				return err
			}
			d0 = rr.d0
			d1 = rr.d1
			d2 = rr.d2
			d3 = rr.d3
			rr.destroy()
		} else {
			mut ir := decode_identity_record(rv) or {
				row.destroy()
				return err
			}
			d0 = ir.d0
			d1 = ir.d1
			d2 = ir.d2
			d3 = ir.d3
			ir.destroy()
		}
		suffix_len := rk.len - 1
		step_len := 32 + 4 + suffix_len + 32
		mut step := []u8{len: step_len, cap: step_len}
		for i := 0; i < 32; i++ {
			step[i] = acc[i]
		}
		put_u32_be(mut step, 32, u32(suffix_len))
		for i := 0; i < suffix_len; i++ {
			step[36 + i] = rk[1 + i]
		}
		write_digest_words(mut step, 36 + suffix_len, d0, d1, d2, d3)
		acc = kbytes.sha256(step)
		unsafe { step.free() }
		count++
		row.destroy()
	}

	// Finalize with total count commitment.
	mut fin := []u8{len: 40, cap: 40}
	for i := 0; i < 32; i++ {
		fin[i] = acc[i]
	}
	put_u64_be(mut fin, 32, count)
	final_dig := kbytes.sha256(fin)
	unsafe { fin.free() }
	f0, f1, f2, f3 := pack_digest_words(final_dig)
	return LogicalDigestSummary{
		count: count
		d0:    f0
		d1:    f1
		d2:    f2
		d3:    f3
	}
}

// compute_outbox_logical_digest hashes all sender outbox events in canonical (source, id) order.
pub fn compute_outbox_logical_digest(mut tx storage.Transaction) !LogicalDigestSummary {
	return compute_identity_tag_digest(mut tx, key_tag_identity, false)
}

// compute_inbox_logical_digest hashes all receiver inbox receipts in canonical (source, id) order.
pub fn compute_inbox_logical_digest(mut tx storage.Transaction) !LogicalDigestSummary {
	return compute_identity_tag_digest(mut tx, key_tag_receipt, true)
}

// list_streams returns up to max_streams owned stream names recorded in StreamMeta.
// Caller must free the returned []string under -gc none.
pub fn list_streams(mut tx storage.Transaction, max_streams int) ![]string {
	if max_streams <= 0 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'max_streams must be positive')
	}
	mut s_key := []u8{len: 1, cap: 1}
	s_key[0] = key_tag_stream_meta
	mut e_key := []u8{len: 1, cap: 1}
	e_key[0] = u8(key_tag_stream_meta + 1)
	defer {
		unsafe {
			s_key.free()
			e_key.free()
		}
	}
	mut cur := tx.scan(storage.inclusive_bound(s_key), storage.exclusive_bound(e_key)) or {
		return map_storage_err(err)
	}
	defer {
		cur.destroy()
	}
	mut out := []string{cap: max_streams}
	unsafe { out.flags.set(.noslices) }
	mut ok := false
	defer {
		if !ok && out.cap > 0 {
			unsafe { out.free() }
		}
	}
	for out.len < max_streams {
		mut row, has := cur.next() or { return map_storage_err(err) }
		if !has {
			break
		}
		rk := row.key_view()
		if rk.len < 6 {
			row.destroy()
			return errors.new_literal(err_corrupt_record, .corrupt, 'corrupt stream meta key')
		}
		st_len := int(get_u32_be(rk, 1))
		if rk.len != 5 + st_len {
			row.destroy()
			return errors.new_literal(err_corrupt_record, .corrupt, 'corrupt stream meta key length')
		}
		out << decode_str_from(rk, 5, st_len)
		row.destroy()
	}
	ok = true
	return out
}

// vacuum_quota_if_due triggers store.vacuum at store.current_ts() whenever
// ops_since_vacuum reaches cadence (> 0), keeping the hot quota MVCC key bounded.
pub fn vacuum_quota_if_due(mut store storage.Store, ctx &bctx.Context, ops_since_vacuum u64, cadence u64) !int {
	if cadence == 0 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'vacuum cadence must be positive')
	}
	if ops_since_vacuum < cadence {
		return 0
	}
	ts := store.current_ts()
	if ts == 0 {
		return 0
	}
	rep := store.vacuum(ctx, ts) or { return map_storage_err(err) }
	return rep.reclaimed_versions
}
