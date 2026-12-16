module outbox

import base.context as bctx
import base.errors
import os
import storage
import storage.pages
import sync.stdatomic

fn make_store_cfg(max_wal_record u64) storage.StoreConfig {
	return storage.StoreConfig{
		page_size:             4096
		max_pages:             256
		max_wal_record_bytes:  max_wal_record
		max_wal_bytes:         1_048_576
		max_keys:              512
		max_versions_per_key:  32
		max_active_snapshots:  16
		max_active_txs:        16
		max_savepoints_per_tx: 4
		max_key_bytes:         128
		max_value_bytes:       2048
		max_scan_rows:         512
		durability:            .memory_only
		checksum:              .crc32c
		recovery:              .truncate_corrupt_tail
		conflict_policy:       .first_committer_wins
		zero_on_free:          true
	}
}

fn make_file_store_cfg() storage.StoreConfig {
	return storage.StoreConfig{
		page_size:             4096
		max_pages:             256
		max_wal_record_bytes:  8192
		max_wal_bytes:         1_048_576
		max_keys:              512
		max_versions_per_key:  32
		max_active_snapshots:  16
		max_active_txs:        16
		max_savepoints_per_tx: 4
		max_key_bytes:         128
		max_value_bytes:       2048
		max_scan_rows:         512
		durability:            .fsync_data
		checksum:              .crc32c
		recovery:              .truncate_corrupt_tail
		conflict_policy:       .first_committer_wins
		zero_on_free:          true
	}
}

fn rw_mem_opts() storage.TxOptions {
	return storage.TxOptions{
		access:     .read_write
		isolation:  .snapshot_isolation
		durability: .memory_only
	}
}

fn default_limits() Limits {
	return Limits{
		max_key_bytes:     128
		max_payload_bytes: 1024
		max_pending:       10
		max_pending_bytes: 4096
		max_receipts:      10
	}
}

fn make_bytes(s string) []u8 {
	mut b := []u8{len: s.len, cap: s.len}
	for i := 0; i < s.len; i++ {
		b[i] = s[i]
	}
	return b
}

fn digest_to_slice(d [32]u8) []u8 {
	mut out := []u8{len: 32, cap: 32}
	for i := 0; i < 32; i++ {
		out[i] = d[i]
	}
	return out
}

fn unlink_store_file(dir string, name string) {
	p := '${dir}${os.path_separator}${name}'
	defer {
		unsafe { p.free() }
	}
	$if !windows {
		mut cbuf := []u8{len: p.len + 1, cap: p.len + 1}
		for i := 0; i < p.len; i++ {
			cbuf[i] = p[i]
		}
		cbuf[p.len] = 0
		unsafe {
			_ = C.remove(&char(cbuf.data))
			cbuf.free()
		}
	} $else {
		os.rm(p) or {}
	}
}

fn cleanup_dir(dir string) {
	unlink_store_file(dir, 'data.pages')
	unlink_store_file(dir, 'store.wal')
	unlink_store_file(dir, 'store.lock')
	$if !windows {
		mut cbuf := []u8{len: dir.len + 1, cap: dir.len + 1}
		for i := 0; i < dir.len; i++ {
			cbuf[i] = dir[i]
		}
		cbuf[dir.len] = 0
		unsafe {
			_ = C.rmdir(&char(cbuf.data))
			cbuf.free()
		}
	} $else {
		os.rmdir(dir) or {}
	}
}

fn test_key_encoding_unambiguous_and_bounded() ! {
	k1 := encode_identity_key('a/b', 'c', 128)!
	k2 := encode_identity_key('a', 'b/c', 128)!
	defer {
		unsafe {
			k1.free()
			k2.free()
		}
	}
	assert !pages.equal_bytes(k1, k2)

	if bad := encode_identity_key('very-long-source-name', 'very-long-id-name', 20) {
		unsafe { bad.free() }
		assert false
	} else {
		assert errors.code_of(err) == err_key_too_large
		errors.destroy_error(err)
	}
}

fn test_stage_duplicate_conflict_quota_and_wal_budget() ! {
	mut st := storage.open_memory(make_store_cfg(8192))!
	defer {
		st.destroy()
	}
	ctx := bctx.background()
	lim := Limits{
		max_key_bytes:     128
		max_payload_bytes: 64
		max_pending:       2
		max_pending_bytes: 20
		max_receipts:      2
	}
	p1 := make_bytes('hello-01')
	p2 := make_bytes('hello-02')
	p3 := make_bytes('hello-99')
	defer {
		unsafe {
			p1.free()
			p2.free()
			p3.free()
		}
	}

	ev1 := EventView{
		source:  'sensor-a'
		id:      'evt-1'
		stream:  's0'
		seq:     1
		payload: p1
	}
	needed := check_wal_record_budget(ev1, 8192)!
	assert needed >= stage_wal_overhead_bytes
	if _ := check_wal_record_budget(ev1, 64) {
		assert false
	} else {
		assert errors.code_of(err) == err_wal_budget_exceeded
		errors.destroy_error(err)
	}

	mut tx := st.begin(&ctx, rw_mem_opts())!
	r1 := stage(mut tx, ev1, lim)!
	assert r1 == .inserted
	// Exact duplicate returns .duplicate without double-counting quota.
	r_dup := stage(mut tx, ev1, lim)!
	assert r_dup == .duplicate
	// Same (source, id) with differing payload -> err_event_conflict.
	ev1_bad := EventView{
		source:  'sensor-a'
		id:      'evt-1'
		stream:  's0'
		seq:     1
		payload: p3
	}
	if _ := stage(mut tx, ev1_bad, lim) {
		assert false
	} else {
		assert errors.code_of(err) == err_event_conflict
		errors.destroy_error(err)
	}
	_ = tx.commit()!
	tx.destroy()

	// Second event fills pending count == 2 (bytes = 16 <= 20).
	mut tx2 := st.begin(&ctx, rw_mem_opts())!
	r2 := stage(mut tx2, EventView{
		source:  'sensor-a'
		id:      'evt-2'
		stream:  's0'
		seq:     2
		payload: p2
	}, lim)!
	assert r2 == .inserted
	_ = tx2.commit()!
	tx2.destroy()

	// Third event exceeds max_pending == 2 -> fails BEFORE domain mutation commit.
	mut tx3 := st.begin(&ctx, rw_mem_opts())!
	if _ := stage(mut tx3, EventView{
		source:  'sensor-a'
		id:      'evt-3'
		stream:  's0'
		seq:     3
		payload: p3
	}, lim) {
		assert false
	} else {
		assert errors.code_of(err) == err_quota_exceeded
		errors.destroy_error(err)
	}
	tx3.rollback()!
	tx3.destroy()

	// Verify WAL record limit (40008 err_disk_full) on undersized store leaves 0 mutations.
	mut tiny := storage.open_memory(make_store_cfg(128))!
	defer {
		tiny.destroy()
	}
	mut ttx := tiny.begin(&ctx, rw_mem_opts())!
	_ = stage(mut ttx, ev1, default_limits())!
	if _ := ttx.commit() {
		assert false
	} else {
		assert errors.code_of(err) == storage.err_disk_full
		errors.destroy_error(err)
	}
	ttx.destroy()
	mut qtx := tiny.begin(&ctx, rw_mem_opts())!
	q_after := read_quota(mut qtx)!
	assert q_after.pending_count == 0
	qtx.rollback()!
	qtx.destroy()
}

struct ConcurrentProducerArgs {
mut:
	store     storage.Store
	idx       int
	admitted  &u64
	conflicts &u64
}

fn concurrent_producer_worker(args_in &ConcurrentProducerArgs) {
	mut args := unsafe { args_in }
	ctx := bctx.background()
	lim := Limits{
		max_key_bytes:     128
		max_payload_bytes: 64
		max_pending:       1
		max_pending_bytes: 256
		max_receipts:      4
	}
	p := make_bytes('concurrent-payload')
	defer {
		unsafe { p.free() }
	}
	dom_k := if args.idx == 0 { make_bytes('domain/p0') } else { make_bytes('domain/p1') }
	defer {
		unsafe { dom_k.free() }
	}
	ev := EventView{
		source:  'prod'
		id:      if args.idx == 0 { 'c-0' } else { 'c-1' }
		stream:  's-conc'
		seq:     u64(args.idx + 1)
		payload: p
	}
	mut tx := args.store.begin(&ctx, rw_mem_opts()) or {
		errors.destroy_error(err)
		return
	}
	defer {
		tx.destroy()
	}
	_ = stage(mut tx, ev, lim) or {
		errors.destroy_error(err)
		stdatomic.add_u64(args.conflicts, 1)
		return
	}
	tx.put(dom_k, p) or {
		errors.destroy_error(err)
		return
	}
	_ = tx.commit() or {
		errors.destroy_error(err)
		stdatomic.add_u64(args.conflicts, 1)
		return
	}
	stdatomic.add_u64(args.admitted, 1)
}

fn test_concurrent_producers_single_slot_quota_exclusion() ! {
	// Run 12 rounds of two concurrent producers racing for 1 remaining quota slot.
	for round := 0; round < 12; round++ {
		mut st := storage.open_memory(make_store_cfg(8192))!
		mut admitted := u64(0)
		mut conflicts := u64(0)
		mut a0 := &ConcurrentProducerArgs{
			store:     st.clone_handle()!
			idx:       0
			admitted:  &admitted
			conflicts: &conflicts
		}
		mut a1 := &ConcurrentProducerArgs{
			store:     st.clone_handle()!
			idx:       1
			admitted:  &admitted
			conflicts: &conflicts
		}
		t0 := spawn concurrent_producer_worker(a0)
		t1 := spawn concurrent_producer_worker(a1)
		t0.wait()
		t1.wait()
		a0.store.destroy()
		a1.store.destroy()
		unsafe {
			free(a0)
			free(a1)
		}

		assert admitted <= 1
		assert admitted + conflicts == 2

		ctx := bctx.background()
		mut rtx := st.begin(&ctx, rw_mem_opts())!
		q := read_quota(mut rtx)!
		assert q.pending_count == admitted
		// Verify excluded producer left 0 domain writes!
		dk0 := make_bytes('domain/p0')
		dk1 := make_bytes('domain/p1')
		mut g0 := rtx.get(dk0)!
		mut g1 := rtx.get(dk1)!
		mut dom_count := u64(0)
		if g0.is_found() {
			dom_count++
		}
		if g1.is_found() {
			dom_count++
		}
		assert dom_count == admitted
		g0.destroy()
		g1.destroy()
		unsafe {
			dk0.free()
			dk1.free()
		}
		rtx.rollback()!
		rtx.destroy()
		st.destroy()
	}
}

fn test_begin_effect_full_max_receipts_redelivery_adv_c3() ! {
	mut st := storage.open_memory(make_store_cfg(8192))!
	defer {
		st.destroy()
	}
	ctx := bctx.background()
	lim := Limits{
		max_key_bytes:     128
		max_payload_bytes: 64
		max_pending:       10
		max_pending_bytes: 1024
		max_receipts:      1
	}
	p1 := make_bytes('payload-1')
	p2 := make_bytes('payload-2')
	defer {
		unsafe {
			p1.free()
			p2.free()
		}
	}
	ev1 := EventView{
		source:  'src'
		id:      'id-1'
		stream:  'st-1'
		seq:     1
		payload: p1
	}
	// Fill receiver to max_receipts == 1.
	mut tx1 := st.begin(&ctx, rw_mem_opts())!
	assert begin_effect(mut tx1, ev1, lim)! == .inserted
	_ = tx1.commit()!
	tx1.destroy()

	// New event while full must fail with err_quota_exceeded.
	mut tx2 := st.begin(&ctx, rw_mem_opts())!
	if _ := begin_effect(mut tx2, EventView{
		source:  'src'
		id:      'id-2'
		stream:  'st-1'
		seq:     2
		payload: p2
	}, lim) {
		assert false
	} else {
		assert errors.code_of(err) == err_quota_exceeded
		errors.destroy_error(err)
	}
	tx2.rollback()!
	tx2.destroy()

	// Adv-C3: Valid redelivery of ev1 WHILE AT max_receipts MUST return .duplicate!
	mut tx3 := st.begin(&ctx, rw_mem_opts())!
	assert begin_effect(mut tx3, ev1, lim)! == .duplicate
	// Conflicting digest for ev1 while full MUST return err_event_conflict!
	if _ := begin_effect(mut tx3, EventView{
		source:  'src'
		id:      'id-1'
		stream:  'st-1'
		seq:     1
		payload: p2
	}, lim) {
		assert false
	} else {
		assert errors.code_of(err) == err_event_conflict
		errors.destroy_error(err)
	}
	assert read_inbox_count(mut tx3)! == 1
	tx3.rollback()!
	tx3.destroy()
}

fn test_claim_delivery_lifetime_confirm_stale_and_recover() ! {
	mut st := storage.open_memory(make_store_cfg(8192))!
	defer {
		st.destroy()
	}
	ctx := bctx.background()
	lim := default_limits()
	p1 := make_bytes('event-body-alpha')
	p2 := make_bytes('event-body-beta')
	defer {
		unsafe {
			p1.free()
			p2.free()
		}
	}

	// Stage two events on stream s0.
	mut stx := st.begin(&ctx, rw_mem_opts())!
	ep1 := advance_epoch(mut stx)!
	assert ep1 == 1
	assert stage(mut stx, EventView{
		source:  'src'
		id:      'e1'
		stream:  's0'
		seq:     1
		payload: p1
	}, lim)! == .inserted
	assert stage(mut stx, EventView{
		source:  'src'
		id:      'e2'
		stream:  's0'
		seq:     2
		payload: p2
	}, lim)! == .inserted
	_ = stx.commit()!
	stx.destroy()

	// Claim in a short transaction, destroy tx, THEN inspect Delivery.event_view() (vlang/v#32124 LSan probe).
	mut del1 := Delivery{}
	{
		mut ctx_tx := st.begin(&ctx, rw_mem_opts())!
		del1 = claim(mut ctx_tx, 's0', ep1, lim)!
		// Second claim on same stream while inflight -> err_stream_inflight!
		if mut dup_del := claim(mut ctx_tx, 's0', ep1, lim) {
			dup_del.destroy()
			assert false
		} else {
			assert errors.code_of(err) == err_stream_inflight
			errors.destroy_error(err)
		}
		_ = ctx_tx.commit()!
		ctx_tx.destroy()
	}
	// Tx is now destroyed; Delivery must still own valid strings & payload!
	ev_v := del1.event_view()!
	att1 := del1.attempt()!
	dig1 := digest_to_slice(del1.digest())
	defer {
		unsafe { dig1.free() }
	}
	assert ev_v.source == 'src' && ev_v.id == 'e1' && ev_v.stream == 's0'
	assert pages.equal_bytes(ev_v.payload, p1)
	assert att1.epoch == 1 && att1.seq == 1 && att1.no == 1
	del1.destroy()

	// Crash + restart in epoch 2 -> recover resets e1 inflight -> pending (preserving attempt_no == 1).
	mut rtx := st.begin(&ctx, rw_mem_opts())!
	ep2 := advance_epoch(mut rtx)!
	assert ep2 == 2
	rec_cnt := recover(mut rtx, ep2, 16)!
	assert rec_cnt == 1
	_ = rtx.commit()!
	rtx.destroy()

	// Claim e1 again in epoch 2 -> attempt_no must increment to 2.
	mut ctx2 := st.begin(&ctx, rw_mem_opts())!
	mut del2 := claim(mut ctx2, 's0', ep2, lim)!
	att2 := del2.attempt()!
	assert att2.epoch == 2 && att2.seq == 1 && att2.no == 2
	_ = ctx2.commit()!
	ctx2.destroy()
	del2.destroy()

	// Stale confirmation from att1 MUST fail with 0 mutations and 0 quota decrements!
	mut c_stale := st.begin(&ctx, rw_mem_opts())!
	if _ := confirm(mut c_stale, att1, 'src', 'e1', dig1) {
		assert false
	} else {
		assert errors.code_of(err) == err_stale_attempt
		errors.destroy_error(err)
	}
	q_before := read_quota(mut c_stale)!
	assert q_before.pending_count == 2
	assert q_before.pending_bytes == u64(p1.len + p2.len)
	c_stale.rollback()!
	c_stale.destroy()

	// Valid confirmation from att2 decrements pending quota cleanly.
	mut c_ok := st.begin(&ctx, rw_mem_opts())!
	confirm(mut c_ok, att2, 'src', 'e1', dig1)!
	// Repeated terminal confirm with att2 is idempotent and quota-neutral!
	confirm(mut c_ok, att2, 'src', 'e1', dig1)!
	q_after := read_quota(mut c_ok)!
	assert q_after.pending_count == 1
	assert q_after.pending_bytes == u64(p2.len)
	assert q_after.confirmed_count == 1
	_ = c_ok.commit()!
	c_ok.destroy()

	// Stale attempt against already-confirmed e1 also leaves quota untouched.
	mut c_stale2 := st.begin(&ctx, rw_mem_opts())!
	if _ := confirm(mut c_stale2, att1, 'src', 'e1', dig1) {
		assert false
	} else {
		assert errors.code_of(err) == err_stale_attempt
		errors.destroy_error(err)
	}
	q_final := read_quota(mut c_stale2)!
	assert q_final.pending_count == 1 && q_final.confirmed_count == 1
	c_stale2.rollback()!
	c_stale2.destroy()
}

fn test_reconcile_after_fence_io_sync_error_adv_c2() ! {
	tmp_base := os.temp_dir()
	dir := '${tmp_base}${os.path_separator}edge_demo_outbox_fence_test'
	defer {
		cleanup_dir(dir)
		unsafe { dir.free() }
	}
	cleanup_dir(dir)

	cfg := make_file_store_cfg()
	lim := default_limits()
	ctx := bctx.background()
	opts := storage.TxOptions{
		access:     .read_write
		isolation:  .snapshot_isolation
		durability: .fsync_data
	}
	p := make_bytes('fenced-event-payload')
	defer {
		unsafe { p.free() }
	}
	ev := EventView{
		source:  'edge-node-1'
		id:      'fence-1'
		stream:  's-fence'
		seq:     1
		payload: p
	}
	dig_arr := compute_event_digest(ev)!
	dig := digest_to_slice(dig_arr)
	defer {
		unsafe { dig.free() }
	}

	mut fst := storage.open_file(dir, cfg)!
	defer {
		fst.destroy()
	}
	// Seed store with epoch 1 first.
	mut tx0 := fst.begin(&ctx, opts)!
	_ = advance_epoch(mut tx0)!
	_ = tx0.commit()!
	tx0.destroy()

	// Inject post-write WAL io_sync_error on stage commit -> fences store!
	fst.set_wal_fault(pages.FaultSpec{
		kind:      .io_sync_error
		lifetime:  .one_shot
		after_ops: 1
	})!
	mut tx1 := fst.begin(&ctx, opts)!
	_ = stage(mut tx1, ev, lim)!
	if _ := tx1.commit() {
		assert false
	} else {
		assert errors.code_of(err) == storage.err_io_failed
		errors.destroy_error(err)
	}
	tx1.destroy()
	assert fst.stats().fenced

	// Reconcile closes fenced handle, reopens dir, verifies (source, id) + digest,
	// and commits a non-empty durability barrier before allowing normal operations!
	rec := reconcile_after_fence(mut fst, &ctx, dir, cfg, .fsync_data, 'edge-node-1',
		'fence-1', dig, lim)!
	assert rec.found && rec.digest_matched
	assert rec.state == .pending
	assert rec.barrier_commit > 0
	assert rec.recovered_epoch == 2
	assert !fst.stats().fenced

	// Vacuum helper runs cleanly on reopened store.
	_ = vacuum_quota_if_due(mut fst, &ctx, 32, 32)!
	fst.close()!
}

fn test_epoch_and_attempt_overflow_rejected() ! {
	mut st := storage.open_memory(make_store_cfg(8192))!
	defer {
		st.destroy()
	}
	ctx := bctx.background()
	lim := default_limits()

	// Write max_u64 into epoch key -> advance_epoch must return err_overflow.
	mut tx := st.begin(&ctx, rw_mem_opts())!
	ep_k := encode_ns_key(key_tag_epoch, default_namespace, 128)!
	ep_v := encode_u64_record(`E`, `P`, `R`, `1`, max_u64)
	tx.put(ep_k, ep_v)!
	unsafe {
		ep_k.free()
		ep_v.free()
	}
	if _ := advance_epoch(mut tx) {
		assert false
	} else {
		assert errors.code_of(err) == err_overflow
		errors.destroy_error(err)
	}

	// Write pending event with attempt_no == max_u32 -> claim must return err_overflow.
	p := make_bytes('ovf')
	defer {
		unsafe { p.free() }
	}
	ev := EventView{
		source:  'src'
		id:      'ovf-1'
		stream:  's-ovf'
		seq:     1
		payload: p
	}
	dig := compute_event_digest(ev)!
	d0, d1, d2, d3 := pack_digest_words(dig)
	rec := EventRecord{
		state:         ev_state_pending
		attempt_epoch: 1
		attempt_no:    max_u32
		seq:           1
		d0:            d0
		d1:            d1
		d2:            d2
		d3:            d3
		source:        'src'
		id:            'ovf-1'
		stream:        's-ovf'
		payload:       p
	}
	ev_k := encode_event_key('s-ovf', 1, 128)!
	ev_v := encode_event_record(&rec)!
	tx.put(ev_k, ev_v)!
	unsafe {
		ev_k.free()
		ev_v.free()
	}
	if mut d := claim(mut tx, 's-ovf', max_u64, lim) {
		d.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_overflow
		errors.destroy_error(err)
	}
	tx.rollback()!
	tx.destroy()
}

fn test_concurrent_sequence_gap_stage_vs_claim_adv_c1() ! {
	// Reproduce exact Adv-C1 scenario: seq 1 confirmed (min_pending_seq=2), seq 10 pending.
	// Tx A starts claiming seq 10 (fallback scan) while concurrent Tx B stages seq 5.
	// Both touch StreamMeta under Snapshot Isolation -> one MUST conflict so seq 5 is NEVER stranded!
	mut st := storage.open_memory(make_store_cfg(8192))!
	defer {
		st.destroy()
	}
	ctx := bctx.background()
	lim := default_limits()
	p := make_bytes('gap-payload')
	defer {
		unsafe { p.free() }
	}

	// Stage seq 1 and seq 10, then claim & confirm seq 1 so min_pending_seq becomes 2.
	mut tx0 := begin_tx(mut st, &ctx, .memory_only)!
	ep1 := advance_epoch(mut tx0)!
	_ = stage(mut tx0, EventView{ source: 's', id: 'id-1', stream: 'sgap', seq: 1, payload: p },
		lim)!
	_ = stage(mut tx0, EventView{ source: 's', id: 'id-10', stream: 'sgap', seq: 10, payload: p },
		lim)!
	mut d1 := claim(mut tx0, 'sgap', ep1, lim)!
	att1 := d1.attempt()!
	dig1 := digest_to_slice(d1.digest())
	d1.destroy()
	confirm(mut tx0, att1, 's', 'id-1', dig1)!
	unsafe { dig1.free() }
	_ = commit_tx(mut tx0)!
	tx0.destroy()

	// Concurrent Snapshot Isolation Tx A (claims seq 10) and Tx B (stages seq 5).
	mut tx_a := begin_tx(mut st, &ctx, .memory_only)!
	mut tx_b := begin_tx(mut st, &ctx, .memory_only)!
	mut d10 := claim(mut tx_a, 'sgap', ep1, lim)!
	assert d10.attempt()!.seq == 10
	d10.destroy()
	_ = stage(mut tx_b, EventView{ source: 's', id: 'id-5', stream: 'sgap', seq: 5, payload: p },
		lim)!

	// Commit A first -> B MUST fail with err_storage_conflict (never silently strand seq 5!).
	_ = commit_tx(mut tx_a)!
	tx_a.destroy()
	if _ := commit_tx(mut tx_b) {
		tx_b.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_storage_conflict
		errors.destroy_error(err)
	}
	tx_b.destroy()

	// Retry staging seq 5 cleanly -> lowers min_pending_seq to 5; confirming seq 10 does NOT skip seq 5!
	mut tx_b2 := begin_tx(mut st, &ctx, .memory_only)!
	_ = stage(mut tx_b2, EventView{ source: 's', id: 'id-5', stream: 'sgap', seq: 5, payload: p },
		lim)!
	_ = commit_tx(mut tx_b2)!
	tx_b2.destroy()

	// Also verify stale-epoch claim fencing (Adv-M1) & byte-bounded recovery (Adv-M4).
	mut tx_ep := begin_tx(mut st, &ctx, .memory_only)!
	ep2 := advance_epoch(mut tx_ep)!
	assert ep2 == 2
	if mut bad_d := claim(mut tx_ep, 'sgap', ep1, lim) {
		bad_d.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_stale_attempt
		errors.destroy_error(err)
	}
	rec_n := recover_bounded(mut tx_ep, ep2, 16, 4096)!
	assert rec_n == 1
	mut d5 := claim(mut tx_ep, 'sgap', ep2, lim)!
	assert d5.attempt()!.seq == 5
	d5.destroy()
	_ = commit_tx(mut tx_ep)!
	tx_ep.destroy()
}

struct BarrierProducerArgs {
mut:
	store         storage.Store
	idx           int
	max_pend      u64
	ready         &u64
	go_flag       &u64
	admitted      &u64
	admitted_mask &u64
	conflicts     &u64
	unexpected    &u64
}

fn barrier_producer_worker(args_in &BarrierProducerArgs) {
	mut args := unsafe { args_in }
	ctx := bctx.background()
	lim := Limits{
		max_key_bytes:     128
		max_payload_bytes: 64
		max_pending:       args.max_pend
		max_pending_bytes: 1024
		max_receipts:      8
	}
	p := make_bytes('barrier-payload')
	defer {
		unsafe { p.free() }
	}
	id_s := match args.idx {
		0 { 'b-0' }
		1 { 'b-1' }
		2 { 'b-2' }
		else { 'b-3' }
	}
	dom_s := match args.idx {
		0 { 'dom/b0' }
		1 { 'dom/b1' }
		2 { 'dom/b2' }
		else { 'dom/b3' }
	}
	dom_k := make_bytes(dom_s)
	defer {
		unsafe { dom_k.free() }
	}
	ev := EventView{
		source:  'barrier-prod'
		id:      id_s
		stream:  's-bar'
		seq:     u64(args.idx + 1)
		payload: p
	}
	// Acquire snapshot BEFORE barrier release to maximize simultaneous commit() contention (Adv-N2).
	mut tx := args.store.begin(&ctx, rw_mem_opts()) or {
		errors.destroy_error(err)
		stdatomic.add_u64(args.unexpected, 1)
		stdatomic.add_u64(args.ready, 1)
		return
	}
	defer {
		tx.destroy()
	}
	stdatomic.add_u64(args.ready, 1)
	for stdatomic.load_u64(args.go_flag) == 0 {
	}
	_ = stage(mut tx, ev, lim) or {
		c := errors.code_of(err)
		errors.destroy_error(err)
		if c == err_quota_exceeded || c == err_storage_conflict {
			stdatomic.add_u64(args.conflicts, 1)
		} else {
			stdatomic.add_u64(args.unexpected, 1)
		}
		return
	}
	tx.put(dom_k, p) or {
		errors.destroy_error(err)
		stdatomic.add_u64(args.unexpected, 1)
		return
	}
	_ = tx.commit() or {
		c := errors.code_of(err)
		errors.destroy_error(err)
		if c == storage.err_conflict {
			stdatomic.add_u64(args.conflicts, 1)
		} else {
			stdatomic.add_u64(args.unexpected, 1)
		}
		return
	}
	stdatomic.add_u64(args.admitted_mask, 1 << args.idx)
	stdatomic.add_u64(args.admitted, 1)
}

fn run_four_producer_barrier_round() ! {
	mut st := storage.open_memory(make_store_cfg(8192))!
	defer {
		st.destroy()
	}
	mut ready := u64(0)
	mut go_flag := u64(0)
	mut admitted := u64(0)
	mut admitted_mask := u64(0)
	mut conflicts := u64(0)
	mut unexpected := u64(0)
	mut s0 := st.clone_handle()!
	defer {
		s0.destroy()
	}
	mut s1 := st.clone_handle()!
	defer {
		s1.destroy()
	}
	mut s2 := st.clone_handle()!
	defer {
		s2.destroy()
	}
	mut s3 := st.clone_handle()!
	defer {
		s3.destroy()
	}
	mut a0 := &BarrierProducerArgs{
		store:         s0
		idx:           0
		max_pend:      2
		ready:         &ready
		go_flag:       &go_flag
		admitted:      &admitted
		admitted_mask: &admitted_mask
		conflicts:     &conflicts
		unexpected:    &unexpected
	}
	mut a1 := &BarrierProducerArgs{
		store:         s1
		idx:           1
		max_pend:      2
		ready:         &ready
		go_flag:       &go_flag
		admitted:      &admitted
		admitted_mask: &admitted_mask
		conflicts:     &conflicts
		unexpected:    &unexpected
	}
	mut a2 := &BarrierProducerArgs{
		store:         s2
		idx:           2
		max_pend:      2
		ready:         &ready
		go_flag:       &go_flag
		admitted:      &admitted
		admitted_mask: &admitted_mask
		conflicts:     &conflicts
		unexpected:    &unexpected
	}
	mut a3 := &BarrierProducerArgs{
		store:         s3
		idx:           3
		max_pend:      2
		ready:         &ready
		go_flag:       &go_flag
		admitted:      &admitted
		admitted_mask: &admitted_mask
		conflicts:     &conflicts
		unexpected:    &unexpected
	}
	defer {
		unsafe {
			free(a0)
			free(a1)
			free(a2)
			free(a3)
		}
	}
	t0 := spawn barrier_producer_worker(a0)
	t1 := spawn barrier_producer_worker(a1)
	t2 := spawn barrier_producer_worker(a2)
	t3 := spawn barrier_producer_worker(a3)
	for stdatomic.load_u64(&ready) < 4 {
	}
	stdatomic.store_u64(&go_flag, 1)
	t0.wait()
	t1.wait()
	t2.wait()
	t3.wait()

	// Only expected quota/conflict errors may occur (0 unexpected errors);
	// persisted domain keys must match admitted_mask bit-for-bit!
	assert unexpected == 0
	assert admitted >= 1 && admitted <= 2
	assert admitted + conflicts == 4
	ctx := bctx.background()
	mut rtx := st.begin(&ctx, rw_mem_opts())!
	defer {
		rtx.rollback() or { errors.destroy_error(err) }
		rtx.destroy()
	}
	q := read_quota(mut rtx)!
	assert q.pending_count == admitted
	mut dom_mask := u64(0)
	for idx := 0; idx < 4; idx++ {
		ds := match idx {
			0 { 'dom/b0' }
			1 { 'dom/b1' }
			2 { 'dom/b2' }
			else { 'dom/b3' }
		}
		dk := make_bytes(ds)
		mut g := rtx.get(dk) or {
			unsafe { dk.free() }
			return err
		}
		if g.is_found() {
			dom_mask |= u64(1) << u64(idx)
		}
		g.destroy()
		unsafe { dk.free() }
	}
	assert dom_mask == admitted_mask
}

fn test_concurrent_four_producers_barrier_quota_exclusion_tsan() ! {
	for round := 0; round < 8; round++ {
		run_four_producer_barrier_round()!
	}
}
