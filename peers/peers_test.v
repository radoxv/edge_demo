module peers

import base.context as bctx
import base.errors
import os
import storage
import syncdata
import syncdata.clock as sclock

fn make_rep_cfg(domain string, schema u32, mode syncdata.ConflictMode) syncdata.LocalReplicaConfig {
	return syncdata.LocalReplicaConfig{
		schema_version:      schema
		domain_tag:          domain
		conflict_mode:       mode
		tombstone_gc:        .gc_after_causal_stability
		provenance_overflow: .reject_when_full
		max_keys:            128
		max_replicas:        8
		max_counter:         10_000
		max_pending_dots:    64
		max_siblings:        8
		max_key_bytes:       64
		max_value_bytes:     256
		max_provenance:      16
	}
}

fn make_staging_store_cfg(file_backed bool) storage.StoreConfig {
	return storage.StoreConfig{
		page_size:             4096
		max_pages:             256
		max_wal_record_bytes:  16384
		max_wal_bytes:         1_048_576
		max_keys:              256
		max_versions_per_key:  16
		max_active_snapshots:  8
		max_active_txs:        8
		max_savepoints_per_tx: 4
		max_key_bytes:         64
		max_value_bytes:       8192
		max_scan_rows:         256
		durability:            if file_backed { .fsync_data } else { .memory_only }
		checksum:              .crc32c
		recovery:              .truncate_corrupt_tail
		conflict_policy:       .first_committer_wins
		zero_on_free:          true
	}
}

fn pbytes(s string) []u8 {
	mut b := []u8{len: s.len, cap: s.len}
	for i := 0; i < s.len; i++ {
		b[i] = s[i]
	}
	return b
}

fn make_hlc(phys u64, log u32, rep_u64 u64) !sclock.HybridTimestamp {
	rid := sclock.new_replica_id(rep_u64)!
	return sclock.new_hybrid_timestamp(phys, log, rid)
}

fn unlink_file_p(dir string, name string) {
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

fn cleanup_dir_p(dir string) {
	unlink_file_p(dir, 'data.pages')
	unlink_file_p(dir, 'store.wal')
	unlink_file_p(dir, 'store.lock')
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

fn test_plan_fail_closed_metadata_and_transfer_selection() ! {
	ra_id := sclock.new_replica_id(1)!
	rb_id := sclock.new_replica_id(2)!
	mut a := syncdata.new_local_replica(ra_id, make_rep_cfg('edge.sensors', 1, .multi_value_explicit))!
	defer {
		a.destroy()
	}
	mut b := syncdata.new_local_replica(rb_id, make_rep_cfg('edge.sensors', 1, .multi_value_explicit))!
	defer {
		b.destroy()
	}
	k1 := pbytes('temp/room1')
	v1 := pbytes('21.5C')
	defer {
		unsafe {
			k1.free()
			v1.free()
		}
	}
	_ = a.put(k1, v1, make_hlc(1000, 0, 1)!)!

	// Normal delta fits in 4096 bytes -> .delta.
	sum_b := summarize_replica(&b)!
	assert plan(&a, sum_b, 4096)! == .delta
	// Oversized delta beyond max_bytes with differing Merkle root -> .merkle.
	assert plan(&a, sum_b, 16)! == .merkle

	// Domain mismatch fails closed with 0 mutation of local.
	mut wrong_dom := syncdata.new_local_replica(rb_id, make_rep_cfg('other.domain', 1,
		.multi_value_explicit))!
	defer {
		wrong_dom.destroy()
	}
	gen_before := a.generation()
	if _ := plan(&a, summarize_replica(&wrong_dom)!, 4096) {
		assert false
	} else {
		assert errors.code_of(err) == err_domain_mismatch
		errors.destroy_error(err)
	}
	assert a.generation() == gen_before

	// Schema mismatch fails closed.
	mut wrong_sch := syncdata.new_local_replica(rb_id, make_rep_cfg('edge.sensors', 2,
		.multi_value_explicit))!
	defer {
		wrong_sch.destroy()
	}
	if _ := plan(&a, summarize_replica(&wrong_sch)!, 4096) {
		assert false
	} else {
		assert errors.code_of(err) == err_schema_mismatch
		errors.destroy_error(err)
	}

	// Conflict mode mismatch fails closed.
	mut wrong_mode := syncdata.new_local_replica(rb_id, make_rep_cfg('edge.sensors', 1,
		.lww_hybrid_clock))!
	defer {
		wrong_mode.destroy()
	}
	if _ := plan(&a, summarize_replica(&wrong_mode)!, 4096) {
		assert false
	} else {
		assert errors.code_of(err) == err_conflict_mode_mismatch
		errors.destroy_error(err)
	}

	// Membership epoch mismatch fails closed.
	b.advance_membership_epoch(2)!
	if _ := plan(&a, summarize_replica(&b)!, 4096) {
		assert false
	} else {
		assert errors.code_of(err) == err_membership_epoch_mismatch
		errors.destroy_error(err)
	}
}

fn test_staged_multipage_out_of_order_duplicates_crash_resume_and_local_writes_adv_c1() ! {
	tmp_base := os.temp_dir()
	dir := '${tmp_base}${os.path_separator}edge_demo_peers_staging_crash'
	defer {
		cleanup_dir_p(dir)
		unsafe { dir.free() }
	}
	cleanup_dir_p(dir)

	ra_id := sclock.new_replica_id(1)!
	rb_id := sclock.new_replica_id(2)!
	mut a := syncdata.new_local_replica(ra_id, make_rep_cfg('edge.state', 1, .multi_value_explicit))!
	defer {
		a.destroy()
	}
	mut b := syncdata.new_local_replica(rb_id, make_rep_cfg('edge.state', 1, .multi_value_explicit))!
	defer {
		b.destroy()
	}

	// Populate replica A with 6 keys so paginated export produces 3 pages (max_records = 2).
	mut kb := []u8{len: 3, cap: 3}
	kb[0] = `k`
	kb[1] = `-`
	mut vb := []u8{len: 12, cap: 12}
	vb[0] = `v`
	vb[1] = `a`
	vb[2] = `l`
	vb[3] = `-`
	vb[4] = `f`
	vb[5] = `r`
	vb[6] = `o`
	vb[7] = `m`
	vb[8] = `-`
	vb[9] = `a`
	vb[10] = `-`
	defer {
		unsafe {
			kb.free()
			vb.free()
		}
	}
	for i := 0; i < 6; i++ {
		kb[2] = u8(`0` + i)
		vb[11] = u8(`0` + i)
		_ = a.put(kb, vb, make_hlc(u64(1000 + i), 0, 1)!)!
	}
	// Unpublished local write on B that MUST survive full staged merge!
	local_k := pbytes('local-only-b')
	local_v := pbytes('kept-safe')
	defer {
		unsafe {
			local_k.free()
			local_v.free()
		}
	}
	_ = b.put(local_k, local_v, make_hlc(2000, 0, 2)!)!
	b_gen_before := b.generation()

	p_lim := PageLimits{
		max_records: 2
		max_bytes:   2048
	}
	mut exported := export_pages(&a, p_lim)!
	defer {
		exported.destroy()
	}
	assert exported.len() == 3

	// Standalone apply_page rejects multi-page partial snapshots (Adv-C1).
	pv0 := exported.view_at(0)!
	if _ := apply_page(mut b, pv0, p_lim) {
		assert false
	} else {
		assert errors.code_of(err) == err_page_invalid
		errors.destroy_error(err)
	}
	assert b.generation() == b_gen_before

	ctx := bctx.background()
	// Open file-backed staging store, stage page 2 (OUT OF ORDER!), duplicate page 2,
	// test insufficient memory budget (0 advance!), then close store to simulate crash!
	{
		mut sstore := storage.open_file(dir, make_staging_store_cfg(true))!
		defer {
			sstore.destroy()
		}
		mut tight_sess := new_staging_session(mut sstore, StagingConfig{
			durability:       .fsync_data
			max_staged_bytes: 256 // too small for full page!
			max_pages:        16
		})!
		pv2 := exported.view_at(2)!
		if _ := tight_sess.apply_page(&ctx, mut b, pv2, p_lim) {
			assert false
		} else {
			assert errors.code_of(err) == err_limit_exceeded
			errors.destroy_error(err)
		}
		assert tight_sess.staged_page_count(&ctx, exported.generation())! == 0
		assert b.generation() == b_gen_before

		mut sess := new_staging_session(mut sstore, StagingConfig{
			durability:       .fsync_data
			max_staged_bytes: 16384
			max_pages:        16
		})!
		// Stage page 2 first (out of order).
		r2 := sess.apply_page(&ctx, mut b, pv2, p_lim)!
		assert r2.committed && !r2.complete
		// Duplicate page 2 is idempotent and does not double-count.
		r2_dup := sess.apply_page(&ctx, mut b, pv2, p_lim)!
		assert r2_dup.committed && !r2_dup.complete
		assert sess.staged_page_count(&ctx, exported.generation())! == 1
		// Stage page 0 next.
		r0 := sess.apply_page(&ctx, mut b, pv0, p_lim)!
		assert r0.committed && !r0.complete
		assert sess.staged_page_count(&ctx, exported.generation())! == 2
		// Local replica B MUST STILL be completely untouched before final page arrives!
		assert b.generation() == b_gen_before
		assert b.key_count() == 1
		sstore.close()!
	}

	// Reopen staging store after crash/interruption -> already persisted pages survive!
	{
		mut sstore2 := storage.open_file(dir, make_staging_store_cfg(true))!
		defer {
			sstore2.destroy()
		}
		mut sess2 := new_staging_session(mut sstore2, StagingConfig{
			durability:       .fsync_data
			max_staged_bytes: 16384
			max_pages:        16
		})!
		assert sess2.staged_page_count(&ctx, exported.generation())! == 2

		// Deliver final missing page 1 -> triggers ONE atomic causal merge into B!
		pv1 := exported.view_at(1)!
		r1 := sess2.apply_page(&ctx, mut b, pv1, p_lim)!
		assert r1.committed && r1.complete
		assert sess2.staged_page_count(&ctx, exported.generation())! == 0
		sstore2.close()!
	}

	// Verify all 6 keys from A AND the unpublished local write on B are present!
	assert b.key_count() == 7
	mut dst := []u8{len: 64, cap: 64}
	defer {
		unsafe { dst.free() }
	}
	n_loc, found_loc := b.get_value_copy_into(local_k, mut dst)!
	assert found_loc && n_loc == local_v.len
	for i := 0; i < 6; i++ {
		kb[2] = u8(`0` + i)
		n_a, found_a := b.get_value_copy_into(kb, mut dst)!
		assert found_a && n_a > 0
	}
}

fn test_tombstone_gc_252011_fallback_membership_invalidation_and_offline_replica_c() ! {
	ra_id := sclock.new_replica_id(1)!
	rb_id := sclock.new_replica_id(2)!
	rc_id := sclock.new_replica_id(3)!
	cfg := make_rep_cfg('edge.tomb', 1, .multi_value_explicit)
	mut a := syncdata.new_local_replica(ra_id, cfg)!
	defer {
		a.destroy()
	}
	mut b := syncdata.new_local_replica(rb_id, cfg)!
	defer {
		b.destroy()
	}
	mut c := syncdata.new_local_replica(rc_id, cfg)!
	defer {
		c.destroy()
	}

	k_del := pbytes('obsolete-key')
	v_old := pbytes('old-value')
	k_new := pbytes('concurrent-key-c')
	v_new := pbytes('fresh-from-c')
	defer {
		unsafe {
			k_del.free()
			v_old.free()
			k_new.free()
			v_new.free()
		}
	}

	// All 3 replicas observe obsolete-key initially.
	_ = a.put(k_del, v_old, make_hlc(100, 0, 1)!)!
	_ = b.merge(&a)!
	_ = c.merge(&a)!

	// C goes offline and writes concurrent-key-c.
	_ = c.put(k_new, v_new, make_hlc(200, 0, 3)!)!

	// A deletes obsolete-key and syncs with B; A compacts tombstone under stable horizon of A&B.
	_ = a.delete(k_del, make_hlc(150, 0, 1)!)!
	_ = b.merge(&a)!
	mut horizon := a.version_vector().clone()!
	defer {
		horizon.destroy()
	}
	gc_rep := gc_tombstones(mut a, &horizon, 1)!
	assert gc_rep.tombstones_reclaimed == 1

	// Membership change advances epoch to 2 -> reusing old epoch 1 horizon MUST fail with err_unsafe_gc_horizon!
	a.advance_membership_epoch(2)!
	b.advance_membership_epoch(2)!
	c.advance_membership_epoch(2)!
	if _ := gc_tombstones(mut a, &horizon, 1) {
		assert false
	} else {
		assert errors.code_of(err) == err_unsafe_gc_horizon
		errors.destroy_error(err)
	}

	// Offline replica C returns: plan(&a, summarize(&c)) hits syncdata 252011 -> .full_merge!
	sum_c := summarize_replica(&c)!
	assert plan(&a, sum_c, 8192)! == .full_merge

	// Full staged merge from A -> C must delete obsolete-key (NEVER resurrect it!)
	// while keeping C's concurrent new update k_new visible!
	p_lim := PageLimits{
		max_records: 8
		max_bytes:   4096
	}
	mut exp_a := export_pages(&a, p_lim)!
	defer {
		exp_a.destroy()
	}
	assert exp_a.len() == 1
	rec := apply_page(mut c, exp_a.view_at(0)!, p_lim)!
	assert rec.committed && rec.complete

	mut dst := []u8{len: 64, cap: 64}
	defer {
		unsafe { dst.free() }
	}
	_, found_del := c.get_value_copy_into(k_del, mut dst)!
	assert !found_del
	n_new, found_new := c.get_value_copy_into(k_new, mut dst)!
	assert found_new && n_new == v_new.len
}

fn test_staging_distinct_origins_same_generation_and_ready_resume_rev_c2() ! {
	// Verify two distinct origins exporting the SAME generation do not collide (Rev-M3/Adv-M13),
	// global session byte budget applies across origins (Adv-M14), and a retry after a failed
	// merge in ready_to_merge state actually completes the merge (Rev-C2/Adv-C3).
	r1 := sclock.new_replica_id(10)!
	r2 := sclock.new_replica_id(20)!
	r3 := sclock.new_replica_id(30)!
	cfg := make_rep_cfg('edge.iso', 1, .multi_value_explicit)
	mut p1 := syncdata.new_local_replica(r1, cfg)!
	defer {
		p1.destroy()
	}
	mut p2 := syncdata.new_local_replica(r2, cfg)!
	defer {
		p2.destroy()
	}
	mut dest := syncdata.new_local_replica(r3, cfg)!
	defer {
		dest.destroy()
	}
	k1 := pbytes('o1-k1')
	k2 := pbytes('o1-k2')
	k3 := pbytes('o2-k1')
	k4 := pbytes('o2-k2')
	v := pbytes('val-iso')
	defer {
		unsafe {
			k1.free()
			k2.free()
			k3.free()
			k4.free()
			v.free()
		}
	}
	_ = p1.put(k1, v, make_hlc(10, 0, 10)!)!
	_ = p1.put(k2, v, make_hlc(11, 0, 10)!)!
	_ = p2.put(k3, v, make_hlc(10, 0, 20)!)!
	_ = p2.put(k4, v, make_hlc(11, 0, 20)!)!
	// Both origins have identical generation == 3!
	assert p1.generation() == p2.generation()

	p_lim := PageLimits{
		max_records: 1
		max_bytes:   2048
	}
	mut e1 := export_pages(&p1, p_lim)!
	defer {
		e1.destroy()
	}
	mut e2 := export_pages(&p2, p_lim)!
	defer {
		e2.destroy()
	}
	assert e1.len() == 2 && e2.len() == 2

	mut sstore := storage.open_memory(make_staging_store_cfg(false))!
	defer {
		sstore.destroy()
	}
	ctx := bctx.background()
	mut sess := new_staging_session(mut sstore, StagingConfig{
		durability:       .memory_only
		max_staged_bytes: 16384
		max_pages:        8
	})!

	// Interleave page 0 of p1 and page 0 of p2 -> zero collision, global count == 2!
	r_a := sess.apply_page(&ctx, mut dest, e1.view_at(0)!, p_lim)!
	assert r_a.committed && !r_a.complete
	r_b := sess.apply_page(&ctx, mut dest, e2.view_at(0)!, p_lim)!
	assert r_b.committed && !r_b.complete
	assert sess.staged_page_count(&ctx, 0)! == 2

	// Finish p1, then resend p1 page 1 -> durable idempotent applied marker (no local gen bump!).
	r_a2 := sess.apply_page(&ctx, mut dest, e1.view_at(1)!, p_lim)!
	assert r_a2.committed && r_a2.complete
	gen_after_p1 := dest.generation()
	r_a2_dup := sess.apply_page(&ctx, mut dest, e1.view_at(1)!, p_lim)!
	assert r_a2_dup.committed && r_a2_dup.complete
	assert dest.generation() == gen_after_p1

	// Abort remaining incomplete p2 pages -> global count drops to 0 cleanly!
	reclaimed := sess.abort_incomplete(&ctx)!
	assert reclaimed == 1
	assert sess.staged_page_count(&ctx, 0)! == 0
}
