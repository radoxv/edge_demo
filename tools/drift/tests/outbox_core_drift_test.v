module main

import base.context as bctx
import base.errors
import drift_v
import edge_demo.outbox
import os
import storage
import storage.pages
import sync.stdatomic
import x.json2

fn ob_mem_cfg(max_wal u64) storage.StoreConfig {
	return storage.StoreConfig{
		page_size:             4096
		max_pages:             256
		max_wal_record_bytes:  max_wal
		max_wal_bytes:         1_048_576
		max_keys:              256
		max_versions_per_key:  32
		max_active_snapshots:  16
		max_active_txs:        16
		max_savepoints_per_tx: 4
		max_key_bytes:         128
		max_value_bytes:       2048
		max_scan_rows:         256
		durability:            .memory_only
		checksum:              .crc32c
		recovery:              .truncate_corrupt_tail
		conflict_policy:       .first_committer_wins
		zero_on_free:          true
	}
}

fn ob_file_cfg() storage.StoreConfig {
	return storage.StoreConfig{
		page_size:             4096
		max_pages:             256
		max_wal_record_bytes:  8192
		max_wal_bytes:         1_048_576
		max_keys:              256
		max_versions_per_key:  32
		max_active_snapshots:  16
		max_active_txs:        16
		max_savepoints_per_tx: 4
		max_key_bytes:         128
		max_value_bytes:       2048
		max_scan_rows:         256
		durability:            .fsync_data
		checksum:              .crc32c
		recovery:              .truncate_corrupt_tail
		conflict_policy:       .first_committer_wins
		zero_on_free:          true
	}
}

fn ob_rw_mem() storage.TxOptions {
	return storage.TxOptions{
		access:     .read_write
		isolation:  .snapshot_isolation
		durability: .memory_only
	}
}

fn ob_bytes(s string) []u8 {
	mut b := []u8{len: s.len, cap: s.len}
	for i := 0; i < s.len; i++ {
		b[i] = s[i]
	}
	return b
}

fn ob_cleanup_dir(dir string) {
	for name in ['data.pages', 'store.wal', 'store.lock'] {
		p := '${dir}${os.path_separator}${name}'
		os.rm(p) or {}
		unsafe { p.free() }
	}
	os.rmdir(dir) or {}
}

struct DriftConcArgs {
mut:
	store     storage.Store
	idx       int
	admitted  &u64
	conflicts &u64
}

fn drift_conc_worker(args_in &DriftConcArgs) {
	mut args := unsafe { args_in }
	ctx := bctx.background()
	lim := outbox.Limits{
		max_key_bytes:     128
		max_payload_bytes: 64
		max_pending:       1
		max_pending_bytes: 256
		max_receipts:      4
	}
	p := ob_bytes('conc-p')
	defer {
		unsafe { p.free() }
	}
	ev := outbox.EventView{
		source:  'prod'
		id:      if args.idx == 0 { 'd-0' } else { 'd-1' }
		stream:  'sc'
		seq:     u64(args.idx + 1)
		payload: p
	}
	mut tx := args.store.begin(&ctx, ob_rw_mem()) or {
		errors.destroy_error(err)
		return
	}
	defer {
		tx.destroy()
	}
	_ = outbox.stage(mut tx, ev, lim) or {
		errors.destroy_error(err)
		stdatomic.add_u64(args.conflicts, 1)
		return
	}
	_ = tx.commit() or {
		errors.destroy_error(err)
		stdatomic.add_u64(args.conflicts, 1)
		return
	}
	stdatomic.add_u64(args.admitted, 1)
}

fn eval_outbox_case(mut ctx drift_v.DriftContext, case_id string) ! {
	op := ctx.when_str(case_id, 'operation')!
	mut ok := true
	mut err_code := ''
	mut category := ''
	mut int_out := i64(0)
	mut int_sec := i64(0)
	mut int_tert := i64(0)
	mut bool_out := false
	mut bool_sec := false
	mut text_out := ''

	match op {
		'key_unambiguous_bounded' {
			lim_k := int(ctx.when_int(case_id, 'int_limit')!)
			k1 := outbox.encode_identity_key('a/b', 'c', 128)!
			k2 := outbox.encode_identity_key('a', 'b/c', 128)!
			bool_out = !pages.equal_bytes(k1, k2)
			unsafe {
				k1.free()
				k2.free()
			}
			if bad := outbox.encode_identity_key('very-long-source-name', 'very-long-id-name',
				lim_k)
			{
				unsafe { bad.free() }
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
		}
		'stage_dup_conflict' {
			pa_s := ctx.when_str(case_id, 'text_arg')!
			pb_s := ctx.when_str(case_id, 'text_extra')!
			pa := ob_bytes(pa_s)
			pb := ob_bytes(pb_s)
			defer {
				unsafe {
					pa.free()
					pb.free()
				}
			}
			mut st := storage.open_memory(ob_mem_cfg(8192))!
			defer {
				st.destroy()
			}
			b_ctx := bctx.background()
			lim := outbox.Limits{
				max_key_bytes:     128
				max_payload_bytes: 128
				max_pending:       4
				max_pending_bytes: 1024
				max_receipts:      4
			}
			mut tx := st.begin(&b_ctx, ob_rw_mem())!
			defer {
				tx.destroy()
			}
			ev := outbox.EventView{
				source:  's'
				id:      'id1'
				stream:  'st0'
				seq:     1
				payload: pa
			}
			_ = outbox.stage(mut tx, ev, lim)!
			dup := outbox.stage(mut tx, ev, lim)!
			bool_out = dup == .duplicate
			if _ := outbox.stage(mut tx, outbox.EventView{
				source:  's'
				id:      'id1'
				stream:  'st0'
				seq:     1
				payload: pb
			}, lim)
			{
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
			q := outbox.read_quota(mut tx)!
			int_out = i64(q.pending_count)
		}
		'concurrent_quota_slot' {
			rounds := int(ctx.when_int(case_id, 'int_input')!)
			mut all_bounded := true
			mut all_consistent := true
			for _ in 0 .. rounds {
				mut st := storage.open_memory(ob_mem_cfg(8192))!
				mut admitted := u64(0)
				mut conflicts := u64(0)
				mut a0 := &DriftConcArgs{
					store:     st.clone_handle()!
					idx:       0
					admitted:  &admitted
					conflicts: &conflicts
				}
				mut a1 := &DriftConcArgs{
					store:     st.clone_handle()!
					idx:       1
					admitted:  &admitted
					conflicts: &conflicts
				}
				t0 := spawn drift_conc_worker(a0)
				t1 := spawn drift_conc_worker(a1)
				t0.wait()
				t1.wait()
				a0.store.destroy()
				a1.store.destroy()
				unsafe {
					free(a0)
					free(a1)
				}
				if admitted > 1 {
					all_bounded = false
				}
				b_ctx := bctx.background()
				mut rtx := st.begin(&b_ctx, ob_rw_mem())!
				q := outbox.read_quota(mut rtx)!
				if q.pending_count != admitted || admitted + conflicts != 2 {
					all_consistent = false
				}
				rtx.rollback()!
				rtx.destroy()
				st.destroy()
			}
			bool_out = all_bounded
			bool_sec = all_consistent
		}
		'wal_budget_reject' {
			wal_lim := u64(ctx.when_int(case_id, 'int_limit')!)
			mut st := storage.open_memory(ob_mem_cfg(wal_lim))!
			defer {
				st.destroy()
			}
			b_ctx := bctx.background()
			p := ob_bytes('wal-test-payload')
			defer {
				unsafe { p.free() }
			}
			lim := outbox.Limits{
				max_key_bytes:     128
				max_payload_bytes: 1024
				max_pending:       10
				max_pending_bytes: 4096
				max_receipts:      10
			}
			ev := outbox.EventView{
				source:  'src'
				id:      'w1'
				stream:  's0'
				seq:     1
				payload: p
			}
			if _ := outbox.check_wal_record_budget(ev, wal_lim) {
				bool_out = false
			} else {
				bool_out = errors.code_of(err) == outbox.err_wal_budget_exceeded
				errors.destroy_error(err)
			}
			mut tx := outbox.begin_tx(mut st, &b_ctx, .memory_only)!
			_ = outbox.stage(mut tx, ev, lim)!
			if _ := outbox.commit_tx(mut tx) {
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
			tx.destroy()
			mut qtx := outbox.begin_tx(mut st, &b_ctx, .memory_only)!
			q := outbox.read_quota(mut qtx)!
			int_out = i64(q.pending_count)
			qtx.rollback()!
			qtx.destroy()
		}
		'begin_effect_full_redelivery' {
			max_r := u64(ctx.when_int(case_id, 'int_limit')!)
			mut st := storage.open_memory(ob_mem_cfg(8192))!
			defer {
				st.destroy()
			}
			b_ctx := bctx.background()
			lim := outbox.Limits{
				max_key_bytes:     128
				max_payload_bytes: 128
				max_pending:       10
				max_pending_bytes: 1024
				max_receipts:      max_r
			}
			p1 := ob_bytes('p1')
			p2 := ob_bytes('p2')
			defer {
				unsafe {
					p1.free()
					p2.free()
				}
			}
			ev1 := outbox.EventView{
				source:  'src'
				id:      'id1'
				stream:  's0'
				seq:     1
				payload: p1
			}
			mut tx := st.begin(&b_ctx, ob_rw_mem())!
			_ = outbox.begin_effect(mut tx, ev1, lim)!
			_ = tx.commit()!
			tx.destroy()

			mut tx2 := st.begin(&b_ctx, ob_rw_mem())!
			redel := outbox.begin_effect(mut tx2, ev1, lim)!
			bool_out = redel == .duplicate
			mut new_blocked := false
			if _ := outbox.begin_effect(mut tx2, outbox.EventView{
				source:  'src'
				id:      'id2'
				stream:  's0'
				seq:     2
				payload: p2
			}, lim)
			{
			} else {
				new_blocked = errors.code_of(err) == outbox.err_quota_exceeded
				errors.destroy_error(err)
			}
			bool_sec = new_blocked
			int_out = i64(outbox.read_inbox_count(mut tx2)!)
			tx2.rollback()!
			tx2.destroy()
		}
		'claim_delivery_lifetime' {
			ep := u64(ctx.when_int(case_id, 'int_input')!)
			mut st := storage.open_memory(ob_mem_cfg(8192))!
			defer {
				st.destroy()
			}
			b_ctx := bctx.background()
			lim := outbox.Limits{
				max_key_bytes:     128
				max_payload_bytes: 128
				max_pending:       10
				max_pending_bytes: 1024
				max_receipts:      10
			}
			p := ob_bytes('alive-payload')
			defer {
				unsafe { p.free() }
			}
			mut tx := st.begin(&b_ctx, ob_rw_mem())!
			_ = outbox.stage(mut tx, outbox.EventView{
				source:  's'
				id:      'e1'
				stream:  'st'
				seq:     1
				payload: p
			}, lim)!
			mut del := outbox.claim(mut tx, 'st', ep, lim)!
			if mut dup := outbox.claim(mut tx, 'st', ep, lim) {
				dup.destroy()
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
			_ = tx.commit()!
			tx.destroy()
			// Inspect Delivery past tx.destroy()!
			ev_v := del.event_view()!
			att := del.attempt()!
			bool_out = pages.equal_bytes(ev_v.payload, p) && ev_v.id == 'e1'
			int_out = i64(att.no)
			del.destroy()
		}
		'confirm_stale_and_idempotent' {
			ep2 := u64(ctx.when_int(case_id, 'int_input')!)
			mut st := storage.open_memory(ob_mem_cfg(8192))!
			defer {
				st.destroy()
			}
			b_ctx := bctx.background()
			lim := outbox.Limits{
				max_key_bytes:     128
				max_payload_bytes: 128
				max_pending:       10
				max_pending_bytes: 1024
				max_receipts:      10
			}
			p1 := ob_bytes('alpha')
			p2 := ob_bytes('beta')
			defer {
				unsafe {
					p1.free()
					p2.free()
				}
			}
			mut tx := st.begin(&b_ctx, ob_rw_mem())!
			_ = outbox.stage(mut tx, outbox.EventView{
				source:  's'
				id:      'e1'
				stream:  'st'
				seq:     1
				payload: p1
			}, lim)!
			_ = outbox.stage(mut tx, outbox.EventView{
				source:  's'
				id:      'e2'
				stream:  'st'
				seq:     2
				payload: p2
			}, lim)!
			mut d1 := outbox.claim(mut tx, 'st', 1, lim)!
			att1 := d1.attempt()!
			dig_a := d1.digest()
			d1.destroy()
			_ = outbox.recover(mut tx, ep2, 16)!
			mut d2 := outbox.claim(mut tx, 'st', ep2, lim)!
			att2 := d2.attempt()!
			d2.destroy()
			mut dig := []u8{len: 32, cap: 32}
			for i := 0; i < 32; i++ {
				dig[i] = dig_a[i]
			}
			defer {
				unsafe { dig.free() }
			}
			// Stale confirm att1 fails closed with 0 quota decrements.
			if _ := outbox.confirm(mut tx, att1, 's', 'e1', dig) {
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
			q_mid := outbox.read_quota(mut tx)!
			bool_out = q_mid.pending_count == 2
			// Valid confirm att2 + repeated terminal confirm is quota-neutral.
			outbox.confirm(mut tx, att2, 's', 'e1', dig)!
			outbox.confirm(mut tx, att2, 's', 'e1', dig)!
			q_end := outbox.read_quota(mut tx)!
			int_out = i64(q_end.pending_count)
			int_sec = i64(q_end.confirmed_count)
			tx.rollback()!
			tx.destroy()
		}
		'reconcile_fence_barrier' {
			ev_id := ctx.when_str(case_id, 'text_arg')!
			tmp := os.temp_dir()
			dir := '${tmp}${os.path_separator}edge_drift_outbox_fence'
			defer {
				ob_cleanup_dir(dir)
				unsafe { dir.free() }
			}
			ob_cleanup_dir(dir)
			cfg := ob_file_cfg()
			lim := outbox.Limits{
				max_key_bytes:     128
				max_payload_bytes: 128
				max_pending:       10
				max_pending_bytes: 1024
				max_receipts:      10
			}
			b_ctx := bctx.background()
			opts := storage.TxOptions{
				access:     .read_write
				isolation:  .snapshot_isolation
				durability: .fsync_data
			}
			p := ob_bytes('fence-pay')
			defer {
				unsafe { p.free() }
			}
			ev := outbox.EventView{
				source:  'n1'
				id:      ev_id
				stream:  'sf'
				seq:     1
				payload: p
			}
			da := outbox.compute_event_digest(ev)!
			mut dig := []u8{len: 32, cap: 32}
			for i := 0; i < 32; i++ {
				dig[i] = da[i]
			}
			defer {
				unsafe { dig.free() }
			}
			mut fst := storage.open_file(dir, cfg)!
			defer {
				fst.destroy()
			}
			mut t0 := fst.begin(&b_ctx, opts)!
			_ = outbox.advance_epoch(mut t0)!
			_ = t0.commit()!
			t0.destroy()
			fst.set_wal_fault(pages.FaultSpec{
				kind:      .io_sync_error
				lifetime:  .one_shot
				after_ops: 1
			})!
			mut t1 := fst.begin(&b_ctx, opts)!
			_ = outbox.stage(mut t1, ev, lim)!
			if _ := t1.commit() {
			} else {
				errors.destroy_error(err)
			}
			t1.destroy()
			was_fenced := fst.stats().fenced
			rec := outbox.reconcile_after_fence(mut fst, &b_ctx, dir, cfg, .fsync_data,
				'n1', ev_id, dig, lim)!
			bool_out = was_fenced && !fst.stats().fenced
			bool_sec = rec.found && rec.digest_matched && rec.barrier_commit > 0
			int_out = i64(rec.recovered_epoch)
			fst.close()!
		}
		else {
			return error('unsupported outbox operation: ${op}')
		}
	}

	mut obs_map := map[string]json2.Any{}
	obs_map['ok'] = json2.Any(ok)
	obs_map['error_code'] = json2.Any(err_code)
	obs_map['category'] = json2.Any(category)
	obs_map['int_output'] = json2.Any(int_out)
	obs_map['int_secondary'] = json2.Any(int_sec)
	obs_map['int_tertiary'] = json2.Any(int_tert)
	obs_map['bool_output'] = json2.Any(bool_out)
	obs_map['bool_secondary'] = json2.Any(bool_sec)
	obs_map['text_output'] = json2.Any(text_out)
	obs := json2.Any(obs_map).json_str()
	defer {
		unsafe {
			obs.free()
			if err_code != '' {
				err_code.free()
			}
		}
	}
	ctx.check_projection(case_id, obs)!
	if !ctx.in_mutation {
		payload := json2.decode[json2.Any](obs)!
		ctx.record_observation_with_writes(case_id, payload, []string{})
	}
}

fn test_outbox_core_contract() ! {
	cases := [
		'composite-keys-unambiguous-and-bounded',
		'stage-duplicate-and-digest-conflict',
		'stage-concurrent-single-slot-quota-exclusion',
		'stage-wal-record-budget-rejected',
		'begin-effect-full-max-receipts-redelivery-adv-c3',
		'claim-single-inflight-and-delivery-lifetime',
		'confirm-stale-attempt-zero-mutation-and-terminal-idempotent',
		'reconcile-after-fence-durability-barrier-adv-c2',
	]
	outcome := drift_v.run_drift_case(drift_v.RunOptions{
		contract: 'outbox-core'
		test:     'tools.drift.tests.outbox_core_drift_test#test_outbox_core_contract'
		cases:    cases
	}, fn (mut ctx drift_v.DriftContext) ! {
		for cid in ctx.cases {
			eval_outbox_case(mut ctx, cid)!
		}
	})!
	assert outcome == 'passed'
}
