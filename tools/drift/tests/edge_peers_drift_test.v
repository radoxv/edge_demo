module main

import base.context as bctx
import base.errors
import drift_v
import edge_demo.peers
import os
import storage
import syncdata
import syncdata.clock as sclock
import x.json2

fn pr_rep_cfg(dom string) syncdata.LocalReplicaConfig {
	return syncdata.LocalReplicaConfig{
		schema_version:      1
		domain_tag:          dom
		conflict_mode:       .multi_value_explicit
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

fn pr_store_cfg(file_backed bool) storage.StoreConfig {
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

fn pr_bytes(s string) []u8 {
	mut b := []u8{len: s.len, cap: s.len}
	for i := 0; i < s.len; i++ {
		b[i] = s[i]
	}
	return b
}

fn pr_hlc(t u64, rep u64) !sclock.HybridTimestamp {
	return sclock.new_hybrid_timestamp(t, 0, sclock.new_replica_id(rep)!)
}

fn pr_cleanup_dir(dir string) {
	for name in ['data.pages', 'store.wal', 'store.lock'] {
		p := '${dir}${os.path_separator}${name}'
		os.rm(p) or {}
		unsafe { p.free() }
	}
	os.rmdir(dir) or {}
}

fn eval_peers_case(mut ctx drift_v.DriftContext, case_id string) ! {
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
		'plan_metadata_mismatch' {
			other_dom := ctx.when_str(case_id, 'text_arg')!
			mut a := syncdata.new_local_replica(sclock.new_replica_id(1)!, pr_rep_cfg('edge.main'))!
			defer {
				a.destroy()
			}
			mut b := syncdata.new_local_replica(sclock.new_replica_id(2)!, pr_rep_cfg(other_dom))!
			defer {
				b.destroy()
			}
			gen0 := a.generation()
			sum_b := peers.summarize_replica(&b)!
			if _ := peers.plan(&a, sum_b, 4096) {
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
			bool_out = a.generation() == gen0
		}
		'plan_gc_full_merge' {
			max_b := u64(ctx.when_int(case_id, 'int_limit')!)
			mut a := syncdata.new_local_replica(sclock.new_replica_id(1)!, pr_rep_cfg('edge.gc'))!
			defer {
				a.destroy()
			}
			mut b := syncdata.new_local_replica(sclock.new_replica_id(2)!, pr_rep_cfg('edge.gc'))!
			defer {
				b.destroy()
			}
			mut c := syncdata.new_local_replica(sclock.new_replica_id(3)!, pr_rep_cfg('edge.gc'))!
			defer {
				c.destroy()
			}
			kd := pr_bytes('k-del')
			vo := pr_bytes('v-old')
			kn := pr_bytes('k-new-c')
			vn := pr_bytes('v-new-c')
			defer {
				unsafe {
					kd.free()
					vo.free()
					kn.free()
					vn.free()
				}
			}
			_ = a.put(kd, vo, pr_hlc(10, 1)!)!
			_ = b.merge(&a)!
			_ = c.merge(&a)!
			_ = c.put(kn, vn, pr_hlc(30, 3)!)!
			_ = a.delete(kd, pr_hlc(20, 1)!)!
			_ = b.merge(&a)!
			mut h := a.version_vector().clone()!
			defer {
				h.destroy()
			}
			_ = peers.gc_tombstones(mut a, &h, 1)!
			tr := peers.plan(&a, peers.summarize_replica(&c)!, max_b)!
			text_out = match tr {
				.full_merge { 'full_merge' }
				.merkle { 'merkle' }
				.delta { 'delta' }
				.unset { 'unset' }
			}
			p_lim := peers.PageLimits{
				max_records: 8
				max_bytes:   4096
			}
			mut exp := peers.export_pages(&a, p_lim)!
			defer {
				exp.destroy()
			}
			_ = peers.apply_page(mut c, exp.view_at(0)!, p_lim)!
			mut dst := []u8{len: 32, cap: 32}
			defer {
				unsafe { dst.free() }
			}
			_, del_found := c.get_value_copy_into(kd, mut dst)!
			_, new_found := c.get_value_copy_into(kn, mut dst)!
			bool_out = !del_found
			bool_sec = new_found
		}
		'staged_multipage_adv_c1' {
			n_keys := int(ctx.when_int(case_id, 'int_input')!)
			rec_lim := int(ctx.when_int(case_id, 'int_limit')!)
			tmp := os.temp_dir()
			dir := '${tmp}${os.path_separator}edge_drift_peers_stage'
			defer {
				pr_cleanup_dir(dir)
				unsafe { dir.free() }
			}
			pr_cleanup_dir(dir)
			mut a := syncdata.new_local_replica(sclock.new_replica_id(1)!, pr_rep_cfg('edge.mp'))!
			defer {
				a.destroy()
			}
			mut b := syncdata.new_local_replica(sclock.new_replica_id(2)!, pr_rep_cfg('edge.mp'))!
			defer {
				b.destroy()
			}
			mut kb := []u8{len: 3, cap: 3}
			kb[0] = `k`
			kb[1] = `-`
			vb := pr_bytes('remote-v')
			defer {
				unsafe {
					kb.free()
					vb.free()
				}
			}
			for i := 0; i < n_keys; i++ {
				kb[2] = u8(`0` + i)
				_ = a.put(kb, vb, pr_hlc(u64(100 + i), 1)!)!
			}
			lk := pr_bytes('local-b')
			lv := pr_bytes('preserved')
			defer {
				unsafe {
					lk.free()
					lv.free()
				}
			}
			_ = b.put(lk, lv, pr_hlc(500, 2)!)!
			b_gen0 := b.generation()

			p_lim := peers.PageLimits{
				max_records: rec_lim
				max_bytes:   2048
			}
			mut exp := peers.export_pages(&a, p_lim)!
			defer {
				exp.destroy()
			}
			b_ctx := bctx.background()
			// Stage pages 2, duplicate 2, and 0 -> close store (crash!)
			{
				mut s1 := storage.open_file(dir, pr_store_cfg(true))!
				defer {
					s1.destroy()
				}
				mut sess1 := peers.new_staging_session(mut s1, peers.StagingConfig{
					durability:       .fsync_data
					max_staged_bytes: 16384
					max_pages:        16
				})!
				_ = sess1.apply_page(&b_ctx, mut b, exp.view_at(2)!, p_lim)!
				_ = sess1.apply_page(&b_ctx, mut b, exp.view_at(2)!, p_lim)!
				_ = sess1.apply_page(&b_ctx, mut b, exp.view_at(0)!, p_lim)!
				bool_out = b.generation() == b_gen0
				s1.close()!
			}
			// Reopen after crash and apply final page 1 -> atomic merge!
			{
				mut s2 := storage.open_file(dir, pr_store_cfg(true))!
				defer {
					s2.destroy()
				}
				mut sess2 := peers.new_staging_session(mut s2, peers.StagingConfig{
					durability:       .fsync_data
					max_staged_bytes: 16384
					max_pages:        16
				})!
				rec := sess2.apply_page(&b_ctx, mut b, exp.view_at(1)!, p_lim)!
				mut dst := []u8{len: 32, cap: 32}
				_, loc_ok := b.get_value_copy_into(lk, mut dst)!
				unsafe { dst.free() }
				bool_sec = rec.complete && loc_ok
				s2.close()!
			}
			int_out = i64(exp.len())
			int_sec = i64(b.key_count())
		}
		'staging_budget_exceeded' {
			cap_b := u64(ctx.when_int(case_id, 'int_limit')!)
			mut a := syncdata.new_local_replica(sclock.new_replica_id(1)!, pr_rep_cfg('edge.bud'))!
			defer {
				a.destroy()
			}
			mut b := syncdata.new_local_replica(sclock.new_replica_id(2)!, pr_rep_cfg('edge.bud'))!
			defer {
				b.destroy()
			}
			k := pr_bytes('big-k')
			v := pr_bytes('payload-exceeding-tight-budget-0123456789')
			defer {
				unsafe {
					k.free()
					v.free()
				}
			}
			_ = a.put(k, v, pr_hlc(10, 1)!)!
			p_lim := peers.PageLimits{
				max_records: 4
				max_bytes:   2048
			}
			mut exp := peers.export_pages(&a, p_lim)!
			defer {
				exp.destroy()
			}
			mut ms := storage.open_memory(pr_store_cfg(false))!
			defer {
				ms.destroy()
			}
			mut sess := peers.new_staging_session(mut ms, peers.StagingConfig{
				durability:       .memory_only
				max_staged_bytes: cap_b
				max_pages:        8
			})!
			b_ctx := bctx.background()
			gen0 := b.generation()
			if _ := sess.apply_page(&b_ctx, mut b, exp.view_at(0)!, p_lim) {
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
			int_out = i64(sess.staged_page_count(&b_ctx, exp.generation())!)
			bool_out = b.generation() == gen0
		}
		'membership_gc_invalidated' {
			new_ep := u64(ctx.when_int(case_id, 'int_input')!)
			mut a := syncdata.new_local_replica(sclock.new_replica_id(1)!, pr_rep_cfg('edge.mem'))!
			defer {
				a.destroy()
			}
			k := pr_bytes('k1')
			v := pr_bytes('v1')
			defer {
				unsafe {
					k.free()
					v.free()
				}
			}
			_ = a.put(k, v, pr_hlc(10, 1)!)!
			_ = a.delete(k, pr_hlc(20, 1)!)!
			mut h := a.version_vector().clone()!
			defer {
				h.destroy()
			}
			a.advance_membership_epoch(new_ep)!
			if _ := peers.gc_tombstones(mut a, &h, 1) {
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
			bool_out = a.membership_epoch() == new_ep
		}
		else {
			return error('unsupported peers operation: ${op}')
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

fn test_edge_peers_contract() ! {
	cases := [
		'plan-fail-closed-metadata-mismatch-zero-mutation',
		'plan-gc-horizon-252011-selects-full-merge',
		'multipage-out-of-order-duplicate-crash-resume-preserves-local-writes',
		'staging-budget-exceeded-zero-cursor-advance',
		'membership-epoch-change-invalidates-old-gc-horizon',
	]
	outcome := drift_v.run_drift_case(drift_v.RunOptions{
		contract: 'edge-peers'
		test:     'tools.drift.tests.edge_peers_drift_test#test_edge_peers_contract'
		cases:    cases
	}, fn (mut ctx drift_v.DriftContext) ! {
		for cid in ctx.cases {
			eval_peers_case(mut ctx, cid)!
		}
	})!
	assert outcome == 'passed'
}
