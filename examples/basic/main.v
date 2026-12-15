module main

import base.context as bctx
import base.errors
import edge_demo
import edge_demo.outbox
import edge_demo.peers
import edge_demo.pipeline
import os
import syncdata
import syncdata.clock as sclock

fn unlink_demo_file(dir string, name string) {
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

fn cleanup_demo_dir(dir string) {
	unlink_demo_file(dir, 'data.pages')
	unlink_demo_file(dir, 'store.wal')
	unlink_demo_file(dir, 'store.lock')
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

fn run() ! {
	bi := edge_demo.build_info()
	assert bi.version == '0.1.0'
	assert bi.manifest_schema == 'radoxv.run.v1'

	// Run a compact deterministic end-to-end produce -> relay -> consume -> verify cycle.
	tmp := os.temp_dir()
	s_dir := '${tmp}${os.path_separator}edge_demo_example_sender'
	r_dir := '${tmp}${os.path_separator}edge_demo_example_recv'
	defer {
		cleanup_demo_dir(s_dir)
		cleanup_demo_dir(r_dir)
		unsafe {
			s_dir.free()
			r_dir.free()
		}
	}
	cleanup_demo_dir(s_dir)
	cleanup_demo_dir(r_dir)

	mut prof := pipeline.load_profile('profiles/lab.toml')!
	defer {
		prof.destroy()
	}

	p_rep := pipeline.produce_run(s_dir, &prof, 41, 40, .fsync_data, 0)!
	assert p_rep.staged == 40
	assert p_rep.rejected_pre_commit == 0

	r_rep := pipeline.relay_run(s_dir, r_dir, &prof, .fsync_data, 0, 0, 0)!
	assert r_rep.confirmed == 40

	c_rep := pipeline.consume_run(r_dir, &prof, .fsync_data, 0, 0, 0, 0, false)!
	assert c_rep.events_processed == 40
	assert c_rep.oracle_matched && c_rep.reconstructed_matched

	mut man := pipeline.verify_run(s_dir, r_dir, &prof, .fsync_data)!
	defer {
		man.destroy()
	}
	assert man.pending == 0 && man.reconciling == 0
	assert man.confirmed == 40 && man.applied == 40
	assert man.digest_matched && man.oracle_matched

	// Demonstrate CRDT peer planning + staged single-page merge cleanly.
	r1 := sclock.new_replica_id(1)!
	r2 := sclock.new_replica_id(2)!
	rcfg := syncdata.LocalReplicaConfig{
		schema_version:      1
		domain_tag:          'edge.basic'
		conflict_mode:       .multi_value_explicit
		tombstone_gc:        .gc_after_causal_stability
		provenance_overflow: .reject_when_full
		max_keys:            32
		max_replicas:        4
		max_counter:         1000
		max_pending_dots:    16
		max_siblings:        4
		max_key_bytes:       32
		max_value_bytes:     64
		max_provenance:      8
	}
	mut rep_a := syncdata.new_local_replica(r1, rcfg)!
	defer {
		rep_a.destroy()
	}
	mut rep_b := syncdata.new_local_replica(r2, rcfg)!
	defer {
		rep_b.destroy()
	}
	mut k := [u8(`t`), `0`]
	mut v := [u8(`2`), `9`, `5`]
	defer {
		unsafe {
			k.free()
			v.free()
		}
	}
	hlc := sclock.new_hybrid_timestamp(1000, 0, r1)!
	_ = rep_a.put(k, v, hlc)!
	sum_b := peers.summarize_replica(&rep_b)!
	assert peers.plan(&rep_a, sum_b, 4096)! == .delta
	p_lim := peers.PageLimits{
		max_records: 8
		max_bytes:   2048
	}
	mut exp := peers.export_pages(&rep_a, p_lim)!
	defer {
		exp.destroy()
	}
	rec := peers.apply_page(mut rep_b, exp.view_at(0)!, p_lim)!
	assert rec.committed && rec.complete
	_ = bctx.background()
	_ = outbox.stage_wal_overhead_bytes
}

fn main() {
	run() or {
		errors.destroy_error(err)
		eprintln('edge_demo basic example failed')
		exit(1)
	}
	println('edge_demo basic example OK')
}
