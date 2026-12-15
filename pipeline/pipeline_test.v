module pipeline

import base.errors
import os

fn unlink_file_pl(dir string, name string) {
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

fn cleanup_dir_pl(dir string) {
	unlink_file_pl(dir, 'data.pages')
	unlink_file_pl(dir, 'store.wal')
	unlink_file_pl(dir, 'store.lock')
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

fn str_has_sub(haystack string, needle string) bool {
	if needle == '' || needle.len > haystack.len {
		return false
	}
	lim := haystack.len - needle.len
	for i := 0; i <= lim; i++ {
		mut ok := true
		for j := 0; j < needle.len; j++ {
			if haystack[i + j] != needle[j] {
				ok = false
				break
			}
		}
		if ok {
			return true
		}
	}
	return false
}

fn test_profile_load_and_fail_closed_validation() ! {
	mut prof := load_profile('profiles/lab.toml')!
	defer {
		prof.destroy()
	}
	assert prof.profile_name == 'lab'
	assert prof.streams == 10
	assert prof.default_count == 10_000
	assert prof.max_keys >= 35_000
	assert prof.late_policy_enum()! == .side_output

	// Incomplete profile must fail closed (no hidden defaults).
	if mut bad := parse_profile_text('profile_name = "partial"\nstreams = 4\n') {
		bad.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_profile
		errors.destroy_error(err)
	}

	// Rev-M5 / Adv-M16: duplicate keys, narrowing overflows, underscore-only integers,
	// and unescaped interior quotes MUST all fail closed!
	base_raw := os.read_file('profiles/lab.toml')!
	defer {
		unsafe { base_raw.free() }
	}
	dup_txt := '${base_raw}\nstreams = 5\n'
	defer {
		unsafe { dup_txt.free() }
	}
	if mut b1 := parse_profile_text(dup_txt) {
		b1.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_profile
		errors.destroy_error(err)
	}
	// Bare underscore integer rejected.
	if _ := parse_u64_slice('_', 0, 1) {
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_profile
		errors.destroy_error(err)
	}
	// Narrowing overflow on u16 (65544 -> would truncate to 8) rejected!
	if _ := parse_bounded_u64('65544', 0, 5, u64(max_u16)) {
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_profile
		errors.destroy_error(err)
	}
	// Unescaped interior quote rejected!
	if bad_q := parse_quoted_str('"a" "b"', 0, 7) {
		unsafe { bad_q.free() }
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_profile
		errors.destroy_error(err)
	}
}

fn test_deterministic_replay_digest_oracle_and_reconstruction() ! {
	tmp := os.temp_dir()
	s1 := '${tmp}${os.path_separator}edge_pl_s1'
	r1 := '${tmp}${os.path_separator}edge_pl_r1'
	s2 := '${tmp}${os.path_separator}edge_pl_s2'
	r2 := '${tmp}${os.path_separator}edge_pl_r2'
	defer {
		cleanup_dir_pl(s1)
		cleanup_dir_pl(r1)
		cleanup_dir_pl(s2)
		cleanup_dir_pl(r2)
		unsafe {
			s1.free()
			r1.free()
			s2.free()
			r2.free()
		}
	}
	cleanup_dir_pl(s1)
	cleanup_dir_pl(r1)
	cleanup_dir_pl(s2)
	cleanup_dir_pl(r2)

	mut prof := load_profile('profiles/lab.toml')!
	defer {
		prof.destroy()
	}

	// Run 1: seed 41, 160 events (triggers both out-of-order and intentional late events).
	p1 := produce_run(s1, &prof, 41, 160, .fsync_data, 0)!
	assert p1.staged == 160 && p1.rejected_pre_commit == 0
	rel1 := relay_run(s1, r1, &prof, .fsync_data, 0, 0, 0)!
	assert rel1.confirmed == 160
	c1 := consume_run(r1, &prof, .fsync_data, 0, 0, 0, 0, false)!
	assert c1.events_processed == 160
	assert c1.oracle_matched && c1.reconstructed_matched
	assert c1.late_events > 0
	assert c1.windows_emitted > 0
	assert !c1.telemetry.secret_leaked
	assert c1.telemetry.sent == 2
	mut m1 := verify_run(s1, r1, &prof, .fsync_data)!
	defer {
		m1.destroy()
	}
	assert m1.pending == 0 && m1.reconciling == 0
	assert m1.confirmed == 160 && m1.applied == 160
	assert m1.digest_matched && m1.oracle_matched

	// Run 2: independent replay from the exact same seed 41 -> MUST yield identical digests!
	p2 := produce_run(s2, &prof, 41, 160, .fsync_data, 0)!
	assert p2.staged == 160
	rel2 := relay_run(s2, r2, &prof, .fsync_data, 0, 0, 0)!
	assert rel2.confirmed == 160
	c2 := consume_run(r2, &prof, .fsync_data, 0, 0, 0, 0, true)! // Collector DOWN!
	assert c2.events_processed == 160
	assert c2.oracle_matched && c2.reconstructed_matched
	assert c2.telemetry.failed_calls > 0
	assert !c2.telemetry.secret_leaked
	mut m2 := verify_run(s2, r2, &prof, .fsync_data)!
	defer {
		m2.destroy()
	}

	d1 := m1.logical_digest_hex()
	d2 := m2.logical_digest_hex()
	w1 := c1.window_digest_hex()
	w2 := c2.window_digest_hex()
	js := format_manifest_json(&m1)
	defer {
		unsafe {
			d1.free()
			d2.free()
			w1.free()
			w2.free()
			js.free()
		}
	}
	assert d1 == d2
	assert w1 == w2
	assert str_has_sub(js, '"schema": "radoxv.run.v1"')
	assert str_has_sub(js, '"v_version": "0.5.3"')
	assert str_has_sub(js, '"bom_commit": "4fbeb81f79b3c6e5c6227416cc13dafcedaaaef2"')
	if !m1.has_energy_source {
		assert str_has_sub(js, '"energy_source": null')
	}
}

fn test_quota_saturation_rejects_pre_commit_with_zero_extra_mutations() ! {
	tmp := os.temp_dir()
	s_dir := '${tmp}${os.path_separator}edge_pl_quota_s'
	r_dir := '${tmp}${os.path_separator}edge_pl_quota_r'
	defer {
		cleanup_dir_pl(s_dir)
		cleanup_dir_pl(r_dir)
		unsafe {
			s_dir.free()
			r_dir.free()
		}
	}
	cleanup_dir_pl(s_dir)
	cleanup_dir_pl(r_dir)

	mut prof := load_profile('profiles/lab.toml')!
	defer {
		prof.destroy()
	}
	prof.max_pending = 12

	p_rep := produce_run(s_dir, &prof, 7, 20, .fsync_data, 0)!
	assert p_rep.staged == 12
	assert p_rep.rejected_pre_commit == 8

	r_rep := relay_run(s_dir, r_dir, &prof, .fsync_data, 0, 0, 0)!
	assert r_rep.confirmed == 12

	// Rev-M1 / Adv-C4: verify before consume MUST report oracle_matched == false,
	// and nonexistent directories MUST fail closed without creating empty stores!
	mut man_pre := verify_run(s_dir, r_dir, &prof, .fsync_data)!
	assert !man_pre.oracle_matched
	man_pre.destroy()
	missing_dir := '${tmp}${os.path_separator}edge_pl_does_not_exist_999'
	defer {
		unsafe { missing_dir.free() }
	}
	if mut bad_m := verify_run(missing_dir, r_dir, &prof, .fsync_data) {
		bad_m.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_verify_failed
		errors.destroy_error(err)
	}

	c_rep := consume_run(r_dir, &prof, .fsync_data, 0, 0, 0, 0, false)!
	assert c_rep.oracle_matched && c_rep.reconstructed_matched

	mut man := verify_run(s_dir, r_dir, &prof, .fsync_data)!
	defer {
		man.destroy()
	}
	assert man.rejected_pre_commit == 8
	assert man.confirmed == 12 && man.applied == 12
	assert man.pending == 0 && man.digest_matched && man.oracle_matched
}
