module pipeline

import base.context as bctx
import base.errors
import edge_demo.outbox
import os
import storage
import math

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
	assert c1.reconstruct_status == .matched
	assert m1.run_meta_present
	assert m1.producer_recorded
	assert m1.profile_matched
	assert m1.build_matched
	assert str_has_sub(js, '"schema": "radoxv.run.v1"')
	assert str_has_sub(js, '"v_version": "0.5.3"')
	assert str_has_sub(js, '"workflow_commit": "5309d4f66dfa646bd35dd25fee7a138ee4770799"')
	assert str_has_sub(js, '"bom_commit": "unknown"')
	assert str_has_sub(js, '"run_meta_present": true')
	assert str_has_sub(js, '"profile_matched": true')
	assert str_has_sub(js, '"build_matched": true')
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

fn test_profile_hardening_underflow_and_corrupt_toml_bounds() ! {
	mut prof := load_profile('profiles/lab.toml')!
	defer {
		prof.destroy()
	}

	// 1. max_versions_per_key == 1 MUST NOT underflow u64(max_versions_per_key - 2) / 2!
	mut p_under := prof
	p_under.owned = false
	p_under.max_versions_per_key = 1
	p_under.vacuum_cadence = 32
	if _ := p_under.validate() {
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_profile
		errors.destroy_error(err)
	}

	// 2. out_of_order_permille + late_permille > 1000 MUST fail closed.
	mut p_perm := prof
	p_perm.owned = false
	p_perm.out_of_order_permille = 800
	p_perm.late_permille = 800
	if _ := p_perm.validate() {
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_profile
		errors.destroy_error(err)
	}

	// 3. max_wal_record_bytes smaller than exact worst-case stage WAL record (500 < 629B) MUST fail closed (Adv-B4).
	mut p_wal := prof
	p_wal.owned = false
	p_wal.max_wal_record_bytes = 500
	if _ := p_wal.validate() {
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_profile
		errors.destroy_error(err)
	}

	// 4. mqtt_max_remaining_bytes, mqtt_max_topic_bytes, and exact mqtt_max_packet_size boundary (Adv-B4):
	// For 256B payload, worst-case remaining_bytes = 425 (2-byte VBI -> total packet = 1 + 2 + 425 = 428).
	mut p_mqtt := prof
	p_mqtt.owned = false
	p_mqtt.mqtt_max_remaining_bytes = 350
	if _ := p_mqtt.validate() {
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_profile
		errors.destroy_error(err)
	}
	mut p_topic := prof
	p_topic.owned = false
	p_topic.mqtt_max_topic_bytes = 10
	if _ := p_topic.validate() {
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_profile
		errors.destroy_error(err)
	}
	mut p_pkt_short := prof
	p_pkt_short.owned = false
	p_pkt_short.mqtt_max_remaining_bytes = 425
	p_pkt_short.mqtt_max_packet_size = 427
	if _ := p_pkt_short.validate() {
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_profile
		errors.destroy_error(err)
	}
	// Exact-fit 428 bytes MUST pass!
	mut p_pkt_exact := prof
	p_pkt_exact.owned = false
	p_pkt_exact.mqtt_max_remaining_bytes = 425
	p_pkt_exact.mqtt_max_packet_size = 428
	p_pkt_exact.validate()!

	// 5. Discriminating corrupt TOML syntax tests mutating a COMPLETE valid profile (Adv-N6).
	base_raw := os.read_file('profiles/lab.toml')!
	defer {
		unsafe { base_raw.free() }
	}
	with_sec := '[section]\n${base_raw}'
	with_neg := base_raw.replace('streams = 10', 'streams = -5')
	with_flt := base_raw.replace('streams = 10', 'streams = 1.5')
	with_trl := base_raw.replace('profile_name = "lab"', 'profile_name = "lab" trailing')
	defer {
		unsafe {
			with_sec.free()
			with_neg.free()
			with_flt.free()
			with_trl.free()
		}
	}
	if mut bp1 := parse_profile_text(with_sec) {
		bp1.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_profile
		errors.destroy_error(err)
	}
	if mut bp2 := parse_profile_text(with_neg) {
		bp2.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_profile
		errors.destroy_error(err)
	}
	if mut bp3 := parse_profile_text(with_flt) {
		bp3.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_profile
		errors.destroy_error(err)
	}
	if mut bp4 := parse_profile_text(with_trl) {
		bp4.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_profile
		errors.destroy_error(err)
	}
}

fn test_torn_obs_payload_and_corrupt_store_records_fail_closed() ! {
	// 1. Torn/truncated OBSV frame (256-byte frame truncated to 64 bytes) MUST be rejected!
	rec := ObsRecord{
		stream_idx:     1
		seq:            7
		measurement_ns: lab_base_epoch_ns
		value:          295.5
		seed_tag:       41
	}
	full := encode_obs_payload(rec, 256)!
	defer {
		unsafe { full.free() }
	}
	mut torn := []u8{len: 64, cap: 64}
	for i := 0; i < 64; i++ {
		torn[i] = full[i]
	}
	defer {
		unsafe { torn.free() }
	}
	if _ := decode_obs_payload(torn) {
		assert false
	} else {
		assert errors.code_of(err) == err_verify_failed
		errors.destroy_error(err)
	}

	// 2. Corrupt StoredWinMeta boolean flag (> 1) MUST be rejected.
	mut bad_wm := encode_win_meta(StoredWinMeta{
		windows_emitted: 1
		oracle_matched:  true
	})
	defer {
		unsafe { bad_wm.free() }
	}
	bad_wm[4] = 2
	if _ := decode_win_meta(bad_wm) {
		assert false
	} else {
		assert errors.code_of(err) == err_verify_failed
		errors.destroy_error(err)
	}

	// 3. Corrupt StoredRunMeta negative or NaN latency MUST be rejected.
	mut bad_rm := encode_run_meta(StoredRunMeta{
		seed:   41
		p50_us: -1.0
	})
	defer {
		unsafe { bad_rm.free() }
	}
	if _ := decode_run_meta(bad_rm) {
		assert false
	} else {
		assert errors.code_of(err) == err_verify_failed
		errors.destroy_error(err)
	}

	// 4. Corrupt truncated receiver domain record (< 8B) MUST fail closed in both
	// run_window_pass_over_store and run_offline_oracle_over_store (no negative slice panic!).
	mut prof := load_profile('profiles/lab.toml')!
	defer {
		prof.destroy()
	}
	ctx := bctx.background()
	rw_opts := storage.TxOptions{
		access:     .read_write
		isolation:  .snapshot_isolation
		durability: .memory_only
	}
	ro_opts := storage.TxOptions{
		access:     .read_only
		isolation:  .snapshot_isolation
		durability: .memory_only
	}
	mut mem_st := storage.open_memory(prof.store_config(.memory_only))!
	defer {
		mem_st.destroy()
	}
	dk := make_rx_domain_key(1)
	defer {
		unsafe { dk.free() }
	}
	mut short_val := []u8{len: 4, cap: 4}
	defer {
		unsafe { short_val.free() }
	}
	{
		mut tx_w := mem_st.begin(&ctx, rw_opts)!
		defer {
			tx_w.destroy()
		}
		tx_w.put(dk, short_val)!
		_ = tx_w.commit()!
	}

	if b1, _, _ := run_window_pass_over_store(mut mem_st, &ctx, ro_opts, &prof) {
		if b1.cap > 0 {
			unsafe { b1.free() }
		}
		assert false
	} else {
		assert errors.code_of(err) == err_window_failed
		errors.destroy_error(err)
	}
	if b2, _ := run_offline_oracle_over_store(mut mem_st, &ctx, ro_opts, &prof) {
		if b2.cap > 0 {
			unsafe { b2.free() }
		}
		assert false
	} else {
		assert errors.code_of(err) == err_window_failed
		errors.destroy_error(err)
	}

	// 5. Corrupt rx_seq record, invalid OBSV payload, and timestamp overflow boundary MUST fail closed
	// inside rx_domain_effect_cb without mutating domain keys or committed_seq (Adv-B2, Adv-B3)!
	seq_k := make_meta_key(key_tag_rx_seq)
	defer {
		unsafe { seq_k.free() }
	}
	mut wctx := RxDomainWriterCtx{
		reception_base_ns: lab_base_epoch_ns
	}
	ev := outbox.EventView{
		source:  's'
		id:      'id-1'
		stream:  's0'
		seq:     1
		payload: full
	}
	// 5a. Corrupt OBSV payload rejected BEFORE mutating sequence counter or domain keys (Adv-B3).
	{
		mut tx_bad_obs := mem_st.begin(&ctx, rw_opts)!
		defer {
			tx_bad_obs.destroy()
		}
		bad_ev := outbox.EventView{
			source:  's'
			id:      'id-bad-obs'
			stream:  's0'
			seq:     1
			payload: torn
		}
		if _ := rx_domain_effect_cb(mut tx_bad_obs, bad_ev, voidptr(&wctx)) {
			assert false
		} else {
			assert errors.code_of(err) == err_verify_failed
			errors.destroy_error(err)
		}
		assert wctx.committed_seq == 0
		tx_bad_obs.rollback()!
	}
	// 5b. Corrupt rx_seq length (4 != 8) fails closed.
	{
		mut tx_s := mem_st.begin(&ctx, rw_opts)!
		defer {
			tx_s.destroy()
		}
		tx_s.put(seq_k, short_val)!
		if _ := rx_domain_effect_cb(mut tx_s, ev, voidptr(&wctx)) {
			assert false
		} else {
			assert errors.code_of(err) == err_storage_failed
			errors.destroy_error(err)
		}
		tx_s.rollback()!
	}
	// 5c. Timestamp overflow boundary (seq == max_rx_seq) fails closed (Adv-B2).
	{
		mut tx_ov := mem_st.begin(&ctx, rw_opts)!
		defer {
			tx_ov.destroy()
		}
		max_rx_seq := u64((max_i64 - wctx.reception_base_ns) / i64(1_000_000))
		mut ov_v := []u8{len: 8, cap: 8}
		defer {
			unsafe { ov_v.free() }
		}
		put_u64_be_p(mut ov_v, 0, max_rx_seq)
		tx_ov.put(seq_k, ov_v)!
		if _ := rx_domain_effect_cb(mut tx_ov, ev, voidptr(&wctx)) {
			assert false
		} else {
			assert errors.code_of(err) == err_overflow
			errors.destroy_error(err)
		}
		tx_ov.rollback()!
	}

	// 6. Torn OBSV frame written into receiver domain storage MUST fail closed during verify_run!
	tmp := os.temp_dir()
	s_dir := '${tmp}${os.path_separator}edge_pl_torn_s'
	r_dir := '${tmp}${os.path_separator}edge_pl_torn_r'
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
	_ = produce_run(s_dir, &prof, 41, 2, .fsync_data, 0)!
	_ = relay_run(s_dir, r_dir, &prof, .fsync_data, 0, 0, 0)!
	// Corrupt domain record #1 in receiver store by truncating its embedded OBSV payload to 64 bytes.
	{
		mut rst := storage.open_file(r_dir, prof.store_config(.fsync_data))!
		defer {
			rst.close() or { errors.destroy_error(err) }
			rst.destroy()
		}
		mut c_tx := rst.begin(&ctx, storage.TxOptions{
			access:     .read_write
			isolation:  .snapshot_isolation
			durability: .fsync_data
		})!
		defer {
			c_tx.destroy()
		}
		mut torn_dom := []u8{len: 8 + 64, cap: 8 + 64}
		defer {
			unsafe { torn_dom.free() }
		}
		put_u64_be_p(mut torn_dom, 0, u64(lab_base_epoch_ns))
		for i := 0; i < 64; i++ {
			torn_dom[8 + i] = torn[i]
		}
		c_tx.put(dk, torn_dom)!
		_ = c_tx.commit()!
	}
	if mut bad_man := verify_run(s_dir, r_dir, &prof, .fsync_data) {
		bad_man.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_verify_failed
		errors.destroy_error(err)
	}
}

fn test_provenance_integrity_missing_meta_profile_mismatch_and_not_checked_reconstruct() ! {
	tmp := os.temp_dir()
	s_dir := '${tmp}${os.path_separator}edge_pl_prov_s'
	r_dir := '${tmp}${os.path_separator}edge_pl_prov_r'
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
	_ = produce_run(s_dir, &prof, 41, 10, .fsync_data, 0)!
	_ = relay_run(s_dir, r_dir, &prof, .fsync_data, 0, 0, 0)!

	ctx := bctx.background()
	rw_opts := storage.TxOptions{
		access:     .read_write
		isolation:  .snapshot_isolation
		durability: .fsync_data
	}

	// 1. Removing streaming digest key simulates external-broker consume: offline consume
	// MUST report .not_checked and reconstructed_matched == false (never silently true!).
	{
		mut rst := storage.open_file(r_dir, prof.store_config(.fsync_data))!
		defer {
			rst.close() or { errors.destroy_error(err) }
			rst.destroy()
		}
		mut tx := rst.begin(&ctx, rw_opts)!
		defer {
			tx.destroy()
		}
		sk := make_meta_key(key_tag_stream_win)
		defer {
			unsafe { sk.free() }
		}
		tx.delete(sk)!
		_ = tx.commit()!
	}
	c_nc := consume_run(r_dir, &prof, .fsync_data, 0, 0, 0, 0, false)!
	assert c_nc.oracle_matched
	assert c_nc.reconstruct_status == .not_checked
	assert !c_nc.reconstructed_matched

	// 2. Runtime consumer --bom-commit is recorded cleanly; whitespace/control bytes fail closed.
	mut m_bom := verify_run_with_bom(s_dir, r_dir, &prof, .fsync_data, '41fda62f453ea936ca1753de58ae71637ce2e967')!
	defer {
		m_bom.destroy()
	}
	assert m_bom.bom_commit == '41fda62f453ea936ca1753de58ae71637ce2e967'
	assert m_bom.run_meta_present && m_bom.producer_recorded && m_bom.profile_matched
		&& m_bom.build_matched
	if mut bad_bom := verify_run_with_bom(s_dir, r_dir, &prof, .fsync_data, 'bad bom') {
		bad_bom.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_args
		errors.destroy_error(err)
	}

	// 3. Verifying with a different profile detects profile_matched == false and distinct SHA-256.
	mut prof_alt := prof
	prof_alt.owned = false
	prof_alt.window_size_ms = prof.window_size_ms + 1000
	mut m_alt := verify_run(s_dir, r_dir, &prof_alt, .fsync_data)!
	defer {
		m_alt.destroy()
	}
	assert m_alt.producer_recorded
	assert !m_alt.profile_matched
	pp_hex := m_alt.producer_profile_digest_hex()
	vp_hex := m_alt.verifier_profile_digest_hex()
	defer {
		unsafe {
			pp_hex.free()
			vp_hex.free()
		}
	}
	assert pp_hex != vp_hex

	// 4. Missing RUN1 metadata (e.g. crash cut 2 before final metadata commit) sets run_meta_present=false.
	{
		mut sst := storage.open_file(s_dir, prof.store_config(.fsync_data))!
		defer {
			sst.close() or { errors.destroy_error(err) }
			sst.destroy()
		}
		mut tx := sst.begin(&ctx, rw_opts)!
		defer {
			tx.destroy()
		}
		mk := make_meta_key(key_tag_run_meta)
		defer {
			unsafe { mk.free() }
		}
		tx.delete(mk)!
		_ = tx.commit()!
	}
	mut m_nometa := verify_run(s_dir, r_dir, &prof, .fsync_data)!
	defer {
		m_nometa.destroy()
	}
	assert !m_nometa.run_meta_present
	assert !m_nometa.producer_recorded
	js_nm := format_manifest_json(&m_nometa)
	defer {
		unsafe { js_nm.free() }
	}
	assert str_has_sub(js_nm, '"run_meta_present": false')
	assert str_has_sub(js_nm, '"producer_recorded": false')
	assert str_has_sub(js_nm, '"producer_version": null')
}

fn test_latency_inserted_only_sampling_and_run1_run2_compat() ! {
	tmp := os.temp_dir()
	s_dir := '${tmp}${os.path_separator}edge_pl_lat_s'
	r_dir := '${tmp}${os.path_separator}edge_pl_lat_r'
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

	// 1. Fresh run: all 8 events inserted -> sample_count == 8, peak_pending_bytes == peak_bytes > 0.
	p1 := produce_run(s_dir, &prof, 41, 8, .fsync_data, 0)!
	assert p1.staged == 8
	assert p1.sample_count == 8
	assert p1.latency_scope == latency_scope_inserted
	assert p1.peak_bytes > 0
	assert p1.peak_pending_bytes == p1.peak_bytes

	// 2. Idempotent duplicate re-run with identical seed over populated store:
	// duplicates MUST NOT enter lat_us (sample_count == 0, p50 == 0), while peak_bytes
	// still observes the live pending quota instead of dropping to 0.
	p2 := produce_run(s_dir, &prof, 41, 8, .fsync_data, 0)!
	assert p2.staged == 0
	assert p2.sample_count == 0
	assert p2.p50_us == 0.0 && p2.p95_us == 0.0 && p2.p99_us == 0.0
	assert p2.peak_bytes == p1.peak_bytes
	assert p2.peak_pending_bytes == p1.peak_bytes

	// 3. Verify JSON exposes additive sample_count, scope, and peak_pending_bytes alongside peak_bytes.
	_ = relay_run(s_dir, r_dir, &prof, .fsync_data, 0, 0, 0)!
	mut man := verify_run(s_dir, r_dir, &prof, .fsync_data)!
	defer {
		man.destroy()
	}
	assert man.sample_count == 0
	assert man.peak_pending_bytes == p1.peak_bytes
	js := format_manifest_json(&man)
	defer {
		unsafe { js.free() }
	}
	assert str_has_sub(js, '"sample_count": 0')
	assert str_has_sub(js, '"scope": "inserted_stage_commit_excl_maintenance"')
	assert str_has_sub(js, '"peak_pending_bytes": ')

	// 4. Backward compatibility: legacy 68-byte RUN1 record decodes cleanly alongside 76-byte RUN2.
	mut legacy_run1 := []u8{len: 68, cap: 68}
	defer {
		unsafe { legacy_run1.free() }
	}
	legacy_run1[0] = `R`
	legacy_run1[1] = `U`
	legacy_run1[2] = `N`
	legacy_run1[3] = `1`
	put_u64_be_p(mut legacy_run1, 4, 99)
	put_u64_be_p(mut legacy_run1, 12, 10)
	put_u64_be_p(mut legacy_run1, 20, 10)
	put_u64_be_p(mut legacy_run1, 28, 0)
	put_u64_be_p(mut legacy_run1, 36, math.f64_bits(1.5))
	put_u64_be_p(mut legacy_run1, 44, math.f64_bits(2.5))
	put_u64_be_p(mut legacy_run1, 52, math.f64_bits(3.5))
	put_u64_be_p(mut legacy_run1, 60, 2560)
	dec1 := decode_run_meta(legacy_run1)!
	assert dec1.seed == 99 && dec1.staged == 10 && dec1.peak_bytes == 2560
	assert !dec1.has_sample_count && dec1.sample_count == 0
}
