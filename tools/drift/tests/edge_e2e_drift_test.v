module main

import base.errors
import drift_v
import edge_demo.pipeline
import os
import x.json2

fn e2e_cleanup_dir(dir string) {
	for name in ['data.pages', 'store.wal', 'store.lock'] {
		p := '${dir}${os.path_separator}${name}'
		os.rm(p) or {}
		unsafe { p.free() }
	}
	os.rmdir(dir) or {}
}

fn eval_e2e_case(mut ctx drift_v.DriftContext, case_id string) ! {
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
		'profile_fail_closed' {
			bad_toml := ctx.when_str(case_id, 'text_arg')!
			if mut p := pipeline.parse_profile_text(bad_toml) {
				p.destroy()
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
		}
		'deterministic_replay_parity' {
			seed := u64(ctx.when_int(case_id, 'int_input')!)
			cnt := u64(ctx.when_int(case_id, 'int_limit')!)
			tmp := os.temp_dir()
			s1 := '${tmp}${os.path_separator}edge_dr_s1'
			r1 := '${tmp}${os.path_separator}edge_dr_r1'
			s2 := '${tmp}${os.path_separator}edge_dr_s2'
			r2 := '${tmp}${os.path_separator}edge_dr_r2'
			defer {
				e2e_cleanup_dir(s1)
				e2e_cleanup_dir(r1)
				e2e_cleanup_dir(s2)
				e2e_cleanup_dir(r2)
				unsafe {
					s1.free()
					r1.free()
					s2.free()
					r2.free()
				}
			}
			e2e_cleanup_dir(s1)
			e2e_cleanup_dir(r1)
			e2e_cleanup_dir(s2)
			e2e_cleanup_dir(r2)
			mut prof := pipeline.load_profile('profiles/lab.toml')!
			defer {
				prof.destroy()
			}
			_ = pipeline.produce_run(s1, &prof, seed, cnt, .fsync_data, 0)!
			_ = pipeline.relay_run(s1, r1, &prof, .fsync_data, 0, 0, 0)!
			c1 := pipeline.consume_run(r1, &prof, .fsync_data, 0, 0, 0, 0, false)!
			mut m1 := pipeline.verify_run(s1, r1, &prof, .fsync_data)!
			defer {
				m1.destroy()
			}
			_ = pipeline.produce_run(s2, &prof, seed, cnt, .fsync_data, 0)!
			_ = pipeline.relay_run(s2, r2, &prof, .fsync_data, 0, 0, 0)!
			c2 := pipeline.consume_run(r2, &prof, .fsync_data, 0, 0, 0, 0, false)!
			mut m2 := pipeline.verify_run(s2, r2, &prof, .fsync_data)!
			defer {
				m2.destroy()
			}
			d1 := m1.logical_digest_hex()
			d2 := m2.logical_digest_hex()
			w1 := c1.window_digest_hex()
			w2 := c2.window_digest_hex()
			bool_out = d1 == d2 && m1.digest_matched && m1.pending == 0 && m1.reconciling == 0
			bool_sec = w1 == w2 && c1.oracle_matched && c1.reconstructed_matched
			int_out = i64(m1.applied)
			unsafe {
				d1.free()
				d2.free()
				w1.free()
				w2.free()
			}
		}
		'quota_saturation' {
			req_cnt := u64(ctx.when_int(case_id, 'int_input')!)
			cap_p := u64(ctx.when_int(case_id, 'int_limit')!)
			tmp := os.temp_dir()
			s_dir := '${tmp}${os.path_separator}edge_dr_qs'
			r_dir := '${tmp}${os.path_separator}edge_dr_qr'
			defer {
				e2e_cleanup_dir(s_dir)
				e2e_cleanup_dir(r_dir)
				unsafe {
					s_dir.free()
					r_dir.free()
				}
			}
			e2e_cleanup_dir(s_dir)
			e2e_cleanup_dir(r_dir)
			mut prof := pipeline.load_profile('profiles/lab.toml')!
			defer {
				prof.destroy()
			}
			prof.max_pending = cap_p
			p_rep := pipeline.produce_run(s_dir, &prof, 11, req_cnt, .fsync_data, 0)!
			_ = pipeline.relay_run(s_dir, r_dir, &prof, .fsync_data, 0, 0, 0)!
			mut m := pipeline.verify_run(s_dir, r_dir, &prof, .fsync_data)!
			defer {
				m.destroy()
			}
			int_out = i64(p_rep.staged)
			int_sec = i64(p_rep.rejected_pre_commit)
			bool_out = m.applied == cap_p && m.pending == 0 && m.digest_matched
		}
		'collector_down_redaction' {
			sentinel := ctx.when_str(case_id, 'text_arg')!
			mut prof := pipeline.load_profile('profiles/lab.toml')!
			defer {
				prof.destroy()
			}
			t_rep := pipeline.emit_run_telemetry(&prof, 'drift.e2e', 5, true, sentinel)!
			bool_out = t_rep.failed_calls > 0 && t_rep.sent == 0
			bool_sec = !t_rep.secret_leaked
		}
		'energy_probe_honest' {
			ep := pipeline.probe_energy_source()
			bool_out = !ep.has_source && ep.quality == .unavailable && ep.source_tag == ''
		}
		else {
			return error('unsupported e2e operation: ${op}')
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

fn test_edge_e2e_contract() ! {
	cases := [
		'profile-missing-keys-fail-closed',
		'deterministic-replay-identical-logical-and-window-digest',
		'quota-saturation-rejects-pre-commit-zero-extra-mutations',
		'collector-down-does-not-block-domain-and-redacts-secrets',
		'honest-energy-source-null-when-sensor-unavailable',
	]
	outcome := drift_v.run_drift_case(drift_v.RunOptions{
		contract: 'edge-e2e'
		test:     'tools.drift.tests.edge_e2e_drift_test#test_edge_e2e_contract'
		cases:    cases
	}, fn (mut ctx drift_v.DriftContext) ! {
		for cid in ctx.cases {
			eval_e2e_case(mut ctx, cid)!
		}
	})!
	assert outcome == 'passed'
}
