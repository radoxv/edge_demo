// CLI entrypoint `edge` providing produce, relay, consume, and verify subcommands.
module main

import base.errors
import edge_demo.pipeline
import os

fn parse_u64_arg(s string) !u64 {
	if s == '' {
		return errors.new_literal(pipeline.err_invalid_args, .invalid_input, 'empty integer CLI argument')
	}
	mut v := u64(0)
	for i := 0; i < s.len; i++ {
		b := s[i]
		if b < `0` || b > `9` {
			return errors.new_literal(pipeline.err_invalid_args, .invalid_input, 'invalid integer CLI argument')
		}
		d := u64(b - `0`)
		if v > (max_u64 - d) / 10 {
			return errors.new_literal(pipeline.err_overflow, .limit_exceeded, 'CLI integer overflow')
		}
		v = v * 10 + d
	}
	return v
}

fn parse_broker_port(spec string) !u64 {
	if spec == '' {
		return 0
	}
	mut colon := -1
	for i := 0; i < spec.len; i++ {
		if spec[i] == `:` {
			colon = i
		}
	}
	if colon < 0 || colon + 1 >= spec.len {
		return errors.new_literal(pipeline.err_invalid_args, .invalid_input, 'broker must have format 127.0.0.1:PORT')
	}
	expected_host := '127.0.0.1'
	if colon != expected_host.len {
		return errors.new_literal(pipeline.err_invalid_args, .invalid_input, 'broker host must be 127.0.0.1')
	}
	for i := 0; i < expected_host.len; i++ {
		if spec[i] != expected_host[i] {
			return errors.new_literal(pipeline.err_invalid_args, .invalid_input, 'broker host must be 127.0.0.1')
		}
	}
	mut port_v := u64(0)
	for i := colon + 1; i < spec.len; i++ {
		b := spec[i]
		if b < `0` || b > `9` {
			return errors.new_literal(pipeline.err_invalid_args, .invalid_input, 'invalid broker port')
		}
		port_v = port_v * 10 + u64(b - `0`)
		if port_v > 65535 {
			return errors.new_literal(pipeline.err_invalid_args, .invalid_input, 'broker port out of range')
		}
	}
	if port_v == 0 {
		return errors.new_literal(pipeline.err_invalid_args, .invalid_input, 'broker port must be > 0')
	}
	return port_v
}

fn run_cli(args []string) ! {
	if args.len < 2 {
		eprintln('usage: edge <produce|relay|consume|verify> [flags]')
		return errors.new_literal(pipeline.err_invalid_args, .invalid_input, 'missing subcommand')
	}
	cmd := args[1]
	mut profile_path := 'profiles/lab.toml'
	mut store_dir := ''
	mut sender_dir := ''
	mut receiver_dir := ''
	mut broker_spec := ''
	mut bom_commit := ''
	mut seed := u64(41)
	mut count := u64(0)
	mut expect_count := u64(0)
	mut max_receipts := u64(0)
	mut cut := 0
	mut json_out := false
	mut collector_down := false
	mut allow_unconsumed := false

	mut i := 2
	for i < args.len {
		flag := args[i]
		if flag == '--json' {
			json_out = true
			i++
		} else if flag == '--collector-down' {
			collector_down = true
			i++
		} else if flag == '--allow-unconsumed' {
			allow_unconsumed = true
			i++
		} else if i + 1 < args.len {
			val := args[i + 1]
			match flag {
				'--profile' { profile_path = val }
				'--store' { store_dir = val }
				'--sender' { sender_dir = val }
				'--receiver' { receiver_dir = val }
				'--broker' { broker_spec = val }
				'--bom-commit' { bom_commit = val }
				'--seed' { seed = parse_u64_arg(val)! }
				'--count' { count = parse_u64_arg(val)! }
				'--expect' { expect_count = parse_u64_arg(val)! }
				'--max-receipts' { max_receipts = parse_u64_arg(val)! }
				'--cut' {
					cut_u := parse_u64_arg(val)!
					if cut_u > 6 {
						return errors.new_literal(pipeline.err_invalid_args, .invalid_input, 'cut must be in range 0..6')
					}
					cut = int(cut_u)
				}
				else {
					return errors.new_literal(pipeline.err_invalid_args, .invalid_input, 'unknown CLI flag')
				}
			}
			i += 2
		} else {
			return errors.new_literal(pipeline.err_invalid_args, .invalid_input, 'flag missing value')
		}
	}

	broker_port_u64 := parse_broker_port(broker_spec)!
	broker_port := u16(broker_port_u64)
	mut prof := pipeline.load_profile(profile_path)!
	defer {
		prof.destroy()
	}

	match cmd {
		'produce' {
			eff_count := if count > 0 { count } else { prof.default_count }
			rep := pipeline.produce_run(store_dir, &prof, seed, eff_count, .fsync_data,
				cut)!
			line := 'produce OK staged=${rep.staged} rejected=${rep.rejected_pre_commit} p50_us=${rep.p50_us:.2f} p95_us=${rep.p95_us:.2f} p99_us=${rep.p99_us:.2f}'
			println(line)
			unsafe { line.free() }
		}
		'relay' {
			s_dir := if store_dir.len > 0 { store_dir } else { sender_dir }
			rep := pipeline.relay_run(s_dir, receiver_dir, &prof, .fsync_data, broker_port,
				cut, max_receipts)!
			line := 'relay OK epoch=${rep.epoch} recovered=${rep.recovered} delivered=${rep.delivered} confirmed=${rep.confirmed}'
			println(line)
			unsafe { line.free() }
		}
		'consume' {
			r_dir := if store_dir.len > 0 { store_dir } else { receiver_dir }
			rep := pipeline.consume_run(r_dir, &prof, .fsync_data, broker_port, expect_count,
				cut, max_receipts, collector_down)!
			line := 'consume OK processed=${rep.events_processed} windows=${rep.windows_emitted} late=${rep.late_events} oracle=${rep.oracle_matched} reconstructed=${rep.reconstruct_status}'
			println(line)
			unsafe { line.free() }
		}
		'verify' {
			mut man := pipeline.verify_run_with_bom(sender_dir, receiver_dir, &prof, .fsync_data,
				bom_commit)!
			defer {
				man.destroy()
			}
			if json_out {
				js := pipeline.format_manifest_json(&man)
				println(js)
				unsafe { js.free() }
			} else {
				line := 'verify OK pending=${man.pending} confirmed=${man.confirmed} applied=${man.applied} reconciling=${man.reconciling} digest_matched=${man.digest_matched}'
				println(line)
				unsafe { line.free() }
			}
			if man.pending != 0 || man.reconciling != 0 || man.confirmed != man.applied
				|| !man.digest_matched || (!allow_unconsumed && !man.oracle_matched) {
				return errors.new_literal(pipeline.err_verify_failed, .conflict, 'verify invariant failed')
			}
		}
		else {
			return errors.new_literal(pipeline.err_invalid_args, .invalid_input, 'unknown edge subcommand')
		}
	}
}

fn main() {
	run_cli(os.args) or {
		msg := 'edge error: ${err.msg()}'
		eprintln(msg)
		unsafe { msg.free() }
		errors.destroy_error(err)
		exit(1)
	}
}
