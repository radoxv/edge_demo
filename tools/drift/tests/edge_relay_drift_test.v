module main

import base.clock as bclock
import base.context as bctx
import base.errors
import check
import check.fault
import drift_v
import edge_demo.outbox
import edge_demo.relay
import observe
import storage
import sync.stdatomic
import time
import wire.mqtt
import x.json2

fn rl_mem_cfg() storage.StoreConfig {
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
		durability:            .memory_only
		checksum:              .crc32c
		recovery:              .truncate_corrupt_tail
		conflict_policy:       .first_committer_wins
		zero_on_free:          true
	}
}

fn rl_mqtt_limits() mqtt.MqttLimits {
	return mqtt.MqttLimits{
		max_remaining_bytes: 8192
		max_topic_bytes:     256
		max_inflight:        4
		max_subscriptions:   8
		max_packet_size:     8200
	}
}

fn rl_bytes(s string) []u8 {
	mut b := []u8{len: s.len, cap: s.len}
	for i := 0; i < s.len; i++ {
		b[i] = s[i]
	}
	return b
}

struct DriftFxCount {
mut:
	n u64
}

fn drift_fx_cb(mut tx storage.Transaction, e outbox.EventView, ud voidptr) ! {
	mut c := unsafe { &DriftFxCount(ud) }
	k := rl_bytes('dfx/1')
	tx.put(k, e.payload)!
	unsafe { k.free() }
	stdatomic.add_u64(&c.n, 1)
}

fn eval_relay_case(mut ctx drift_v.DriftContext, case_id string) ! {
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

	wall := bclock.new_timestamp(1_735_689_600, 0, 0, .utc_z, 0, .manual)!
	mut mc := bclock.new_manual_clock(wall, 1_000_000)!
	defer {
		mc.destroy()
	}
	obs_clk := observe.manual_clock_ref(mc)!
	mono_clk := mc.monotonic_source()!
	b_ctx := bctx.background()
	mut mqtt_ctx := bctx.background_with_clock(mono_clk)!

	m_lim := rl_mqtt_limits()
	mut broker := relay.start_loopback_broker(relay.BrokerConfig{
		port:              0
		max_clients:       4
		max_subs_per_conn: 8
		limits:            m_lim
	})!
	defer {
		broker.destroy()
	}
	port := broker.port()

	mut tr_s := relay.new_mqtt_tcp_transport(relay.MqttTcpConfig{
		port:                 port
		io_timeout_ms:        2000
		max_buffered_inbound: 16
	})!
	defer {
		tr_s.destroy()
	}
	mut tr_r := relay.new_mqtt_tcp_transport(relay.MqttTcpConfig{
		port:                 port
		io_timeout_ms:        2000
		max_buffered_inbound: 16
	})!
	defer {
		tr_r.destroy()
	}
	mut s_cli := relay.new_loopback_mqtt_client('drift-s', port, m_lim, obs_clk, tr_s.provider_ref()!)!
	defer {
		s_cli.disconnect() or { errors.destroy_error(err) }
		s_cli.destroy()
	}
	mut r_cli := relay.new_loopback_mqtt_client('drift-r', port, m_lim, obs_clk, tr_r.provider_ref()!)!
	defer {
		r_cli.disconnect() or { errors.destroy_error(err) }
		r_cli.destroy()
	}
	mut id_s := relay.make_loopback_identity('drift-s', obs_clk)!
	defer {
		id_s.destroy()
	}
	mut id_r := relay.make_loopback_identity('drift-r', obs_clk)!
	defer {
		id_r.destroy()
	}
	s_cli.connect(mut mqtt_ctx, &id_s)!
	r_cli.connect(mut mqtt_ctx, &id_r)!

	match op {
		'mqtt5_checked_loopback' {
			topic := ctx.when_str(case_id, 'text_arg')!
			mut sub := r_cli.subscribe(mut mqtt_ctx, 'edge/events/+', .at_least_once_1)!
			defer {
				sub.destroy()
			}
			pay := rl_bytes('mqtt5-checked-payload')
			defer {
				unsafe { pay.free() }
			}
			mut msg := &mqtt.Message{}
			unsafe {
				*msg = mqtt.new_message(topic, pay, .at_least_once_1, false, false, 0,
					'edge/acks/s0')!
			}
			defer {
				msg.destroy()
				unsafe { free(msg) }
			}
			props := &mqtt.PublishProperties{}
			defer {
				unsafe { free(props) }
			}
			rec := s_cli.publish_checked(mut mqtt_ctx, msg, props)!
			mut got := r_cli.receive(mut mqtt_ctx)!
			bool_out = s_cli.supports_checked_publish() && rec.packet_id > 0
			bool_sec = got.topic == topic && got.response_topic == 'edge/acks/s0'
			int_out = if got.payload.len == pay.len { i64(1) } else { i64(0) }
			got.destroy()
		}
		'relay_cut_matrix' {
			cut := int(ctx.when_int(case_id, 'int_input')!)
			max_r := u64(ctx.when_int(case_id, 'int_limit')!)
			mut sub_s := s_cli.subscribe(mut mqtt_ctx, 'edge/acks/+', .at_least_once_1)!
			defer {
				sub_s.destroy()
			}
			mut sub_r := r_cli.subscribe(mut mqtt_ctx, 'edge/events/+', .at_least_once_1)!
			defer {
				sub_r.destroy()
			}
			mut s_store := storage.open_memory(rl_mem_cfg())!
			defer {
				s_store.destroy()
			}
			mut r_store := storage.open_memory(rl_mem_cfg())!
			defer {
				r_store.destroy()
			}
			rw := storage.TxOptions{
				access:     .read_write
				isolation:  .snapshot_isolation
				durability: .memory_only
			}
			lim := outbox.Limits{
				max_key_bytes:     128
				max_payload_bytes: 512
				max_pending:       10
				max_pending_bytes: 4096
				max_receipts:      max_r
			}
			mut plan := &fault.FaultPlan{}
			unsafe {
				*plan = fault.new_plan(fault.PlanConfig{
					seed:                 check.seed_from_u64(u64(50 + cut), .xoshiro256ss_v1)!
					max_points:           8
					max_rules:            8
					max_trace:            32
					unknown_point_policy: .pass_through
					clock:                mono_clk
				})!
			}
			defer {
				plan.destroy()
				unsafe { free(plan) }
			}
			mut fi := fault.new_injector(plan)!
			defer {
				fi.destroy()
			}
			pt_name := match cut {
				1 { relay.fault_cut_1_before_producer_commit }
				2 { relay.fault_cut_2_after_producer_before_claim }
				3 { relay.fault_cut_3_after_claim_before_send }
				4 { relay.fault_cut_4_after_send_before_remote_commit }
				5 { relay.fault_cut_5_after_remote_commit_before_ack }
				else { relay.fault_cut_6_after_local_confirm }
			}
			_ = fi.register_point(pt_name)!
			fi.fail_next(pt_name, fault.fail_error(relay.err_fault_injected, .unavailable)!)!

			mut fx := DriftFxCount{}
			pay := rl_bytes('drift-cut-payload')
			defer {
				unsafe { pay.free() }
			}
			ev := outbox.EventView{
				source:  'nd'
				id:      'ev1'
				stream:  's0'
				seq:     1
				payload: pay
			}
			// Producer phase
			{
				mut ptx := s_store.begin(&b_ctx, rw)!
				_ = outbox.stage(mut ptx, ev, lim)!
				if cut == 1 {
					ptx.rollback()!
				} else {
					_ = ptx.commit()!
				}
				ptx.destroy()
			}
			mut worker := relay.new_relay_worker(mut s_store, relay.RelayConfig{
				limits:             lim
				durability:         .memory_only
				recover_chunk_size: 8
				vacuum_cadence:     8
				checkpoint_cadence: 64
				clock:              mono_clk
			})!
			_ = worker.start(&b_ctx)!
			if cut > 1 {
				if mut del := worker.claim_next(&b_ctx, 's0', &fi) {
					if _ := relay.publish_delivery(mut s_cli, mut mqtt_ctx, &del, &fi) {
						mut rxm := r_cli.receive(mut mqtt_ctx)!
						if _ := relay.process_receiver_message(mut r_store, &b_ctx, rw,
							lim, mut r_cli, mut mqtt_ctx, &rxm, drift_fx_cb, voidptr(&fx),
							&fi)
						{
							mut ackm := s_cli.receive(mut mqtt_ctx)!
							if _ := worker.process_confirm_message(&b_ctx, &ackm, &fi) {
							} else {
								errors.destroy_error(err)
							}
							ackm.destroy()
						} else {
							errors.destroy_error(err)
						}
						rxm.destroy()
					} else {
						errors.destroy_error(err)
					}
					del.destroy()
				} else {
					errors.destroy_error(err)
				}
			}

			// Restart in epoch 2 and recover cleanly
			mc.advance(20 * time.millisecond)!
			_ = worker.start(&b_ctx)!
			nil_fi := unsafe { &fault.FaultInjector(nil) }
			mut resent := i64(0)
			mut dup_ack := false
			if mut del2 := worker.claim_next(&b_ctx, 's0', nil_fi) {
				resent = 1
				_ = relay.publish_delivery(mut s_cli, mut mqtt_ctx, &del2, nil_fi)!
				del2.destroy()
				mut rxm2 := r_cli.receive(mut mqtt_ctx)!
				rrep := relay.process_receiver_message(mut r_store, &b_ctx, rw, lim, mut
					r_cli, mut mqtt_ctx, &rxm2, drift_fx_cb, voidptr(&fx), nil_fi)!
				dup_ack = rrep.stage_result == .duplicate && rrep.ack_sent
				rxm2.destroy()
				mut ackm2 := s_cli.receive(mut mqtt_ctx)!
				_ = worker.process_confirm_message(&b_ctx, &ackm2, nil_fi)!
				ackm2.destroy()
			} else {
				errors.destroy_error(err)
			}
			mut qtx := s_store.begin(&b_ctx, rw)!
			q := outbox.read_quota(mut qtx)!
			qtx.rollback()!
			qtx.destroy()
			int_out = i64(fx.n)
			int_sec = i64(q.confirmed_count)
			int_tert = resent
			bool_out = dup_ack
		}
		else {
			return error('unsupported relay operation: ${op}')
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

fn test_edge_relay_contract() ! {
	cases := [
		'mqtt5-checked-publish-over-loopback-tcp',
		'cut-1-before-producer-commit-zero-effects',
		'cut-3-after-claim-epoch-recovery-one-effect',
		'cut-4-after-send-deduplicated-one-effect',
		'cut-5-full-receiver-max-receipts-ack-correlated',
		'cut-6-after-confirm-terminal-zero-resends',
	]
	outcome := drift_v.run_drift_case(drift_v.RunOptions{
		contract: 'edge-relay'
		test:     'tools.drift.tests.edge_relay_drift_test#test_edge_relay_contract'
		cases:    cases
	}, fn (mut ctx drift_v.DriftContext) ! {
		for cid in ctx.cases {
			eval_relay_case(mut ctx, cid)!
		}
	})!
	assert outcome == 'passed'
}
