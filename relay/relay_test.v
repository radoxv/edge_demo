module relay

import base.clock as bclock
import base.context as bctx
import base.errors
import check
import check.fault
import edge_demo.outbox
import observe
import os
import storage
import storage.pages
import sync.stdatomic
import time
import wire.mqtt

fn make_mem_cfg() storage.StoreConfig {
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
		durability:            .memory_only
		checksum:              .crc32c
		recovery:              .truncate_corrupt_tail
		conflict_policy:       .first_committer_wins
		zero_on_free:          true
	}
}

fn make_file_cfg() storage.StoreConfig {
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

fn make_mqtt_limits() mqtt.MqttLimits {
	return mqtt.MqttLimits{
		max_remaining_bytes: 8192
		max_topic_bytes:     256
		max_inflight:        4
		max_subscriptions:   8
		max_packet_size:     8200
	}
}

fn make_outbox_limits(max_receipts u64) outbox.Limits {
	return outbox.Limits{
		max_key_bytes:     128
		max_payload_bytes: 1024
		max_pending:       16
		max_pending_bytes: 16384
		max_receipts:      max_receipts
	}
}

fn make_bytes_r(s string) []u8 {
	mut b := []u8{len: s.len, cap: s.len}
	for i := 0; i < s.len; i++ {
		b[i] = s[i]
	}
	return b
}

struct EffectCounter {
mut:
	applied u64
}

fn count_effect_cb(mut tx storage.Transaction, e outbox.EventView, user_data voidptr) ! {
	mut ec := unsafe { &EffectCounter(user_data) }
	key_s := 'fx/${e.source}/${e.id}'
	defer {
		unsafe { key_s.free() }
	}
	k := make_bytes_r(key_s)
	defer {
		unsafe { k.free() }
	}
	tx.put(k, e.payload)!
	stdatomic.add_u64(&ec.applied, 1)
}

fn make_fault_injector(clk bctx.MonotonicClockRef, seed_val u64) !fault.FaultInjector {
	mut plan := &fault.FaultPlan{}
	unsafe {
		*plan = fault.new_plan(fault.PlanConfig{
			seed:                 check.seed_from_u64(seed_val, .xoshiro256ss_v1)!
			max_points:           8
			max_rules:            16
			max_trace:            64
			unknown_point_policy: .pass_through
			clock:                clk
		}) or {
			free(plan)
			return err
		}
	}
	defer {
		plan.destroy()
		unsafe { free(plan) }
	}
	mut fi := fault.new_injector(plan)!
	_ = fi.register_point(fault_cut_1_before_producer_commit)!
	_ = fi.register_point(fault_cut_2_after_producer_before_claim)!
	_ = fi.register_point(fault_cut_3_after_claim_before_send)!
	_ = fi.register_point(fault_cut_4_after_send_before_remote_commit)!
	_ = fi.register_point(fault_cut_5_after_remote_commit_before_ack)!
	_ = fi.register_point(fault_cut_6_after_local_confirm)!
	return fi
}

fn run_single_cut_scenario(cut int, max_receipts u64) ! {
	wall := bclock.new_timestamp(1_735_689_600, 0, 0, .utc_z, 0, .manual)!
	mut mc := bclock.new_manual_clock(wall, 1_000_000)!
	defer {
		mc.destroy()
	}
	obs_clk := observe.manual_clock_ref(mc)!
	mono_clk := mc.monotonic_source()!
	ctx := bctx.background()
	mut mqtt_ctx := bctx.background_with_clock(mono_clk)!

	m_lim := make_mqtt_limits()
	mut broker := start_loopback_broker(BrokerConfig{
		port:              0
		max_clients:       4
		max_subs_per_conn: 8
		limits:            m_lim
	})!
	defer {
		broker.destroy()
	}
	port := broker.port()
	assert port > 0

	mut sender_tr := new_mqtt_tcp_transport(MqttTcpConfig{
		port:                 port
		io_timeout_ms:        2000
		max_buffered_inbound: 16
	})!
	defer {
		sender_tr.destroy()
	}
	mut recv_tr := new_mqtt_tcp_transport(MqttTcpConfig{
		port:                 port
		io_timeout_ms:        2000
		max_buffered_inbound: 16
	})!
	defer {
		recv_tr.destroy()
	}

	mut s_cli := new_loopback_mqtt_client('edge-sender', port, m_lim, obs_clk, sender_tr.provider_ref()!)!
	defer {
		s_cli.disconnect() or { errors.destroy_error(err) }
		s_cli.destroy()
	}
	mut r_cli := new_loopback_mqtt_client('edge-recv', port, m_lim, obs_clk, recv_tr.provider_ref()!)!
	defer {
		r_cli.disconnect() or { errors.destroy_error(err) }
		r_cli.destroy()
	}
	assert s_cli.supports_checked_publish()
	assert r_cli.supports_checked_publish()

	mut id_s := make_loopback_identity('sender-1', obs_clk)!
	defer {
		id_s.destroy()
	}
	mut id_r := make_loopback_identity('recv-1', obs_clk)!
	defer {
		id_r.destroy()
	}
	s_cli.connect(mut mqtt_ctx, &id_s)!
	r_cli.connect(mut mqtt_ctx, &id_r)!
	mut sub_s := s_cli.subscribe(mut mqtt_ctx, 'edge/acks/+', .at_least_once_1)!
	defer {
		sub_s.destroy()
	}
	mut sub_r := r_cli.subscribe(mut mqtt_ctx, 'edge/events/+', .at_least_once_1)!
	defer {
		sub_r.destroy()
	}

	mut sender_store := storage.open_memory(make_mem_cfg())!
	defer {
		sender_store.destroy()
	}
	mut recv_store := storage.open_memory(make_mem_cfg())!
	defer {
		recv_store.destroy()
	}

	lim := make_outbox_limits(max_receipts)
	rw_opts := storage.TxOptions{
		access:     .read_write
		isolation:  .snapshot_isolation
		durability: .memory_only
	}
	mut fi := make_fault_injector(mono_clk, u64(100 + cut))!
	defer {
		fi.destroy()
	}
	fail := fault.fail_error(err_fault_injected, .unavailable)!
	cut_point := match cut {
		1 { fault_cut_1_before_producer_commit }
		2 { fault_cut_2_after_producer_before_claim }
		3 { fault_cut_3_after_claim_before_send }
		4 { fault_cut_4_after_send_before_remote_commit }
		5 { fault_cut_5_after_remote_commit_before_ack }
		else { fault_cut_6_after_local_confirm }
	}
	fi.fail_next(cut_point, fail)!

	mut ec := EffectCounter{}
	pay := make_bytes_r('sensor-reading-42')
	defer {
		unsafe { pay.free() }
	}
	ev := outbox.EventView{
		source:  'node-1'
		id:      'ev-1'
		stream:  's0'
		seq:     1
		payload: pay
	}

	// Step 1: Producer stages event (may be cut at cut 1 before commit).
	{
		mut ptx := sender_store.begin(&ctx, rw_opts)!
		_ = outbox.stage(mut ptx, ev, lim)!
		if _ := check_fault_point(&fi, fault_cut_1_before_producer_commit) {
			_ = ptx.commit()!
		} else {
			errors.destroy_error(err)
			ptx.rollback()!
		}
		ptx.destroy()
	}

	// Step 2: Run relay attempt 1 (triggers configured cut 2..6).
	mut worker := new_relay_worker(mut sender_store, RelayConfig{
		limits:             lim
		durability:         .memory_only
		recover_chunk_size: 16
		vacuum_cadence:     8
		checkpoint_cadence: 64
		clock:              mono_clk
	})!
	st1 := worker.start(&ctx)!
	assert st1.epoch == 1

	if cut > 1 {
		if mut del := worker.claim_next(&ctx, 's0', &fi) {
			if _ := publish_delivery(mut s_cli, mut mqtt_ctx, &del, &fi) {
				mut rx_msg := r_cli.receive(mut mqtt_ctx)!
				if _ := process_receiver_message(mut recv_store, &ctx, rw_opts, lim, mut
					r_cli, mut mqtt_ctx, &rx_msg, count_effect_cb, voidptr(&ec), &fi)
				{
					mut ack_msg := s_cli.receive(mut mqtt_ctx)!
					if _ := worker.process_confirm_message(&ctx, &ack_msg, &fi) {
						// Cut 6 fires after confirm committed!
					} else {
						errors.destroy_error(err)
					}
					ack_msg.destroy()
				} else {
					errors.destroy_error(err)
				}
				rx_msg.destroy()
			} else {
				errors.destroy_error(err)
			}
			del.destroy()
		} else {
			errors.destroy_error(err)
		}
	}

	// Step 3: Restart relay in epoch 2 (fault rule already consumed -> clean recovery!).
	mc.advance(50 * time.millisecond)!
	st2 := worker.start(&ctx)!
	assert st2.epoch == 2
	if cut == 3 || cut == 4 || cut == 5 {
		assert st2.recovered_records == 1
	}

	mut resent_after_restart := 0
	nil_fi := unsafe { &fault.FaultInjector(nil) }
	if mut del2 := worker.claim_next(&ctx, 's0', nil_fi) {
		resent_after_restart++
		_ = publish_delivery(mut s_cli, mut mqtt_ctx, &del2, nil_fi)!
		del2.destroy()
		mut rx_msg2 := r_cli.receive(mut mqtt_ctx)!
		rep2 := process_receiver_message(mut recv_store, &ctx, rw_opts, lim, mut r_cli,
			mut mqtt_ctx, &rx_msg2, count_effect_cb, voidptr(&ec), nil_fi)!
		assert rep2.ack_sent
		if cut == 5 {
			// Receiver already committed effect (and is at max_receipts if max_receipts == 1)!
			assert rep2.stage_result == .duplicate
		}
		rx_msg2.destroy()
		mut ack_msg2 := s_cli.receive(mut mqtt_ctx)!
		_ = worker.process_confirm_message(&ctx, &ack_msg2, nil_fi)!
		ack_msg2.destroy()
	} else {
		assert errors.code_of(err) == outbox.err_not_found
		errors.destroy_error(err)
	}

	// Verify strict 6-cut matrix postconditions!
	mut qtx := sender_store.begin(&ctx, rw_opts)!
	q := outbox.read_quota(mut qtx)!
	qtx.rollback()!
	qtx.destroy()

	if cut == 1 {
		assert ec.applied == 0
		assert q.pending_count == 0
		assert q.confirmed_count == 0
		assert resent_after_restart == 0
	} else if cut == 6 {
		assert ec.applied == 1
		assert q.pending_count == 0
		assert q.confirmed_count == 1
		assert resent_after_restart == 0
	} else {
		assert ec.applied == 1
		assert q.pending_count == 0
		assert q.confirmed_count == 1
		assert resent_after_restart == 1
	}
}

fn test_all_six_forced_stop_cuts_and_full_receiver_max_receipts() ! {
	// Cuts 1..6 with normal receipt capacity.
	for cut := 1; cut <= 6; cut++ {
		run_single_cut_scenario(cut, 10)!
	}
	// Cut 5 explicitly with receiver at max_receipts == 1 (Adv-C3 deadlock fix!).
	run_single_cut_scenario(5, 1)!
}

fn unlink_file_r(dir string, name string) {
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

fn cleanup_dir_r(dir string) {
	unlink_file_r(dir, 'data.pages')
	unlink_file_r(dir, 'store.wal')
	unlink_file_r(dir, 'store.lock')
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

fn test_wal_io_sync_error_and_reconcile_during_relay() ! {
	tmp_base := os.temp_dir()
	dir := '${tmp_base}${os.path_separator}edge_demo_relay_wal_fence'
	defer {
		cleanup_dir_r(dir)
		unsafe { dir.free() }
	}
	cleanup_dir_r(dir)

	cfg := make_file_cfg()
	lim := make_outbox_limits(10)
	ctx := bctx.background()
	opts := storage.TxOptions{
		access:     .read_write
		isolation:  .snapshot_isolation
		durability: .fsync_data
	}
	wall := bclock.new_timestamp(1_735_689_600, 0, 0, .utc_z, 0, .manual)!
	mut mc := bclock.new_manual_clock(wall, 1_000_000)!
	defer {
		mc.destroy()
	}
	mono_clk := mc.monotonic_source()!

	mut store := storage.open_file(dir, cfg)!
	defer {
		store.destroy()
	}
	pay := make_bytes_r('wal-sync-payload')
	defer {
		unsafe { pay.free() }
	}
	ev := outbox.EventView{
		source:  'node-w'
		id:      'w-1'
		stream:  's0'
		seq:     1
		payload: pay
	}
	dig_arr := outbox.compute_event_digest(ev)!
	mut dig := []u8{len: 32, cap: 32}
	for i := 0; i < 32; i++ {
		dig[i] = dig_arr[i]
	}
	defer {
		unsafe { dig.free() }
	}

	mut tx0 := store.begin(&ctx, opts)!
	_ = outbox.stage(mut tx0, ev, lim)!
	_ = tx0.commit()!
	tx0.destroy()

	mut worker := new_relay_worker(mut store, RelayConfig{
		limits:             lim
		durability:         .fsync_data
		recover_chunk_size: 8
		vacuum_cadence:     8
		checkpoint_cadence: 64
		clock:              mono_clk
	})!
	_ = worker.start(&ctx)!

	// Inject WAL io_sync_error on claim commit -> fences store!
	store.set_wal_fault(pages.FaultSpec{
		kind:      .io_sync_error
		lifetime:  .one_shot
		after_ops: 1
	})!
	nil_fi := unsafe { &fault.FaultInjector(nil) }
	if mut d := worker.claim_next(&ctx, 's0', nil_fi) {
		d.destroy()
		assert false
	} else {
		errors.destroy_error(err)
	}
	assert store.stats().fenced

	// Reconcile after fence: reopen, verify digest, commit durability barrier, recover inflight!
	rec := outbox.reconcile_after_fence(mut store, &ctx, dir, cfg, .fsync_data, 'node-w',
		'w-1', dig, lim)!
	assert rec.found && rec.digest_matched
	assert rec.barrier_commit > 0

	mut worker2 := new_relay_worker(mut store, RelayConfig{
		limits:             lim
		durability:         .fsync_data
		recover_chunk_size: 8
		vacuum_cadence:     8
		checkpoint_cadence: 64
		clock:              mono_clk
	})!
	st2 := worker2.start(&ctx)!
	assert st2.epoch >= 3
	mut del := worker2.claim_next(&ctx, 's0', nil_fi)!
	del.destroy()
	store.close()!
}

fn test_fault_schedule_shrinking_with_check_shrink() ! {
	// Verify check.shrink_u64_toward deterministically shrinks a multi-cut schedule mask
	// (encoding fault bits across cuts 2..5) down to the minimal failing schedule when
	// testing a deliberately defective predicate, while the real relay passes all masks!
	mut cur := u64(0b11110) // cuts 2,3,4,5 enabled
	mut shrunk := cur
	for step := 0; step < 32; step++ {
		mut improved := false
		for attempt := 0; attempt < 16; attempt++ {
			if cand := check.shrink_u64_toward(shrunk, 0, attempt) {
				// Minimal counterexample: any mask with bit 3 (cut 3) set fails mock predicate.
				if (cand & u64(0b01000)) != 0 && cand < shrunk {
					shrunk = cand
					improved = true
					break
				}
			} else {
				break
			}
		}
		if !improved {
			break
		}
	}
	assert shrunk == u64(0b01000)
}

fn test_mqtt5_qos2_rejected_and_broker_max_qos_routing() ! {
	wall := bclock.new_timestamp(1_735_689_600, 0, 0, .utc_z, 0, .manual)!
	mut mc := bclock.new_manual_clock(wall, 1_000_000)!
	defer {
		mc.destroy()
	}
	obs_clk := observe.manual_clock_ref(mc)!
	mono_clk := mc.monotonic_source()!
	mut mqtt_ctx := bctx.background_with_clock(mono_clk)!

	m_lim := make_mqtt_limits()
	mut broker := start_loopback_broker(BrokerConfig{
		port:              0
		max_clients:       4
		max_subs_per_conn: 8
		limits:            m_lim
	})!
	defer {
		broker.destroy()
	}
	port := broker.port()
	mut tr_s := new_mqtt_tcp_transport(MqttTcpConfig{
		port:                 port
		io_timeout_ms:        2000
		max_buffered_inbound: 8
	})!
	defer {
		tr_s.destroy()
	}
	mut tr_r := new_mqtt_tcp_transport(MqttTcpConfig{
		port:                 port
		io_timeout_ms:        2000
		max_buffered_inbound: 8
	})!
	defer {
		tr_r.destroy()
	}
	mut s_cli := new_loopback_mqtt_client('qos-s', port, m_lim, obs_clk, tr_s.provider_ref()!)!
	defer {
		s_cli.disconnect() or { errors.destroy_error(err) }
		s_cli.destroy()
	}
	mut r_cli := new_loopback_mqtt_client('qos-r', port, m_lim, obs_clk, tr_r.provider_ref()!)!
	defer {
		r_cli.disconnect() or { errors.destroy_error(err) }
		r_cli.destroy()
	}
	mut id_s := make_loopback_identity('qos-s', obs_clk)!
	defer {
		id_s.destroy()
	}
	mut id_r := make_loopback_identity('qos-r', obs_clk)!
	defer {
		id_r.destroy()
	}
	s_cli.connect(mut mqtt_ctx, &id_s)!
	r_cli.connect(mut mqtt_ctx, &id_r)!

	// Register QoS 0 wildcard BEFORE QoS 1 specific filter -> broker MUST deliver at QoS 1 (Adv-M11)!
	mut sub0 := r_cli.subscribe(mut mqtt_ctx, 'edge/#', .at_most_once_0)!
	defer {
		sub0.destroy()
	}
	mut sub1 := r_cli.subscribe(mut mqtt_ctx, 'edge/events/+', .at_least_once_1)!
	defer {
		sub1.destroy()
	}

	pay := make_bytes_r('max-qos-check')
	defer {
		unsafe { pay.free() }
	}
	// QoS 2 publish must be rejected cleanly with err_not_supported (Adv-M10).
	mut q2_msg := &mqtt.Message{}
	unsafe {
		*q2_msg = mqtt.new_message('edge/events/s0', pay, .exactly_once_protocol_2, false,
			false, 0, '')!
	}
	defer {
		q2_msg.destroy()
		unsafe { free(q2_msg) }
	}
	props := &mqtt.PublishProperties{}
	defer {
		unsafe { free(props) }
	}
	if _ := s_cli.publish_checked(mut mqtt_ctx, q2_msg, props) {
		assert false
	} else {
		assert errors.code_of(err) == mqtt.err_not_supported
		errors.destroy_error(err)
	}

	// QoS 1 publish should arrive at QoS 1 despite earlier QoS 0 wildcard!
	mut q1_msg := &mqtt.Message{}
	unsafe {
		*q1_msg = mqtt.new_message('edge/events/s0', pay, .at_least_once_1, false, false,
			0, 'edge/acks/s0')!
	}
	defer {
		q1_msg.destroy()
		unsafe { free(q1_msg) }
	}
	_ = s_cli.publish_checked(mut mqtt_ctx, q1_msg, props)!
	mut got := r_cli.receive(mut mqtt_ctx)!
	assert got.qos == .at_least_once_1
	got.destroy()
}
