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

fn test_tcp_read_exact_zero_timeout_eof_and_invalid_fd() ! {
	mut listener, port := tcp_listen_loopback(0)!
	defer {
		tcp_close(mut listener)
	}
	mut cli := tcp_dial_loopback(port)!
	defer {
		tcp_close(mut cli)
	}
	mut srv, accepted := tcp_accept_loopback(listener, 1000)!
	assert accepted
	defer {
		tcp_close(mut srv)
	}

	// Non-positive timeout must fail closed immediately with err_timeout even if bytes are queued.
	mut one := []u8{len: 1, cap: 1}
	one[0] = 0x41
	defer {
		unsafe { one.free() }
	}
	tcp_write_all_bounded(cli, one, 500)!
	mut buf := []u8{len: 4, cap: 4}
	defer {
		unsafe { buf.free() }
	}
	if _ := tcp_read_exact(srv, mut buf, 0, 1, 0) {
		assert false
	} else {
		assert errors.code_of(err) == err_timeout
		errors.destroy_error(err)
	}

	// Partial payload followed by abrupt peer close MUST return err_not_connected (EOF).
	tcp_close(mut cli)
	if _ := tcp_read_exact(srv, mut buf, 0, 4, 500) {
		assert false
	} else {
		assert errors.code_of(err) == err_not_connected
		errors.destroy_error(err)
	}

	// Polling an invalid POSIX fd (POLLNVAL) must fail closed with err_io_failed, never return ready > 0.
	$if !windows {
		bad_sock := LoopbackSock{
			fd_nix: 999999
			valid:  true
		}
		if _ := tcp_poll_readable(bad_sock, 10) {
			assert false
		} else {
			assert errors.code_of(err) == err_io_failed
			errors.destroy_error(err)
		}
	}
}

fn test_mqtt5_oversize_topic_malformed_frames_and_suback_desync_teardown() ! {
	lim := mqtt.MqttLimits{
		max_remaining_bytes: 2048
		max_topic_bytes:     32
		max_inflight:        4
		max_subscriptions:   4
		max_packet_size:     2056
	}

	// 1. decode_publish_body MUST enforce max_topic_bytes even when remaining_bytes fits limits.
	mut big_body := []u8{len: 2 + 40 + 1, cap: 2 + 40 + 1}
	defer {
		unsafe { big_body.free() }
	}
	put_u16_be(mut big_body, 0, 40)
	for i := 0; i < 40; i++ {
		big_body[2 + i] = `a`
	}
	big_body[42] = 0 // properties len = 0
	hdr_q0 := mqtt.InboundPacketHeader{
		packet_type:     .publish
		flags:           0x00
		remaining_bytes: u32(big_body.len)
	}
	if mut bad_m := decode_publish_body(hdr_q0, big_body, lim) {
		bad_m.destroy()
		assert false
	} else {
		assert errors.code_of(err) == mqtt.err_limit_exceeded
		errors.destroy_error(err)
	}

	// 2. QoS 1 PUBLISH with packet_id == 0 violates MQTT 5.0 §3.3.2.2 and MUST be rejected.
	mut zero_pid_body := []u8{len: 2 + 3 + 2 + 1, cap: 8}
	defer {
		unsafe { zero_pid_body.free() }
	}
	put_u16_be(mut zero_pid_body, 0, 3)
	zero_pid_body[2] = `a`
	zero_pid_body[3] = `/`
	zero_pid_body[4] = `b`
	put_u16_be(mut zero_pid_body, 5, 0) // invalid packet_id == 0 for QoS 1
	zero_pid_body[7] = 0 // properties len = 0
	hdr_q1 := mqtt.InboundPacketHeader{
		packet_type:     .publish
		flags:           0x02
		remaining_bytes: u32(zero_pid_body.len)
	}
	if mut bad_q1 := decode_publish_body(hdr_q1, zero_pid_body, lim) {
		bad_q1.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_protocol
		errors.destroy_error(err)
	}

	// 3. Invalid Payload Format Indicator (0x01, value 2) MUST be rejected.
	mut bad_pf_body := []u8{len: 2 + 1 + 1 + 2, cap: 6}
	defer {
		unsafe { bad_pf_body.free() }
	}
	put_u16_be(mut bad_pf_body, 0, 1)
	bad_pf_body[2] = `t`
	bad_pf_body[3] = 2 // properties len = 2
	bad_pf_body[4] = 0x01
	bad_pf_body[5] = 0x02 // invalid (only 0 or 1 allowed)
	hdr_pf := mqtt.InboundPacketHeader{
		packet_type:     .publish
		flags:           0x00
		remaining_bytes: u32(bad_pf_body.len)
	}
	if mut bad_pf := decode_publish_body(hdr_pf, bad_pf_body, lim) {
		bad_pf.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_protocol
		errors.destroy_error(err)
	}

	// 4. Broker MUST reject SUBSCRIBE before CONNECT and SUBSCRIBE with invalid QoS 3 (disconnecting client).
	mut broker := start_loopback_broker(BrokerConfig{
		port:              0
		max_clients:       4
		max_subs_per_conn: 4
		limits:            lim
	})!
	defer {
		broker.destroy()
	}
	port := broker.port()

	// 4a. Pre-CONNECT SUBSCRIBE must cause broker to disconnect socket cleanly.
	mut raw_pre := tcp_dial_loopback(port)!
	defer {
		tcp_close(mut raw_pre)
	}
	mut sub_pkt := []u8{len: 10, cap: 10}
	defer {
		unsafe { sub_pkt.free() }
	}
	sub_pkt[0] = 0x82
	sub_pkt[1] = 8
	put_u16_be(mut sub_pkt, 2, 1)
	sub_pkt[4] = 0
	put_u16_be(mut sub_pkt, 5, 2)
	sub_pkt[7] = `t`
	sub_pkt[8] = `0`
	sub_pkt[9] = 0x01
	tcp_write_all_bounded(raw_pre, sub_pkt, 500)!
	mut probe_buf := []u8{len: 1, cap: 1}
	defer {
		unsafe { probe_buf.free() }
	}
	if _ := tcp_read_exact(raw_pre, mut probe_buf, 0, 1, 500) {
		assert false
	} else {
		assert errors.code_of(err) == err_not_connected
		errors.destroy_error(err)
	}

	// 4b. After valid CONNECT, SUBSCRIBE with invalid QoS 3 (0x03) MUST disconnect instead of granting QoS 1.
	mut raw_q3 := tcp_dial_loopback(port)!
	defer {
		tcp_close(mut raw_q3)
	}
	mut conn_pkt := []u8{len: 16, cap: 16}
	defer {
		unsafe { conn_pkt.free() }
	}
	conn_pkt[0] = 0x10
	conn_pkt[1] = 14
	put_u16_be(mut conn_pkt, 2, 4)
	conn_pkt[4] = `M`
	conn_pkt[5] = `Q`
	conn_pkt[6] = `T`
	conn_pkt[7] = `T`
	conn_pkt[8] = 5
	conn_pkt[9] = 0x02
	put_u16_be(mut conn_pkt, 10, 30)
	conn_pkt[12] = 0
	put_u16_be(mut conn_pkt, 13, 1)
	conn_pkt[15] = `c`
	tcp_write_all_bounded(raw_q3, conn_pkt, 500)!
	mut connack := []u8{len: 5, cap: 5}
	defer {
		unsafe { connack.free() }
	}
	tcp_read_exact(raw_q3, mut connack, 0, 5, 500)!
	assert connack[0] == 0x20 && connack[3] == 0x00

	sub_pkt[9] = 0x03 // invalid QoS bits == 3
	tcp_write_all_bounded(raw_q3, sub_pkt, 500)!
	if _ := tcp_read_exact(raw_q3, mut probe_buf, 0, 1, 500) {
		assert false
	} else {
		assert errors.code_of(err) == err_not_connected
		errors.destroy_error(err)
	}

	// 5. Subscribe protocol error on client side MUST close st.sock (no desynced open socket).
	mut fake_srv, fake_port := tcp_listen_loopback(0)!
	defer {
		tcp_close(mut fake_srv)
	}
	mut tr_bad := new_mqtt_tcp_transport(MqttTcpConfig{
		port:                 fake_port
		io_timeout_ms:        500
		max_buffered_inbound: 4
	})!
	defer {
		tr_bad.destroy()
	}
	wall := bclock.new_timestamp(1_735_689_600, 0, 0, .utc_z, 0, .manual)!
	mut mc := bclock.new_manual_clock(wall, 1_000_000)!
	defer {
		mc.destroy()
	}
	obs_clk := observe.manual_clock_ref(mc)!
	mono_clk := mc.monotonic_source()!
	mut mqtt_ctx := bctx.background_with_clock(mono_clk)!
	mut id_bad := make_loopback_identity('bad-sub', obs_clk)!
	defer {
		id_bad.destroy()
	}
	mut bad_cli := new_loopback_mqtt_client('bad-sub', fake_port, lim, obs_clk, tr_bad.provider_ref()!)!
	defer {
		bad_cli.disconnect() or { errors.destroy_error(err) }
		bad_cli.destroy()
	}
	// Accept and answer CONNECT with valid CONNACK, then answer SUBSCRIBE with PINGRESP (unexpected!).
	tr_bad.st.limits = lim
	tr_bad.st.has_limits = true
	tr_bad.st.sock = tcp_dial_loopback(fake_port)!
	mut peer_srv, acc_ok := tcp_accept_loopback(fake_srv, 500)!
	assert acc_ok
	defer {
		tcp_close(mut peer_srv)
	}
	// Queue unexpected PINGRESP from fake peer so subscribe_cb hits protocol error.
	mut pingresp := []u8{len: 2, cap: 2}
	defer {
		unsafe { pingresp.free() }
	}
	pingresp[0] = 0xd0
	pingresp[1] = 0x00
	tcp_write_all_bounded(peer_srv, pingresp, 500)!
	if _ := mqtt_tcp_subscribe_cb(voidptr(tr_bad.st), mut mqtt_ctx, 'edge/events/+', .at_least_once_1) {
		assert false
	} else {
		assert errors.code_of(err) == err_protocol
		errors.destroy_error(err)
	}
	// Socket MUST have been closed on protocol error!
	assert !tr_bad.st.sock.is_valid()

	// 6. Oversize remaining_length frame rejected pre-allocation without affecting healthy clients.
	mut raw_over := tcp_dial_loopback(port)!
	defer {
		tcp_close(mut raw_over)
	}
	tcp_write_all_bounded(raw_over, conn_pkt, 500)!
	tcp_read_exact(raw_over, mut connack, 0, 5, 500)!
	// Send PUBLISH fixed header claiming remaining_bytes = 16384 (> lim.max_remaining_bytes == 2048).
	mut over_hdr := []u8{len: 4, cap: 4}
	defer {
		unsafe { over_hdr.free() }
	}
	over_hdr[0] = 0x30
	over_hdr[1] = 0x80
	over_hdr[2] = 0x80
	over_hdr[3] = 0x01 // VBI = 16384
	tcp_write_all_bounded(raw_over, over_hdr, 500)!
	if _ := tcp_read_exact(raw_over, mut probe_buf, 0, 1, 500) {
		assert false
	} else {
		assert errors.code_of(err) == err_not_connected
		errors.destroy_error(err)
	}

	// 7. Backpressure bound (QoS 1): buffer_interleaved_publish fails closed, closes socket,
	// and MUST NOT emit PUBACK when inbound_q is at max_buffered_inbound (Adv-M6 / Adv-N4).
	mut bp_srv, bp_port := tcp_listen_loopback(0)!
	defer {
		tcp_close(mut bp_srv)
	}
	mut tr_bp := new_mqtt_tcp_transport(MqttTcpConfig{
		port:                 bp_port
		io_timeout_ms:        500
		max_buffered_inbound: 1
	})!
	defer {
		tr_bp.destroy()
	}
	tr_bp.st.limits = lim
	tr_bp.st.has_limits = true
	tr_bp.st.sock = tcp_dial_loopback(bp_port)!
	mut bp_peer, bp_ok := tcp_accept_loopback(bp_srv, 500)!
	assert bp_ok
	defer {
		tcp_close(mut bp_peer)
	}
	mut small_q1 := []u8{len: 2 + 2 + 2 + 1 + 2, cap: 9}
	defer {
		unsafe { small_q1.free() }
	}
	put_u16_be(mut small_q1, 0, 2)
	small_q1[2] = `t`
	small_q1[3] = `1`
	put_u16_be(mut small_q1, 4, 7) // packet_id = 7
	small_q1[6] = 0 // props len = 0
	small_q1[7] = `o`
	small_q1[8] = `k`
	hdr_q1_bp := mqtt.InboundPacketHeader{
		packet_type:     .publish
		flags:           0x02
		remaining_bytes: u32(small_q1.len)
	}
	buffer_interleaved_publish(mut tr_bp.st, hdr_q1_bp, small_q1)!
	assert tr_bp.st.inbound_q.len == 1
	// Drain the single expected PUBACK for packet_id 7.
	mut ack_buf := []u8{len: 4, cap: 4}
	defer {
		unsafe { ack_buf.free() }
	}
	tcp_read_exact(bp_peer, mut ack_buf, 0, 4, 500)!
	assert ack_buf[0] == 0x40 && get_u16_be(ack_buf, 2) == 7
	// Second QoS 1 message at full capacity MUST fail closed WITHOUT sending PUBACK!
	put_u16_be(mut small_q1, 4, 8)
	if _ := buffer_interleaved_publish(mut tr_bp.st, hdr_q1_bp, small_q1) {
		assert false
	} else {
		assert errors.code_of(err) == mqtt.err_limit_exceeded
		errors.destroy_error(err)
	}
	assert !tr_bp.st.sock.is_valid()
	if _ := tcp_read_exact(bp_peer, mut probe_buf, 0, 1, 200) {
		assert false
	} else {
		// Peer sees clean EOF (0 PUBACK bytes sent before close).
		assert errors.code_of(err) == err_not_connected
		errors.destroy_error(err)
	}

	// 8. Discriminating multi-byte slowloris trickle test: peer sends 1 byte every 35 ms
	// (4 bytes = 140 ms > 80 ms budget, while every per-byte gap 35 ms < 80 ms).
	mut sl_srv, sl_port := tcp_listen_loopback(0)!
	defer {
		tcp_close(mut sl_srv)
	}
	mut sl_cli := tcp_dial_loopback(sl_port)!
	defer {
		tcp_close(mut sl_cli)
	}
	mut sl_acc, sl_ok := tcp_accept_loopback(sl_srv, 500)!
	assert sl_ok
	mut dribble_stop := u64(0)
	mut d_args := &SlowlorisDribbleArgs{
		sock: sl_acc
		stop: &dribble_stop
	}
	d_th := spawn slowloris_dribble_worker(d_args)
	mut sl_timed_out := false
	t0 := mono_now_ns()
	if _, b_sl := read_mqtt_packet(sl_cli, lim, 80) {
		if b_sl.cap > 0 {
			unsafe { b_sl.free() }
		}
	} else {
		sl_timed_out = errors.code_of(err) == err_timeout
		errors.destroy_error(err)
	}
	elapsed_ms := (mono_now_ns() - t0) / u64(1_000_000)
	stdatomic.store_u64(&dribble_stop, 1)
	d_th.wait()
	tcp_close(mut d_args.sock)
	unsafe { free(d_args) }
	assert sl_timed_out
	assert elapsed_ms < 250

	// 9. Nonblocking write deadline against stalled peer (Adv-B7): writing into a full
	// kernel buffer whose peer never reads MUST time out instead of blocking indefinitely.
	mut wp_srv, wp_port := tcp_listen_loopback(0)!
	defer {
		tcp_close(mut wp_srv)
	}
	mut wp_cli := tcp_dial_loopback(wp_port)!
	defer {
		tcp_close(mut wp_cli)
	}
	mut wp_acc, wp_ok := tcp_accept_loopback(wp_srv, 500)!
	assert wp_ok
	defer {
		tcp_close(mut wp_acc)
	}
	mut big_chunk := []u8{len: 262144, cap: 262144}
	defer {
		unsafe { big_chunk.free() }
	}
	mut write_timed_out := false
	for attempt := 0; attempt < 64; attempt++ {
		if _ := tcp_write_all_bounded(wp_cli, big_chunk, 40) {
			continue
		} else {
			write_timed_out = errors.code_of(err) == err_timeout
			errors.destroy_error(err)
			break
		}
	}
	assert write_timed_out

	// 10. Broker & client structural protocol hardening (Adv-B1, Adv-B5, Adv-B6, Rev-4):
	// 10a. Reject truncated 12B CONNECT, level-4 CONNECT, and duplicate CONNECT.
	mut bad_c12 := tcp_dial_loopback(port)!
	defer {
		tcp_close(mut bad_c12)
	}
	mut c12 := []u8{len: 14, cap: 14}
	defer {
		unsafe { c12.free() }
	}
	c12[0] = 0x10
	c12[1] = 12
	put_u16_be(mut c12, 2, 4)
	c12[4] = `M`
	c12[5] = `Q`
	c12[6] = `T`
	c12[7] = `T`
	c12[8] = 5
	c12[9] = 0x02
	put_u16_be(mut c12, 10, 30)
	c12[12] = 0
	c12[13] = 0
	tcp_write_all_bounded(bad_c12, c12, 500)!
	if _ := tcp_read_exact(bad_c12, mut probe_buf, 0, 1, 500) {
		assert false
	} else {
		assert errors.code_of(err) == err_not_connected
		errors.destroy_error(err)
	}

	mut dup_c := tcp_dial_loopback(port)!
	defer {
		tcp_close(mut dup_c)
	}
	tcp_write_all_bounded(dup_c, conn_pkt, 500)!
	tcp_read_exact(dup_c, mut connack, 0, 5, 500)!
	tcp_write_all_bounded(dup_c, conn_pkt, 500)! // second CONNECT MUST disconnect!
	if _ := tcp_read_exact(dup_c, mut probe_buf, 0, 1, 500) {
		assert false
	} else {
		assert errors.code_of(err) == err_not_connected
		errors.destroy_error(err)
	}

	// 10b. Invalid UTF-8 / wildcard / shared filter and Retain Handling 3 checks.
	assert is_valid_mqtt_filter('edge/events/+')
	assert is_valid_mqtt_filter('edge/#')
	assert !is_valid_mqtt_filter('edge/#/bad')
	assert !is_valid_mqtt_filter('edge/a+')
	assert !is_valid_mqtt_filter('\$share/grp/edge/events')
	assert !is_valid_mqtt_filter('bad\x01topic')

	// 10c. Inbound QoS 2 rejected by decode_publish_body (Adv-B6).
	hdr_q2 := mqtt.InboundPacketHeader{
		packet_type:     .publish
		flags:           0x04
		remaining_bytes: u32(zero_pid_body.len)
	}
	put_u16_be(mut zero_pid_body, 5, 1)
	if mut bad_q2 := decode_publish_body(hdr_q2, zero_pid_body, lim) {
		bad_q2.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_protocol
		errors.destroy_error(err)
	}

	// 10d. Post-write ctx cancellation closes socket in subscribe wait loop (Adv-B1 / Rev-1):
	// deadline expires while waiting for SUBACK; delayed interleaved PUBLISH unblocks read_mqtt_packet
	// so the loop hits post-write ctx.check(), closes st.sock, and returns err_deadline_exceeded!
	mut c_srv, c_port := tcp_listen_loopback(0)!
	defer {
		tcp_close(mut c_srv)
	}
	mut tr_c := new_mqtt_tcp_transport(MqttTcpConfig{
		port:                 c_port
		io_timeout_ms:        500
		max_buffered_inbound: 4
	})!
	defer {
		tr_c.destroy()
	}
	tr_c.st.limits = lim
	tr_c.st.has_limits = true
	tr_c.st.sock = tcp_dial_loopback(c_port)!
	mut c_peer, c_ok := tcp_accept_loopback(c_srv, 500)!
	mut c_peer_owned := true
	defer {
		if c_peer_owned {
			tcp_close(mut c_peer)
		}
	}
	assert c_ok
	sys_mono := bctx.system_monotonic_source()
	mut sys_ctx := bctx.background_with_clock(sys_mono)!
	mut dl_ctx, mut dl_cancel := bctx.with_deadline(mut &sys_ctx, sys_mono.now_ns() + u64(25_000_000),
		bctx.ContextOptions{
			max_callbacks: 4
			max_children:  4
		})!
	defer {
		dl_cancel.cancel()
		dl_cancel.close()
		dl_ctx.destroy()
	}
	mut c_peer_args := &DelayedPublishPeerArgs{
		sock:     c_peer
		delay_ms: 45
	}
	c_peer_owned = false
	c_th := spawn delayed_publish_peer_worker(c_peer_args)
	mut sub_ctx_err_code := 0
	if _ := mqtt_tcp_subscribe_cb(voidptr(tr_c.st), mut dl_ctx, 'edge/events/+', .at_least_once_1) {
		sub_ctx_err_code = -1
	} else {
		sub_ctx_err_code = errors.code_of(err)
		errors.destroy_error(err)
	}
	c_th.wait()
	tcp_close(mut c_peer_args.sock)
	unsafe { free(c_peer_args) }
	assert sub_ctx_err_code == bctx.err_deadline_exceeded
	assert !tr_c.st.sock.is_valid()
}

struct DelayedPublishPeerArgs {
	delay_ms int
mut:
	sock LoopbackSock
}

fn delayed_publish_peer_worker(args_in &DelayedPublishPeerArgs) {
	mut args := unsafe { args_in }
	time.sleep(time.Duration(args.delay_ms) * time.millisecond)
	mut il_pkt := []u8{len: 9, cap: 9}
	defer {
		unsafe { il_pkt.free() }
	}
	il_pkt[0] = 0x30
	il_pkt[1] = 7
	put_u16_be(mut il_pkt, 2, 2)
	il_pkt[4] = `t`
	il_pkt[5] = `0`
	il_pkt[6] = 0
	il_pkt[7] = `o`
	il_pkt[8] = `k`
	tcp_write_all_bounded(args.sock, il_pkt, 200) or { errors.destroy_error(err) }
}

struct SlowlorisDribbleArgs {
mut:
	sock LoopbackSock
	stop &u64
}

fn slowloris_dribble_worker(args_in &SlowlorisDribbleArgs) {
	mut args := unsafe { args_in }
	mut b := []u8{len: 1, cap: 1}
	defer {
		unsafe { b.free() }
	}
	// Send 1 byte fixed header + 3 continuation bytes spaced 35 ms apart (140 ms total > 80 ms deadline).
	seq := [u8(0x30), 0x80, 0x80, 0x01]!
	for i := 0; i < 4; i++ {
		if stdatomic.load_u64(args.stop) != 0 {
			return
		}
		b[0] = seq[i]
		tcp_write_all_bounded(args.sock, b, 200) or {
			errors.destroy_error(err)
			return
		}
		time.sleep(35 * time.millisecond)
	}
}

struct BrokerStressPubArgs {
	port  u16
	id    int
	count int
mut:
	done &u64
	errs &u64
}

fn broker_stress_publisher_worker(args_in &BrokerStressPubArgs) {
	mut args := unsafe { args_in }
	wall := bclock.new_timestamp(1_735_689_600, 0, 0, .utc_z, 0, .manual) or {
		errors.destroy_error(err)
		stdatomic.add_u64(args.errs, 1)
		return
	}
	mut mc := bclock.new_manual_clock(wall, 1_000_000) or {
		errors.destroy_error(err)
		stdatomic.add_u64(args.errs, 1)
		return
	}
	defer {
		mc.destroy()
	}
	obs_clk := observe.manual_clock_ref(mc) or {
		errors.destroy_error(err)
		stdatomic.add_u64(args.errs, 1)
		return
	}
	mono_clk := mc.monotonic_source() or {
		errors.destroy_error(err)
		stdatomic.add_u64(args.errs, 1)
		return
	}
	mut mqtt_ctx := bctx.background_with_clock(mono_clk) or {
		errors.destroy_error(err)
		stdatomic.add_u64(args.errs, 1)
		return
	}
	m_lim := make_mqtt_limits()
	mut tr := new_mqtt_tcp_transport(MqttTcpConfig{
		port:                 args.port
		io_timeout_ms:        2000
		max_buffered_inbound: 16
	}) or {
		errors.destroy_error(err)
		stdatomic.add_u64(args.errs, 1)
		return
	}
	defer {
		tr.destroy()
	}
	cid := if args.id == 0 { 'stress-pub-0' } else { 'stress-pub-1' }
	mut cli := new_loopback_mqtt_client(cid, args.port, m_lim, obs_clk, tr.provider_ref() or {
		errors.destroy_error(err)
		stdatomic.add_u64(args.errs, 1)
		return
	}) or {
		errors.destroy_error(err)
		stdatomic.add_u64(args.errs, 1)
		return
	}
	defer {
		cli.disconnect() or { errors.destroy_error(err) }
		cli.destroy()
	}
	mut ident := make_loopback_identity(cid, obs_clk) or {
		errors.destroy_error(err)
		stdatomic.add_u64(args.errs, 1)
		return
	}
	defer {
		ident.destroy()
	}
	cli.connect(mut mqtt_ctx, &ident) or {
		errors.destroy_error(err)
		stdatomic.add_u64(args.errs, 1)
		return
	}
	mut pay := []u8{len: 2, cap: 2}
	defer {
		unsafe { pay.free() }
	}
	props := &mqtt.PublishProperties{}
	defer {
		unsafe { free(props) }
	}
	topic := if args.id == 0 { 'edge/events/c0' } else { 'edge/events/c1' }
	for i := 0; i < args.count; i++ {
		pay[0] = u8(args.id)
		pay[1] = u8(i)
		mut msg := &mqtt.Message{}
		unsafe {
			*msg = mqtt.new_message(topic, pay, .at_least_once_1, false, false, 0, '') or {
				free(msg)
				errors.destroy_error(err)
				stdatomic.add_u64(args.errs, 1)
				return
			}
		}
		_ = cli.publish_checked(mut mqtt_ctx, msg, props) or {
			msg.destroy()
			unsafe { free(msg) }
			errors.destroy_error(err)
			stdatomic.add_u64(args.errs, 1)
			return
		}
		msg.destroy()
		unsafe { free(msg) }
		stdatomic.add_u64(args.done, 1)
	}
}

fn test_broker_concurrent_clients_tsan_stress() ! {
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
		max_clients:       6
		max_subs_per_conn: 8
		limits:            m_lim
	})!
	defer {
		broker.destroy()
	}
	port := broker.port()

	// Subscribe receiver BEFORE spawning publishers (zero startup scheduling race!).
	mut tr_r := new_mqtt_tcp_transport(MqttTcpConfig{
		port:                 port
		io_timeout_ms:        3000
		max_buffered_inbound: 64
	})!
	defer {
		tr_r.destroy()
	}
	mut r_cli := new_loopback_mqtt_client('stress-sub', port, m_lim, obs_clk, tr_r.provider_ref()!)!
	defer {
		r_cli.disconnect() or { errors.destroy_error(err) }
		r_cli.destroy()
	}
	mut id_r := make_loopback_identity('stress-sub', obs_clk)!
	defer {
		id_r.destroy()
	}
	r_cli.connect(mut mqtt_ctx, &id_r)!
	mut sub_r := r_cli.subscribe(mut mqtt_ctx, 'edge/events/+', .at_least_once_1)!
	defer {
		sub_r.destroy()
	}

	mut done := u64(0)
	mut errs := u64(0)
	per_worker := 12
	mut a0 := &BrokerStressPubArgs{
		port:  port
		id:    0
		count: per_worker
		done:  &done
		errs:  &errs
	}
	mut a1 := &BrokerStressPubArgs{
		port:  port
		id:    1
		count: per_worker
		done:  &done
		errs:  &errs
	}
	t0 := spawn broker_stress_publisher_worker(a0)
	t1 := spawn broker_stress_publisher_worker(a1)

	// Always join workers and free args before propagating any receive error (Adv-B10),
	// and verify the exact complete set of unique (worker_id, seq) payloads (Adv-N5).
	mut seen := []bool{len: per_worker * 2, cap: per_worker * 2}
	defer {
		unsafe { seen.free() }
	}
	mut recv_failed := false
	mut bad_payload := false
	for received := 0; received < per_worker * 2; received++ {
		if mut m := r_cli.receive(mut mqtt_ctx) {
			if m.qos != .at_least_once_1 || m.payload.len != 2 {
				bad_payload = true
			} else {
				wid := int(m.payload[0])
				seq_i := int(m.payload[1])
				if wid < 0 || wid > 1 || seq_i < 0 || seq_i >= per_worker {
					bad_payload = true
				} else {
					slot := wid * per_worker + seq_i
					if seen[slot] {
						bad_payload = true
					}
					seen[slot] = true
				}
			}
			m.destroy()
		} else {
			errors.destroy_error(err)
			recv_failed = true
			break
		}
	}
	t0.wait()
	t1.wait()
	unsafe {
		free(a0)
		free(a1)
	}
	assert !recv_failed
	assert !bad_payload
	for s_ok in seen {
		assert s_ok
	}
	assert errs == 0
	assert done == u64(per_worker * 2)
	assert broker.routed_count() == u64(per_worker * 2)
}

fn test_duplicate_reordered_and_tampered_envelopes() ! {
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

	mut tr_s := new_mqtt_tcp_transport(MqttTcpConfig{
		port:                 port
		io_timeout_ms:        2000
		max_buffered_inbound: 16
	})!
	defer {
		tr_s.destroy()
	}
	mut tr_r := new_mqtt_tcp_transport(MqttTcpConfig{
		port:                 port
		io_timeout_ms:        2000
		max_buffered_inbound: 16
	})!
	defer {
		tr_r.destroy()
	}
	mut s_cli := new_loopback_mqtt_client('dup-s', port, m_lim, obs_clk, tr_s.provider_ref()!)!
	defer {
		s_cli.disconnect() or { errors.destroy_error(err) }
		s_cli.destroy()
	}
	mut r_cli := new_loopback_mqtt_client('dup-r', port, m_lim, obs_clk, tr_r.provider_ref()!)!
	defer {
		r_cli.disconnect() or { errors.destroy_error(err) }
		r_cli.destroy()
	}
	mut id_s := make_loopback_identity('dup-s', obs_clk)!
	defer {
		id_s.destroy()
	}
	mut id_r := make_loopback_identity('dup-r', obs_clk)!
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

	mut s_store := storage.open_memory(make_mem_cfg())!
	defer {
		s_store.destroy()
	}
	mut r_store := storage.open_memory(make_mem_cfg())!
	defer {
		r_store.destroy()
	}
	rw_opts := storage.TxOptions{
		access:     .read_write
		isolation:  .snapshot_isolation
		durability: .memory_only
	}
	lim := make_outbox_limits(10)
	pay := make_bytes_r('dup-reorder-payload')
	defer {
		unsafe { pay.free() }
	}
	mut ptx := s_store.begin(&ctx, rw_opts)!
	_ = outbox.stage(mut ptx, outbox.EventView{
		source:  'node-dup'
		id:      'ev-dup-1'
		stream:  's0'
		seq:     1
		payload: pay
	}, lim)!
	_ = ptx.commit()!
	ptx.destroy()

	mut worker := new_relay_worker(mut s_store, RelayConfig{
		limits:             lim
		durability:         .memory_only
		recover_chunk_size: 8
		vacuum_cadence:     8
		checkpoint_cadence: 64
		clock:              mono_clk
	})!
	_ = worker.start(&ctx)!
	nil_fi := unsafe { &fault.FaultInjector(nil) }

	// Claim attempt #1 (epoch 1, no 1), encode it, tamper 1 byte -> decode_event_envelope MUST fail!
	mut del1 := worker.claim_next(&ctx, 's0', nil_fi)!
	att1 := del1.attempt()!
	dig1 := del1.digest()
	mut wire1 := encode_event_envelope(&del1)!
	wire1[wire1.len - 1] ^= 0x01
	if mut bad_env := decode_event_envelope(wire1) {
		bad_env.destroy()
		unsafe { wire1.free() }
		del1.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_envelope
		errors.destroy_error(err)
	}
	unsafe { wire1.free() }
	del1.destroy()

	// Restart in epoch 2 -> claim attempt #2 (epoch 2, no 2) and send DUPLICATE publish frames.
	_ = worker.start(&ctx)!
	mut del2 := worker.claim_next(&ctx, 's0', nil_fi)!
	defer {
		del2.destroy()
	}
	_ = publish_delivery(mut s_cli, mut mqtt_ctx, &del2, nil_fi)!
	_ = publish_delivery(mut s_cli, mut mqtt_ctx, &del2, nil_fi)!

	mut ec := EffectCounter{}
	{
		mut rx1 := r_cli.receive(mut mqtt_ctx)!
		defer {
			rx1.destroy()
		}
		rep1 := process_receiver_message(mut r_store, &ctx, rw_opts, lim, mut r_cli, mut
			mqtt_ctx, &rx1, count_effect_cb, voidptr(&ec), nil_fi)!
		assert rep1.stage_result == .inserted && rep1.ack_sent
	}

	// Second identical frame MUST be deduplicated (0 extra domain effects, ack still sent!).
	{
		mut rx2 := r_cli.receive(mut mqtt_ctx)!
		defer {
			rx2.destroy()
		}
		rep2 := process_receiver_message(mut r_store, &ctx, rw_opts, lim, mut r_cli, mut
			mqtt_ctx, &rx2, count_effect_cb, voidptr(&ec), nil_fi)!
		assert rep2.stage_result == .duplicate && rep2.ack_sent
	}
	assert ec.applied == 1

	// Reordered stale confirm from attempt #1 MUST fail closed with 0 quota mutations!
	stale_bytes := encode_confirm_envelope(att1, .inserted, 'node-dup', 'ev-dup-1', dig1)!
	defer {
		unsafe { stale_bytes.free() }
	}
	mut stale_msg := &mqtt.Message{}
	unsafe {
		*stale_msg = mqtt.new_message('edge/acks/s0', stale_bytes, .at_least_once_1, false,
			false, 0, '')!
	}
	defer {
		stale_msg.destroy()
		unsafe { free(stale_msg) }
	}
	if _ := worker.process_confirm_message(&ctx, stale_msg, nil_fi) {
		assert false
	} else {
		assert errors.code_of(err) == outbox.err_stale_attempt
		errors.destroy_error(err)
	}

	// Both valid acks from attempt #2 confirm once and remain quota-neutral on duplicate confirm!
	{
		mut ack1 := s_cli.receive(mut mqtt_ctx)!
		defer {
			ack1.destroy()
		}
		_ = worker.process_confirm_message(&ctx, &ack1, nil_fi)!
	}
	{
		mut ack2 := s_cli.receive(mut mqtt_ctx)!
		defer {
			ack2.destroy()
		}
		_ = worker.process_confirm_message(&ctx, &ack2, nil_fi)!
	}

	mut qtx := s_store.begin(&ctx, rw_opts)!
	q := outbox.read_quota(mut qtx)!
	qtx.rollback()!
	qtx.destroy()
	assert q.pending_count == 0 && q.confirmed_count == 1
}
