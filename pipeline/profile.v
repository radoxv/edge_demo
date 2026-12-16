// Module pipeline implements the deterministic Radox Edge lab profile loader,
// separated measurement/reception/monotonic time observation generator,
// flow.window aggregation + offline oracle + deterministic reconstruction,
// non-blocking otlphttp telemetry with redaction, honest energy probing, and
// canonical radoxv.run.v1 JSON manifest verification.
module pipeline

import base.errors
import edge_demo.outbox
import flow.window
import os
import storage
import storage.pages
import wire.mqtt

// Local stable error codes for module edge_demo.pipeline (260401..260499).
pub const err_invalid_config = 260401
pub const err_invalid_profile = 260402
pub const err_invalid_args = 260403
pub const err_uninitialized = 260404
pub const err_io_failed = 260405
pub const err_verify_failed = 260406
pub const err_window_failed = 260407
pub const err_telemetry_failed = 260408
pub const err_storage_failed = 260409
pub const err_relay_failed = 260410
pub const err_overflow = 260411

// Profile captures all explicit policy parameters loaded from a TOML profile file
// (strict mechanism/policy separation; zero hidden defaults).
pub struct Profile {
pub mut:
	profile_name             string
	streams                  int
	default_count            u64
	payload_bytes            int
	out_of_order_permille    int
	late_permille            int
	window_size_ms           i64
	allowed_lateness_ms      i64
	late_policy              string
	max_key_bytes            int
	max_payload_bytes        int
	max_pending              u64
	max_pending_bytes        u64
	max_receipts             u64
	page_size                int
	max_pages                u64
	max_wal_record_bytes     u64
	max_wal_bytes            u64
	max_keys                 int
	max_versions_per_key     int
	max_scan_rows            int
	vacuum_cadence           u64
	checkpoint_cadence       u64
	mqtt_max_remaining_bytes u32
	mqtt_max_topic_bytes     int
	mqtt_max_inflight        u16
	mqtt_max_subscriptions   int
	mqtt_max_packet_size     u32
	recover_chunk_size       int
	otlp_max_queue_bytes     u64
	otlp_max_batch_bytes     u64
	otlp_max_reply_bytes     u64
	otlp_max_attempts        int
mut:
	owned bool
}

// destroy frees owned Profile strings idempotently under -gc none.
pub fn (mut p Profile) destroy() {
	if !p.owned {
		return
	}
	p.owned = false
	if p.profile_name.len > 0 {
		unsafe { p.profile_name.free() }
	}
	if p.late_policy.len > 0 {
		unsafe { p.late_policy.free() }
	}
	p = Profile{}
}

// validate verifies every Profile field is explicitly set and internally consistent.
pub fn (p &Profile) validate() ! {
	max_window_ms := i64(86_400_000) // 24h ceiling guarantees ms * 1_000_000 fits in i64
	if p.profile_name == '' || p.streams <= 0 || p.default_count == 0 || p.payload_bytes < 48
		|| p.out_of_order_permille < 0 || p.out_of_order_permille > 1000 || p.late_permille < 0
		|| p.late_permille > 1000 || p.out_of_order_permille + p.late_permille > 1000
		|| p.window_size_ms <= 0 || p.window_size_ms > max_window_ms
		|| p.allowed_lateness_ms < 0 || p.allowed_lateness_ms > max_window_ms {
		return errors.new_literal(err_invalid_profile, .invalid_input, 'invalid pipeline workload parameters in profile')
	}
	_ = p.late_policy_enum()!
	ol := p.outbox_limits()
	ol.validate() or {
		errors.destroy_error(err)
		return errors.new_literal(err_invalid_profile, .invalid_input, 'invalid outbox limits in profile')
	}
	if p.payload_bytes > p.max_payload_bytes || p.max_payload_bytes > max_i32 - 512 {
		return errors.new_literal(err_invalid_profile, .invalid_input, 'payload_bytes exceeds max_payload_bytes in profile')
	}
	sc := p.store_config(.memory_only)
	sc.validate() or {
		errors.destroy_error(err)
		return errors.new_literal(err_invalid_profile, .invalid_input, 'invalid storage sizing in profile')
	}
	// Composed capacity invariants (Adv-M17):
	// 1. Event record value must fit comfortably inside a checkpoint BPlusTree leaf page.
	if p.page_size < 512 || p.payload_bytes > p.page_size - 512 {
		return errors.new_literal(err_invalid_profile, .invalid_input, 'payload_bytes too large for storage page_size checkpoint leaf')
	}
	// 2. Even a 1-stream workload performing 2 hot-key updates per event must vacuum before max_versions_per_key.
	if p.max_versions_per_key < 4 || p.vacuum_cadence == 0
		|| p.vacuum_cadence > u64(p.max_versions_per_key - 2) / u64(2) {
		return errors.new_literal(err_invalid_profile, .invalid_input, 'vacuum_cadence exceeds safe hot-key max_versions_per_key headroom')
	}
	// 3. Exact worst-case WAL stage record, MQTT remaining length, and MQTT total packet ceilings
	// (matching outbox.estimate_stage_wal_bytes and EDEV PUBLISH wire framing for generated ids/streams).
	max_src_len := u64(11) // 'edge-node-0'
	max_id_len := u64(23) // 'ev-' + max_u64 (20 digits)
	max_stream_len := u64(11) // 's' + max_i32 (10 digits)
	pay_u64 := u64(p.payload_bytes)
	exact_wal := u64(16 + 4 * 9) + (u64(13) + max_stream_len) +
		(u64(73) + max_src_len + max_id_len + max_stream_len + pay_u64) +
		(u64(9) + max_src_len + max_id_len) + (u64(48) + max_stream_len) + u64(12 + 28) +
		(u64(5) + max_stream_len + u64(21))
	k_plus_wal := pay_u64 + max_src_len + max_id_len + max_stream_len +
		outbox.stage_wal_overhead_bytes
	min_wal_rec := if exact_wal > k_plus_wal { exact_wal } else { k_plus_wal }
	// EDEV payload + MQTT 5.0 PUBLISH variable header (topic 'edge/events/<stream>', pid, response_topic 'edge/acks/<stream>').
	edev_bytes := u64(72) + max_src_len + max_id_len + max_stream_len + pay_u64
	mqtt_var_hdr := u64(2 + 12) + max_stream_len + u64(2 + 1 + 3 + 10) + max_stream_len
	min_mqtt_rem := edev_bytes + mqtt_var_hdr
	vbi_bytes := if min_mqtt_rem < 128 {
		u64(1)
	} else if min_mqtt_rem < 16384 {
		u64(2)
	} else if min_mqtt_rem < 2_097_152 {
		u64(3)
	} else {
		u64(4)
	}
	min_mqtt_pkt := u64(1) + vbi_bytes + min_mqtt_rem
	min_topic_bytes := int(u64(12) + max_stream_len)
	if p.max_wal_record_bytes < min_wal_rec || u64(p.mqtt_max_remaining_bytes) < min_mqtt_rem
		|| p.mqtt_max_topic_bytes < min_topic_bytes
		|| (p.mqtt_max_packet_size > 0 && u64(p.mqtt_max_packet_size) < min_mqtt_pkt) {
		return errors.new_literal(err_invalid_profile, .invalid_input, 'wal or mqtt frame limit smaller than worst-case event envelope')
	}
	ml := p.mqtt_limits()
	ml.validate() or {
		errors.destroy_error(err)
		return errors.new_literal(err_invalid_profile, .invalid_input, 'invalid mqtt limits in profile')
	}
	if p.checkpoint_cadence == 0 || p.recover_chunk_size <= 0
		|| p.otlp_max_queue_bytes == 0 || p.otlp_max_batch_bytes == 0
		|| p.otlp_max_reply_bytes == 0 || p.otlp_max_attempts <= 0
		|| p.otlp_max_batch_bytes > p.otlp_max_queue_bytes {
		return errors.new_literal(err_invalid_profile, .invalid_input, 'invalid cadence or OTLP limits in profile')
	}
}

// late_policy_enum maps p.late_policy string to flow.window.LatePolicy fail-closed.
pub fn (p &Profile) late_policy_enum() !window.LatePolicy {
	return match p.late_policy {
		'drop' { window.LatePolicy.drop }
		'side_output' { window.LatePolicy.side_output }
		'fail' { window.LatePolicy.fail }
		else {
			errors.new_literal(err_invalid_profile, .invalid_input, 'unknown late_policy in profile')
		}
	}
}

// outbox_limits returns the outbox.Limits derived from p.
pub fn (p &Profile) outbox_limits() outbox.Limits {
	return outbox.Limits{
		max_key_bytes:     p.max_key_bytes
		max_payload_bytes: p.max_payload_bytes
		max_pending:       p.max_pending
		max_pending_bytes: p.max_pending_bytes
		max_receipts:      p.max_receipts
	}
}

// store_config returns the calibrated storage.StoreConfig derived from p.
pub fn (p &Profile) store_config(durability pages.DurabilityMode) storage.StoreConfig {
	max_val := if p.max_payload_bytes + 512 > 2048 { p.max_payload_bytes + 512 } else { 2048 }
	return storage.StoreConfig{
		page_size:             p.page_size
		max_pages:             p.max_pages
		max_wal_record_bytes:  p.max_wal_record_bytes
		max_wal_bytes:         p.max_wal_bytes
		max_keys:              p.max_keys
		max_versions_per_key:  p.max_versions_per_key
		max_active_snapshots:  16
		max_active_txs:        16
		max_savepoints_per_tx: 4
		max_key_bytes:         p.max_key_bytes
		max_value_bytes:       max_val
		max_scan_rows:         p.max_scan_rows
		durability:            durability
		checksum:              .crc32c
		recovery:              .truncate_corrupt_tail
		conflict_policy:       .first_committer_wins
		zero_on_free:          true
	}
}

// mqtt_limits returns the wire.mqtt.MqttLimits derived from p.
pub fn (p &Profile) mqtt_limits() mqtt.MqttLimits {
	return mqtt.MqttLimits{
		max_remaining_bytes: p.mqtt_max_remaining_bytes
		max_topic_bytes:     p.mqtt_max_topic_bytes
		max_inflight:        p.mqtt_max_inflight
		max_subscriptions:   p.mqtt_max_subscriptions
		max_packet_size:     p.mqtt_max_packet_size
	}
}

fn is_ws(b u8) bool {
	return b == ` ` || b == `\t` || b == `\r` || b == `\n`
}

fn trim_bounds(text string, start int, end int) (int, int) {
	mut s := start
	mut e := end
	for s < e && is_ws(text[s]) {
		s++
	}
	for e > s && is_ws(text[e - 1]) {
		e--
	}
	return s, e
}

fn eq_slice(text string, start int, end int, lit string) bool {
	if end - start != lit.len {
		return false
	}
	for i := 0; i < lit.len; i++ {
		if text[start + i] != lit[i] {
			return false
		}
	}
	return true
}

fn copy_owned_slice(text string, start int, end int) string {
	n := end - start
	if n <= 0 {
		return ''
	}
	mut b := []u8{len: n, cap: n}
	for i := 0; i < n; i++ {
		b[i] = text[start + i]
	}
	s := b.bytestr()
	unsafe { b.free() }
	return s
}

fn parse_u64_slice(text string, start int, end int) !u64 {
	if start >= end {
		return errors.new_literal(err_invalid_profile, .invalid_input, 'empty integer in profile')
	}
	mut val := u64(0)
	mut digits := 0
	mut prev_us := false
	for i := start; i < end; i++ {
		b := text[i]
		if b == `_` {
			if digits == 0 || prev_us || i + 1 >= end {
				return errors.new_literal(err_invalid_profile, .invalid_input, 'invalid underscore placement in profile integer')
			}
			prev_us = true
			continue
		}
		if b < `0` || b > `9` {
			return errors.new_literal(err_invalid_profile, .invalid_input, 'invalid integer digit in profile')
		}
		prev_us = false
		digits++
		d := u64(b - `0`)
		if val > (max_u64 - d) / 10 {
			return errors.new_literal(err_overflow, .limit_exceeded, 'profile integer overflow')
		}
		val = val * 10 + d
	}
	if digits == 0 {
		return errors.new_literal(err_invalid_profile, .invalid_input, 'integer in profile has no digits')
	}
	return val
}

fn parse_bounded_u64(text string, start int, end int, ceiling u64) !u64 {
	v := parse_u64_slice(text, start, end)!
	if v > ceiling {
		return errors.new_literal(err_invalid_profile, .invalid_input, 'profile integer exceeds target field range')
	}
	return v
}

fn parse_quoted_str(text string, start int, end int) !string {
	if end - start < 2 || text[start] != `"` || text[end - 1] != `"` {
		return errors.new_literal(err_invalid_profile, .invalid_input, 'expected quoted string in profile')
	}
	for i := start + 1; i < end - 1; i++ {
		b := text[i]
		if b == `"` || b == `\\` || b < 0x20 || b == 0x7f {
			return errors.new_literal(err_invalid_profile, .invalid_input, 'invalid unescaped quote or control byte in profile string')
		}
	}
	return copy_owned_slice(text, start + 1, end - 1)
}

fn mark_unique_key(seen_mask u64, bit u64) !u64 {
	if (seen_mask & bit) != 0 {
		return errors.new_literal(err_invalid_profile, .invalid_input, 'duplicate key in profile')
	}
	return seen_mask | bit
}

// parse_profile_text parses flat key = value TOML profile text fail-closed
// (0 hidden defaults, rejects duplicate keys, malformed quotes, and narrowing overflows).
pub fn parse_profile_text(text string) !Profile {
	mut prof := Profile{
		owned: true
	}
	mut ok := false
	defer {
		if !ok {
			prof.destroy()
		}
	}
	mut seen_mask := u64(0)
	mut line_start := 0
	for line_start < text.len {
		mut line_end := line_start
		for line_end < text.len && text[line_end] != `\n` {
			line_end++
		}
		// Strip comments outside quotes.
		mut eff_end := line_end
		mut in_q := false
		for i := line_start; i < line_end; i++ {
			if text[i] == `"` {
				in_q = !in_q
			} else if text[i] == `#` && !in_q {
				eff_end = i
				break
			}
		}
		s, e := trim_bounds(text, line_start, eff_end)
		line_start = if line_end < text.len { line_end + 1 } else { text.len }
		if s >= e {
			continue
		}
		mut eq_pos := -1
		for i := s; i < e; i++ {
			if text[i] == `=` {
				eq_pos = i
				break
			}
		}
		if eq_pos < 0 {
			return errors.new_literal(err_invalid_profile, .invalid_input, 'malformed profile line missing =')
		}
		ks, ke := trim_bounds(text, s, eq_pos)
		vs, ve := trim_bounds(text, eq_pos + 1, e)
		if ks >= ke || vs >= ve {
			return errors.new_literal(err_invalid_profile, .invalid_input, 'empty key or value in profile')
		}

		if eq_slice(text, ks, ke, 'profile_name') {
			seen_mask = mark_unique_key(seen_mask, u64(1) << 0)!
			prof.profile_name = parse_quoted_str(text, vs, ve)!
		} else if eq_slice(text, ks, ke, 'streams') {
			seen_mask = mark_unique_key(seen_mask, u64(1) << 1)!
			prof.streams = int(parse_bounded_u64(text, vs, ve, u64(max_i32))!)
		} else if eq_slice(text, ks, ke, 'default_count') {
			seen_mask = mark_unique_key(seen_mask, u64(1) << 2)!
			prof.default_count = parse_u64_slice(text, vs, ve)!
		} else if eq_slice(text, ks, ke, 'payload_bytes') {
			seen_mask = mark_unique_key(seen_mask, u64(1) << 3)!
			prof.payload_bytes = int(parse_bounded_u64(text, vs, ve, u64(max_i32))!)
		} else if eq_slice(text, ks, ke, 'out_of_order_permille') {
			seen_mask = mark_unique_key(seen_mask, u64(1) << 4)!
			prof.out_of_order_permille = int(parse_bounded_u64(text, vs, ve, u64(max_i32))!)
		} else if eq_slice(text, ks, ke, 'late_permille') {
			seen_mask = mark_unique_key(seen_mask, u64(1) << 5)!
			prof.late_permille = int(parse_bounded_u64(text, vs, ve, u64(max_i32))!)
		} else if eq_slice(text, ks, ke, 'window_size_ms') {
			seen_mask = mark_unique_key(seen_mask, u64(1) << 6)!
			prof.window_size_ms = i64(parse_bounded_u64(text, vs, ve, u64(max_i64))!)
		} else if eq_slice(text, ks, ke, 'allowed_lateness_ms') {
			seen_mask = mark_unique_key(seen_mask, u64(1) << 7)!
			prof.allowed_lateness_ms = i64(parse_bounded_u64(text, vs, ve, u64(max_i64))!)
		} else if eq_slice(text, ks, ke, 'late_policy') {
			seen_mask = mark_unique_key(seen_mask, u64(1) << 8)!
			prof.late_policy = parse_quoted_str(text, vs, ve)!
		} else if eq_slice(text, ks, ke, 'max_key_bytes') {
			seen_mask = mark_unique_key(seen_mask, u64(1) << 9)!
			prof.max_key_bytes = int(parse_bounded_u64(text, vs, ve, u64(max_i32))!)
		} else if eq_slice(text, ks, ke, 'max_payload_bytes') {
			seen_mask = mark_unique_key(seen_mask, u64(1) << 10)!
			prof.max_payload_bytes = int(parse_bounded_u64(text, vs, ve, u64(max_i32))!)
		} else if eq_slice(text, ks, ke, 'max_pending') {
			seen_mask = mark_unique_key(seen_mask, u64(1) << 11)!
			prof.max_pending = parse_u64_slice(text, vs, ve)!
		} else if eq_slice(text, ks, ke, 'max_pending_bytes') {
			seen_mask = mark_unique_key(seen_mask, u64(1) << 12)!
			prof.max_pending_bytes = parse_u64_slice(text, vs, ve)!
		} else if eq_slice(text, ks, ke, 'max_receipts') {
			seen_mask = mark_unique_key(seen_mask, u64(1) << 13)!
			prof.max_receipts = parse_u64_slice(text, vs, ve)!
		} else if eq_slice(text, ks, ke, 'page_size') {
			seen_mask = mark_unique_key(seen_mask, u64(1) << 14)!
			prof.page_size = int(parse_bounded_u64(text, vs, ve, u64(max_i32))!)
		} else if eq_slice(text, ks, ke, 'max_pages') {
			seen_mask = mark_unique_key(seen_mask, u64(1) << 15)!
			prof.max_pages = parse_u64_slice(text, vs, ve)!
		} else if eq_slice(text, ks, ke, 'max_wal_record_bytes') {
			seen_mask = mark_unique_key(seen_mask, u64(1) << 16)!
			prof.max_wal_record_bytes = parse_u64_slice(text, vs, ve)!
		} else if eq_slice(text, ks, ke, 'max_wal_bytes') {
			seen_mask = mark_unique_key(seen_mask, u64(1) << 17)!
			prof.max_wal_bytes = parse_u64_slice(text, vs, ve)!
		} else if eq_slice(text, ks, ke, 'max_keys') {
			seen_mask = mark_unique_key(seen_mask, u64(1) << 18)!
			prof.max_keys = int(parse_bounded_u64(text, vs, ve, u64(max_i32))!)
		} else if eq_slice(text, ks, ke, 'max_versions_per_key') {
			seen_mask = mark_unique_key(seen_mask, u64(1) << 19)!
			prof.max_versions_per_key = int(parse_bounded_u64(text, vs, ve, u64(max_i32))!)
		} else if eq_slice(text, ks, ke, 'max_scan_rows') {
			seen_mask = mark_unique_key(seen_mask, u64(1) << 20)!
			prof.max_scan_rows = int(parse_bounded_u64(text, vs, ve, u64(max_i32))!)
		} else if eq_slice(text, ks, ke, 'vacuum_cadence') {
			seen_mask = mark_unique_key(seen_mask, u64(1) << 21)!
			prof.vacuum_cadence = parse_u64_slice(text, vs, ve)!
		} else if eq_slice(text, ks, ke, 'checkpoint_cadence') {
			seen_mask = mark_unique_key(seen_mask, u64(1) << 22)!
			prof.checkpoint_cadence = parse_u64_slice(text, vs, ve)!
		} else if eq_slice(text, ks, ke, 'mqtt_max_remaining_bytes') {
			seen_mask = mark_unique_key(seen_mask, u64(1) << 23)!
			prof.mqtt_max_remaining_bytes = u32(parse_bounded_u64(text, vs, ve, u64(max_u32))!)
		} else if eq_slice(text, ks, ke, 'mqtt_max_topic_bytes') {
			seen_mask = mark_unique_key(seen_mask, u64(1) << 24)!
			prof.mqtt_max_topic_bytes = int(parse_bounded_u64(text, vs, ve, u64(max_i32))!)
		} else if eq_slice(text, ks, ke, 'mqtt_max_inflight') {
			seen_mask = mark_unique_key(seen_mask, u64(1) << 25)!
			prof.mqtt_max_inflight = u16(parse_bounded_u64(text, vs, ve, u64(max_u16))!)
		} else if eq_slice(text, ks, ke, 'mqtt_max_subscriptions') {
			seen_mask = mark_unique_key(seen_mask, u64(1) << 26)!
			prof.mqtt_max_subscriptions = int(parse_bounded_u64(text, vs, ve, u64(max_i32))!)
		} else if eq_slice(text, ks, ke, 'mqtt_max_packet_size') {
			seen_mask = mark_unique_key(seen_mask, u64(1) << 27)!
			prof.mqtt_max_packet_size = u32(parse_bounded_u64(text, vs, ve, u64(max_u32))!)
		} else if eq_slice(text, ks, ke, 'recover_chunk_size') {
			seen_mask = mark_unique_key(seen_mask, u64(1) << 28)!
			prof.recover_chunk_size = int(parse_bounded_u64(text, vs, ve, u64(max_i32))!)
		} else if eq_slice(text, ks, ke, 'otlp_max_queue_bytes') {
			seen_mask = mark_unique_key(seen_mask, u64(1) << 29)!
			prof.otlp_max_queue_bytes = parse_u64_slice(text, vs, ve)!
		} else if eq_slice(text, ks, ke, 'otlp_max_batch_bytes') {
			seen_mask = mark_unique_key(seen_mask, u64(1) << 30)!
			prof.otlp_max_batch_bytes = parse_u64_slice(text, vs, ve)!
		} else if eq_slice(text, ks, ke, 'otlp_max_reply_bytes') {
			seen_mask = mark_unique_key(seen_mask, u64(1) << 31)!
			prof.otlp_max_reply_bytes = parse_u64_slice(text, vs, ve)!
		} else if eq_slice(text, ks, ke, 'otlp_max_attempts') {
			seen_mask = mark_unique_key(seen_mask, u64(1) << 32)!
			prof.otlp_max_attempts = int(parse_bounded_u64(text, vs, ve, u64(max_i32))!)
		} else {
			return errors.new_literal(err_invalid_profile, .invalid_input, 'unknown key in profile')
		}
	}
	required_mask := (u64(1) << 33) - u64(1)
	if seen_mask != required_mask {
		return errors.new_literal(err_invalid_profile, .invalid_input, 'missing required keys in profile (fail-closed)')
	}
	prof.validate()!
	ok = true
	return prof
}

// load_profile reads and parses a TOML profile file from disk fail-closed.
pub fn load_profile(path string) !Profile {
	if path == '' {
		return errors.new_literal(err_invalid_profile, .invalid_input, 'profile path must not be empty')
	}
	raw := os.read_file(path) or {
		errors.destroy_error(err)
		return errors.new_literal(err_io_failed, .not_found, 'failed to read profile file')
	}
	defer {
		unsafe { raw.free() }
	}
	return parse_profile_text(raw)
}
