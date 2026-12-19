// End-to-end Radox Edge pipeline: deterministic produce, MQTT 5.0 relay,
// flow.window event-time consume + offline oracle + Adv-M9 reconstruction,
// and canonical radoxv.run.v1 JSON manifest verification.
module pipeline

import base.clock as bclock
import base.context as bctx
import base.errors
import bench.analysis
import check.fault
import edge_demo
import edge_demo.outbox
import edge_demo.relay
import flow.window
import kernels.bytes as kbytes
import math
import observe
import os
import storage
import storage.pages
import strconv
import strings
import time
import wire.mqtt

$if !windows {
	#include <unistd.h>

	fn C._exit(status i32)
} $else {
	#include <stdlib.h>

	fn C._exit(status i32)
}

// Pipeline metadata keys (strictly disjoint from outbox tags 0x01..0x08 and peers 0x20..0x22).
const key_tag_run_meta = u8(0x30)
const key_tag_rx_domain = u8(0x31)
const key_tag_win_meta = u8(0x32)
const key_tag_rx_seq = u8(0x33)
const key_tag_stream_win = u8(0x34)
const key_tag_run_prov = u8(0x35)

// Controlled out-of-order watermark lag (1500 ms matches generate_observation jitter ceiling).
const watermark_ooo_lag_ns = i64(1_500_000_000)

// latency_scope_inserted documents the exact measurement boundary of produce_run latencies.
pub const latency_scope_inserted = 'inserted_stage_commit_excl_maintenance'

// ProduceReport summarizes a deterministic produce run.
pub struct ProduceReport {
pub:
	seed                u64
	requested           u64
	staged              u64
	rejected_pre_commit u64
	sample_count        u64
	latency_scope       string
	p50_us              f64
	p95_us              f64
	p99_us              f64
	peak_bytes          u64
	peak_pending_bytes  u64
	elapsed_ms          f64
}

// RelayRunReport summarizes a relay pass.
pub struct RelayRunReport {
pub:
	epoch     u64
	recovered int
	delivered u64
	confirmed u64
}

// ReconstructStatus distinguishes verified streaming-vs-reopen parity from
// unchecked offline runs (e.g. external-broker consume) and true mismatches.
pub enum ReconstructStatus {
	not_checked
	matched
	mismatch
}

// ConsumeReport summarizes window aggregation, offline oracle parity, reconstruction, and telemetry.
pub struct ConsumeReport {
pub:
	events_processed      u64
	windows_emitted       u64
	late_events           u64
	oracle_matched        bool
	reconstructed_matched bool
	reconstruct_status    ReconstructStatus
	telemetry             TelemetryReport
mut:
	wd0 u64
	wd1 u64
	wd2 u64
	wd3 u64
}

// window_digest_hex formats the canonical 64-hex SHA-256 digest of emitted windows.
// Caller owns the returned string and must free it under -gc none.
pub fn (r ConsumeReport) window_digest_hex() string {
	return words_to_hex64(r.wd0, r.wd1, r.wd2, r.wd3)
}

// RunManifest captures every field required by the radoxv.run.v1 verify JSON schema,
// separating verifier build identity, persisted producer provenance, profile digest,
// and optional consumer-supplied BOM revision.
pub struct RunManifest {
pub:
	schema                   string
	version                  string
	v_version                string
	workflow_commit          string
	deps_digest              string
	bom_commit               string
	profile_name             string
	streams                  int
	payload_bytes            int
	late_policy              string
	run_meta_present         bool
	producer_recorded        bool
	producer_version         string
	producer_workflow_commit string
	producer_deps_digest     string
	profile_matched          bool
	build_matched            bool
	seed                     u64
	rejected_pre_commit      u64
	pending                  u64
	confirmed                u64
	applied                  u64
	reconciling              u64
	late_events              u64
	windows_emitted          u64
	oracle_matched           bool
	digest_matched           bool
	sample_count             u64
	latency_scope            string
	p50_us                   f64
	p95_us                   f64
	p99_us                   f64
	peak_bytes               u64
	peak_pending_bytes       u64
	has_energy_source        bool
	energy_source            string
mut:
	ld0   u64
	ld1   u64
	ld2   u64
	ld3   u64
	pp0   u64
	pp1   u64
	pp2   u64
	pp3   u64
	vp0   u64
	vp1   u64
	vp2   u64
	vp3   u64
	owned bool
}

// logical_digest_hex returns the 64-char lowercase hex logical identity-ordered digest.
// Caller owns the returned string and must free it under -gc none.
pub fn (m RunManifest) logical_digest_hex() string {
	return words_to_hex64(m.ld0, m.ld1, m.ld2, m.ld3)
}

// producer_profile_digest_hex returns the 64-char hex SHA-256 of the producer's profile
// (or 64 zeros when producer_recorded == false). Caller owns the returned string.
pub fn (m RunManifest) producer_profile_digest_hex() string {
	return words_to_hex64(m.pp0, m.pp1, m.pp2, m.pp3)
}

// verifier_profile_digest_hex returns the 64-char hex SHA-256 of the verifier's profile.
// Caller owns the returned string.
pub fn (m RunManifest) verifier_profile_digest_hex() string {
	return words_to_hex64(m.vp0, m.vp1, m.vp2, m.vp3)
}

// destroy frees owned RunManifest strings idempotently under -gc none.
pub fn (mut m RunManifest) destroy() {
	if !m.owned {
		return
	}
	m.owned = false
	if m.bom_commit.len > 0 {
		unsafe { m.bom_commit.free() }
	}
	if m.profile_name.len > 0 {
		unsafe { m.profile_name.free() }
	}
	if m.late_policy.len > 0 {
		unsafe { m.late_policy.free() }
	}
	if m.producer_version.len > 0 {
		unsafe { m.producer_version.free() }
	}
	if m.producer_workflow_commit.len > 0 {
		unsafe { m.producer_workflow_commit.free() }
	}
	if m.producer_deps_digest.len > 0 {
		unsafe { m.producer_deps_digest.free() }
	}
	if m.energy_source.len > 0 {
		unsafe { m.energy_source.free() }
	}
	m = RunManifest{}
}

fn hard_crash_exit(code i32) {
	C._exit(code)
}

fn pack_sha_words(d [32]u8) (u64, u64, u64, u64) {
	w0 := (u64(d[0]) << 56) | (u64(d[1]) << 48) | (u64(d[2]) << 40) | (u64(d[3]) << 32) | (u64(d[4]) << 24) | (u64(d[5]) << 16) | (u64(d[6]) << 8) | u64(d[7])
	w1 := (u64(d[8]) << 56) | (u64(d[9]) << 48) | (u64(d[10]) << 40) | (u64(d[11]) << 32) | (u64(d[12]) << 24) | (u64(d[13]) << 16) | (u64(d[14]) << 8) | u64(d[15])
	w2 := (u64(d[16]) << 56) | (u64(d[17]) << 48) | (u64(d[18]) << 40) | (u64(d[19]) << 32) | (u64(d[20]) << 24) | (u64(d[21]) << 16) | (u64(d[22]) << 8) | u64(d[23])
	w3 := (u64(d[24]) << 56) | (u64(d[25]) << 48) | (u64(d[26]) << 40) | (u64(d[27]) << 32) | (u64(d[28]) << 24) | (u64(d[29]) << 16) | (u64(d[30]) << 8) | u64(d[31])
	return w0, w1, w2, w3
}

fn words_to_hex64(w0 u64, w1 u64, w2 u64, w3 u64) string {
	hex := '0123456789abcdef'
	mut buf := []u8{len: 64, cap: 64}
	put_word_hex(mut buf, 0, w0, hex)
	put_word_hex(mut buf, 16, w1, hex)
	put_word_hex(mut buf, 32, w2, hex)
	put_word_hex(mut buf, 48, w3, hex)
	s := buf.bytestr()
	unsafe { buf.free() }
	return s
}

fn put_word_hex(mut dst []u8, off int, w u64, hex string) {
	for i := 0; i < 8; i++ {
		b := u8((w >> u64(56 - i * 8)) & 0xff)
		dst[off + i * 2] = hex[b >> 4]
		dst[off + i * 2 + 1] = hex[b & 0x0f]
	}
}

// Zero-alloc ASCII formatter for "s<n>" or "ev-<n>" into a caller-owned buffer.
fn format_prefixed_u64_into(mut buf []u8, p0 u8, p1 u8, p2 u8, p_len int, val u64) int {
	if p_len >= 1 {
		buf[0] = p0
	}
	if p_len >= 2 {
		buf[1] = p1
	}
	if p_len >= 3 {
		buf[2] = p2
	}
	mut digits := [20]u8{}
	mut dlen := 0
	mut x := val
	if x == 0 {
		digits[0] = `0`
		dlen = 1
	} else {
		for x > 0 {
			digits[dlen] = u8(`0` + (x % 10))
			x /= 10
			dlen++
		}
	}
	for i := 0; i < dlen; i++ {
		buf[p_len + i] = digits[dlen - 1 - i]
	}
	return p_len + dlen
}

fn make_meta_key(tag u8) []u8 {
	mut k := []u8{len: 2, cap: 2}
	k[0] = tag
	k[1] = `M`
	return k
}

fn make_rx_domain_key(rx_seq u64) []u8 {
	mut k := []u8{len: 9, cap: 9}
	k[0] = key_tag_rx_domain
	put_u64_be_p(mut k, 1, rx_seq)
	return k
}

struct StoredRunMeta {
	seed                u64
	requested           u64
	staged              u64
	rejected_pre_commit u64
	sample_count        u64
	has_sample_count    bool
	p50_us              f64
	p95_us              f64
	p99_us              f64
	peak_bytes          u64
}

fn encode_run_meta(m StoredRunMeta) []u8 {
	mut b := []u8{len: 76, cap: 76}
	b[0] = `R`
	b[1] = `U`
	b[2] = `N`
	b[3] = `2`
	put_u64_be_p(mut b, 4, m.seed)
	put_u64_be_p(mut b, 12, m.requested)
	put_u64_be_p(mut b, 20, m.staged)
	put_u64_be_p(mut b, 28, m.rejected_pre_commit)
	put_u64_be_p(mut b, 36, math.f64_bits(m.p50_us))
	put_u64_be_p(mut b, 44, math.f64_bits(m.p95_us))
	put_u64_be_p(mut b, 52, math.f64_bits(m.p99_us))
	put_u64_be_p(mut b, 60, m.peak_bytes)
	put_u64_be_p(mut b, 68, m.sample_count)
	return b
}

fn decode_run_meta(raw []u8) !StoredRunMeta {
	is_v1 := raw.len == 68 && raw[0] == `R` && raw[1] == `U` && raw[2] == `N` && raw[3] == `1`
	is_v2 := raw.len == 76 && raw[0] == `R` && raw[1] == `U` && raw[2] == `N` && raw[3] == `2`
	if !is_v1 && !is_v2 {
		return errors.new_literal(err_verify_failed, .corrupt, 'invalid run metadata record')
	}
	p50 := math.f64_from_bits(get_u64_be_p(raw, 36))
	p95 := math.f64_from_bits(get_u64_be_p(raw, 44))
	p99 := math.f64_from_bits(get_u64_be_p(raw, 52))
	if !math.is_finite(p50) || !math.is_finite(p95) || !math.is_finite(p99) || p50 < 0.0
		|| p95 < 0.0 || p99 < 0.0 {
		return errors.new_literal(err_verify_failed, .corrupt, 'corrupt run metadata latency values')
	}
	return StoredRunMeta{
		seed:                get_u64_be_p(raw, 4)
		requested:           get_u64_be_p(raw, 12)
		staged:              get_u64_be_p(raw, 20)
		rejected_pre_commit: get_u64_be_p(raw, 28)
		sample_count:        if is_v2 { get_u64_be_p(raw, 68) } else { u64(0) }
		has_sample_count:    is_v2
		p50_us:              p50
		p95_us:              p95
		p99_us:              p99
		peak_bytes:          get_u64_be_p(raw, 60)
	}
}

struct StoredRunProv {
	seed            u64
	requested       u64
	staged          u64
	p0              u64
	p1              u64
	p2              u64
	p3              u64
	version         string
	workflow_commit string
	deps_digest     string
mut:
	owned bool
}

fn (mut sp StoredRunProv) destroy() {
	if !sp.owned {
		return
	}
	sp.owned = false
	if sp.version.len > 0 {
		unsafe { sp.version.free() }
	}
	if sp.workflow_commit.len > 0 {
		unsafe { sp.workflow_commit.free() }
	}
	if sp.deps_digest.len > 0 {
		unsafe { sp.deps_digest.free() }
	}
	sp = StoredRunProv{}
}

fn put_u16_be_p(mut b []u8, off int, v u16) {
	b[off] = u8(v >> 8)
	b[off + 1] = u8(v & 0xff)
}

fn get_u16_be_p(b []u8, off int) u16 {
	return (u16(b[off]) << 8) | u16(b[off + 1])
}

fn owned_str_from_bytes_range(raw []u8, start int, n int) string {
	if n <= 0 {
		return ''
	}
	mut buf := []u8{len: n, cap: n}
	for i := 0; i < n; i++ {
		buf[i] = raw[start + i]
	}
	s := buf.bytestr()
	unsafe { buf.free() }
	return s
}

fn profile_sha256_words(p &Profile) (u64, u64, u64, u64) {
	total := 4 + 4 + p.profile_name.len + 4 + p.late_policy.len + 31 * 8
	mut buf := []u8{len: total, cap: total}
	buf[0] = `P`
	buf[1] = `R`
	buf[2] = `F`
	buf[3] = `1`
	mut off := 4
	put_u32_be_p(mut buf, off, u32(p.profile_name.len))
	off += 4
	for i := 0; i < p.profile_name.len; i++ {
		buf[off + i] = p.profile_name[i]
	}
	off += p.profile_name.len
	put_u32_be_p(mut buf, off, u32(p.late_policy.len))
	off += 4
	for i := 0; i < p.late_policy.len; i++ {
		buf[off + i] = p.late_policy[i]
	}
	off += p.late_policy.len
	vals := [
		u64(p.streams),
		p.default_count,
		u64(p.payload_bytes),
		u64(p.out_of_order_permille),
		u64(p.late_permille),
		u64(p.window_size_ms),
		u64(p.allowed_lateness_ms),
		u64(p.max_key_bytes),
		u64(p.max_payload_bytes),
		p.max_pending,
		p.max_pending_bytes,
		p.max_receipts,
		u64(p.page_size),
		p.max_pages,
		p.max_wal_record_bytes,
		p.max_wal_bytes,
		u64(p.max_keys),
		u64(p.max_versions_per_key),
		u64(p.max_scan_rows),
		p.vacuum_cadence,
		p.checkpoint_cadence,
		u64(p.mqtt_max_remaining_bytes),
		u64(p.mqtt_max_topic_bytes),
		u64(p.mqtt_max_inflight),
		u64(p.mqtt_max_subscriptions),
		u64(p.mqtt_max_packet_size),
		u64(p.recover_chunk_size),
		p.otlp_max_queue_bytes,
		p.otlp_max_batch_bytes,
		p.otlp_max_reply_bytes,
		u64(p.otlp_max_attempts),
	]!
	for i := 0; i < vals.len; i++ {
		put_u64_be_p(mut buf, off, vals[i])
		off += 8
	}
	d := kbytes.sha256(buf)
	unsafe { buf.free() }
	return pack_sha_words(d)
}

fn encode_run_prov(sp StoredRunProv) []u8 {
	vl := if sp.version.len > 32 { 32 } else { sp.version.len }
	wl := if sp.workflow_commit.len > 64 { 64 } else { sp.workflow_commit.len }
	dl := if sp.deps_digest.len > 128 { 128 } else { sp.deps_digest.len }
	total := 66 + vl + wl + dl
	mut b := []u8{len: total, cap: total}
	b[0] = `P`
	b[1] = `R`
	b[2] = `O`
	b[3] = `1`
	put_u64_be_p(mut b, 4, sp.seed)
	put_u64_be_p(mut b, 12, sp.requested)
	put_u64_be_p(mut b, 20, sp.staged)
	put_u64_be_p(mut b, 28, sp.p0)
	put_u64_be_p(mut b, 36, sp.p1)
	put_u64_be_p(mut b, 44, sp.p2)
	put_u64_be_p(mut b, 52, sp.p3)
	put_u16_be_p(mut b, 60, u16(vl))
	put_u16_be_p(mut b, 62, u16(wl))
	put_u16_be_p(mut b, 64, u16(dl))
	mut off := 66
	for i := 0; i < vl; i++ {
		b[off + i] = sp.version[i]
	}
	off += vl
	for i := 0; i < wl; i++ {
		b[off + i] = sp.workflow_commit[i]
	}
	off += wl
	for i := 0; i < dl; i++ {
		b[off + i] = sp.deps_digest[i]
	}
	return b
}

fn decode_run_prov(raw []u8) !StoredRunProv {
	if raw.len < 66 || raw[0] != `P` || raw[1] != `R` || raw[2] != `O` || raw[3] != `1` {
		return errors.new_literal(err_verify_failed, .corrupt, 'invalid run provenance record')
	}
	vl := int(get_u16_be_p(raw, 60))
	wl := int(get_u16_be_p(raw, 62))
	dl := int(get_u16_be_p(raw, 64))
	if vl > 32 || wl > 64 || dl > 128 || raw.len != 66 + vl + wl + dl {
		return errors.new_literal(err_verify_failed, .corrupt, 'corrupt run provenance lengths')
	}
	return StoredRunProv{
		seed:            get_u64_be_p(raw, 4)
		requested:       get_u64_be_p(raw, 12)
		staged:          get_u64_be_p(raw, 20)
		p0:              get_u64_be_p(raw, 28)
		p1:              get_u64_be_p(raw, 36)
		p2:              get_u64_be_p(raw, 44)
		p3:              get_u64_be_p(raw, 52)
		version:         owned_str_from_bytes_range(raw, 66, vl)
		workflow_commit: owned_str_from_bytes_range(raw, 66 + vl, wl)
		deps_digest:     owned_str_from_bytes_range(raw, 66 + vl + wl, dl)
		owned:           true
	}
}

struct StoredWinMeta {
	windows_emitted u64
	late_events     u64
	applied_bound   u64
	oracle_matched  bool
	wd0             u64
	wd1             u64
	wd2             u64
	wd3             u64
	id0             u64
	id1             u64
	id2             u64
	id3             u64
}

fn encode_win_meta(m StoredWinMeta) []u8 {
	mut b := []u8{len: 93, cap: 93}
	b[0] = `W`
	b[1] = `I`
	b[2] = `N`
	b[3] = `2`
	b[4] = if m.oracle_matched { u8(1) } else { u8(0) }
	put_u64_be_p(mut b, 5, m.windows_emitted)
	put_u64_be_p(mut b, 13, m.late_events)
	put_u64_be_p(mut b, 21, m.applied_bound)
	put_u64_be_p(mut b, 29, m.wd0)
	put_u64_be_p(mut b, 37, m.wd1)
	put_u64_be_p(mut b, 45, m.wd2)
	put_u64_be_p(mut b, 53, m.wd3)
	put_u64_be_p(mut b, 61, m.id0)
	put_u64_be_p(mut b, 69, m.id1)
	put_u64_be_p(mut b, 77, m.id2)
	put_u64_be_p(mut b, 85, m.id3)
	return b
}

fn decode_win_meta(raw []u8) !StoredWinMeta {
	if raw.len != 93 || raw[0] != `W` || raw[1] != `I` || raw[2] != `N` || raw[3] != `2` {
		return errors.new_literal(err_verify_failed, .corrupt, 'invalid window metadata record')
	}
	if raw[4] > 1 {
		return errors.new_literal(err_verify_failed, .corrupt, 'invalid window metadata boolean flag')
	}
	return StoredWinMeta{
		oracle_matched:  raw[4] == 1
		windows_emitted: get_u64_be_p(raw, 5)
		late_events:     get_u64_be_p(raw, 13)
		applied_bound:   get_u64_be_p(raw, 21)
		wd0:             get_u64_be_p(raw, 29)
		wd1:             get_u64_be_p(raw, 37)
		wd2:             get_u64_be_p(raw, 45)
		wd3:             get_u64_be_p(raw, 53)
		id0:             get_u64_be_p(raw, 61)
		id1:             get_u64_be_p(raw, 69)
		id2:             get_u64_be_p(raw, 77)
		id3:             get_u64_be_p(raw, 85)
	}
}

struct StoredStreamDigest {
	count      u64
	late_count u64
	sd0        u64
	sd1        u64
	sd2        u64
	sd3        u64
}

fn encode_stream_digest(s StoredStreamDigest) []u8 {
	mut b := []u8{len: 52, cap: 52}
	b[0] = `S`
	b[1] = `T`
	b[2] = `R`
	b[3] = `1`
	put_u64_be_p(mut b, 4, s.count)
	put_u64_be_p(mut b, 12, s.late_count)
	put_u64_be_p(mut b, 20, s.sd0)
	put_u64_be_p(mut b, 28, s.sd1)
	put_u64_be_p(mut b, 36, s.sd2)
	put_u64_be_p(mut b, 44, s.sd3)
	return b
}

fn decode_stream_digest(raw []u8) !StoredStreamDigest {
	if raw.len != 52 || raw[0] != `S` || raw[1] != `T` || raw[2] != `R` || raw[3] != `1` {
		return errors.new_literal(err_verify_failed, .corrupt, 'invalid streaming window digest record')
	}
	return StoredStreamDigest{
		count:      get_u64_be_p(raw, 4)
		late_count: get_u64_be_p(raw, 12)
		sd0:        get_u64_be_p(raw, 20)
		sd1:        get_u64_be_p(raw, 28)
		sd2:        get_u64_be_p(raw, 36)
		sd3:        get_u64_be_p(raw, 44)
	}
}

// StreamingWindowTracker aggregates observations incrementally during live reception
// so consume_run can genuinely verify live streaming state vs post-reopen reconstruction (Rev-M2).
struct StreamingWindowTracker {
mut:
	eng         window.WindowEngine
	emitted     []window.WindowResult
	max_seen_ns i64
	cur_wm      i64
	has_wm      bool
	processed   u64
	late_total  u64
	initialized bool
}

fn new_streaming_window_tracker(prof &Profile) !StreamingWindowTracker {
	lp := prof.late_policy_enum()!
	size_ns := prof.window_size_ms * i64(1_000_000)
	allow_ns := prof.allowed_lateness_ms * i64(1_000_000)
	eng := window.new_window_engine(window.WindowConfig{
		kind:               .tumbling
		clock_domain:       .event_time
		late_policy:        lp
		nan_policy:         .reject
		size:               time.Duration(size_ns)
		allowed_lateness:   time.Duration(allow_ns)
		max_active_windows: 2048
		max_side_output:    if lp == .side_output { 4096 } else { 0 }
	}) or { return map_p_err(err, err_window_failed) }
	return StreamingWindowTracker{
		eng:         eng
		emitted:     []window.WindowResult{cap: 256}
		max_seen_ns: min_i64
		cur_wm:      min_i64
		initialized: true
	}
}

fn (mut t StreamingWindowTracker) feed_payload(payload []u8) ! {
	if !t.initialized {
		return
	}
	obs := decode_obs_payload(payload)!
	key := u64(obs.stream_idx) + 1
	st := t.eng.accept_ns(key, obs.measurement_ns, obs.value) or {
		return map_p_err(err, err_window_failed)
	}
	if st == .late_dropped || st == .late_side_output {
		t.late_total++
	}
	t.processed++
	if !t.has_wm || obs.measurement_ns > t.max_seen_ns {
		t.max_seen_ns = obs.measurement_ns
	}
	cand_wm := t.max_seen_ns - watermark_ooo_lag_ns
	if !t.has_wm || cand_wm > t.cur_wm {
		t.cur_wm = cand_wm
		t.has_wm = true
		mut wb := t.eng.advance_watermark_ns(t.cur_wm) or {
			return map_p_err(err, err_window_failed)
		}
		for i := 0; i < wb.len(); i++ {
			wr := wb.at(i) or {
				wb.destroy()
				return map_p_err(err, err_window_failed)
			}
			append_window_result(mut t.emitted, wr)
		}
		wb.destroy()
	}
}

fn (mut t StreamingWindowTracker) finalize_digest() !StoredStreamDigest {
	mut fb := t.eng.flush_all() or { return map_p_err(err, err_window_failed) }
	for i := 0; i < fb.len(); i++ {
		wr := fb.at(i) or {
			fb.destroy()
			return map_p_err(err, err_window_failed)
		}
		append_window_result(mut t.emitted, wr)
	}
	fb.destroy()
	merged := merge_window_results_by_span(t.emitted)!
	d0, d1, d2, d3 := hash_buckets(merged, t.late_total)
	if merged.cap > 0 {
		unsafe { merged.free() }
	}
	return StoredStreamDigest{
		count:      t.processed
		late_count: t.late_total
		sd0:        d0
		sd1:        d1
		sd2:        d2
		sd3:        d3
	}
}

fn (mut t StreamingWindowTracker) destroy() {
	if !t.initialized {
		return
	}
	t.initialized = false
	t.eng.destroy()
	if t.emitted.cap > 0 {
		unsafe { t.emitted.free() }
	}
	t.emitted = []window.WindowResult{}
}

fn file_exists_nonempty_p(dir string, name string) bool {
	$if !windows {
		sep := '/'
		total := dir.len + 1 + name.len
		mut cbuf := []u8{len: total + 1, cap: total + 1}
		for i := 0; i < dir.len; i++ {
			cbuf[i] = dir[i]
		}
		cbuf[dir.len] = sep[0]
		for i := 0; i < name.len; i++ {
			cbuf[dir.len + 1 + i] = name[i]
		}
		cbuf[total] = 0
		ok := C.access(&char(cbuf.data), 4) == 0
		unsafe { cbuf.free() }
		return ok
	} $else {
		p := '${dir}\\${name}'
		ok := os.exists(p)
		unsafe { p.free() }
		return ok
	}
}

fn require_existing_store_dir(dir string) ! {
	if !file_exists_nonempty_p(dir, 'data.pages') || !file_exists_nonempty_p(dir, 'store.wal') {
		return errors.new_literal(err_verify_failed, .not_found, 'store directory does not contain an initialized store')
	}
}

fn map_p_err(err IError, code int) IError {
	errors.destroy_error(err)
	return errors.new_literal(code, .unavailable, 'edge pipeline operation failed')
}

// produce_run generates count deterministic sensor observations across prof.streams
// and stages them transactionally into store_dir with calibrated vacuum & checkpoint
// cadences and bench.analysis latency summarization.
pub fn produce_run(store_dir string, prof &Profile, seed u64, count u64, durability pages.DurabilityMode, cut int) !ProduceReport {
	prof.validate()!
	if store_dir == '' || count == 0 {
		return errors.new_literal(err_invalid_args, .invalid_input, 'produce requires non-empty store_dir and count > 0')
	}
	cfg := prof.store_config(durability)
	lim := prof.outbox_limits()
	mut store := storage.open_file(store_dir, cfg) or { return map_p_err(err, err_storage_failed) }
	defer {
		store.close() or { errors.destroy_error(err) }
		store.destroy()
	}
	ctx := bctx.background()
	tx_opts := storage.TxOptions{
		access:     .read_write
		isolation:  .snapshot_isolation
		durability: durability
	}
	mono := bctx.system_monotonic_source()
	t_start_ns := mono.now_ns()

	sample_cap := if count > u64(25_000) { 25_000 } else { int(count) }
	mut lat_us := []f64{cap: sample_cap}
	defer {
		if lat_us.cap > 0 {
			unsafe { lat_us.free() }
		}
	}

	mut stream_buf := []u8{len: 24, cap: 24}
	mut id_buf := []u8{len: 32, cap: 32}
	defer {
		unsafe {
			stream_buf.free()
			id_buf.free()
		}
	}

	mut staged := u64(0)
	mut rejected := u64(0)
	mut peak_bytes := u64(0)
	mut ops_vac := u64(0)
	mut ops_ckpt := u64(0)

	for idx := u64(0); idx < count; idx++ {
		t0 := mono.now_ns()
		obs := generate_observation(seed, prof, idx)!
		payload := encode_obs_payload(obs, prof.payload_bytes)!

		s_len := format_prefixed_u64_into(mut stream_buf, `s`, 0, 0, 1, u64(obs.stream_idx))
		id_len := format_prefixed_u64_into(mut id_buf, `e`, `v`, `-`, 3, idx)
		stream_view := unsafe { tos(&stream_buf[0], s_len) }
		id_view := unsafe { tos(&id_buf[0], id_len) }

		ev := outbox.EventView{
			source:  'edge-node-0'
			id:      id_view
			stream:  stream_view
			seq:     obs.seq
			payload: payload
		}
		_ = outbox.check_wal_record_budget(ev, prof.max_wal_record_bytes) or {
			unsafe { payload.free() }
			return map_p_err(err, err_storage_failed)
		}

		mut tx := store.begin(&ctx, tx_opts) or {
			unsafe { payload.free() }
			return map_p_err(err, err_storage_failed)
		}
		sr := outbox.stage(mut tx, ev, lim) or {
			c := errors.code_of(err)
			errors.destroy_error(err)
			tx.rollback() or { errors.destroy_error(err) }
			tx.destroy()
			unsafe { payload.free() }
			if c == outbox.err_quota_exceeded {
				rejected++
				continue
			}
			return errors.new_literal(err_storage_failed, .conflict, 'outbox stage failed during produce')
		}
		q_live := outbox.read_quota(mut tx) or {
			tx.destroy()
			unsafe { payload.free() }
			return map_p_err(err, err_storage_failed)
		}
		if cut == 1 {
			// Forced stop BEFORE producer commit!
			unsafe { payload.free() }
			hard_crash_exit(99)
		}
		_ = tx.commit() or {
			tx.destroy()
			unsafe { payload.free() }
			return map_p_err(err, err_storage_failed)
		}
		tx.destroy()
		unsafe { payload.free() }

		if q_live.pending_bytes > peak_bytes {
			peak_bytes = q_live.pending_bytes
		}
		if sr == .inserted {
			staged++
		}
		if cut == 2 {
			// Forced stop AFTER producer commit, BEFORE claim!
			hard_crash_exit(99)
		}

		t1 := mono.now_ns()
		if sr == .inserted && lat_us.len < sample_cap {
			dt := if t1 >= t0 { t1 - t0 } else { u64(0) }
			lat_us << f64(dt) / 1000.0
		}

		ops_vac++
		if ops_vac >= prof.vacuum_cadence {
			_ = outbox.vacuum_quota_if_due(mut store, &ctx, ops_vac, prof.vacuum_cadence) or {
				return map_p_err(err, err_storage_failed)
			}
			ops_vac = 0
		}
		ops_ckpt++
		if ops_ckpt >= prof.checkpoint_cadence {
			_ = store.checkpoint(&ctx) or { return map_p_err(err, err_storage_failed) }
			ops_ckpt = 0
		}
	}

	mut p50 := 0.0
	mut p95 := 0.0
	mut p99 := 0.0
	if lat_us.len > 0 {
		sum := analysis.summarize(lat_us, analysis.SummaryConfig{
			quantile_method: .linear_r7
			outlier_policy:  .none
			trim_fraction:   0.0
		}) or { return map_p_err(err, err_verify_failed) }
		p50 = sum.p50
		p95 = sum.p95
		p99 = sum.p99
	}

	sample_count := u64(lat_us.len)

	// Persist run metadata (RUN2) and bound producer/profile provenance (PRO1) atomically
	// in the sender store so verify can distinguish producer vs verifier identity.
	bi := edge_demo.build_info()
	pp0, pp1, pp2, pp3 := profile_sha256_words(prof)
	meta_k := make_meta_key(key_tag_run_meta)
	meta_v := encode_run_meta(StoredRunMeta{
		seed:                seed
		requested:           count
		staged:              staged
		rejected_pre_commit: rejected
		sample_count:        sample_count
		has_sample_count:    true
		p50_us:              p50
		p95_us:              p95
		p99_us:              p99
		peak_bytes:          peak_bytes
	})
	prov_k := make_meta_key(key_tag_run_prov)
	prov_v := encode_run_prov(StoredRunProv{
		seed:            seed
		requested:       count
		staged:          staged
		p0:              pp0
		p1:              pp1
		p2:              pp2
		p3:              pp3
		version:         bi.version
		workflow_commit: bi.workflow_commit
		deps_digest:     bi.deps_digest
	})
	defer {
		unsafe {
			meta_k.free()
			meta_v.free()
			prov_k.free()
			prov_v.free()
		}
	}
	mut mtx := store.begin(&ctx, tx_opts) or { return map_p_err(err, err_storage_failed) }
	mtx.put(meta_k, meta_v) or {
		mtx.destroy()
		return map_p_err(err, err_storage_failed)
	}
	mtx.put(prov_k, prov_v) or {
		mtx.destroy()
		return map_p_err(err, err_storage_failed)
	}
	_ = mtx.commit() or {
		mtx.destroy()
		return map_p_err(err, err_storage_failed)
	}
	mtx.destroy()
	_ = store.checkpoint(&ctx) or { return map_p_err(err, err_storage_failed) }

	t_end_ns := mono.now_ns()
	elapsed_ms := if t_end_ns >= t_start_ns {
		f64(t_end_ns - t_start_ns) / 1_000_000.0
	} else {
		0.0
	}
	return ProduceReport{
		seed:                seed
		requested:           count
		staged:              staged
		rejected_pre_commit: rejected
		sample_count:        sample_count
		latency_scope:       latency_scope_inserted
		p50_us:              p50
		p95_us:              p95
		p99_us:              p99
		peak_bytes:          peak_bytes
		peak_pending_bytes:  peak_bytes
		elapsed_ms:          elapsed_ms
	}
}

struct RxDomainWriterCtx {
	reception_base_ns i64
mut:
	staged_seq    u64
	committed_seq u64
}

fn rx_domain_effect_cb(mut tx storage.Transaction, e outbox.EventView, user_data voidptr) ! {
	// Validate OBSV frame BEFORE mutating any sequence counter or persisting a domain record!
	validate_obs_payload_at(e.payload, 0)!
	mut wctx := unsafe { &RxDomainWriterCtx(user_data) }
	if wctx.reception_base_ns < 0 || wctx.reception_base_ns > max_i64 - i64(1_000_000) {
		return errors.new_literal(err_overflow, .limit_exceeded, 'receiver reception_base_ns out of safe bounds')
	}
	seq_k := make_meta_key(key_tag_rx_seq)
	defer {
		unsafe { seq_k.free() }
	}
	mut seq := u64(0)
	mut s_res := tx.get(seq_k) or { return err }
	if s_res.is_found() {
		if s_res.value_view().len != 8 {
			s_res.destroy()
			return errors.new_literal(err_storage_failed, .corrupt, 'corrupt receiver sequence counter record')
		}
		seq = get_u64_be_p(s_res.value_view(), 0)
	}
	s_res.destroy()
	max_rx_seq := u64((max_i64 - wctx.reception_base_ns) / i64(1_000_000))
	if seq >= max_rx_seq {
		return errors.new_literal(err_overflow, .limit_exceeded, 'receiver domain sequence timestamp overflow')
	}
	seq++
	// When called inside begin_effect's tx, inbox_cnt >= 1 MUST match incremented seq 1:1
	// so neither missing nor stale/corrupt rx_seq can overwrite an existing domain record.
	inbox_cnt := outbox.read_inbox_count(mut tx) or {
		return map_p_err(err, err_storage_failed)
	}
	if inbox_cnt > 0 && seq != inbox_cnt {
		return errors.new_literal(err_storage_failed, .corrupt, 'receiver sequence counter disagrees with inbox count')
	}

	mut seq_v := []u8{len: 8, cap: 8}
	put_u64_be_p(mut seq_v, 0, seq)
	tx.put(seq_k, seq_v) or {
		unsafe { seq_v.free() }
		return err
	}
	unsafe { seq_v.free() }

	// Record reception timestamp separately from embedded measurement_ns inside payload!
	rx_ns := wctx.reception_base_ns + i64(seq) * i64(1_000_000)
	dk := make_rx_domain_key(seq)
	mut dv := []u8{len: 8 + e.payload.len, cap: 8 + e.payload.len}
	put_u64_be_p(mut dv, 0, u64(rx_ns))
	for i := 0; i < e.payload.len; i++ {
		dv[8 + i] = e.payload[i]
	}
	tx.put(dk, dv) or {
		unsafe {
			dk.free()
			dv.free()
		}
		return err
	}
	unsafe {
		dk.free()
		dv.free()
	}
	wctx.staged_seq = seq
}

// relay_run delivers all pending events from sender_dir over OASIS MQTT 5.0 loopback TCP.
// When broker_port == 0 and receiver_dir != '', starts an embedded LoopbackBroker and runs
// both sender relay and receiver inbox atomically; when broker_port > 0, connects sender
// relay to the external broker on 127.0.0.1:<broker_port> (for multi-process restart tests).
pub fn relay_run(sender_dir string, receiver_dir string, prof &Profile, durability pages.DurabilityMode, broker_port u16, cut int, max_receipts_override u64) !RelayRunReport {
	prof.validate()!
	if sender_dir == '' {
		return errors.new_literal(err_invalid_args, .invalid_input, 'relay requires sender_dir')
	}
	inproc_rx := broker_port == 0 && receiver_dir != ''
	if !inproc_rx && broker_port == 0 {
		return errors.new_literal(err_invalid_args, .invalid_input, 'relay requires either --receiver or --broker')
	}

	wall := bclock.new_timestamp(1_735_689_600, 0, 0, .utc_z, 0, .manual)!
	mut mc := bclock.new_manual_clock(wall, 1_000_000)!
	defer {
		mc.destroy()
	}
	obs_clk := observe.manual_clock_ref(mc)!
	mono_clk := mc.monotonic_source()!
	ctx := bctx.background()
	mut mqtt_ctx := bctx.background_with_clock(mono_clk)!

	m_lim := prof.mqtt_limits()
	mut broker := relay.LoopbackBroker{}
	mut active_port := broker_port
	if inproc_rx {
		broker = relay.start_loopback_broker(relay.BrokerConfig{
			port:              0
			max_clients:       4
			max_subs_per_conn: 8
			limits:            m_lim
		}) or { return map_p_err(err, err_relay_failed) }
		active_port = broker.port()
	}
	defer {
		broker.destroy()
	}

	mut sender_tr := relay.new_mqtt_tcp_transport(relay.MqttTcpConfig{
		port:                 active_port
		io_timeout_ms:        5000
		max_buffered_inbound: 32
	}) or { return map_p_err(err, err_relay_failed) }
	defer {
		sender_tr.destroy()
	}
	mut s_cli := relay.new_loopback_mqtt_client('edge-cli-sender', active_port, m_lim,
		obs_clk, sender_tr.provider_ref()!) or { return map_p_err(err, err_relay_failed) }
	defer {
		s_cli.disconnect() or { errors.destroy_error(err) }
		s_cli.destroy()
	}
	mut id_s := relay.make_loopback_identity('edge-cli-sender', obs_clk) or {
		return map_p_err(err, err_relay_failed)
	}
	defer {
		id_s.destroy()
	}
	s_cli.connect(mut mqtt_ctx, &id_s) or { return map_p_err(err, err_relay_failed) }
	mut sub_s := s_cli.subscribe(mut mqtt_ctx, 'edge/acks/+', .at_least_once_1) or {
		return map_p_err(err, err_relay_failed)
	}
	defer {
		sub_s.destroy()
	}

	// Optional in-process receiver client + store when --receiver is provided directly.
	mut recv_tr := relay.MqttTcpTransport{}
	mut recv_tr_init := false
	mut r_cli := mqtt.Client{}
	mut r_cli_init := false
	mut sub_r := mqtt.Subscription{}
	mut sub_r_init := false
	mut recv_store := storage.Store{}
	mut recv_store_init := false
	defer {
		if recv_store_init {
			recv_store.close() or { errors.destroy_error(err) }
			recv_store.destroy()
		}
		if sub_r_init {
			sub_r.destroy()
		}
		if r_cli_init {
			r_cli.disconnect() or { errors.destroy_error(err) }
			r_cli.destroy()
		}
		if recv_tr_init {
			recv_tr.destroy()
		}
	}
	mut rx_wctx := RxDomainWriterCtx{
		reception_base_ns: lab_base_epoch_ns + i64(10_000_000_000)
	}
	mut rx_ops_vac := u64(0)
	mut rx_ops_ckpt := u64(0)
	if inproc_rx {
		recv_tr = relay.new_mqtt_tcp_transport(relay.MqttTcpConfig{
			port:                 active_port
			io_timeout_ms:        5000
			max_buffered_inbound: 32
		}) or { return map_p_err(err, err_relay_failed) }
		recv_tr_init = true
		r_cli = relay.new_loopback_mqtt_client('edge-cli-recv', active_port, m_lim, obs_clk,
			recv_tr.provider_ref()!) or { return map_p_err(err, err_relay_failed) }
		r_cli_init = true
		mut id_r := relay.make_loopback_identity('edge-cli-recv', obs_clk) or {
			return map_p_err(err, err_relay_failed)
		}
		r_cli.connect(mut mqtt_ctx, &id_r) or {
			id_r.destroy()
			return map_p_err(err, err_relay_failed)
		}
		id_r.destroy()
		sub_r = r_cli.subscribe(mut mqtt_ctx, 'edge/events/+', .at_least_once_1) or {
			return map_p_err(err, err_relay_failed)
		}
		sub_r_init = true
		recv_store = storage.open_file(receiver_dir, prof.store_config(durability)) or {
			return map_p_err(err, err_storage_failed)
		}
		recv_store_init = true
	}

	mut sender_store := storage.open_file(sender_dir, prof.store_config(durability)) or {
		return map_p_err(err, err_storage_failed)
	}
	defer {
		sender_store.close() or { errors.destroy_error(err) }
		sender_store.destroy()
	}

	mut s_lim := prof.outbox_limits()
	mut r_lim := s_lim
	if max_receipts_override > 0 {
		r_lim = outbox.Limits{
			max_key_bytes:     s_lim.max_key_bytes
			max_payload_bytes: s_lim.max_payload_bytes
			max_pending:       s_lim.max_pending
			max_pending_bytes: s_lim.max_pending_bytes
			max_receipts:      max_receipts_override
		}
	}

	mut worker := relay.new_relay_worker(mut sender_store, relay.RelayConfig{
		limits:               s_lim
		durability:           durability
		recover_chunk_size:   prof.recover_chunk_size
		max_wal_record_bytes: prof.max_wal_record_bytes
		vacuum_cadence:       prof.vacuum_cadence
		checkpoint_cadence:   prof.checkpoint_cadence
		clock:                mono_clk
	}) or { return map_p_err(err, err_relay_failed) }
	st_rep := worker.start(&ctx) or { return map_p_err(err, err_relay_failed) }

	// Live incremental streaming window tracker during in-process reception (Rev-M2).
	mut sw_tracker := StreamingWindowTracker{}
	if inproc_rx {
		sw_tracker = new_streaming_window_tracker(prof)!
	}
	defer {
		sw_tracker.destroy()
	}

	// Discover active streams in sender store.
	ro_opts := storage.TxOptions{
		access:     .read_only
		isolation:  .snapshot_isolation
		durability: durability
	}
	rw_opts := storage.TxOptions{
		access:     .read_write
		isolation:  .snapshot_isolation
		durability: durability
	}
	mut ltx := sender_store.begin(&ctx, ro_opts) or { return map_p_err(err, err_storage_failed) }
	streams := outbox.list_streams(mut ltx, if prof.streams > 64 { prof.streams } else { 64 }) or {
		ltx.destroy()
		return map_p_err(err, err_storage_failed)
	}
	ltx.rollback() or { errors.destroy_error(err) }
	ltx.destroy()
	defer {
		if streams.cap > 0 {
			unsafe { streams.free() }
		}
	}

	nil_fi := unsafe { &fault.FaultInjector(nil) }
	mut delivered := u64(0)
	mut confirmed := u64(0)

	// Round-robin across streams so all streams make balanced progress.
	for {
		mut any_progress := false
		for si := 0; si < streams.len; si++ {
			stream_name := streams[si]
			mut del := worker.claim_next(&ctx, stream_name, nil_fi) or {
				c := errors.code_of(err)
				errors.destroy_error(err)
				if c == outbox.err_not_found {
					continue
				}
				return errors.new_literal(err_relay_failed, .conflict, 'relay claim_next failed')
			}
			any_progress = true
			if cut == 3 {
				// Forced stop AFTER claim commit, BEFORE network send!
				del.destroy()
				hard_crash_exit(99)
			}
			// Keep del alive until correlated confirmation completes (zero clones in loop, Adv-M12).
			exp_att := del.attempt() or {
				del.destroy()
				return map_p_err(err, err_relay_failed)
			}
			ev_v := del.event_view() or {
				del.destroy()
				return map_p_err(err, err_relay_failed)
			}
			_ = relay.publish_delivery(mut s_cli, mut mqtt_ctx, &del, nil_fi) or {
				del.destroy()
				return map_p_err(err, err_relay_failed)
			}
			delivered++

			if inproc_rx {
				mut rx_msg := r_cli.receive(mut mqtt_ctx) or {
					del.destroy()
					return map_p_err(err, err_relay_failed)
				}
				mut env_for_win := relay.decode_event_envelope(rx_msg.payload) or {
					del.destroy()
					rx_msg.destroy()
					return map_p_err(err, err_relay_failed)
				}
				rx_rep := relay.process_receiver_message(mut recv_store, &ctx, rw_opts,
					r_lim, mut r_cli, mut mqtt_ctx, &rx_msg, rx_domain_effect_cb, voidptr(&rx_wctx),
					nil_fi) or {
					env_for_win.destroy()
					del.destroy()
					rx_msg.destroy()
					return map_p_err(err, err_relay_failed)
				}
				if rx_rep.stage_result == .inserted {
					rx_wctx.committed_seq = rx_wctx.staged_seq
					sw_tracker.feed_payload(env_for_win.payload) or {
						env_for_win.destroy()
						del.destroy()
						rx_msg.destroy()
						return err
					}
				}
				env_for_win.destroy()
				rx_msg.destroy()
				rx_ops_vac++
				if rx_ops_vac >= prof.vacuum_cadence {
					_ = outbox.vacuum_quota_if_due(mut recv_store, &ctx, rx_ops_vac, prof.vacuum_cadence) or {
						del.destroy()
						return map_p_err(err, err_storage_failed)
					}
					rx_ops_vac = 0
				}
				rx_ops_ckpt++
				if rx_ops_ckpt >= prof.checkpoint_cadence {
					_ = recv_store.checkpoint(&ctx) or {
						del.destroy()
						return map_p_err(err, err_storage_failed)
					}
					rx_ops_ckpt = 0
				}
			}

			// Await the matching confirmation for (exp_att, ev_v.source, ev_v.id), discarding stale
			// or unrelated duplicate acks without miscounting progress (Adv-M12).
			mut matched_ack := false
			for tries := 0; tries < 8; tries++ {
				mut ack_msg := s_cli.receive(mut mqtt_ctx) or {
					del.destroy()
					return map_p_err(err, err_relay_failed)
				}
				mut cenv := relay.decode_confirm_envelope(ack_msg.payload) or {
					ack_msg.destroy()
					del.destroy()
					return map_p_err(err, err_relay_failed)
				}
				is_match := cenv.epoch == exp_att.epoch && cenv.seq == exp_att.seq
					&& cenv.attempt_no == exp_att.no && cenv.source == ev_v.source
					&& cenv.id == ev_v.id
				cenv.destroy()
				if !is_match {
					ack_msg.destroy()
					continue
				}
				_ = worker.process_confirm_message(&ctx, &ack_msg, nil_fi) or {
					ack_msg.destroy()
					del.destroy()
					return map_p_err(err, err_relay_failed)
				}
				ack_msg.destroy()
				matched_ack = true
				break
			}
			del.destroy()
			if !matched_ack {
				return errors.new_literal(err_relay_failed, .timeout, 'did not receive correlated confirmation for claimed delivery')
			}
			confirmed++
			if cut == 6 {
				// Forced stop AFTER local confirm!
				hard_crash_exit(99)
			}
		}
		if !any_progress {
			break
		}
	}

	_ = sender_store.checkpoint(&ctx) or { return map_p_err(err, err_storage_failed) }
	if inproc_rx {
		// Persist incremental streaming window digest only if all received events came from this fresh run.
		if sw_tracker.processed > 0 && sw_tracker.processed == rx_wctx.committed_seq {
			sd := sw_tracker.finalize_digest()!
			sk := make_meta_key(key_tag_stream_win)
			sv := encode_stream_digest(sd)
			mut stx := recv_store.begin(&ctx, rw_opts) or {
				unsafe {
					sk.free()
					sv.free()
				}
				return map_p_err(err, err_storage_failed)
			}
			stx.put(sk, sv) or {
				unsafe {
					sk.free()
					sv.free()
				}
				stx.destroy()
				return map_p_err(err, err_storage_failed)
			}
			unsafe {
				sk.free()
				sv.free()
			}
			_ = stx.commit() or {
				stx.destroy()
				return map_p_err(err, err_storage_failed)
			}
			stx.destroy()
		}
		_ = recv_store.checkpoint(&ctx) or { return map_p_err(err, err_storage_failed) }
	}
	return RelayRunReport{
		epoch:     st_rep.epoch
		recovered: st_rep.recovered_records
		delivered: delivered
		confirmed: confirmed
	}
}

// Offline equivalent oracle entry for independent tumbling window verification.
struct OracleBucket {
mut:
	key      u64
	start_ns i64
	end_ns   i64
	count    u64
	sum      f64
	min_v    f64
	max_v    f64
}

fn oracle_bucket_less(a OracleBucket, b OracleBucket) bool {
	if a.end_ns != b.end_ns {
		return a.end_ns < b.end_ns
	}
	if a.start_ns != b.start_ns {
		return a.start_ns < b.start_ns
	}
	return a.key < b.key
}

fn sort_oracle_buckets(mut a []OracleBucket) {
	for i := 1; i < a.len; i++ {
		cur := a[i]
		mut j := i - 1
		for j >= 0 && oracle_bucket_less(cur, a[j]) {
			a[j + 1] = a[j]
			j--
		}
		a[j + 1] = cur
	}
}

fn append_window_result(mut dst []window.WindowResult, r window.WindowResult) {
	if dst.len >= dst.cap {
		nc := if dst.cap < 64 { 64 } else { dst.cap * 2 }
		mut grown := []window.WindowResult{cap: nc}
		for i := 0; i < dst.len; i++ {
			grown << dst[i]
		}
		if dst.cap > 0 {
			unsafe { dst.free() }
		}
		dst = unsafe { grown }
	}
	dst << r
}

fn append_oracle_bucket(mut dst []OracleBucket, b OracleBucket) {
	if dst.len >= dst.cap {
		nc := if dst.cap < 64 { 64 } else { dst.cap * 2 }
		mut grown := []OracleBucket{cap: nc}
		for i := 0; i < dst.len; i++ {
			grown << dst[i]
		}
		if dst.cap > 0 {
			unsafe { dst.free() }
		}
		dst = unsafe { grown }
	}
	dst << b
}

fn merge_window_results_by_span(results []window.WindowResult) ![]OracleBucket {
	mut merged := []OracleBucket{cap: if results.len < 64 { 64 } else { results.len }}
	mut ok := false
	defer {
		if !ok && merged.cap > 0 {
			unsafe { merged.free() }
		}
	}
	for i := 0; i < results.len; i++ {
		r := results[i]
		cnt := r.stats.count()
		sum_v := r.stats.sum() or { return map_p_err(err, err_window_failed) }
		min_v := r.stats.min() or { return map_p_err(err, err_window_failed) }
		max_v := r.stats.max() or { return map_p_err(err, err_window_failed) }
		mut found := -1
		for j := 0; j < merged.len; j++ {
			if merged[j].key == r.key && merged[j].start_ns == r.span.start_ns
				&& merged[j].end_ns == r.span.end_ns {
				found = j
				break
			}
		}
		// Latest firing for a (key, span) carries the complete cumulative StatsAggregate!
		if found >= 0 {
			merged[found].count = cnt
			merged[found].sum = sum_v
			merged[found].min_v = min_v
			merged[found].max_v = max_v
		} else {
			append_oracle_bucket(mut merged, OracleBucket{
				key:      r.key
				start_ns: r.span.start_ns
				end_ns:   r.span.end_ns
				count:    cnt
				sum:      sum_v
				min_v:    min_v
				max_v:    max_v
			})
		}
	}
	sort_oracle_buckets(mut merged)
	ok = true
	return merged
}

fn hash_buckets(buckets []OracleBucket, late_count u64) (u64, u64, u64, u64) {
	mut seed := []u8{len: 4, cap: 4}
	seed[0] = `E`
	seed[1] = `D`
	seed[2] = `W`
	seed[3] = `N`
	mut acc := kbytes.sha256(seed)
	unsafe { seed.free() }

	mut step := []u8{len: 88, cap: 88}
	for i := 0; i < buckets.len; i++ {
		b := buckets[i]
		for k := 0; k < 32; k++ {
			step[k] = acc[k]
		}
		put_u64_be_p(mut step, 32, b.key)
		put_u64_be_p(mut step, 40, u64(b.start_ns))
		put_u64_be_p(mut step, 48, u64(b.end_ns))
		put_u64_be_p(mut step, 56, b.count)
		// Quantize sum to micro-kelvin integer for cross-platform bit stability.
		q_sum := i64(math.round(b.sum * 1_000_000.0))
		put_u64_be_p(mut step, 64, u64(q_sum))
		// Hash min_v and max_v separately so single-sample windows never cancel to 0.
		put_u64_be_p(mut step, 72, math.f64_bits(b.min_v))
		put_u64_be_p(mut step, 80, math.f64_bits(b.max_v))
		acc = kbytes.sha256(step)
	}
	unsafe { step.free() }

	mut fin := []u8{len: 48, cap: 48}
	for k := 0; k < 32; k++ {
		fin[k] = acc[k]
	}
	put_u64_be_p(mut fin, 32, u64(buckets.len))
	put_u64_be_p(mut fin, 40, late_count)
	final_d := kbytes.sha256(fin)
	unsafe { fin.free() }
	return pack_sha_words(final_d)
}

fn run_window_pass_over_store(mut store storage.Store, ctx &bctx.Context, ro_opts storage.TxOptions, prof &Profile) !([]OracleBucket, u64, u64) {
	lp := prof.late_policy_enum()!
	size_ns := prof.window_size_ms * i64(1_000_000)
	allow_ns := prof.allowed_lateness_ms * i64(1_000_000)
	mut eng := window.new_window_engine(window.WindowConfig{
		kind:               .tumbling
		clock_domain:       .event_time
		late_policy:        lp
		nan_policy:         .reject
		size:               time.Duration(size_ns)
		allowed_lateness:   time.Duration(allow_ns)
		max_active_windows: 2048
		max_side_output:    if lp == .side_output { 4096 } else { 0 }
	}) or { return map_p_err(err, err_window_failed) }
	defer {
		eng.destroy()
	}

	mut emitted := []window.WindowResult{cap: 256}
	mut ok := false
	defer {
		if emitted.cap > 0 {
			unsafe { emitted.free() }
		}
	}

	mut s_key := []u8{len: 1, cap: 1}
	s_key[0] = key_tag_rx_domain
	mut e_key := []u8{len: 1, cap: 1}
	e_key[0] = u8(key_tag_rx_domain + 1)
	defer {
		unsafe {
			s_key.free()
			e_key.free()
		}
	}
	mut tx := store.begin(ctx, ro_opts) or { return map_p_err(err, err_storage_failed) }
	defer {
		tx.destroy()
	}
	mut cur := tx.scan(storage.inclusive_bound(s_key), storage.exclusive_bound(e_key)) or {
		return map_p_err(err, err_storage_failed)
	}
	defer {
		cur.destroy()
	}

	mut max_seen_ns := min_i64
	mut cur_wm := min_i64
	mut has_wm := false
	mut processed := u64(0)
	mut late_total := u64(0)

	for {
		mut row, has := cur.next() or { return map_p_err(err, err_storage_failed) }
		if !has {
			break
		}
		rv := row.value_view()
		if rv.len < 8 || rv.len - 8 < min_obs_payload_bytes {
			row.destroy()
			return errors.new_literal(err_window_failed, .corrupt, 'corrupt receiver domain observation record')
		}
		mut pay_slice := []u8{len: rv.len - 8, cap: rv.len - 8}
		for i := 0; i < pay_slice.len; i++ {
			pay_slice[i] = rv[8 + i]
		}
		obs := decode_obs_payload(pay_slice) or {
			unsafe { pay_slice.free() }
			row.destroy()
			return err
		}
		unsafe { pay_slice.free() }
		row.destroy()

		key := u64(obs.stream_idx) + 1
		st := eng.accept_ns(key, obs.measurement_ns, obs.value) or {
			return map_p_err(err, err_window_failed)
		}
		if st == .late_dropped || st == .late_side_output {
			late_total++
		}
		processed++

		if !has_wm || obs.measurement_ns > max_seen_ns {
			max_seen_ns = obs.measurement_ns
		}
		cand_wm := max_seen_ns - watermark_ooo_lag_ns
		if !has_wm || cand_wm > cur_wm {
			cur_wm = cand_wm
			has_wm = true
			mut wb := eng.advance_watermark_ns(cur_wm) or {
				return map_p_err(err, err_window_failed)
			}
			for i := 0; i < wb.len(); i++ {
				wr := wb.at(i) or {
					wb.destroy()
					return map_p_err(err, err_window_failed)
				}
				append_window_result(mut emitted, wr)
			}
			wb.destroy()
		}
	}
	tx.rollback() or { errors.destroy_error(err) }

	mut fb := eng.flush_all() or { return map_p_err(err, err_window_failed) }
	for i := 0; i < fb.len(); i++ {
		wr := fb.at(i) or {
			fb.destroy()
			return map_p_err(err, err_window_failed)
		}
		append_window_result(mut emitted, wr)
	}
	fb.destroy()

	if lp == .side_output {
		mut lb := eng.drain_side_output() or { return map_p_err(err, err_window_failed) }
		lb_len := u64(lb.len())
		lb.destroy()
		if lb_len != late_total {
			return errors.new_literal(err_window_failed, .conflict, 'late side-output count mismatch')
		}
	}

	merged := merge_window_results_by_span(emitted)!
	ok = true
	_ = ok
	return merged, late_total, processed
}

fn run_offline_oracle_over_store(mut store storage.Store, ctx &bctx.Context, ro_opts storage.TxOptions, prof &Profile) !([]OracleBucket, u64) {
	size_ns := prof.window_size_ms * i64(1_000_000)
	allow_ns := prof.allowed_lateness_ms * i64(1_000_000)

	mut s_key := []u8{len: 1, cap: 1}
	s_key[0] = key_tag_rx_domain
	mut e_key := []u8{len: 1, cap: 1}
	e_key[0] = u8(key_tag_rx_domain + 1)
	defer {
		unsafe {
			s_key.free()
			e_key.free()
		}
	}
	mut tx := store.begin(ctx, ro_opts) or { return map_p_err(err, err_storage_failed) }
	defer {
		tx.destroy()
	}
	mut cur := tx.scan(storage.inclusive_bound(s_key), storage.exclusive_bound(e_key)) or {
		return map_p_err(err, err_storage_failed)
	}
	defer {
		cur.destroy()
	}

	mut buckets := []OracleBucket{cap: 256}
	mut ok := false
	defer {
		if !ok && buckets.cap > 0 {
			unsafe { buckets.free() }
		}
	}

	mut max_seen_ns := min_i64
	mut cur_wm := min_i64
	mut has_wm := false
	mut late_total := u64(0)

	for {
		mut row, has := cur.next() or { return map_p_err(err, err_storage_failed) }
		if !has {
			break
		}
		rv := row.value_view()
		if rv.len < 8 || rv.len - 8 < min_obs_payload_bytes {
			row.destroy()
			return errors.new_literal(err_window_failed, .corrupt, 'corrupt receiver domain observation record')
		}
		mut pay_slice := []u8{len: rv.len - 8, cap: rv.len - 8}
		for i := 0; i < pay_slice.len; i++ {
			pay_slice[i] = rv[8 + i]
		}
		obs := decode_obs_payload(pay_slice) or {
			unsafe { pay_slice.free() }
			row.destroy()
			return err
		}
		unsafe { pay_slice.free() }
		row.destroy()

		key := u64(obs.stream_idx) + 1
		// Independent Euclidean tumbling floor.
		mut rem := obs.measurement_ns % size_ns
		if rem < 0 {
			rem += size_ns
		}
		start_ns := obs.measurement_ns - rem
		end_ns := start_ns + size_ns

		if has_wm && cur_wm >= end_ns + allow_ns {
			late_total++
		} else {
			mut idx := -1
			for j := 0; j < buckets.len; j++ {
				if buckets[j].key == key && buckets[j].start_ns == start_ns
					&& buckets[j].end_ns == end_ns {
					idx = j
					break
				}
			}
			if idx >= 0 {
				buckets[idx].count++
				buckets[idx].sum += obs.value
				if obs.value < buckets[idx].min_v {
					buckets[idx].min_v = obs.value
				}
				if obs.value > buckets[idx].max_v {
					buckets[idx].max_v = obs.value
				}
			} else {
				append_oracle_bucket(mut buckets, OracleBucket{
					key:      key
					start_ns: start_ns
					end_ns:   end_ns
					count:    1
					sum:      obs.value
					min_v:    obs.value
					max_v:    obs.value
				})
			}
		}

		if !has_wm || obs.measurement_ns > max_seen_ns {
			max_seen_ns = obs.measurement_ns
		}
		cand_wm := max_seen_ns - watermark_ooo_lag_ns
		if !has_wm || cand_wm > cur_wm {
			cur_wm = cand_wm
			has_wm = true
		}
	}
	tx.rollback() or { errors.destroy_error(err) }
	sort_oracle_buckets(mut buckets)
	ok = true
	return buckets, late_total
}

fn oracle_buckets_equal(a []OracleBucket, b []OracleBucket) bool {
	if a.len != b.len {
		return false
	}
	for i := 0; i < a.len; i++ {
		if a[i].key != b[i].key || a[i].start_ns != b[i].start_ns || a[i].end_ns != b[i].end_ns
			|| a[i].count != b[i].count {
			return false
		}
		if math.abs(a[i].sum - b[i].sum) > 1e-6 || math.abs(a[i].min_v - b[i].min_v) > 1e-9
			|| math.abs(a[i].max_v - b[i].max_v) > 1e-9 {
			return false
		}
	}
	return true
}

// consume_run runs either:
// - Active MQTT 5.0 broker consumer mode (when broker_port > 0, for multi-process crash/restart), OR
// - Event-time flow.window aggregation + offline oracle cross-check + Adv-M9 deterministic
//   reconstruction + non-blocking otlphttp telemetry flush (when broker_port == 0).
pub fn consume_run(receiver_dir string, prof &Profile, durability pages.DurabilityMode, broker_port u16, expect_count u64, cut int, max_receipts_override u64, collector_down bool) !ConsumeReport {
	prof.validate()!
	if receiver_dir == '' {
		return errors.new_literal(err_invalid_args, .invalid_input, 'consume requires receiver_dir')
	}
	ctx := bctx.background()
	ro_opts := storage.TxOptions{
		access:     .read_only
		isolation:  .snapshot_isolation
		durability: durability
	}
	rw_opts := storage.TxOptions{
		access:     .read_write
		isolation:  .snapshot_isolation
		durability: durability
	}

	mut store := storage.open_file(receiver_dir, prof.store_config(durability)) or {
		return map_p_err(err, err_storage_failed)
	}
	defer {
		store.close() or { errors.destroy_error(err) }
		store.destroy()
	}

	if broker_port > 0 {
		wall := bclock.new_timestamp(1_735_689_600, 0, 0, .utc_z, 0, .manual)!
		mut mc := bclock.new_manual_clock(wall, 1_000_000)!
		defer {
			mc.destroy()
		}
		obs_clk := observe.manual_clock_ref(mc)!
		mono_clk := mc.monotonic_source()!
		mut mqtt_ctx := bctx.background_with_clock(mono_clk)!

		m_lim := prof.mqtt_limits()
		mut recv_tr := relay.new_mqtt_tcp_transport(relay.MqttTcpConfig{
			port:                 broker_port
			io_timeout_ms:        5000
			max_buffered_inbound: 32
		}) or { return map_p_err(err, err_relay_failed) }
		defer {
			recv_tr.destroy()
		}
		mut r_cli := relay.new_loopback_mqtt_client('edge-cli-consumer', broker_port,
			m_lim, obs_clk, recv_tr.provider_ref()!) or { return map_p_err(err, err_relay_failed) }
		defer {
			r_cli.disconnect() or { errors.destroy_error(err) }
			r_cli.destroy()
		}
		mut id_r := relay.make_loopback_identity('edge-cli-consumer', obs_clk) or {
			return map_p_err(err, err_relay_failed)
		}
		defer {
			id_r.destroy()
		}
		r_cli.connect(mut mqtt_ctx, &id_r) or { return map_p_err(err, err_relay_failed) }
		mut sub_r := r_cli.subscribe(mut mqtt_ctx, 'edge/events/+', .at_least_once_1) or {
			return map_p_err(err, err_relay_failed)
		}
		defer {
			sub_r.destroy()
		}

		mut r_lim := prof.outbox_limits()
		if max_receipts_override > 0 {
			r_lim = outbox.Limits{
				max_key_bytes:     r_lim.max_key_bytes
				max_payload_bytes: r_lim.max_payload_bytes
				max_pending:       r_lim.max_pending
				max_pending_bytes: r_lim.max_pending_bytes
				max_receipts:      max_receipts_override
			}
		}
		mut rx_wctx := RxDomainWriterCtx{
			reception_base_ns: lab_base_epoch_ns + i64(10_000_000_000)
		}
		nil_fi := unsafe { &fault.FaultInjector(nil) }
		target := if expect_count > 0 { expect_count } else { u64(1) }
		mut processed := u64(0)
		mut ops_vac := u64(0)
		mut ops_ckpt := u64(0)
		for processed < target {
			mut rx_msg := r_cli.receive(mut mqtt_ctx) or {
				return map_p_err(err, err_relay_failed)
			}
			if cut == 4 {
				// Forced stop AFTER network send, BEFORE remote commit!
				rx_msg.destroy()
				hard_crash_exit(99)
			}
			if cut == 5 {
				// Run remote commit first, THEN hard crash BEFORE ack emission!
				mut env := relay.decode_event_envelope(rx_msg.payload) or {
					rx_msg.destroy()
					return map_p_err(err, err_relay_failed)
				}
				ev := env.event_view()
				mut tx := store.begin(&ctx, rw_opts) or {
					env.destroy()
					rx_msg.destroy()
					return map_p_err(err, err_storage_failed)
				}
				sr := outbox.begin_effect(mut tx, ev, r_lim) or {
					tx.destroy()
					env.destroy()
					rx_msg.destroy()
					return map_p_err(err, err_storage_failed)
				}
				if sr == .inserted {
					rx_domain_effect_cb(mut tx, ev, voidptr(&rx_wctx)) or {
						tx.destroy()
						env.destroy()
						rx_msg.destroy()
						return map_p_err(err, err_storage_failed)
					}
					_ = tx.commit() or {
						tx.destroy()
						env.destroy()
						rx_msg.destroy()
						return map_p_err(err, err_storage_failed)
					}
				} else {
					tx.rollback() or { errors.destroy_error(err) }
				}
				tx.destroy()
				env.destroy()
				rx_msg.destroy()
				hard_crash_exit(99)
			}
			_ = relay.process_receiver_message(mut store, &ctx, rw_opts, r_lim, mut r_cli,
				mut mqtt_ctx, &rx_msg, rx_domain_effect_cb, voidptr(&rx_wctx), nil_fi) or {
				rx_msg.destroy()
				return map_p_err(err, err_relay_failed)
			}
			rx_msg.destroy()
			processed++
			// Maintain MVCC vacuum & checkpoint cadence in external-broker mode (Rev-C1, Adv-M17)!
			ops_vac++
			if ops_vac >= prof.vacuum_cadence {
				_ = outbox.vacuum_quota_if_due(mut store, &ctx, ops_vac, prof.vacuum_cadence) or {
					return map_p_err(err, err_storage_failed)
				}
				ops_vac = 0
			}
			ops_ckpt++
			if ops_ckpt >= prof.checkpoint_cadence {
				_ = store.checkpoint(&ctx) or { return map_p_err(err, err_storage_failed) }
				ops_ckpt = 0
			}
		}
		if processed < target {
			return errors.new_literal(err_relay_failed, .timeout, 'broker consumer exited before receiving expected event count')
		}
		_ = store.checkpoint(&ctx) or { return map_p_err(err, err_storage_failed) }
		return ConsumeReport{
			events_processed: processed
		}
	}

	// Offline/post-relay window aggregation + independent offline oracle + Adv-M9 reconstruction.
	win_buckets, late_cnt, processed := run_window_pass_over_store(mut store, &ctx, ro_opts,
		prof)!
	defer {
		if win_buckets.cap > 0 {
			unsafe { win_buckets.free() }
		}
	}
	oracle_buckets, oracle_late := run_offline_oracle_over_store(mut store, &ctx, ro_opts,
		prof)!
	defer {
		if oracle_buckets.cap > 0 {
			unsafe { oracle_buckets.free() }
		}
	}
	oracle_ok := late_cnt == oracle_late && oracle_buckets_equal(win_buckets, oracle_buckets)
	if !oracle_ok {
		return errors.new_literal(err_window_failed, .conflict, 'flow.window output disagreed with offline equivalent oracle')
	}

	wd0, wd1, wd2, wd3 := hash_buckets(win_buckets, late_cnt)

	// Verify against incremental live streaming digest persisted during reception (Rev-M2),
	// distinguishing .not_checked (e.g. external-broker consume) from .matched and .mismatch,
	// plus capture inbox logical digest to bind StoredWinMeta against stale replay (Adv-C4).
	mut recon_status := ReconstructStatus.not_checked
	mut itx := store.begin(&ctx, ro_opts) or { return map_p_err(err, err_storage_failed) }
	inbox_dig := outbox.compute_inbox_logical_digest(mut itx) or {
		itx.destroy()
		return map_p_err(err, err_verify_failed)
	}
	sk := make_meta_key(key_tag_stream_win)
	mut sw_res := itx.get(sk) or {
		unsafe { sk.free() }
		itx.destroy()
		return map_p_err(err, err_window_failed)
	}
	unsafe { sk.free() }
	if sw_res.is_found() {
		sd := decode_stream_digest(sw_res.value_view()) or {
			sw_res.destroy()
			itx.destroy()
			return err
		}
		if sd.count == processed {
			if sd.late_count == late_cnt && sd.sd0 == wd0 && sd.sd1 == wd1 && sd.sd2 == wd2
				&& sd.sd3 == wd3 {
				recon_status = .matched
			} else {
				recon_status = .mismatch
			}
		}
	}
	sw_res.destroy()
	itx.rollback() or { errors.destroy_error(err) }
	itx.destroy()
	if recon_status == .mismatch {
		return errors.new_literal(err_window_failed, .conflict, 'streaming window digest disagreed with post-reopen reconstructed state')
	}

	// Persist window metadata bound to exact (applied_count, inbox_logical_digest) (Adv-C4).
	id0, id1, id2, id3 := pack_sha_words(inbox_dig.digest())
	wk := make_meta_key(key_tag_win_meta)
	wv := encode_win_meta(StoredWinMeta{
		windows_emitted: u64(win_buckets.len)
		late_events:     late_cnt
		applied_bound:   inbox_dig.count
		oracle_matched:  oracle_ok && recon_status != .mismatch
		wd0:             wd0
		wd1:             wd1
		wd2:             wd2
		wd3:             wd3
		id0:             id0
		id1:             id1
		id2:             id2
		id3:             id3
	})
	defer {
		unsafe {
			wk.free()
			wv.free()
		}
	}
	mut wtx := store.begin(&ctx, rw_opts) or { return map_p_err(err, err_storage_failed) }
	wtx.put(wk, wv) or {
		wtx.destroy()
		return map_p_err(err, err_storage_failed)
	}
	_ = wtx.commit() or {
		wtx.destroy()
		return map_p_err(err, err_storage_failed)
	}
	wtx.destroy()
	_ = store.checkpoint(&ctx) or { return map_p_err(err, err_storage_failed) }

	// Emit redacted OTLP/HTTP telemetry; collector_down NEVER blocks or fails consume!
	tel := emit_run_telemetry(prof, 'edge.consume', processed, collector_down, 'EDGE_SECRET_SENTINEL_41')!
	if tel.secret_leaked {
		return errors.new_literal(err_telemetry_failed, .conflict, 'secret sentinel leaked in OTLP payload')
	}

	return ConsumeReport{
		events_processed:      processed
		windows_emitted:       u64(win_buckets.len)
		late_events:           late_cnt
		oracle_matched:        oracle_ok
		reconstructed_matched: recon_status == .matched
		reconstruct_status:    recon_status
		telemetry:             tel
		wd0:                   wd0
		wd1:                   wd1
		wd2:                   wd2
		wd3:                   wd3
	}
}

fn validate_optional_bom_commit(s string) ! {
	if s.len > 128 {
		return errors.new_literal(err_invalid_args, .invalid_input, 'bom_commit exceeds 128 bytes')
	}
	for i := 0; i < s.len; i++ {
		c := s[i]
		if c < 0x21 || c > 0x7e {
			return errors.new_literal(err_invalid_args, .invalid_input, 'bom_commit contains non-printable or whitespace bytes')
		}
	}
}

// verify_run validates sender and receiver store parity, 0 pending/reconciling counts,
// exact logical identity-ordered SHA-256 digest match, and builds the radoxv.run.v1 manifest.
pub fn verify_run(sender_dir string, receiver_dir string, prof &Profile, durability pages.DurabilityMode) !RunManifest {
	return verify_run_with_bom(sender_dir, receiver_dir, prof, durability, '')
}

// verify_run_with_bom executes verify_run while optionally recording the consumer-supplied
// distribution BOM commit (defaults to 'unknown' when empty).
pub fn verify_run_with_bom(sender_dir string, receiver_dir string, prof &Profile, durability pages.DurabilityMode, consumer_bom_commit string) !RunManifest {
	prof.validate()!
	validate_optional_bom_commit(consumer_bom_commit)!
	if sender_dir == '' || receiver_dir == '' {
		return errors.new_literal(err_invalid_args, .invalid_input, 'verify requires both sender_dir and receiver_dir')
	}
	// Fail closed if either store directory is missing or uninitialized (Adv-C4).
	require_existing_store_dir(sender_dir)!
	require_existing_store_dir(receiver_dir)!
	ctx := &bctx.Context{}
	unsafe {
		*ctx = bctx.background()
	}
	defer {
		unsafe { free(ctx) }
	}
	ro_opts := storage.TxOptions{
		access:     .read_only
		isolation:  .snapshot_isolation
		durability: durability
	}
	mut s_store := &storage.Store{}
	unsafe {
		*s_store = storage.open_file(sender_dir, prof.store_config(durability)) or {
			free(s_store)
			return map_p_err(err, err_storage_failed)
		}
	}
	defer {
		s_store.close() or { errors.destroy_error(err) }
		s_store.destroy()
		unsafe { free(s_store) }
	}
	mut r_store := &storage.Store{}
	unsafe {
		*r_store = storage.open_file(receiver_dir, prof.store_config(durability)) or {
			free(r_store)
			return map_p_err(err, err_storage_failed)
		}
	}
	defer {
		r_store.close() or { errors.destroy_error(err) }
		r_store.destroy()
		unsafe { free(r_store) }
	}

	// Read sender states, run metadata, and logical digest.
	mut stx := &storage.Transaction{}
	unsafe {
		*stx = s_store.begin(ctx, ro_opts) or {
			free(stx)
			return map_p_err(err, err_storage_failed)
		}
	}
	defer {
		stx.destroy()
		unsafe { free(stx) }
	}
	s_counts := outbox.count_event_states(mut *stx) or {
		return map_p_err(err, err_verify_failed)
	}
	s_dig := outbox.compute_outbox_logical_digest(mut *stx) or {
		return map_p_err(err, err_verify_failed)
	}
	mut rmeta := StoredRunMeta{}
	mut has_run_meta := false
	rm_k := make_meta_key(key_tag_run_meta)
	mut rm_res := stx.get(rm_k) or {
		unsafe { rm_k.free() }
		return map_p_err(err, err_verify_failed)
	}
	unsafe { rm_k.free() }
	if rm_res.is_found() {
		rmeta = decode_run_meta(rm_res.value_view()) or {
			rm_res.destroy()
			return err
		}
		has_run_meta = true
	}
	rm_res.destroy()

	mut rprov := &StoredRunProv{}
	defer {
		rprov.destroy()
		unsafe { free(rprov) }
	}
	mut has_producer_prov := false
	rp_k := make_meta_key(key_tag_run_prov)
	mut rp_res := stx.get(rp_k) or {
		unsafe { rp_k.free() }
		return map_p_err(err, err_verify_failed)
	}
	unsafe { rp_k.free() }
	if rp_res.is_found() {
		unsafe {
			*rprov = decode_run_prov(rp_res.value_view()) or {
				rp_res.destroy()
				return err
			}
		}
		if has_run_meta && rprov.seed == rmeta.seed && rprov.requested == rmeta.requested
			&& rprov.staged == rmeta.staged {
			has_producer_prov = true
		}
	}
	rp_res.destroy()
	stx.rollback() or { errors.destroy_error(err) }

	// Read receiver receipt count, actual persisted domain records, window metadata, and logical digest.
	mut rtx := r_store.begin(ctx, ro_opts) or { return map_p_err(err, err_storage_failed) }
	defer {
		rtx.destroy()
	}
	applied := outbox.read_inbox_count(mut rtx) or { return map_p_err(err, err_verify_failed) }
	r_dig := outbox.compute_inbox_logical_digest(mut rtx) or {
		return map_p_err(err, err_verify_failed)
	}

	// Verify persisted receiver domain records match inbox receipt count (Adv-C4).
	mut dom_s := []u8{len: 1, cap: 1}
	dom_s[0] = key_tag_rx_domain
	mut dom_e := []u8{len: 1, cap: 1}
	dom_e[0] = u8(key_tag_rx_domain + 1)
	defer {
		unsafe {
			dom_s.free()
			dom_e.free()
		}
	}
	mut dcur := rtx.scan(storage.inclusive_bound(dom_s), storage.exclusive_bound(dom_e)) or {
		return map_p_err(err, err_verify_failed)
	}
	defer {
		dcur.destroy()
	}
	mut domain_count := u64(0)
	for {
		mut row, has := dcur.next() or { return map_p_err(err, err_verify_failed) }
		if !has {
			break
		}
		rv := row.value_view()
		validate_obs_payload_at(rv, 8) or {
			row.destroy()
			return err
		}
		domain_count++
		row.destroy()
	}

	// Default oracle_matched = false (fail-closed when consume never ran or metadata is stale: Rev-M1, Adv-C4).
	mut wmeta := StoredWinMeta{
		oracle_matched: false
	}
	mut has_wmeta := false
	wm_k := make_meta_key(key_tag_win_meta)
	mut wm_res := rtx.get(wm_k) or {
		unsafe { wm_k.free() }
		return map_p_err(err, err_verify_failed)
	}
	unsafe { wm_k.free() }
	if wm_res.is_found() {
		wmeta = decode_win_meta(wm_res.value_view()) or {
			wm_res.destroy()
			return err
		}
		has_wmeta = true
	}
	wm_res.destroy()
	rtx.rollback() or { errors.destroy_error(err) }

	s_d := s_dig.digest()
	r_d := r_dig.digest()
	l0, l1, l2, l3 := pack_sha_words(r_d)
	mut dig_match := s_dig.count == r_dig.count && domain_count == applied && applied == r_dig.count
	if dig_match {
		for i := 0; i < 32; i++ {
			if s_d[i] != r_d[i] {
				dig_match = false
				break
			}
		}
	}
	// Window oracle passes ONLY when consume ran against THIS exact inbox count and digest (Rev-M1, Adv-C4)!
	win_oracle_ok := has_wmeta && wmeta.oracle_matched && wmeta.applied_bound == applied
		&& wmeta.id0 == l0 && wmeta.id1 == l1 && wmeta.id2 == l2 && wmeta.id3 == l3
	ep := probe_energy_source()
	bi := edge_demo.build_info()
	vp0, vp1, vp2, vp3 := profile_sha256_words(prof)
	profile_matched := has_producer_prov && rprov.p0 == vp0 && rprov.p1 == vp1 && rprov.p2 == vp2
		&& rprov.p3 == vp3
	build_matched := has_producer_prov && rprov.version == bi.version
		&& rprov.workflow_commit == bi.workflow_commit && rprov.deps_digest == bi.deps_digest
	eff_bom := if consumer_bom_commit != '' {
		consumer_bom_commit.clone()
	} else {
		'unknown'.clone()
	}

	return RunManifest{
		schema:                   bi.manifest_schema
		version:                  bi.version
		v_version:                bi.v_version
		workflow_commit:          bi.workflow_commit
		deps_digest:              bi.deps_digest
		bom_commit:               eff_bom
		profile_name:             prof.profile_name.clone()
		streams:                  prof.streams
		payload_bytes:            prof.payload_bytes
		late_policy:              prof.late_policy.clone()
		run_meta_present:         has_run_meta
		producer_recorded:        has_producer_prov
		producer_version:         if has_producer_prov { rprov.version.clone() } else { ''.clone() }
		producer_workflow_commit: if has_producer_prov {
			rprov.workflow_commit.clone()
		} else {
			''.clone()
		}
		producer_deps_digest:     if has_producer_prov {
			rprov.deps_digest.clone()
		} else {
			''.clone()
		}
		profile_matched:          profile_matched
		build_matched:            build_matched
		seed:                     rmeta.seed
		rejected_pre_commit:      rmeta.rejected_pre_commit
		pending:                  s_counts.pending
		confirmed:                s_counts.confirmed
		applied:                  applied
		reconciling:              s_counts.inflight
		late_events:              wmeta.late_events
		windows_emitted:          wmeta.windows_emitted
		oracle_matched:           win_oracle_ok
		digest_matched:           dig_match
		sample_count:             rmeta.sample_count
		latency_scope:            latency_scope_inserted
		p50_us:                   rmeta.p50_us
		p95_us:                   rmeta.p95_us
		p99_us:                   rmeta.p99_us
		peak_bytes:               rmeta.peak_bytes
		peak_pending_bytes:       rmeta.peak_bytes
		has_energy_source:        ep.has_source
		energy_source:            if ep.has_source { ep.source_tag.clone() } else { '' }
		ld0:                      l0
		ld1:                      l1
		ld2:                      l2
		ld3:                      l3
		pp0:                      if has_producer_prov { rprov.p0 } else { u64(0) }
		pp1:                      if has_producer_prov { rprov.p1 } else { u64(0) }
		pp2:                      if has_producer_prov { rprov.p2 } else { u64(0) }
		pp3:                      if has_producer_prov { rprov.p3 } else { u64(0) }
		vp0:                      vp0
		vp1:                      vp1
		vp2:                      vp2
		vp3:                      vp3
		owned:                    true
	}
}

fn write_u64_builder(b_in &strings.Builder, v u64) {
	mut b := unsafe { b_in }
	mut tmp := []u8{len: 24, cap: 24}
	n := format_prefixed_u64_into(mut tmp, 0, 0, 0, 0, v)
	for i := 0; i < n; i++ {
		b.write_u8(tmp[i])
	}
	unsafe { tmp.free() }
}

fn write_f64_builder(b_in &strings.Builder, v f64) {
	mut b := unsafe { b_in }
	safe := if math.is_finite(v) { v } else { 0.0 }
	s := strconv.f64_to_str_l(safe)
	b.write_string(s)
	unsafe { s.free() }
}

fn write_json_escaped(b_in &strings.Builder, s string) {
	mut b := unsafe { b_in }
	for i := 0; i < s.len; i++ {
		c := s[i]
		match c {
			`"` { b.write_string('\\"') }
			`\\` { b.write_string('\\\\') }
			`\n` { b.write_string('\\n') }
			`\r` { b.write_string('\\r') }
			`\t` { b.write_string('\\t') }
			else { b.write_u8(c) }
		}
	}
}

// format_manifest_json serializes m into canonical radoxv.run.v1 JSON without leaks.
// Caller owns the returned string and must free it under -gc none.
pub fn format_manifest_json(m &RunManifest) string {
	mut b := &strings.Builder{}
	unsafe {
		*b = strings.new_builder(1024)
	}
	dig_hex := m.logical_digest_hex()
	vp_hex := m.verifier_profile_digest_hex()
	pp_hex := if m.producer_recorded { m.producer_profile_digest_hex() } else { '' }
	b.write_string('{\n')
	b.write_string('  "schema": "')
	write_json_escaped(b, m.schema)
	b.write_string('",\n  "version": "')
	write_json_escaped(b, m.version)
	b.write_string('",\n  "v_version": "')
	write_json_escaped(b, m.v_version)
	b.write_string('",\n  "workflow_commit": "')
	write_json_escaped(b, m.workflow_commit)
	b.write_string('",\n  "deps_digest": "')
	write_json_escaped(b, m.deps_digest)
	b.write_string('",\n  "bom_commit": "')
	write_json_escaped(b, m.bom_commit)
	b.write_string('",\n  "run_meta_present": ')
	b.write_string(if m.run_meta_present { 'true' } else { 'false' })
	b.write_string(',\n  "provenance": {\n    "producer_recorded": ')
	b.write_string(if m.producer_recorded { 'true' } else { 'false' })
	b.write_string(',\n    "producer_version": ')
	if m.producer_recorded {
		b.write_u8(`"`)
		write_json_escaped(b, m.producer_version)
		b.write_u8(`"`)
	} else {
		b.write_string('null')
	}
	b.write_string(',\n    "producer_workflow_commit": ')
	if m.producer_recorded {
		b.write_u8(`"`)
		write_json_escaped(b, m.producer_workflow_commit)
		b.write_u8(`"`)
	} else {
		b.write_string('null')
	}
	b.write_string(',\n    "producer_deps_digest": ')
	if m.producer_recorded {
		b.write_u8(`"`)
		write_json_escaped(b, m.producer_deps_digest)
		b.write_u8(`"`)
	} else {
		b.write_string('null')
	}
	b.write_string(',\n    "producer_profile_sha256": ')
	if m.producer_recorded {
		b.write_u8(`"`)
		b.write_string(pp_hex)
		b.write_u8(`"`)
	} else {
		b.write_string('null')
	}
	b.write_string(',\n    "verifier_profile_sha256": "')
	b.write_string(vp_hex)
	b.write_string('",\n    "profile_matched": ')
	b.write_string(if m.profile_matched { 'true' } else { 'false' })
	b.write_string(',\n    "build_matched": ')
	b.write_string(if m.build_matched { 'true' } else { 'false' })
	b.write_string('\n  },\n  "profile": {\n    "name": "')
	write_json_escaped(b, m.profile_name)
	b.write_string('",\n    "streams": ')
	write_u64_builder(b, u64(m.streams))
	b.write_string(',\n    "payload_bytes": ')
	write_u64_builder(b, u64(m.payload_bytes))
	b.write_string(',\n    "late_policy": "')
	write_json_escaped(b, m.late_policy)
	b.write_string('"\n  },\n  "seed": ')
	write_u64_builder(b, m.seed)
	b.write_string(',\n  "counts": {\n    "rejected_pre_commit": ')
	write_u64_builder(b, m.rejected_pre_commit)
	b.write_string(',\n    "pending": ')
	write_u64_builder(b, m.pending)
	b.write_string(',\n    "confirmed": ')
	write_u64_builder(b, m.confirmed)
	b.write_string(',\n    "applied": ')
	write_u64_builder(b, m.applied)
	b.write_string(',\n    "reconciling": ')
	write_u64_builder(b, m.reconciling)
	b.write_string(',\n    "late_events": ')
	write_u64_builder(b, m.late_events)
	b.write_string(',\n    "windows_emitted": ')
	write_u64_builder(b, m.windows_emitted)
	b.write_string('\n  },\n  "latency_us": {\n    "p50": ')
	write_f64_builder(b, m.p50_us)
	b.write_string(',\n    "p95": ')
	write_f64_builder(b, m.p95_us)
	b.write_string(',\n    "p99": ')
	write_f64_builder(b, m.p99_us)
	b.write_string(',\n    "sample_count": ')
	write_u64_builder(b, m.sample_count)
	b.write_string(',\n    "scope": "')
	write_json_escaped(b, m.latency_scope)
	b.write_string('"\n  },\n  "peak_bytes": ')
	write_u64_builder(b, m.peak_bytes)
	b.write_string(',\n  "peak_pending_bytes": ')
	write_u64_builder(b, m.peak_pending_bytes)
	b.write_string(',\n  "energy_source": ')
	if m.has_energy_source && m.energy_source != '' {
		b.write_u8(`"`)
		write_json_escaped(b, m.energy_source)
		b.write_u8(`"`)
	} else {
		b.write_string('null')
	}
	b.write_string(',\n  "oracle_matched": ')
	b.write_string(if m.oracle_matched { 'true' } else { 'false' })
	b.write_string(',\n  "digest_matched": ')
	b.write_string(if m.digest_matched { 'true' } else { 'false' })
	b.write_string(',\n  "logical_digest": "')
	b.write_string(dig_hex)
	b.write_string('"\n}')
	out := b.str()
	unsafe {
		dig_hex.free()
		vp_hex.free()
		if pp_hex.len > 0 {
			pp_hex.free()
		}
		b.free()
		free(b)
	}
	return out
}
