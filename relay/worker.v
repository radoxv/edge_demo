// Singleton outbox relay worker, canonical wire envelopes (EDEV/EDCF),
// attempt-correlated receiver inbox handling, and 6-cut fault injection support.
module relay

import base.context as bctx
import base.errors
import check.fault
import edge_demo.outbox
import storage
import storage.pages
import wire.mqtt

// Canonical topic prefixes for event deliveries and attempt-correlated confirmations.
pub const event_topic_prefix = 'edge/events/'
pub const ack_topic_prefix = 'edge/acks/'

// Canonical named fault-injection points for the 6 forced-stop cuts.
pub const fault_cut_1_before_producer_commit = 'cut.1.before_producer_commit'
pub const fault_cut_2_after_producer_before_claim = 'cut.2.after_producer_before_claim'
pub const fault_cut_3_after_claim_before_send = 'cut.3.after_claim_before_send'
pub const fault_cut_4_after_send_before_remote_commit = 'cut.4.after_send_before_remote_commit'
pub const fault_cut_5_after_remote_commit_before_ack = 'cut.5.after_remote_commit_before_ack'
pub const fault_cut_6_after_local_confirm = 'cut.6.after_local_confirm'

// ReceiverEffectFn applies the receiver's domain side effect atomically inside the
// same storage.Transaction as outbox.begin_effect.
pub type ReceiverEffectFn = fn (mut tx storage.Transaction, e outbox.EventView, user_data voidptr) !

// EventEnvelope carries a claimed outbox Delivery over MQTT 5.0.
// Stores digest as four u64 words for V 0.5.3 -gc none safety.
pub struct EventEnvelope {
pub mut:
	epoch       u64
	seq         u64
	attempt_no  u32
	source      string
	id          string
	stream      string
	payload     []u8
	initialized bool
mut:
	d0 u64
	d1 u64
	d2 u64
	d3 u64
}

// attempt returns the correlated outbox.Attempt carried in e.
pub fn (e EventEnvelope) attempt() outbox.Attempt {
	return outbox.Attempt{
		epoch: e.epoch
		seq:   e.seq
		no:    e.attempt_no
	}
}

// event_view returns a borrowed outbox.EventView of e's logical event.
pub fn (e EventEnvelope) event_view() outbox.EventView {
	return outbox.EventView{
		source:  e.source
		id:      e.id
		stream:  e.stream
		seq:     e.seq
		payload: e.payload
	}
}

// digest returns the 32-byte SHA-256 digest carried in e.
pub fn (e EventEnvelope) digest() [32]u8 {
	return unpack_words_32(e.d0, e.d1, e.d2, e.d3)
}

// destroy frees owned strings and payload bytes idempotently under -gc none.
pub fn (mut e EventEnvelope) destroy() {
	if !e.initialized {
		return
	}
	e.initialized = false
	if e.source.len > 0 {
		unsafe { e.source.free() }
	}
	if e.id.len > 0 {
		unsafe { e.id.free() }
	}
	if e.stream.len > 0 {
		unsafe { e.stream.free() }
	}
	if e.payload.cap > 0 {
		unsafe { e.payload.free() }
	}
	e = EventEnvelope{}
}

// ConfirmEnvelope carries a receiver's attempt-correlated delivery receipt back to sender.
pub struct ConfirmEnvelope {
pub mut:
	epoch       u64
	seq         u64
	attempt_no  u32
	status      outbox.StageResult
	source      string
	id          string
	initialized bool
mut:
	d0 u64
	d1 u64
	d2 u64
	d3 u64
}

// attempt returns the correlated outbox.Attempt carried in c.
pub fn (c &ConfirmEnvelope) attempt() outbox.Attempt {
	return outbox.Attempt{
		epoch: c.epoch
		seq:   c.seq
		no:    c.attempt_no
	}
}

// digest_bytes returns a newly allocated 32-byte slice copy of c's SHA-256 digest.
// Caller must free the returned slice under -gc none.
pub fn (c &ConfirmEnvelope) digest_bytes() []u8 {
	mut out := []u8{len: 32, cap: 32}
	put_u64_be_w(mut out, 0, c.d0)
	put_u64_be_w(mut out, 8, c.d1)
	put_u64_be_w(mut out, 16, c.d2)
	put_u64_be_w(mut out, 24, c.d3)
	return out
}

// destroy frees owned strings idempotently under -gc none.
pub fn (mut c ConfirmEnvelope) destroy() {
	if !c.initialized {
		return
	}
	c.initialized = false
	if c.source.len > 0 {
		unsafe { c.source.free() }
	}
	if c.id.len > 0 {
		unsafe { c.id.free() }
	}
	c = ConfirmEnvelope{}
}

fn put_u64_be_w(mut dst []u8, off int, v u64) {
	dst[off] = u8((v >> 56) & 0xff)
	dst[off + 1] = u8((v >> 48) & 0xff)
	dst[off + 2] = u8((v >> 40) & 0xff)
	dst[off + 3] = u8((v >> 32) & 0xff)
	dst[off + 4] = u8((v >> 24) & 0xff)
	dst[off + 5] = u8((v >> 16) & 0xff)
	dst[off + 6] = u8((v >> 8) & 0xff)
	dst[off + 7] = u8(v & 0xff)
}

fn get_u32_be_w(src []u8, off int) u32 {
	return (u32(src[off]) << 24) | (u32(src[off + 1]) << 16) | (u32(src[off + 2]) << 8) | u32(src[off + 3])
}

fn get_u64_be_w(src []u8, off int) u64 {
	return (u64(src[off]) << 56) | (u64(src[off + 1]) << 48) | (u64(src[off + 2]) << 40) | (u64(src[off + 3]) << 32) | (u64(src[off + 4]) << 24) | (u64(src[off + 5]) << 16) | (u64(src[off + 6]) << 8) | u64(src[off + 7])
}

fn pack_fixed_32(d [32]u8) (u64, u64, u64, u64) {
	w0 := (u64(d[0]) << 56) | (u64(d[1]) << 48) | (u64(d[2]) << 40) | (u64(d[3]) << 32) | (u64(d[4]) << 24) | (u64(d[5]) << 16) | (u64(d[6]) << 8) | u64(d[7])
	w1 := (u64(d[8]) << 56) | (u64(d[9]) << 48) | (u64(d[10]) << 40) | (u64(d[11]) << 32) | (u64(d[12]) << 24) | (u64(d[13]) << 16) | (u64(d[14]) << 8) | u64(d[15])
	w2 := (u64(d[16]) << 56) | (u64(d[17]) << 48) | (u64(d[18]) << 40) | (u64(d[19]) << 32) | (u64(d[20]) << 24) | (u64(d[21]) << 16) | (u64(d[22]) << 8) | u64(d[23])
	w3 := (u64(d[24]) << 56) | (u64(d[25]) << 48) | (u64(d[26]) << 40) | (u64(d[27]) << 32) | (u64(d[28]) << 24) | (u64(d[29]) << 16) | (u64(d[30]) << 8) | u64(d[31])
	return w0, w1, w2, w3
}

fn put_word_fixed_32(mut out [32]u8, base int, w u64) {
	out[base] = u8((w >> 56) & 0xff)
	out[base + 1] = u8((w >> 48) & 0xff)
	out[base + 2] = u8((w >> 40) & 0xff)
	out[base + 3] = u8((w >> 32) & 0xff)
	out[base + 4] = u8((w >> 24) & 0xff)
	out[base + 5] = u8((w >> 16) & 0xff)
	out[base + 6] = u8((w >> 8) & 0xff)
	out[base + 7] = u8(w & 0xff)
}

fn unpack_words_32(w0 u64, w1 u64, w2 u64, w3 u64) [32]u8 {
	mut out := [32]u8{}
	put_word_fixed_32(mut out, 0, w0)
	put_word_fixed_32(mut out, 8, w1)
	put_word_fixed_32(mut out, 16, w2)
	put_word_fixed_32(mut out, 24, w3)
	return out
}

// encode_event_envelope serializes a claimed outbox.Delivery into canonical EDEV wire bytes.
pub fn encode_event_envelope(del &outbox.Delivery) ![]u8 {
	ev := del.event_view()!
	att := del.attempt()!
	dig := del.digest()
	d0, d1, d2, d3 := pack_fixed_32(dig)
	total := u64(72) + u64(ev.source.len) + u64(ev.id.len) + u64(ev.stream.len) +
		u64(ev.payload.len)
	if total > u64(max_i32) {
		return errors.new_literal(err_overflow, .limit_exceeded, 'event envelope size overflow')
	}
	mut buf := []u8{len: int(total), cap: int(total)}
	buf[0] = `E`
	buf[1] = `D`
	buf[2] = `E`
	buf[3] = `V`
	put_u64_be_w(mut buf, 4, att.epoch)
	put_u64_be_w(mut buf, 12, att.seq)
	put_u32_be(mut buf, 20, att.no)
	put_u64_be_w(mut buf, 24, d0)
	put_u64_be_w(mut buf, 32, d1)
	put_u64_be_w(mut buf, 40, d2)
	put_u64_be_w(mut buf, 48, d3)
	mut pos := 56
	put_u32_be(mut buf, pos, u32(ev.source.len))
	pos += 4
	for i := 0; i < ev.source.len; i++ {
		buf[pos + i] = ev.source[i]
	}
	pos += ev.source.len
	put_u32_be(mut buf, pos, u32(ev.id.len))
	pos += 4
	for i := 0; i < ev.id.len; i++ {
		buf[pos + i] = ev.id[i]
	}
	pos += ev.id.len
	put_u32_be(mut buf, pos, u32(ev.stream.len))
	pos += 4
	for i := 0; i < ev.stream.len; i++ {
		buf[pos + i] = ev.stream[i]
	}
	pos += ev.stream.len
	put_u32_be(mut buf, pos, u32(ev.payload.len))
	pos += 4
	for i := 0; i < ev.payload.len; i++ {
		buf[pos + i] = ev.payload[i]
	}
	return buf
}

// decode_event_envelope validates and decodes EDEV wire bytes and verifies its SHA-256 digest.
pub fn decode_event_envelope(raw []u8) !EventEnvelope {
	if raw.len < 72 || raw[0] != `E` || raw[1] != `D` || raw[2] != `E` || raw[3] != `V` {
		return errors.new_literal(err_invalid_envelope, .corrupt, 'invalid event envelope header')
	}
	epoch := get_u64_be_w(raw, 4)
	seq := get_u64_be_w(raw, 12)
	ano := get_u32_be_w(raw, 20)
	if epoch == 0 || ano == 0 {
		return errors.new_literal(err_invalid_envelope, .corrupt, 'event envelope has invalid attempt')
	}
	d0 := get_u64_be_w(raw, 24)
	d1 := get_u64_be_w(raw, 32)
	d2 := get_u64_be_w(raw, 40)
	d3 := get_u64_be_w(raw, 48)
	mut pos := 56
	slen_u := get_u32_be_w(raw, pos)
	pos += 4
	if slen_u == 0 || u64(raw.len - pos) < u64(slen_u) || u64(raw.len - pos) - u64(slen_u) < 4 {
		return errors.new_literal(err_invalid_envelope, .corrupt, 'truncated event envelope source')
	}
	slen := int(slen_u)
	src := decode_mqtt_str_owned(raw, pos, slen)
	pos += slen
	mut ok := false
	defer {
		if !ok && src.len > 0 {
			unsafe { src.free() }
		}
	}
	ilen_u := get_u32_be_w(raw, pos)
	pos += 4
	if ilen_u == 0 || u64(raw.len - pos) < u64(ilen_u) || u64(raw.len - pos) - u64(ilen_u) < 4 {
		return errors.new_literal(err_invalid_envelope, .corrupt, 'truncated event envelope id')
	}
	ilen := int(ilen_u)
	id := decode_mqtt_str_owned(raw, pos, ilen)
	pos += ilen
	defer {
		if !ok && id.len > 0 {
			unsafe { id.free() }
		}
	}
	stlen_u := get_u32_be_w(raw, pos)
	pos += 4
	if stlen_u == 0 || u64(raw.len - pos) < u64(stlen_u) || u64(raw.len - pos) - u64(stlen_u) < 4 {
		return errors.new_literal(err_invalid_envelope, .corrupt, 'truncated event envelope stream')
	}
	stlen := int(stlen_u)
	stream := decode_mqtt_str_owned(raw, pos, stlen)
	pos += stlen
	defer {
		if !ok && stream.len > 0 {
			unsafe { stream.free() }
		}
	}
	plen_u := get_u32_be_w(raw, pos)
	pos += 4
	if u64(raw.len - pos) != u64(plen_u) {
		return errors.new_literal(err_invalid_envelope, .corrupt, 'truncated event envelope payload')
	}
	plen := int(plen_u)
	mut pay := if plen > 0 { []u8{len: plen, cap: plen} } else { []u8{} }
	for i := 0; i < plen; i++ {
		pay[i] = raw[pos + i]
	}
	defer {
		if !ok && pay.cap > 0 {
			unsafe { pay.free() }
		}
	}
	computed := outbox.compute_event_digest(outbox.EventView{
		source:  src
		id:      id
		stream:  stream
		seq:     seq
		payload: pay
	}) or {
		errors.destroy_error(err)
		return errors.new_literal(err_invalid_envelope, .corrupt, 'failed to compute event envelope digest')
	}
	c0, c1, c2, c3 := pack_fixed_32(computed)
	if ((c0 ^ d0) | (c1 ^ d1) | (c2 ^ d2) | (c3 ^ d3)) != 0 {
		return errors.new_literal(err_invalid_envelope, .corrupt, 'event envelope SHA-256 digest mismatch')
	}
	ok = true
	return EventEnvelope{
		epoch:       epoch
		seq:         seq
		attempt_no:  ano
		source:      src
		id:          id
		stream:      stream
		payload:     pay
		initialized: true
		d0:          d0
		d1:          d1
		d2:          d2
		d3:          d3
	}
}

// encode_confirm_envelope serializes an attempt-correlated confirmation into EDCF wire bytes.
pub fn encode_confirm_envelope(a outbox.Attempt, status outbox.StageResult, source string, id string, dig [32]u8) ![]u8 {
	if !a.is_valid() || source == '' || id == '' || status == .unset {
		return errors.new_literal(err_invalid_envelope, .invalid_input, 'invalid confirm envelope fields')
	}
	d0, d1, d2, d3 := pack_fixed_32(dig)
	total := u64(65) + u64(source.len) + u64(id.len)
	if total > u64(max_i32) {
		return errors.new_literal(err_overflow, .limit_exceeded, 'confirm envelope size overflow')
	}
	mut buf := []u8{len: int(total), cap: int(total)}
	buf[0] = `E`
	buf[1] = `D`
	buf[2] = `C`
	buf[3] = `F`
	put_u64_be_w(mut buf, 4, a.epoch)
	put_u64_be_w(mut buf, 12, a.seq)
	put_u32_be(mut buf, 20, a.no)
	buf[24] = if status == .inserted { u8(1) } else { u8(2) }
	put_u64_be_w(mut buf, 25, d0)
	put_u64_be_w(mut buf, 33, d1)
	put_u64_be_w(mut buf, 41, d2)
	put_u64_be_w(mut buf, 49, d3)
	mut pos := 57
	put_u32_be(mut buf, pos, u32(source.len))
	pos += 4
	for i := 0; i < source.len; i++ {
		buf[pos + i] = source[i]
	}
	pos += source.len
	put_u32_be(mut buf, pos, u32(id.len))
	pos += 4
	for i := 0; i < id.len; i++ {
		buf[pos + i] = id[i]
	}
	return buf
}

// decode_confirm_envelope validates and decodes EDCF wire bytes.
pub fn decode_confirm_envelope(raw []u8) !ConfirmEnvelope {
	if raw.len < 65 || raw[0] != `E` || raw[1] != `D` || raw[2] != `C` || raw[3] != `F` {
		return errors.new_literal(err_invalid_envelope, .corrupt, 'invalid confirm envelope header')
	}
	epoch := get_u64_be_w(raw, 4)
	seq := get_u64_be_w(raw, 12)
	ano := get_u32_be_w(raw, 20)
	st_b := raw[24]
	if epoch == 0 || ano == 0 || (st_b != 1 && st_b != 2) {
		return errors.new_literal(err_invalid_envelope, .corrupt, 'invalid confirm envelope attempt or status')
	}
	d0 := get_u64_be_w(raw, 25)
	d1 := get_u64_be_w(raw, 33)
	d2 := get_u64_be_w(raw, 41)
	d3 := get_u64_be_w(raw, 49)
	mut pos := 57
	slen_u := get_u32_be_w(raw, pos)
	pos += 4
	if slen_u == 0 || u64(raw.len - pos) < u64(slen_u) || u64(raw.len - pos) - u64(slen_u) < 4 {
		return errors.new_literal(err_invalid_envelope, .corrupt, 'truncated confirm envelope source')
	}
	slen := int(slen_u)
	src := decode_mqtt_str_owned(raw, pos, slen)
	pos += slen
	mut ok := false
	defer {
		if !ok && src.len > 0 {
			unsafe { src.free() }
		}
	}
	ilen_u := get_u32_be_w(raw, pos)
	pos += 4
	if ilen_u == 0 || u64(raw.len - pos) != u64(ilen_u) {
		return errors.new_literal(err_invalid_envelope, .corrupt, 'truncated confirm envelope id')
	}
	ilen := int(ilen_u)
	id := decode_mqtt_str_owned(raw, pos, ilen)
	ok = true
	return ConfirmEnvelope{
		epoch:       epoch
		seq:         seq
		attempt_no:  ano
		status:      if st_b == 1 {
			outbox.StageResult.inserted
		} else {
			outbox.StageResult.duplicate
		}
		source:      src
		id:          id
		initialized: true
		d0:          d0
		d1:          d1
		d2:          d2
		d3:          d3
	}
}

// RelayConfig configures a singleton RelayWorker. Zero values fail closed.
pub struct RelayConfig {
pub:
	limits               outbox.Limits
	durability           pages.DurabilityMode
	recover_chunk_size   int
	max_wal_record_bytes u64
	vacuum_cadence       u64
	checkpoint_cadence   u64
	clock                bctx.MonotonicClockRef
}

// validate verifies RelayConfig bounds and policies fail-closed.
pub fn (c RelayConfig) validate() ! {
	c.limits.validate() or {
		errors.destroy_error(err)
		return errors.new_literal(err_invalid_config, .invalid_input, 'invalid outbox limits in relay config')
	}
	if c.durability == .unset || c.recover_chunk_size <= 0 || c.vacuum_cadence == 0
		|| c.checkpoint_cadence == 0 || !c.clock.is_valid() {
		return errors.new_literal(err_invalid_config, .invalid_input, 'invalid relay config')
	}
}

// StartupReport summarizes epoch increment and chunked stale-inflight recovery on startup.
pub struct StartupReport {
pub:
	epoch             u64
	recovered_records int
	started_mono_ns   u64
}

// ReceiverStepReport summarizes one receiver-side inbox commit and ack emission.
pub struct ReceiverStepReport {
pub:
	stage_result outbox.StageResult
	ack_sent     bool
	attempt      outbox.Attempt
}

// RelayWorker is the singleton store coordinator for one sender outbox namespace.
// Keeps monotonic startup timestamps strictly local to one startup and runs short
// transactions closed BEFORE any network I/O.
pub struct RelayWorker {
	cfg RelayConfig
mut:
	store            &storage.Store = unsafe { nil }
	epoch_val        u64
	started_mono_ns  u64
	ops_since_vacuum u64
	ops_since_ckpt   u64
	initialized      bool
}

// new_relay_worker binds a validated RelayWorker to an exclusively owned Store.
pub fn new_relay_worker(mut store storage.Store, cfg RelayConfig) !RelayWorker {
	cfg.validate()!
	return RelayWorker{
		cfg:         cfg
		store:       unsafe { &store }
		initialized: true
	}
}

// epoch returns the active persisted epoch (0 before start()).
pub fn (w &RelayWorker) epoch() u64 {
	return w.epoch_val
}

// started_at_ns returns the startup-local monotonic timestamp recorded by start().
pub fn (w &RelayWorker) started_at_ns() u64 {
	return w.started_mono_ns
}

fn (w &RelayWorker) tx_opts() storage.TxOptions {
	return storage.TxOptions{
		access:     .read_write
		isolation:  .snapshot_isolation
		durability: w.cfg.durability
	}
}

fn check_fault_point(fi &fault.FaultInjector, name string) ! {
	if fi == unsafe { nil } {
		return
	}
	mut inj := unsafe { fi }
	f, injected := inj.check(name) or {
		errors.destroy_error(err)
		return
	}
	if !injected {
		return
	}
	if f.is_error_kind() {
		return f.raise()
	}
	return errors.new_literal(err_fault_injected, .unavailable, 'injected relay cut fault')
}

fn map_outbox_err(err IError) IError {
	c := errors.code_of(err)
	if c == outbox.err_storage_fenced || c == storage.err_fenced {
		errors.destroy_error(err)
		return errors.new_literal(err_fenced, .unavailable, 'relay store is fenced pending recovery')
	}
	if c == outbox.err_overflow {
		errors.destroy_error(err)
		return errors.new_literal(err_overflow, .limit_exceeded, 'relay epoch or attempt overflow')
	}
	return err
}

// start increments the persisted epoch with checked u64 overflow and runs chunked
// outbox.recover() until all stale-epoch inflight records return to pending.
pub fn (mut w RelayWorker) start(ctx &bctx.Context) !StartupReport {
	if !w.initialized || w.store == unsafe { nil } {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized relay worker')
	}
	w.started_mono_ns = w.cfg.clock.now_ns()
	mut tx := w.store.begin(ctx, w.tx_opts()) or { return map_outbox_err(err) }
	ep := outbox.advance_epoch(mut tx) or {
		tx.destroy()
		return map_outbox_err(err)
	}
	_ = tx.commit() or {
		tx.destroy()
		return map_outbox_err(err)
	}
	tx.destroy()

	// Run byte-aware chunked recovery before publishing w.epoch_val (Adv-M1, Adv-M4).
	wal_cap := if w.cfg.max_wal_record_bytes > 512 {
		w.cfg.max_wal_record_bytes - 256
	} else {
		u64(0)
	}
	mut total_rec := 0
	for {
		mut rtx := w.store.begin(ctx, w.tx_opts()) or { return map_outbox_err(err) }
		n := outbox.recover_bounded(mut rtx, ep, w.cfg.recover_chunk_size, wal_cap) or {
			rtx.destroy()
			return map_outbox_err(err)
		}
		if n == 0 {
			rtx.rollback() or { errors.destroy_error(err) }
			rtx.destroy()
			break
		}
		_ = rtx.commit() or {
			rtx.destroy()
			return map_outbox_err(err)
		}
		rtx.destroy()
		total_rec += n
	}
	w.epoch_val = ep
	return StartupReport{
		epoch:             ep
		recovered_records: total_rec
		started_mono_ns:   w.started_mono_ns
	}
}

// claim_next runs a short claim transaction for stream and closes it BEFORE network I/O.
pub fn (mut w RelayWorker) claim_next(ctx &bctx.Context, stream string, fi &fault.FaultInjector) !outbox.Delivery {
	if !w.initialized || w.store == unsafe { nil } || w.epoch_val == 0 {
		return errors.new_literal(err_uninitialized, .invalid_input, 'relay worker not started')
	}
	check_fault_point(fi, fault_cut_2_after_producer_before_claim)!
	mut tx := w.store.begin(ctx, w.tx_opts()) or { return map_outbox_err(err) }
	mut del := outbox.claim(mut tx, stream, w.epoch_val, w.cfg.limits) or {
		tx.destroy()
		return map_outbox_err(err)
	}
	_ = tx.commit() or {
		del.destroy()
		tx.destroy()
		return map_outbox_err(err)
	}
	tx.destroy()
	return del
}

// publish_delivery encodes del into an EDEV envelope and publishes it over MQTT 5.0
// using wire.mqtt.Client.publish_checked (holding max_inflight until PUBACK).
pub fn publish_delivery(mut client mqtt.Client, mut ctx bctx.Context, del &outbox.Delivery, fi &fault.FaultInjector) !mqtt.PublishReceipt {
	check_fault_point(fi, fault_cut_3_after_claim_before_send)!
	ev := del.event_view()!
	wire_bytes := encode_event_envelope(del)!
	defer {
		if wire_bytes.cap > 0 {
			unsafe { wire_bytes.free() }
		}
	}
	topic := '${event_topic_prefix}${ev.stream}'
	resp := '${ack_topic_prefix}${ev.stream}'
	defer {
		unsafe {
			topic.free()
			resp.free()
		}
	}
	mut msg := &mqtt.Message{}
	unsafe {
		*msg = mqtt.new_message(topic, wire_bytes, .at_least_once_1, false, false, 0,
			resp) or {
			free(msg)
			return err
		}
	}
	defer {
		msg.destroy()
		unsafe { free(msg) }
	}
	props := &mqtt.PublishProperties{}
	defer {
		unsafe { free(props) }
	}
	return client.publish_checked(mut ctx, msg, props)
}

// process_receiver_message decodes an inbound MQTT event envelope, runs outbox.begin_effect
// + effect_fn atomically in ONE receiver transaction, and emits an attempt-correlated
// ConfirmEnvelope even on .duplicate redeliveries at full max_receipts (Adv-C3).
pub fn process_receiver_message(mut rx_store storage.Store, ctx &bctx.Context, rx_opts storage.TxOptions, rx_limits outbox.Limits, mut rx_client mqtt.Client, mut mqtt_ctx bctx.Context, msg &mqtt.Message, effect_fn ReceiverEffectFn, effect_data voidptr, fi &fault.FaultInjector) !ReceiverStepReport {
	mut env := decode_event_envelope(msg.payload)!
	defer {
		env.destroy()
	}
	check_fault_point(fi, fault_cut_4_after_send_before_remote_commit)!

	ev := env.event_view()
	mut tx := rx_store.begin(ctx, rx_opts) or { return map_outbox_err(err) }
	sr := outbox.begin_effect(mut tx, ev, rx_limits) or {
		tx.destroy()
		return map_outbox_err(err)
	}
	if sr == .inserted {
		if effect_fn != unsafe { nil } {
			effect_fn(mut tx, ev, effect_data) or {
				tx.destroy()
				return err
			}
		}
		_ = tx.commit() or {
			tx.destroy()
			return map_outbox_err(err)
		}
	} else {
		// Duplicate redelivery (including at full max_receipts): 0 domain writes, still ack!
		tx.rollback() or { errors.destroy_error(err) }
	}
	tx.destroy()

	check_fault_point(fi, fault_cut_5_after_remote_commit_before_ack)!

	att := env.attempt()
	ack_bytes := encode_confirm_envelope(att, sr, env.source, env.id, env.digest())!
	defer {
		if ack_bytes.cap > 0 {
			unsafe { ack_bytes.free() }
		}
	}
	mut alloc_topic := ''
	ack_topic := if msg.response_topic != '' {
		msg.response_topic
	} else {
		alloc_topic = '${ack_topic_prefix}${env.stream}'
		alloc_topic
	}
	defer {
		if alloc_topic != '' {
			unsafe { alloc_topic.free() }
		}
	}
	mut ack_msg := &mqtt.Message{}
	unsafe {
		*ack_msg = mqtt.new_message(ack_topic, ack_bytes, .at_least_once_1, false, false,
			0, '') or {
			free(ack_msg)
			return err
		}
	}
	defer {
		ack_msg.destroy()
		unsafe { free(ack_msg) }
	}
	props := &mqtt.PublishProperties{}
	defer {
		unsafe { free(props) }
	}
	_ = rx_client.publish_checked(mut mqtt_ctx, ack_msg, props)!
	return ReceiverStepReport{
		stage_result: sr
		ack_sent:     true
		attempt:      att
	}
}

// process_confirm_message decodes an inbound ConfirmEnvelope, executes a short outbox.confirm
// transaction, and runs explicit vacuum + checkpoint cadences on the sender store.
pub fn (mut w RelayWorker) process_confirm_message(ctx &bctx.Context, msg &mqtt.Message, fi &fault.FaultInjector) !outbox.Attempt {
	if !w.initialized || w.store == unsafe { nil } || w.epoch_val == 0 {
		return errors.new_literal(err_uninitialized, .invalid_input, 'relay worker not started')
	}
	mut cenv := decode_confirm_envelope(msg.payload)!
	defer {
		cenv.destroy()
	}
	dig := cenv.digest_bytes()
	defer {
		unsafe { dig.free() }
	}
	att := cenv.attempt()
	mut tx := w.store.begin(ctx, w.tx_opts()) or { return map_outbox_err(err) }
	outbox.confirm(mut tx, att, cenv.source, cenv.id, dig) or {
		tx.destroy()
		return map_outbox_err(err)
	}
	_ = tx.commit() or {
		tx.destroy()
		return map_outbox_err(err)
	}
	tx.destroy()

	w.ops_since_vacuum++
	if w.ops_since_vacuum >= w.cfg.vacuum_cadence {
		_ = outbox.vacuum_quota_if_due(mut w.store, ctx, w.ops_since_vacuum, w.cfg.vacuum_cadence) or {
			return map_outbox_err(err)
		}
		w.ops_since_vacuum = 0
	}
	w.ops_since_ckpt++
	if w.ops_since_ckpt >= w.cfg.checkpoint_cadence {
		_ = w.store.checkpoint(ctx) or { return map_outbox_err(err) }
		w.ops_since_ckpt = 0
	}
	check_fault_point(fi, fault_cut_6_after_local_confirm)!
	return att
}
