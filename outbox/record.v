// Module outbox provides transactional outbox staging, idempotent inbox receipt
// tracking, single-active-attempt stream claiming, attempt-correlated confirmation,
// epoch-based crash recovery, and post-fence durability barrier reconciliation.
module outbox

import base.errors
import kernels.bytes as kbytes
import storage

// Local stable error codes for module edge_demo.outbox (260101..260199).
pub const err_invalid_config = 260101
pub const err_invalid_event = 260102
pub const err_event_conflict = 260103
pub const err_quota_exceeded = 260104
pub const err_key_too_large = 260105
pub const err_payload_too_large = 260106
pub const err_not_found = 260107
pub const err_stream_inflight = 260108
pub const err_stale_attempt = 260109
pub const err_digest_mismatch = 260110
pub const err_overflow = 260111
pub const err_corrupt_record = 260112
pub const err_storage_conflict = 260113
pub const err_storage_fenced = 260114
pub const err_storage_disk_full = 260115
pub const err_storage_io = 260116
pub const err_uninitialized = 260117
pub const err_wal_budget_exceeded = 260118
pub const err_version_limit = 260119

// Key namespace tags (strictly disjoint 1-byte prefixes for unambiguous range scans).
const key_tag_event = u8(0x01)
const key_tag_identity = u8(0x02)
const key_tag_quota = u8(0x03)
const key_tag_receipt = u8(0x04)
const key_tag_epoch = u8(0x05)
const key_tag_inbox_quota = u8(0x06)
const key_tag_barrier = u8(0x07)
const key_tag_stream_meta = u8(0x08)

const default_namespace = 'default'

// Internal state codes stored inside EventRecord.
const ev_state_pending = u8(1)
const ev_state_inflight = u8(2)
const ev_state_confirmed = u8(3)

// Minimum WAL record overhead for a single stage transaction beyond key+payload bytes.
pub const stage_wal_overhead_bytes = u64(228)

// Limits bounds keys, payloads, outbox pending quotas, and inbox receipt capacity.
// Zero values fail closed via validate().
pub struct Limits {
pub:
	max_key_bytes     int
	max_payload_bytes int
	max_pending       u64
	max_pending_bytes u64
	max_receipts      u64
}

// validate verifies that all Limits fields are strictly positive and consistent.
pub fn (l Limits) validate() ! {
	if l.max_key_bytes < 16 || l.max_payload_bytes <= 0 || l.max_pending == 0
		|| l.max_pending_bytes == 0 || l.max_receipts == 0 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'outbox limits must be strictly positive (max_key_bytes >= 16)')
	}
}

// EventView is a non-owning view of one logical domain event.
pub struct EventView {
pub:
	source  string
	id      string
	stream  string
	seq     u64
	payload []u8
}

// validate verifies non-empty identity/stream fields and payload length against limits.
pub fn (e EventView) validate(limits Limits) ! {
	limits.validate()!
	if e.source.len == 0 || e.id.len == 0 || e.stream.len == 0 {
		return errors.new_literal(err_invalid_event, .invalid_input, 'event source, id, and stream must be non-empty')
	}
	if e.payload.len > limits.max_payload_bytes {
		return errors.new_literal(err_payload_too_large, .limit_exceeded, 'event payload exceeds max_payload_bytes')
	}
}

// StageResult distinguishes a newly recorded event/receipt from an idempotent duplicate.
pub enum StageResult {
	unset
	inserted
	duplicate
}

// EventState reflects the persisted lifecycle state of a staged outbox event.
pub enum EventState {
	unset
	pending
	inflight
	confirmed
}

// Attempt uniquely identifies one delivery attempt of a stream event across epochs.
pub struct Attempt {
pub:
	epoch u64
	seq   u64
	no    u32
}

// is_valid reports whether a holds a positive epoch and positive attempt number.
pub fn (a Attempt) is_valid() bool {
	return a.epoch > 0 && a.no > 0
}

// QuotaSnapshot reports committed outbox quota counters.
pub struct QuotaSnapshot {
pub:
	pending_count   u64
	pending_bytes   u64
	confirmed_count u64
}

// ReceiptLookup reports whether an inbox receipt exists along with its SHA-256 digest.
pub struct ReceiptLookup {
pub:
	found bool
	seq   u64
mut:
	d0 u64
	d1 u64
	d2 u64
	d3 u64
}

// digest unpacks the 32-byte SHA-256 digest recorded in the receipt.
pub fn (r ReceiptLookup) digest() [32]u8 {
	return unpack_digest_words(r.d0, r.d1, r.d2, r.d3)
}

// ReconcileResult reports post-fence recovery verification and durability barrier state.
pub struct ReconcileResult {
pub:
	found           bool
	digest_matched  bool
	state           EventState
	barrier_commit  u64
	recovered_epoch u64
}

// Delivery owns an event's identity, stream, payload, attempt, and digest beyond
// GetResult.destroy() and Transaction.destroy().
// Stores digest as four u64 words (no embedded fixed array) for V 0.5.3 -gc none safety.
// Single owner; call destroy() idempotently under -gc none.
pub struct Delivery {
mut:
	source_owned string
	id_owned     string
	stream_owned string
	payload      []u8
	attempt_val  Attempt
	d0           u64
	d1           u64
	d2           u64
	d3           u64
	initialized  bool
}

// is_valid reports whether d holds a live owned Delivery.
pub fn (d &Delivery) is_valid() bool {
	return d.initialized && d.attempt_val.is_valid()
}

// event_view returns a non-owning EventView borrowing d's owned fields.
// Valid strictly until d.destroy().
pub fn (d Delivery) event_view() !EventView {
	if !d.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized delivery')
	}
	return EventView{
		source:  d.source_owned
		id:      d.id_owned
		stream:  d.stream_owned
		seq:     d.attempt_val.seq
		payload: d.payload
	}
}

// attempt returns the validated Attempt token associated with d.
pub fn (d Delivery) attempt() !Attempt {
	if !d.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized delivery')
	}
	return d.attempt_val
}

// digest returns the canonical 32-byte SHA-256 digest of d's event.
pub fn (d Delivery) digest() [32]u8 {
	return unpack_digest_words(d.d0, d.d1, d.d2, d.d3)
}

// destroy frees d's owned strings and payload bytes idempotently under -gc none.
pub fn (mut d Delivery) destroy() {
	if !d.initialized {
		return
	}
	d.initialized = false
	if d.source_owned.len > 0 {
		unsafe { d.source_owned.free() }
	}
	if d.id_owned.len > 0 {
		unsafe { d.id_owned.free() }
	}
	if d.stream_owned.len > 0 {
		unsafe { d.stream_owned.free() }
	}
	if d.payload.cap > 0 {
		unsafe { d.payload.free() }
	}
	d = Delivery{}
}

// Internal decoded structures.
struct EventRecord {
mut:
	state         u8
	attempt_epoch u64
	attempt_no    u32
	seq           u64
	d0            u64
	d1            u64
	d2            u64
	d3            u64
	source        string
	id            string
	stream        string
	payload       []u8
	initialized   bool
}

fn (mut r EventRecord) destroy() {
	if !r.initialized {
		return
	}
	r.initialized = false
	if r.source.len > 0 {
		unsafe { r.source.free() }
	}
	if r.id.len > 0 {
		unsafe { r.id.free() }
	}
	if r.stream.len > 0 {
		unsafe { r.stream.free() }
	}
	if r.payload.cap > 0 {
		unsafe { r.payload.free() }
	}
	r = EventRecord{}
}

struct IdentityRecord {
mut:
	stream      string
	seq         u64
	d0          u64
	d1          u64
	d2          u64
	d3          u64
	initialized bool
}

fn (mut r IdentityRecord) destroy() {
	if !r.initialized {
		return
	}
	r.initialized = false
	if r.stream.len > 0 {
		unsafe { r.stream.free() }
	}
	r = IdentityRecord{}
}

struct ReceiptRecord {
mut:
	seq         u64
	d0          u64
	d1          u64
	d2          u64
	d3          u64
	stream      string
	initialized bool
}

fn (mut r ReceiptRecord) destroy() {
	if !r.initialized {
		return
	}
	r.initialized = false
	if r.stream.len > 0 {
		unsafe { r.stream.free() }
	}
	r = ReceiptRecord{}
}

struct StreamMetaRecord {
mut:
	has_inflight    bool
	inflight_seq    u64
	min_pending_seq u64
}

// Big-endian integer helpers.
fn put_u32_be(mut dst []u8, off int, v u32) {
	dst[off] = u8((v >> 24) & 0xff)
	dst[off + 1] = u8((v >> 16) & 0xff)
	dst[off + 2] = u8((v >> 8) & 0xff)
	dst[off + 3] = u8(v & 0xff)
}

fn get_u32_be(src []u8, off int) u32 {
	return (u32(src[off]) << 24) | (u32(src[off + 1]) << 16) | (u32(src[off + 2]) << 8) | u32(src[off + 3])
}

fn put_u64_be(mut dst []u8, off int, v u64) {
	dst[off] = u8((v >> 56) & 0xff)
	dst[off + 1] = u8((v >> 48) & 0xff)
	dst[off + 2] = u8((v >> 40) & 0xff)
	dst[off + 3] = u8((v >> 32) & 0xff)
	dst[off + 4] = u8((v >> 24) & 0xff)
	dst[off + 5] = u8((v >> 16) & 0xff)
	dst[off + 6] = u8((v >> 8) & 0xff)
	dst[off + 7] = u8(v & 0xff)
}

fn get_u64_be(src []u8, off int) u64 {
	return (u64(src[off]) << 56) | (u64(src[off + 1]) << 48) | (u64(src[off + 2]) << 40) | (u64(src[off + 3]) << 32) | (u64(src[off + 4]) << 24) | (u64(src[off + 5]) << 16) | (u64(src[off + 6]) << 8) | u64(src[off + 7])
}

fn pack_digest_words(d [32]u8) (u64, u64, u64, u64) {
	w0 := (u64(d[0]) << 56) | (u64(d[1]) << 48) | (u64(d[2]) << 40) | (u64(d[3]) << 32) | (u64(d[4]) << 24) | (u64(d[5]) << 16) | (u64(d[6]) << 8) | u64(d[7])
	w1 := (u64(d[8]) << 56) | (u64(d[9]) << 48) | (u64(d[10]) << 40) | (u64(d[11]) << 32) | (u64(d[12]) << 24) | (u64(d[13]) << 16) | (u64(d[14]) << 8) | u64(d[15])
	w2 := (u64(d[16]) << 56) | (u64(d[17]) << 48) | (u64(d[18]) << 40) | (u64(d[19]) << 32) | (u64(d[20]) << 24) | (u64(d[21]) << 16) | (u64(d[22]) << 8) | u64(d[23])
	w3 := (u64(d[24]) << 56) | (u64(d[25]) << 48) | (u64(d[26]) << 40) | (u64(d[27]) << 32) | (u64(d[28]) << 24) | (u64(d[29]) << 16) | (u64(d[30]) << 8) | u64(d[31])
	return w0, w1, w2, w3
}

fn pack_digest_slice_words(src []u8, off int) (u64, u64, u64, u64) {
	return get_u64_be(src, off), get_u64_be(src, off + 8), get_u64_be(src, off + 16), get_u64_be(src,
		off + 24)
}

fn put_word_into_fixed(mut out [32]u8, base int, w u64) {
	out[base] = u8((w >> 56) & 0xff)
	out[base + 1] = u8((w >> 48) & 0xff)
	out[base + 2] = u8((w >> 40) & 0xff)
	out[base + 3] = u8((w >> 32) & 0xff)
	out[base + 4] = u8((w >> 24) & 0xff)
	out[base + 5] = u8((w >> 16) & 0xff)
	out[base + 6] = u8((w >> 8) & 0xff)
	out[base + 7] = u8(w & 0xff)
}

fn unpack_digest_words(w0 u64, w1 u64, w2 u64, w3 u64) [32]u8 {
	mut out := [32]u8{}
	put_word_into_fixed(mut out, 0, w0)
	put_word_into_fixed(mut out, 8, w1)
	put_word_into_fixed(mut out, 16, w2)
	put_word_into_fixed(mut out, 24, w3)
	return out
}

fn write_digest_words(mut dst []u8, off int, w0 u64, w1 u64, w2 u64, w3 u64) {
	put_u64_be(mut dst, off, w0)
	put_u64_be(mut dst, off + 8, w1)
	put_u64_be(mut dst, off + 16, w2)
	put_u64_be(mut dst, off + 24, w3)
}

fn digest_words_equal(a0 u64, a1 u64, a2 u64, a3 u64, b0 u64, b1 u64, b2 u64, b3 u64) bool {
	diff := (a0 ^ b0) | (a1 ^ b1) | (a2 ^ b2) | (a3 ^ b3)
	return diff == 0
}

fn clone_bytes(src []u8) []u8 {
	if src.len == 0 {
		return []u8{}
	}
	mut out := []u8{len: src.len, cap: src.len}
	for i := 0; i < src.len; i++ {
		out[i] = src[i]
	}
	return out
}

fn clone_str_owned(s string) string {
	if s == '' {
		return ''
	}
	return s.clone()
}

fn decode_str_from(src []u8, off int, n int) string {
	if n == 0 {
		return ''
	}
	mut b := []u8{len: n, cap: n}
	for i := 0; i < n; i++ {
		b[i] = src[off + i]
	}
	s := b.bytestr()
	unsafe { b.free() }
	return s
}

fn checked_add_u64(a u64, b u64) !u64 {
	if a > max_u64 - b {
		return errors.new_literal(err_overflow, .limit_exceeded, 'u64 addition overflow')
	}
	return a + b
}

fn map_storage_err(err IError) IError {
	c := errors.code_of(err)
	errors.destroy_error(err)
	return match c {
		storage.err_conflict {
			errors.new_literal(err_storage_conflict, .conflict, 'storage write-write conflict')
		}
		storage.err_fenced {
			errors.new_literal(err_storage_fenced, .unavailable, 'storage is fenced pending recovery')
		}
		storage.err_disk_full {
			errors.new_literal(err_storage_disk_full, .limit_exceeded, 'storage disk or WAL record limit exceeded')
		}
		storage.err_limit_exceeded {
			errors.new_literal(err_key_too_large, .limit_exceeded, 'storage key or value limit exceeded')
		}
		else {
			errors.new_literal(err_storage_io, .unavailable, 'storage operation failed')
		}
	}
}

// compute_event_digest computes the canonical SHA-256 digest over version tag and
// length-prefixed (source, id, stream, seq, payload) using kernels.bytes.sha256.
pub fn compute_event_digest(e EventView) ![32]u8 {
	if e.source.len == 0 || e.id.len == 0 || e.stream.len == 0 {
		return errors.new_literal(err_invalid_event, .invalid_input, 'event source, id, and stream must be non-empty')
	}
	mut total := u64(4 + 4 + 4 + 4 + 8 + 4)
	total = checked_add_u64(total, u64(e.source.len))!
	total = checked_add_u64(total, u64(e.id.len))!
	total = checked_add_u64(total, u64(e.stream.len))!
	total = checked_add_u64(total, u64(e.payload.len))!
	if total > u64(max_i32) {
		return errors.new_literal(err_overflow, .limit_exceeded, 'event digest input exceeds max_i32')
	}
	mut buf := []u8{len: int(total), cap: int(total)}
	buf[0] = `E`
	buf[1] = `D`
	buf[2] = `G`
	buf[3] = `1`
	mut pos := 4
	put_u32_be(mut buf, pos, u32(e.source.len))
	pos += 4
	for i := 0; i < e.source.len; i++ {
		buf[pos + i] = e.source[i]
	}
	pos += e.source.len
	put_u32_be(mut buf, pos, u32(e.id.len))
	pos += 4
	for i := 0; i < e.id.len; i++ {
		buf[pos + i] = e.id[i]
	}
	pos += e.id.len
	put_u32_be(mut buf, pos, u32(e.stream.len))
	pos += 4
	for i := 0; i < e.stream.len; i++ {
		buf[pos + i] = e.stream[i]
	}
	pos += e.stream.len
	put_u64_be(mut buf, pos, e.seq)
	pos += 8
	put_u32_be(mut buf, pos, u32(e.payload.len))
	pos += 4
	for i := 0; i < e.payload.len; i++ {
		buf[pos + i] = e.payload[i]
	}
	d := kbytes.sha256(buf)
	unsafe { buf.free() }
	return d
}

// encode_event_key builds an unambiguous length-prefixed big-endian event key.
pub fn encode_event_key(stream string, seq u64, max_key_bytes int) ![]u8 {
	if stream == '' {
		return errors.new_literal(err_invalid_event, .invalid_input, 'stream must be non-empty')
	}
	if max_key_bytes <= 0 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'max_key_bytes must be positive')
	}
	need := u64(1 + 4 + 8) + u64(stream.len)
	if need > u64(max_key_bytes) {
		return errors.new_literal(err_key_too_large, .limit_exceeded, 'event composite key exceeds max_key_bytes')
	}
	mut key := []u8{len: int(need), cap: int(need)}
	key[0] = key_tag_event
	put_u32_be(mut key, 1, u32(stream.len))
	for i := 0; i < stream.len; i++ {
		key[5 + i] = stream[i]
	}
	put_u64_be(mut key, 5 + stream.len, seq)
	return key
}

// encode_identity_key builds an unambiguous length-prefixed big-endian outbox identity key.
pub fn encode_identity_key(source string, id string, max_key_bytes int) ![]u8 {
	return encode_pair_key(key_tag_identity, source, id, max_key_bytes)
}

// encode_receipt_key builds an unambiguous length-prefixed big-endian inbox receipt key.
pub fn encode_receipt_key(source string, id string, max_key_bytes int) ![]u8 {
	return encode_pair_key(key_tag_receipt, source, id, max_key_bytes)
}

fn encode_pair_key(tag u8, a string, b string, max_key_bytes int) ![]u8 {
	if a == '' || b == '' {
		return errors.new_literal(err_invalid_event, .invalid_input, 'composite key segments must be non-empty')
	}
	if max_key_bytes <= 0 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'max_key_bytes must be positive')
	}
	need := u64(1 + 4 + 4) + u64(a.len) + u64(b.len)
	if need > u64(max_key_bytes) {
		return errors.new_literal(err_key_too_large, .limit_exceeded, 'composite key exceeds max_key_bytes')
	}
	mut key := []u8{len: int(need), cap: int(need)}
	key[0] = tag
	put_u32_be(mut key, 1, u32(a.len))
	for i := 0; i < a.len; i++ {
		key[5 + i] = a[i]
	}
	off := 5 + a.len
	put_u32_be(mut key, off, u32(b.len))
	for i := 0; i < b.len; i++ {
		key[off + 4 + i] = b[i]
	}
	return key
}

fn encode_ns_key(tag u8, ns string, max_key_bytes int) ![]u8 {
	if max_key_bytes < 0 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'max_key_bytes must not be negative')
	}
	need := u64(1 + 4) + u64(ns.len)
	if max_key_bytes > 0 && need > u64(max_key_bytes) {
		return errors.new_literal(err_key_too_large, .limit_exceeded, 'namespace key exceeds max_key_bytes')
	}
	mut key := []u8{len: int(need), cap: int(need)}
	key[0] = tag
	put_u32_be(mut key, 1, u32(ns.len))
	for i := 0; i < ns.len; i++ {
		key[5 + i] = ns[i]
	}
	return key
}

fn encode_stream_meta_key(stream string, max_key_bytes int) ![]u8 {
	return encode_ns_key(key_tag_stream_meta, stream, max_key_bytes)
}

// estimate_stage_wal_bytes returns the exact worst-case WAL KVTX payload byte count
// required to commit a stage() transaction for e (event + identity + quota + stream_meta).
pub fn estimate_stage_wal_bytes(e EventView) !u64 {
	if e.source.len == 0 || e.id.len == 0 || e.stream.len == 0 {
		return errors.new_literal(err_invalid_event, .invalid_input, 'event source, id, and stream must be non-empty')
	}
	k_event := u64(13) + u64(e.stream.len)
	v_event := u64(73) + u64(e.source.len) + u64(e.id.len) + u64(e.stream.len) + u64(e.payload.len)
	k_ident := u64(9) + u64(e.source.len) + u64(e.id.len)
	v_ident := u64(48) + u64(e.stream.len)
	k_quota := u64(5 + default_namespace.len)
	v_quota := u64(28)
	k_smeta := u64(5) + u64(e.stream.len)
	v_smeta := u64(21)
	// KVTX header (16B) + 4 ops * 9B op header + keys + values.
	mut total := u64(16 + 4 * 9)
	total = checked_add_u64(total, k_event)!
	total = checked_add_u64(total, v_event)!
	total = checked_add_u64(total, k_ident)!
	total = checked_add_u64(total, v_ident)!
	total = checked_add_u64(total, k_quota)!
	total = checked_add_u64(total, v_quota)!
	total = checked_add_u64(total, k_smeta)!
	total = checked_add_u64(total, v_smeta)!
	return total
}

// check_wal_record_budget verifies that max_wal_record_bytes can accommodate both
// the exact stage() WAL KVTX record and the K + 228 baseline budget.
pub fn check_wal_record_budget(e EventView, max_wal_record_bytes u64) !u64 {
	exact := estimate_stage_wal_bytes(e)!
	k_plus := checked_add_u64(u64(e.payload.len) + u64(e.source.len) + u64(e.id.len) +
		u64(e.stream.len), stage_wal_overhead_bytes)!
	needed := if exact > k_plus { exact } else { k_plus }
	if max_wal_record_bytes < needed {
		return errors.new_literal(err_wal_budget_exceeded, .limit_exceeded, 'stage transaction exceeds max_wal_record_bytes')
	}
	return needed
}

// Binary record codecs.
fn encode_event_record(rec &EventRecord) ![]u8 {
	total := u64(73) + u64(rec.source.len) + u64(rec.id.len) + u64(rec.stream.len) +
		u64(rec.payload.len)
	if total > u64(max_i32) {
		return errors.new_literal(err_overflow, .limit_exceeded, 'event record exceeds max_i32')
	}
	mut buf := []u8{len: int(total), cap: int(total)}
	buf[0] = `E`
	buf[1] = `V`
	buf[2] = `R`
	buf[3] = `1`
	buf[4] = rec.state
	put_u64_be(mut buf, 5, rec.attempt_epoch)
	put_u32_be(mut buf, 13, rec.attempt_no)
	put_u64_be(mut buf, 17, rec.seq)
	write_digest_words(mut buf, 25, rec.d0, rec.d1, rec.d2, rec.d3)
	mut pos := 57
	put_u32_be(mut buf, pos, u32(rec.source.len))
	pos += 4
	for i := 0; i < rec.source.len; i++ {
		buf[pos + i] = rec.source[i]
	}
	pos += rec.source.len
	put_u32_be(mut buf, pos, u32(rec.id.len))
	pos += 4
	for i := 0; i < rec.id.len; i++ {
		buf[pos + i] = rec.id[i]
	}
	pos += rec.id.len
	put_u32_be(mut buf, pos, u32(rec.stream.len))
	pos += 4
	for i := 0; i < rec.stream.len; i++ {
		buf[pos + i] = rec.stream[i]
	}
	pos += rec.stream.len
	put_u32_be(mut buf, pos, u32(rec.payload.len))
	pos += 4
	for i := 0; i < rec.payload.len; i++ {
		buf[pos + i] = rec.payload[i]
	}
	return buf
}

fn decode_event_record(raw []u8) !EventRecord {
	if raw.len < 73 || raw[0] != `E` || raw[1] != `V` || raw[2] != `R` || raw[3] != `1` {
		return errors.new_literal(err_corrupt_record, .corrupt, 'invalid event record header')
	}
	state := raw[4]
	if state != ev_state_pending && state != ev_state_inflight && state != ev_state_confirmed {
		return errors.new_literal(err_corrupt_record, .corrupt, 'invalid event record state')
	}
	a_epoch := get_u64_be(raw, 5)
	a_no := get_u32_be(raw, 13)
	seq := get_u64_be(raw, 17)
	d0, d1, d2, d3 := pack_digest_slice_words(raw, 25)
	mut pos := 57
	if raw.len - pos < 4 {
		return errors.new_literal(err_corrupt_record, .corrupt, 'truncated event source len')
	}
	src_len_u := get_u32_be(raw, pos)
	pos += 4
	if src_len_u == 0 || u64(raw.len - pos) < u64(src_len_u) || u64(raw.len - pos) - u64(src_len_u) < 4 {
		return errors.new_literal(err_corrupt_record, .corrupt, 'truncated event source')
	}
	src_len := int(src_len_u)
	src := decode_str_from(raw, pos, src_len)
	pos += src_len
	mut ok := false
	defer {
		if !ok && src.len > 0 {
			unsafe { src.free() }
		}
	}
	id_len_u := get_u32_be(raw, pos)
	pos += 4
	if id_len_u == 0 || u64(raw.len - pos) < u64(id_len_u) || u64(raw.len - pos) - u64(id_len_u) < 4 {
		return errors.new_literal(err_corrupt_record, .corrupt, 'truncated event id')
	}
	id_len := int(id_len_u)
	id := decode_str_from(raw, pos, id_len)
	pos += id_len
	defer {
		if !ok && id.len > 0 {
			unsafe { id.free() }
		}
	}
	st_len_u := get_u32_be(raw, pos)
	pos += 4
	if st_len_u == 0 || u64(raw.len - pos) < u64(st_len_u) || u64(raw.len - pos) - u64(st_len_u) < 4 {
		return errors.new_literal(err_corrupt_record, .corrupt, 'truncated event stream')
	}
	st_len := int(st_len_u)
	stream := decode_str_from(raw, pos, st_len)
	pos += st_len
	defer {
		if !ok && stream.len > 0 {
			unsafe { stream.free() }
		}
	}
	p_len_u := get_u32_be(raw, pos)
	pos += 4
	if u64(raw.len - pos) != u64(p_len_u) {
		return errors.new_literal(err_corrupt_record, .corrupt, 'truncated event payload')
	}
	p_len := int(p_len_u)
	mut payload := []u8{}
	if p_len > 0 {
		payload = []u8{len: p_len, cap: p_len}
		for i := 0; i < p_len; i++ {
			payload[i] = raw[pos + i]
		}
	}
	ok = true
	return EventRecord{
		state:         state
		attempt_epoch: a_epoch
		attempt_no:    a_no
		seq:           seq
		d0:            d0
		d1:            d1
		d2:            d2
		d3:            d3
		source:        src
		id:            id
		stream:        stream
		payload:       payload
		initialized:   true
	}
}

fn encode_identity_record(stream string, seq u64, d0 u64, d1 u64, d2 u64, d3 u64) []u8 {
	total := 48 + stream.len
	mut buf := []u8{len: total, cap: total}
	buf[0] = `I`
	buf[1] = `D`
	buf[2] = `R`
	buf[3] = `1`
	put_u32_be(mut buf, 4, u32(stream.len))
	for i := 0; i < stream.len; i++ {
		buf[8 + i] = stream[i]
	}
	off := 8 + stream.len
	put_u64_be(mut buf, off, seq)
	write_digest_words(mut buf, off + 8, d0, d1, d2, d3)
	return buf
}

fn decode_identity_record(raw []u8) !IdentityRecord {
	if raw.len < 48 || raw[0] != `I` || raw[1] != `D` || raw[2] != `R` || raw[3] != `1` {
		return errors.new_literal(err_corrupt_record, .corrupt, 'invalid identity record header')
	}
	st_len_u := get_u32_be(raw, 4)
	if st_len_u == 0 || u64(raw.len - 48) != u64(st_len_u) {
		return errors.new_literal(err_corrupt_record, .corrupt, 'invalid identity record length')
	}
	st_len := int(st_len_u)
	stream := decode_str_from(raw, 8, st_len)
	off := 8 + st_len
	seq := get_u64_be(raw, off)
	d0, d1, d2, d3 := pack_digest_slice_words(raw, off + 8)
	return IdentityRecord{
		stream:      stream
		seq:         seq
		d0:          d0
		d1:          d1
		d2:          d2
		d3:          d3
		initialized: true
	}
}

fn encode_quota_record(q QuotaSnapshot) []u8 {
	mut buf := []u8{len: 28, cap: 28}
	buf[0] = `Q`
	buf[1] = `T`
	buf[2] = `R`
	buf[3] = `1`
	put_u64_be(mut buf, 4, q.pending_count)
	put_u64_be(mut buf, 12, q.pending_bytes)
	put_u64_be(mut buf, 20, q.confirmed_count)
	return buf
}

fn decode_quota_record(raw []u8) !QuotaSnapshot {
	if raw.len != 28 || raw[0] != `Q` || raw[1] != `T` || raw[2] != `R` || raw[3] != `1` {
		return errors.new_literal(err_corrupt_record, .corrupt, 'invalid quota record')
	}
	return QuotaSnapshot{
		pending_count:   get_u64_be(raw, 4)
		pending_bytes:   get_u64_be(raw, 12)
		confirmed_count: get_u64_be(raw, 20)
	}
}

fn encode_receipt_record(seq u64, d0 u64, d1 u64, d2 u64, d3 u64, stream string) []u8 {
	total := 48 + stream.len
	mut buf := []u8{len: total, cap: total}
	buf[0] = `R`
	buf[1] = `C`
	buf[2] = `R`
	buf[3] = `1`
	put_u64_be(mut buf, 4, seq)
	write_digest_words(mut buf, 12, d0, d1, d2, d3)
	put_u32_be(mut buf, 44, u32(stream.len))
	for i := 0; i < stream.len; i++ {
		buf[48 + i] = stream[i]
	}
	return buf
}

fn decode_receipt_record(raw []u8) !ReceiptRecord {
	if raw.len < 48 || raw[0] != `R` || raw[1] != `C` || raw[2] != `R` || raw[3] != `1` {
		return errors.new_literal(err_corrupt_record, .corrupt, 'invalid receipt record header')
	}
	seq := get_u64_be(raw, 4)
	d0, d1, d2, d3 := pack_digest_slice_words(raw, 12)
	st_len_u := get_u32_be(raw, 44)
	if st_len_u == 0 || u64(raw.len - 48) != u64(st_len_u) {
		return errors.new_literal(err_corrupt_record, .corrupt, 'invalid receipt record length')
	}
	st_len := int(st_len_u)
	stream := decode_str_from(raw, 48, st_len)
	return ReceiptRecord{
		seq:         seq
		d0:          d0
		d1:          d1
		d2:          d2
		d3:          d3
		stream:      stream
		initialized: true
	}
}

fn encode_u64_record(magic0 u8, magic1 u8, magic2 u8, magic3 u8, val u64) []u8 {
	mut buf := []u8{len: 12, cap: 12}
	buf[0] = magic0
	buf[1] = magic1
	buf[2] = magic2
	buf[3] = magic3
	put_u64_be(mut buf, 4, val)
	return buf
}

fn decode_u64_record(raw []u8, magic0 u8, magic1 u8, magic2 u8, magic3 u8) !u64 {
	if raw.len != 12 || raw[0] != magic0 || raw[1] != magic1 || raw[2] != magic2 || raw[3] != magic3 {
		return errors.new_literal(err_corrupt_record, .corrupt, 'invalid scalar u64 record')
	}
	return get_u64_be(raw, 4)
}

fn encode_stream_meta_record(m StreamMetaRecord) []u8 {
	mut buf := []u8{len: 21, cap: 21}
	buf[0] = `S`
	buf[1] = `M`
	buf[2] = `R`
	buf[3] = `1`
	buf[4] = if m.has_inflight { u8(1) } else { u8(0) }
	put_u64_be(mut buf, 5, m.inflight_seq)
	put_u64_be(mut buf, 13, m.min_pending_seq)
	return buf
}

fn decode_stream_meta_record(raw []u8) !StreamMetaRecord {
	if raw.len != 21 || raw[0] != `S` || raw[1] != `M` || raw[2] != `R` || raw[3] != `1` {
		return errors.new_literal(err_corrupt_record, .corrupt, 'invalid stream meta record')
	}
	if raw[4] > 1 {
		return errors.new_literal(err_corrupt_record, .corrupt, 'invalid stream meta flag')
	}
	return StreamMetaRecord{
		has_inflight:    raw[4] == 1
		inflight_seq:    get_u64_be(raw, 5)
		min_pending_seq: get_u64_be(raw, 13)
	}
}

fn event_state_from_byte(b u8) EventState {
	return match b {
		ev_state_pending { EventState.pending }
		ev_state_inflight { EventState.inflight }
		ev_state_confirmed { EventState.confirmed }
		else { EventState.unset }
	}
}
