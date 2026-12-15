// Module peers implements CRDT peer anti-entropy planning, pinned-snapshot
// paginated export, durable out-of-order/duplicate-safe page staging, and
// single-atomic full causal merge (RM-13 / Adv-C1) over syncdata v0.2.0 and storage.
module peers

import base.context as bctx
import base.errors
import kernels.bytes as kbytes
import storage
import storage.pages
import syncdata
import syncdata.clock as sclock
import syncdata.merkle

// Local stable error codes for module edge_demo.peers (260301..260399).
pub const err_invalid_config = 260301
pub const err_uninitialized = 260302
pub const err_domain_mismatch = 260303
pub const err_schema_mismatch = 260304
pub const err_conflict_mode_mismatch = 260305
pub const err_membership_epoch_mismatch = 260306
pub const err_generation_mismatch = 260307
pub const err_digest_mismatch = 260308
pub const err_limit_exceeded = 260309
pub const err_page_invalid = 260310
pub const err_unsafe_gc_horizon = 260311
pub const err_storage_failed = 260312
pub const err_sync_failed = 260313
pub const err_corrupt_page = 260314

const stage_key_tag_meta = u8(0x20)
const stage_key_tag_page = u8(0x21)
const stage_key_tag_global = u8(0x22)

const stage_state_collecting = u8(1)
const stage_state_ready = u8(2)
const stage_state_applied = u8(3)

// Transfer selects the anti-entropy reconciliation strategy chosen by plan().
// Zero value .unset fails closed.
pub enum Transfer {
	unset
	delta
	merkle
	full_merge
}

// PeerSummary carries remote peer metadata, causal clock, optional GC horizon,
// and Merkle root digest for fail-closed anti-entropy planning.
pub struct PeerSummary {
pub:
	domain           string
	schema_version   u32
	conflict_mode    syncdata.ConflictMode
	membership_epoch u64
	vector_clock     &sclock.VectorClock = unsafe { nil }
	has_gc_horizon   bool
	gc_horizon       &sclock.VectorClock = unsafe { nil }
	merkle_root      merkle.MerkleDigest
}

// validate verifies that all PeerSummary metadata and clock pointers are valid.
pub fn (s PeerSummary) validate() ! {
	if s.domain.len == 0 || s.schema_version == 0 || s.conflict_mode == .unset
		|| s.membership_epoch == 0 || s.vector_clock == unsafe { nil }
		|| !s.vector_clock.is_initialized() || !s.merkle_root.is_valid() {
		return errors.new_literal(err_invalid_config, .invalid_input, 'invalid peer summary')
	}
	if s.has_gc_horizon && (s.gc_horizon == unsafe { nil } || !s.gc_horizon.is_initialized()) {
		return errors.new_literal(err_invalid_config, .invalid_input, 'invalid gc_horizon in peer summary')
	}
}

// summarize_replica constructs a PeerSummary borrowing r's clocks and computing r's Merkle root.
pub fn summarize_replica(r &syncdata.LocalReplica) !PeerSummary {
	if r == unsafe { nil } || !r.is_initialized() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized local replica')
	}
	mut tree := &merkle.MerkleTree{}
	unsafe {
		*tree = r.build_merkle_tree() or {
			free(tree)
			return map_sync_err(err)
		}
	}
	root := tree.root() or {
		tree.destroy()
		unsafe { free(tree) }
		return map_sync_err(err)
	}
	tree.destroy()
	unsafe { free(tree) }
	return PeerSummary{
		domain:           r.domain_tag()
		schema_version:   r.schema_version()
		conflict_mode:    r.conflict_mode()
		membership_epoch: r.membership_epoch()
		vector_clock:     r.version_vector()
		has_gc_horizon:   r.has_gc_horizon()
		gc_horizon:       r.gc_horizon()
		merkle_root:      root
	}
}

// PageLimits bounds exported and staged page record count and byte ceiling.
// Zero values fail closed.
pub struct PageLimits {
pub:
	max_records int
	max_bytes   u64
}

// validate verifies strictly positive PageLimits bounds.
pub fn (l PageLimits) validate() ! {
	if l.max_records <= 0 || l.max_bytes < 256 || l.max_bytes > u64(max_i32) {
		return errors.new_literal(err_invalid_config, .invalid_input, 'invalid page limits (max_bytes must be >= 256)')
	}
}

// PageView is a borrowed wire view of one exported snapshot page.
pub struct PageView {
pub:
	generation  u64
	cursor      u64
	total_pages u64
	digest      [32]u8
	body        []u8
}

// Receipt reports durable staging and optional full-snapshot atomic merge completion.
pub struct Receipt {
pub:
	generation u64
	cursor     u64
	committed  bool
	complete   bool
}

// OwnedPage holds one exported page's owned wire bytes and packed digest words.
struct OwnedPage {
mut:
	generation  u64
	cursor      u64
	total_pages u64
	d0          u64
	d1          u64
	d2          u64
	d3          u64
	body        []u8
}

fn (mut p OwnedPage) destroy() {
	if p.body.cap > 0 {
		unsafe { p.body.free() }
	}
	p.body = []u8{}
}

// ExportedPages owns a complete set of pages exported from one PinnedSnapshot.
// Single owner; call destroy() idempotently under -gc none.
pub struct ExportedPages {
mut:
	pages       []OwnedPage
	generation  u64
	initialized bool
}

// len returns the number of pages in e.
pub fn (e &ExportedPages) len() int {
	return if e.initialized { e.pages.len } else { 0 }
}

// generation returns the pinned source mutation generation of e.
pub fn (e &ExportedPages) generation() u64 {
	return if e.initialized { e.generation } else { 0 }
}

// view_at returns a zero-allocation borrowed PageView for page index i.
pub fn (e &ExportedPages) view_at(i int) !PageView {
	if !e.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized exported pages')
	}
	if i < 0 || i >= e.pages.len {
		return errors.new_literal(err_page_invalid, .invalid_input, 'exported page index out of range')
	}
	p := &e.pages[i]
	return PageView{
		generation:  p.generation
		cursor:      p.cursor
		total_pages: p.total_pages
		digest:      unpack_d32(p.d0, p.d1, p.d2, p.d3)
		body:        p.body
	}
}

// destroy frees every owned page buffer idempotently under -gc none.
pub fn (mut e ExportedPages) destroy() {
	if !e.initialized {
		return
	}
	e.initialized = false
	for i := 0; i < e.pages.len; i++ {
		e.pages[i].destroy()
	}
	if e.pages.cap > 0 {
		unsafe { e.pages.free() }
	}
	e = ExportedPages{}
}

// StagingConfig configures a durable StagingSession backed by storage.Store.
pub struct StagingConfig {
pub:
	durability       pages.DurabilityMode
	max_staged_bytes u64
	max_pages        int
}

// validate verifies StagingConfig bounds fail-closed.
pub fn (c StagingConfig) validate() ! {
	if c.durability == .unset || c.max_staged_bytes < 256 || c.max_pages <= 0 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'invalid staging config')
	}
}

// StagingSession persists incoming snapshot pages durably in a storage.Store keyed
// by (generation, cursor), tolerating out-of-order delivery, duplicates, and process
// restarts, and performs ONE atomic causal merge into LocalReplica once all pages of
// a pinned generation are complete (Adv-C1).
pub struct StagingSession {
	cfg StagingConfig
mut:
	store       &storage.Store = unsafe { nil }
	initialized bool
}

// new_staging_session binds a StagingSession to store (which may be memory- or file-backed).
pub fn new_staging_session(mut store storage.Store, cfg StagingConfig) !StagingSession {
	cfg.validate()!
	return StagingSession{
		cfg:         cfg
		store:       unsafe { &store }
		initialized: true
	}
}

fn (s &StagingSession) tx_opts() storage.TxOptions {
	return storage.TxOptions{
		access:     .read_write
		isolation:  .snapshot_isolation
		durability: s.cfg.durability
	}
}

// Helper big-endian and digest codecs.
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

fn pack_d32(d [32]u8) (u64, u64, u64, u64) {
	w0 := (u64(d[0]) << 56) | (u64(d[1]) << 48) | (u64(d[2]) << 40) | (u64(d[3]) << 32) | (u64(d[4]) << 24) | (u64(d[5]) << 16) | (u64(d[6]) << 8) | u64(d[7])
	w1 := (u64(d[8]) << 56) | (u64(d[9]) << 48) | (u64(d[10]) << 40) | (u64(d[11]) << 32) | (u64(d[12]) << 24) | (u64(d[13]) << 16) | (u64(d[14]) << 8) | u64(d[15])
	w2 := (u64(d[16]) << 56) | (u64(d[17]) << 48) | (u64(d[18]) << 40) | (u64(d[19]) << 32) | (u64(d[20]) << 24) | (u64(d[21]) << 16) | (u64(d[22]) << 8) | u64(d[23])
	w3 := (u64(d[24]) << 56) | (u64(d[25]) << 48) | (u64(d[26]) << 40) | (u64(d[27]) << 32) | (u64(d[28]) << 24) | (u64(d[29]) << 16) | (u64(d[30]) << 8) | u64(d[31])
	return w0, w1, w2, w3
}

fn put_w64_fixed(mut out [32]u8, base int, w u64) {
	out[base] = u8((w >> 56) & 0xff)
	out[base + 1] = u8((w >> 48) & 0xff)
	out[base + 2] = u8((w >> 40) & 0xff)
	out[base + 3] = u8((w >> 32) & 0xff)
	out[base + 4] = u8((w >> 24) & 0xff)
	out[base + 5] = u8((w >> 16) & 0xff)
	out[base + 6] = u8((w >> 8) & 0xff)
	out[base + 7] = u8(w & 0xff)
}

fn unpack_d32(w0 u64, w1 u64, w2 u64, w3 u64) [32]u8 {
	mut out := [32]u8{}
	put_w64_fixed(mut out, 0, w0)
	put_w64_fixed(mut out, 8, w1)
	put_w64_fixed(mut out, 16, w2)
	put_w64_fixed(mut out, 24, w3)
	return out
}

fn d32_equal(a [32]u8, b [32]u8) bool {
	mut diff := u8(0)
	for i := 0; i < 32; i++ {
		diff |= a[i] ^ b[i]
	}
	return diff == 0
}

// compute_page_digest computes the canonical SHA-256 over (generation, cursor, total_pages, body).
pub fn compute_page_digest(generation u64, cursor u64, total_pages u64, body []u8) [32]u8 {
	total := 28 + body.len
	mut buf := []u8{len: total, cap: total}
	buf[0] = `E`
	buf[1] = `D`
	buf[2] = `P`
	buf[3] = `G`
	put_u64_be(mut buf, 4, generation)
	put_u64_be(mut buf, 12, cursor)
	put_u64_be(mut buf, 20, total_pages)
	for i := 0; i < body.len; i++ {
		buf[28 + i] = body[i]
	}
	d := kbytes.sha256(buf)
	unsafe { buf.free() }
	return d
}

fn map_sync_err(err IError) IError {
	c := errors.code_of(err)
	errors.destroy_error(err)
	return match c {
		syncdata.err_domain_mismatch {
			errors.new_literal(err_domain_mismatch, .conflict, 'peer domain mismatch')
		}
		syncdata.err_schema_mismatch {
			errors.new_literal(err_schema_mismatch, .conflict, 'peer schema version mismatch')
		}
		syncdata.err_conflict_mode_mismatch {
			errors.new_literal(err_conflict_mode_mismatch, .conflict, 'peer conflict mode mismatch')
		}
		syncdata.err_membership_epoch_mismatch {
			errors.new_literal(err_membership_epoch_mismatch, .conflict, 'peer membership epoch mismatch')
		}
		syncdata.err_generation_mismatch {
			errors.new_literal(err_generation_mismatch, .conflict, 'peer generation mismatch')
		}
		syncdata.err_digest_mismatch {
			errors.new_literal(err_digest_mismatch, .corrupt, 'peer snapshot digest mismatch')
		}
		syncdata.err_unsafe_gc_horizon {
			errors.new_literal(err_unsafe_gc_horizon, .conflict, 'unsafe tombstone gc horizon')
		}
		syncdata.err_limit_exceeded {
			errors.new_literal(err_limit_exceeded, .limit_exceeded, 'peer page or replica limit exceeded')
		}
		syncdata.err_corrupt_encoding {
			errors.new_literal(err_corrupt_page, .corrupt, 'corrupt snapshot page encoding')
		}
		else {
			errors.new_literal(err_sync_failed, .invalid_input, 'syncdata operation failed')
		}
	}
}

fn map_store_err(err IError) IError {
	c := errors.code_of(err)
	errors.destroy_error(err)
	if c == storage.err_limit_exceeded || c == storage.err_disk_full {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'staging store capacity exceeded')
	}
	return errors.new_literal(err_storage_failed, .unavailable, 'staging store operation failed')
}

// plan chooses the anti-entropy transfer strategy between local and remote without
// mutating local. Validates domain, schema_version, conflict_mode, and membership_epoch
// fail-closed, falls back to .full_merge on syncdata.err_unsafe_gc_horizon (252011),
// and selects .merkle when delta exceeds max_bytes.
pub fn plan(local &syncdata.LocalReplica, remote PeerSummary, max_bytes u64) !Transfer {
	if local == unsafe { nil } || !local.is_initialized() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized local replica')
	}
	if max_bytes == 0 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'plan max_bytes must be positive')
	}
	remote.validate()!

	// Fail-closed compatibility checks (0 mutation of local).
	if local.domain_tag() != remote.domain {
		return errors.new_literal(err_domain_mismatch, .conflict, 'peer domain mismatch')
	}
	if local.schema_version() != remote.schema_version {
		return errors.new_literal(err_schema_mismatch, .conflict, 'peer schema version mismatch')
	}
	if local.conflict_mode() != remote.conflict_mode {
		return errors.new_literal(err_conflict_mode_mismatch, .conflict, 'peer conflict mode mismatch')
	}
	if local.membership_epoch() != remote.membership_epoch {
		return errors.new_literal(err_membership_epoch_mismatch, .conflict, 'peer membership epoch mismatch')
	}

	// If remote has compacted tombstones past local's causal clock, full merge is mandatory.
	if remote.has_gc_horizon {
		dom_remote_gc := local.version_vector().dominates(remote.gc_horizon) or {
			errors.destroy_error(err)
			false
		}
		if !dom_remote_gc {
			return .full_merge
		}
	}

	// Probe delta export; syncdata err_unsafe_gc_horizon (252011) requires full_merge.
	mut cs := &syncdata.ChangeSet{}
	unsafe {
		*cs = local.export_changeset_since(remote.vector_clock) or {
			free(cs)
			if errors.code_of(err) == syncdata.err_unsafe_gc_horizon {
				errors.destroy_error(err)
				return .full_merge
			}
			return map_sync_err(err)
		}
	}
	cs_sz := cs.encoded_size()
	cs.destroy()
	unsafe { free(cs) }

	// Compare Merkle roots to detect bidirectional divergence or oversized delta.
	mut tree := &merkle.MerkleTree{}
	unsafe {
		*tree = local.build_merkle_tree() or {
			free(tree)
			return map_sync_err(err)
		}
	}
	local_root := tree.root() or {
		tree.destroy()
		unsafe { free(tree) }
		return map_sync_err(err)
	}
	tree.destroy()
	unsafe { free(tree) }

	if u64(cs_sz) > max_bytes {
		if !local_root.equal(remote.merkle_root) {
			return .merkle
		}
		return .full_merge
	}
	return .delta
}

// export_pages pins an immutable snapshot of local at its current mutation generation
// and exports all deterministic wire pages bounded by limits.
pub fn export_pages(local &syncdata.LocalReplica, limits PageLimits) !ExportedPages {
	if local == unsafe { nil } || !local.is_initialized() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized local replica')
	}
	limits.validate()!
	mut snap := local.pin_snapshot() or { return map_sync_err(err) }
	defer {
		snap.destroy()
	}
	s_lim := syncdata.PageLimits{
		max_records: limits.max_records
		max_bytes:   int(limits.max_bytes)
	}

	mut raw_pages := []OwnedPage{cap: 16}
	mut ok := false
	defer {
		if !ok {
			for i := 0; i < raw_pages.len; i++ {
				raw_pages[i].destroy()
			}
			if raw_pages.cap > 0 {
				unsafe { raw_pages.free() }
			}
		}
	}

	mut entry_cursor := u64(0)
	mut page_idx := u64(0)
	for {
		mut sp := snap.export_page(entry_cursor, s_lim) or { return map_sync_err(err) }
		sz := sp.encoded_size()
		if sz <= 0 || u64(sz) > limits.max_bytes {
			sp.destroy()
			return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'exported snapshot page exceeds max_bytes')
		}
		mut body := []u8{len: sz, cap: sz}
		_ = sp.encode_into(mut body) or {
			unsafe { body.free() }
			sp.destroy()
			return map_sync_err(err)
		}
		next_cur := sp.next_cursor()
		is_last := sp.is_last()
		sp.destroy()

		if raw_pages.len >= raw_pages.cap {
			new_cap := raw_pages.cap * 2
			mut grown := []OwnedPage{cap: new_cap}
			for j := 0; j < raw_pages.len; j++ {
				grown << raw_pages[j]
			}
			unsafe { raw_pages.free() }
			raw_pages = unsafe { grown }
		}
		raw_pages << OwnedPage{
			generation: snap.generation()
			cursor:     page_idx
			body:       body
		}
		page_idx++
		entry_cursor = next_cur
		if is_last {
			break
		}
	}

	total_pages := u64(raw_pages.len)
	for i := 0; i < raw_pages.len; i++ {
		raw_pages[i].total_pages = total_pages
		dig := compute_page_digest(raw_pages[i].generation, raw_pages[i].cursor, total_pages,
			raw_pages[i].body)
		d0, d1, d2, d3 := pack_d32(dig)
		raw_pages[i].d0 = d0
		raw_pages[i].d1 = d1
		raw_pages[i].d2 = d2
		raw_pages[i].d3 = d3
	}
	gen := snap.generation()
	ok = true
	return ExportedPages{
		pages:       raw_pages
		generation:  gen
		initialized: true
	}
}

fn validate_and_decode_page_for_local(local &syncdata.LocalReplica, page PageView, limits PageLimits) !syncdata.SnapshotPage {
	if local == unsafe { nil } || !local.is_initialized() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized local replica')
	}
	limits.validate()!
	if page.generation == 0 || page.total_pages == 0 || page.cursor >= page.total_pages
		|| page.body.len == 0 {
		return errors.new_literal(err_page_invalid, .invalid_input, 'invalid page view bounds')
	}
	if u64(page.body.len) > limits.max_bytes {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'page body exceeds PageLimits.max_bytes')
	}
	expected_dig := compute_page_digest(page.generation, page.cursor, page.total_pages,
		page.body)
	if !d32_equal(expected_dig, page.digest) {
		return errors.new_literal(err_digest_mismatch, .corrupt, 'page digest verification failed')
	}
	mut sp := syncdata.decode_snapshot_page(page.body, int(limits.max_bytes)) or {
		return map_sync_err(err)
	}
	if sp.generation() != page.generation {
		sp.destroy()
		return errors.new_literal(err_generation_mismatch, .conflict, 'snapshot page generation disagrees with PageView')
	}
	if sp.domain_tag() != local.domain_tag() {
		sp.destroy()
		return errors.new_literal(err_domain_mismatch, .conflict, 'snapshot page domain mismatch')
	}
	if sp.schema_version() != local.schema_version() {
		sp.destroy()
		return errors.new_literal(err_schema_mismatch, .conflict, 'snapshot page schema mismatch')
	}
	if sp.conflict_mode() != local.conflict_mode() {
		sp.destroy()
		return errors.new_literal(err_conflict_mode_mismatch, .conflict, 'snapshot page conflict mode mismatch')
	}
	if sp.membership_epoch() != local.membership_epoch() {
		sp.destroy()
		return errors.new_literal(err_membership_epoch_mismatch, .conflict, 'snapshot page membership epoch mismatch')
	}
	if sp.record_count() > u32(limits.max_records) {
		sp.destroy()
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'snapshot page record_count exceeds PageLimits.max_records')
	}
	return sp
}

// apply_page validates and atomically applies a complete single-page snapshot directly
// into local (Adv-C1: never merges partial multi-page snapshots incrementally; multi-page
// transfers must stage all pages through StagingSession.apply_page).
pub fn apply_page(mut local syncdata.LocalReplica, page PageView, limits PageLimits) !Receipt {
	mut sp := validate_and_decode_page_for_local(&local, page, limits)!
	defer {
		sp.destroy()
	}
	if page.total_pages != 1 || page.cursor != 0 || !sp.is_last() {
		return errors.new_literal(err_page_invalid, .conflict, 'multi-page snapshot requires StagingSession (no partial incremental merge)')
	}
	dec_lim := local.snapshot_decode_limits(int(limits.max_bytes)) or { return map_sync_err(err) }
	mut staging := syncdata.new_snapshot_staging(dec_lim) or { return map_sync_err(err) }
	defer {
		staging.destroy()
	}
	staging.stage_page(&sp) or { return map_sync_err(err) }
	_ = local.merge_staged_snapshot(&staging, local.generation()) or { return map_sync_err(err) }
	return Receipt{
		generation: page.generation
		cursor:     page.cursor
		committed:  true
		complete:   true
	}
}

// Durable staging keys in storage.Store namespaced by (origin, generation, snap_digest_prefix)
// so distinct peers exporting the same generation never collide (Rev-M3, Adv-M13).
fn encode_stage_global_key() []u8 {
	mut k := []u8{len: 2, cap: 2}
	k[0] = stage_key_tag_global
	k[1] = `G`
	return k
}

fn encode_stage_meta_key(origin u64, generation u64, snap_prefix u64) []u8 {
	mut k := []u8{len: 25, cap: 25}
	k[0] = stage_key_tag_meta
	put_u64_be(mut k, 1, origin)
	put_u64_be(mut k, 9, generation)
	put_u64_be(mut k, 17, snap_prefix)
	return k
}

fn encode_stage_page_key(origin u64, generation u64, snap_prefix u64, cursor u64) []u8 {
	mut k := []u8{len: 33, cap: 33}
	k[0] = stage_key_tag_page
	put_u64_be(mut k, 1, origin)
	put_u64_be(mut k, 9, generation)
	put_u64_be(mut k, 17, snap_prefix)
	put_u64_be(mut k, 25, cursor)
	return k
}

struct GlobalStageBudget {
mut:
	total_pages u64
	total_bytes u64
}

fn encode_global_budget(g GlobalStageBudget) []u8 {
	mut b := []u8{len: 20, cap: 20}
	b[0] = `P`
	b[1] = `S`
	b[2] = `G`
	b[3] = `1`
	put_u64_be(mut b, 4, g.total_pages)
	put_u64_be(mut b, 12, g.total_bytes)
	return b
}

fn decode_global_budget(raw []u8) !GlobalStageBudget {
	if raw.len != 20 || raw[0] != `P` || raw[1] != `S` || raw[2] != `G` || raw[3] != `1` {
		return errors.new_literal(err_corrupt_page, .corrupt, 'corrupt global staging budget')
	}
	return GlobalStageBudget{
		total_pages: get_u64_be(raw, 4)
		total_bytes: get_u64_be(raw, 12)
	}
}

struct StageMeta {
mut:
	state        u8
	total_pages  u64
	staged_pages u64
	staged_bytes u64
}

fn encode_stage_meta(m StageMeta) []u8 {
	mut b := []u8{len: 29, cap: 29}
	b[0] = `P`
	b[1] = `S`
	b[2] = `M`
	b[3] = `2`
	b[4] = m.state
	put_u64_be(mut b, 5, m.total_pages)
	put_u64_be(mut b, 13, m.staged_pages)
	put_u64_be(mut b, 21, m.staged_bytes)
	return b
}

fn decode_stage_meta(raw []u8) !StageMeta {
	if raw.len != 29 || raw[0] != `P` || raw[1] != `S` || raw[2] != `M` || raw[3] != `2` {
		return errors.new_literal(err_corrupt_page, .corrupt, 'corrupt staging metadata')
	}
	st := raw[4]
	if st != stage_state_collecting && st != stage_state_ready && st != stage_state_applied {
		return errors.new_literal(err_corrupt_page, .corrupt, 'invalid staging metadata state')
	}
	return StageMeta{
		state:        st
		total_pages:  get_u64_be(raw, 5)
		staged_pages: get_u64_be(raw, 13)
		staged_bytes: get_u64_be(raw, 21)
	}
}

fn encode_staged_page_val(dig [32]u8, body []u8) []u8 {
	mut b := []u8{len: 32 + body.len, cap: 32 + body.len}
	for i := 0; i < 32; i++ {
		b[i] = dig[i]
	}
	for i := 0; i < body.len; i++ {
		b[32 + i] = body[i]
	}
	return b
}

fn snap_digest_prefix_u64(sp &syncdata.SnapshotPage) u64 {
	b := sp.snapshot_digest().bytes()
	return (u64(b[0]) << 56) | (u64(b[1]) << 48) | (u64(b[2]) << 40) | (u64(b[3]) << 32) | (u64(b[4]) << 24) | (u64(b[5]) << 16) | (u64(b[6]) << 8) | u64(b[7])
}

// apply_page durably stages page keyed by (origin, generation, snapshot_digest, cursor)
// in s.store with a session-wide global staged byte/page budget (Adv-M13, Adv-M14).
// Persists explicit collecting -> ready_to_merge -> applied states so any crash or
// failure after the final page commit resumes assembly and atomic merge on retry and
// NEVER falsely returns complete: true before merge_staged_snapshot succeeds (Rev-C2, Adv-C3, Adv-M15).
pub fn (mut s StagingSession) apply_page(ctx &bctx.Context, mut local syncdata.LocalReplica, page PageView, limits PageLimits) !Receipt {
	if !s.initialized || s.store == unsafe { nil } {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized staging session')
	}
	if page.total_pages > u64(s.cfg.max_pages) {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'total_pages exceeds staging max_pages')
	}
	mut sp := validate_and_decode_page_for_local(&local, page, limits)!
	origin_u64 := sp.origin().value()
	snap_pfx := snap_digest_prefix_u64(&sp)
	sp.destroy()

	global_key := encode_stage_global_key()
	meta_key := encode_stage_meta_key(origin_u64, page.generation, snap_pfx)
	page_key := encode_stage_page_key(origin_u64, page.generation, snap_pfx, page.cursor)
	defer {
		unsafe {
			global_key.free()
			meta_key.free()
			page_key.free()
		}
	}

	// Step 1: Durably stage (origin, generation, snap_pfx, cursor) BEFORE confirming Receipt.
	mut tx := s.store.begin(ctx, s.tx_opts()) or { return map_store_err(err) }
	mut gbud := GlobalStageBudget{}
	mut g_res := tx.get(global_key) or {
		tx.destroy()
		return map_store_err(err)
	}
	if g_res.is_found() {
		gbud = decode_global_budget(g_res.value_view()) or {
			g_res.destroy()
			tx.destroy()
			return err
		}
	}
	g_res.destroy()

	mut meta := StageMeta{
		state:        stage_state_collecting
		total_pages:  page.total_pages
		staged_pages: 0
		staged_bytes: 0
	}
	mut m_res := tx.get(meta_key) or {
		tx.destroy()
		return map_store_err(err)
	}
	if m_res.is_found() {
		meta = decode_stage_meta(m_res.value_view()) or {
			m_res.destroy()
			tx.destroy()
			return err
		}
		if meta.total_pages != page.total_pages {
			m_res.destroy()
			tx.destroy()
			return errors.new_literal(err_corrupt_page, .corrupt, 'total_pages mismatch for staged snapshot')
		}
	}
	m_res.destroy()

	// Already durably merged into local: idempotent completion without re-mutating local (Adv-M15).
	if meta.state == stage_state_applied {
		tx.rollback() or { errors.destroy_error(err) }
		tx.destroy()
		return Receipt{
			generation: page.generation
			cursor:     page.cursor
			committed:  true
			complete:   true
		}
	}

	mut already_staged := false
	mut p_res := tx.get(page_key) or {
		tx.destroy()
		return map_store_err(err)
	}
	if p_res.is_found() {
		pv := p_res.value_view()
		if pv.len < 32 {
			p_res.destroy()
			tx.destroy()
			return errors.new_literal(err_corrupt_page, .corrupt, 'corrupt staged page entry')
		}
		mut existing_dig := [32]u8{}
		for i := 0; i < 32; i++ {
			existing_dig[i] = pv[i]
		}
		p_res.destroy()
		if !d32_equal(existing_dig, page.digest) {
			tx.rollback() or { errors.destroy_error(err) }
			tx.destroy()
			return errors.new_literal(err_digest_mismatch, .corrupt, 'conflicting digest for already staged page cursor')
		}
		already_staged = true
	} else {
		p_res.destroy()
	}

	if already_staged {
		tx.rollback() or { errors.destroy_error(err) }
		tx.destroy()
		// If still collecting, return incomplete. If ready_to_merge (post-crash retry),
		// fall through to Step 2 and complete the atomic merge (Rev-C2, Adv-C3)!
		if meta.state == stage_state_collecting {
			return Receipt{
				generation: page.generation
				cursor:     page.cursor
				committed:  true
				complete:   false
			}
		}
	} else {
		// Enforce session-wide global staged byte and page ceilings fail-closed (Adv-M14).
		body_len_u64 := u64(page.body.len)
		if gbud.total_pages >= u64(s.cfg.max_pages) || body_len_u64 > s.cfg.max_staged_bytes
			|| gbud.total_bytes > s.cfg.max_staged_bytes - body_len_u64 {
			tx.rollback() or { errors.destroy_error(err) }
			tx.destroy()
			return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'session-wide staging budget exceeded')
		}
		meta.staged_pages++
		meta.staged_bytes += body_len_u64
		if meta.staged_pages == meta.total_pages {
			meta.state = stage_state_ready
		}
		gbud.total_pages++
		gbud.total_bytes += body_len_u64

		pval := encode_staged_page_val(page.digest, page.body)
		mval := encode_stage_meta(meta)
		gval := encode_global_budget(gbud)
		tx.put(page_key, pval) or {
			unsafe {
				pval.free()
				mval.free()
				gval.free()
			}
			tx.destroy()
			return map_store_err(err)
		}
		tx.put(meta_key, mval) or {
			unsafe {
				pval.free()
				mval.free()
				gval.free()
			}
			tx.destroy()
			return map_store_err(err)
		}
		tx.put(global_key, gval) or {
			unsafe {
				pval.free()
				mval.free()
				gval.free()
			}
			tx.destroy()
			return map_store_err(err)
		}
		unsafe {
			pval.free()
			mval.free()
			gval.free()
		}
		_ = tx.commit() or {
			tx.destroy()
			return map_store_err(err)
		}
		tx.destroy()

		if meta.state != stage_state_ready {
			return Receipt{
				generation: page.generation
				cursor:     page.cursor
				committed:  true
				complete:   false
			}
		}
	}

	// Step 2: All total_pages durably present (state == ready_to_merge) -> assemble in canonical
	// order 0..total_pages-1 into syncdata.SnapshotStaging and apply ONE atomic causal merge!
	dec_lim := local.snapshot_decode_limits(int(limits.max_bytes)) or { return map_sync_err(err) }
	mut staging := syncdata.new_snapshot_staging(dec_lim) or { return map_sync_err(err) }
	defer {
		staging.destroy()
	}

	mut rtx := s.store.begin(ctx, storage.TxOptions{
		access:     .read_only
		isolation:  .snapshot_isolation
		durability: s.cfg.durability
	}) or { return map_store_err(err) }
	defer {
		rtx.destroy()
	}

	for cur := u64(0); cur < meta.total_pages; cur++ {
		ck := encode_stage_page_key(origin_u64, page.generation, snap_pfx, cur)
		mut g := rtx.get(ck) or {
			unsafe { ck.free() }
			return map_store_err(err)
		}
		unsafe { ck.free() }
		if !g.is_found() || g.value_view().len <= 32 {
			g.destroy()
			return errors.new_literal(err_corrupt_page, .corrupt, 'missing staged page during final assembly')
		}
		gv := g.value_view()
		blen := gv.len - 32
		mut body_copy := []u8{len: blen, cap: blen}
		for i := 0; i < blen; i++ {
			body_copy[i] = gv[32 + i]
		}
		g.destroy()
		mut dec_sp := syncdata.decode_snapshot_page(body_copy, int(limits.max_bytes)) or {
			unsafe { body_copy.free() }
			return map_sync_err(err)
		}
		unsafe { body_copy.free() }
		staging.stage_page(&dec_sp) or {
			dec_sp.destroy()
			return map_sync_err(err)
		}
		dec_sp.destroy()
	}
	rtx.rollback() or { errors.destroy_error(err) }

	// Single atomic causal merge preserving unpublished local writes!
	_ = local.merge_staged_snapshot(&staging, local.generation()) or { return map_sync_err(err) }

	// Step 3: Persist applied state, release global budget, and delete staged page bodies cleanly.
	mut dtx := s.store.begin(ctx, s.tx_opts()) or { return map_store_err(err) }
	mut cur_g := GlobalStageBudget{}
	mut cg_r := dtx.get(global_key) or {
		dtx.destroy()
		return map_store_err(err)
	}
	if cg_r.is_found() {
		cur_g = decode_global_budget(cg_r.value_view()) or {
			cg_r.destroy()
			dtx.destroy()
			return err
		}
	}
	cg_r.destroy()
	cur_g.total_pages = if cur_g.total_pages >= meta.staged_pages {
		cur_g.total_pages - meta.staged_pages
	} else {
		0
	}
	cur_g.total_bytes = if cur_g.total_bytes >= meta.staged_bytes {
		cur_g.total_bytes - meta.staged_bytes
	} else {
		0
	}
	for cur := u64(0); cur < meta.total_pages; cur++ {
		ck := encode_stage_page_key(origin_u64, page.generation, snap_pfx, cur)
		dtx.delete(ck) or {
			unsafe { ck.free() }
			dtx.destroy()
			return map_store_err(err)
		}
		unsafe { ck.free() }
	}
	applied_meta := StageMeta{
		state:        stage_state_applied
		total_pages:  meta.total_pages
		staged_pages: 0
		staged_bytes: 0
	}
	am_b := encode_stage_meta(applied_meta)
	ag_b := encode_global_budget(cur_g)
	dtx.put(meta_key, am_b) or {
		unsafe {
			am_b.free()
			ag_b.free()
		}
		dtx.destroy()
		return map_store_err(err)
	}
	dtx.put(global_key, ag_b) or {
		unsafe {
			am_b.free()
			ag_b.free()
		}
		dtx.destroy()
		return map_store_err(err)
	}
	unsafe {
		am_b.free()
		ag_b.free()
	}
	_ = dtx.commit() or {
		dtx.destroy()
		return map_store_err(err)
	}
	dtx.destroy()

	return Receipt{
		generation: page.generation
		cursor:     page.cursor
		committed:  true
		complete:   true
	}
}

// abort_incomplete reclaims all incomplete (collecting/ready) staged pages and resets
// the session-wide global budget so abandoned transfers never exhaust staging capacity.
pub fn (mut s StagingSession) abort_incomplete(ctx &bctx.Context) !int {
	if !s.initialized || s.store == unsafe { nil } {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized staging session')
	}
	mut tx := s.store.begin(ctx, s.tx_opts()) or { return map_store_err(err) }
	defer {
		tx.destroy()
	}
	mut p_start := []u8{len: 1, cap: 1}
	p_start[0] = stage_key_tag_page
	mut p_end := []u8{len: 1, cap: 1}
	p_end[0] = u8(stage_key_tag_page + 1)
	defer {
		unsafe {
			p_start.free()
			p_end.free()
		}
	}
	mut p_cur := tx.scan(storage.inclusive_bound(p_start), storage.exclusive_bound(p_end)) or {
		return map_store_err(err)
	}
	defer {
		p_cur.destroy()
	}
	mut removed := 0
	for {
		mut row, has := p_cur.next() or { return map_store_err(err) }
		if !has {
			break
		}
		tx.delete(row.key_view()) or {
			row.destroy()
			return map_store_err(err)
		}
		row.destroy()
		removed++
	}
	mut m_start := []u8{len: 1, cap: 1}
	m_start[0] = stage_key_tag_meta
	mut m_end := []u8{len: 1, cap: 1}
	m_end[0] = u8(stage_key_tag_meta + 1)
	defer {
		unsafe {
			m_start.free()
			m_end.free()
		}
	}
	mut m_cur := tx.scan(storage.inclusive_bound(m_start), storage.exclusive_bound(m_end)) or {
		return map_store_err(err)
	}
	defer {
		m_cur.destroy()
	}
	for {
		mut row, has := m_cur.next() or { return map_store_err(err) }
		if !has {
			break
		}
		meta := decode_stage_meta(row.value_view()) or {
			row.destroy()
			return err
		}
		if meta.state != stage_state_applied {
			tx.delete(row.key_view()) or {
				row.destroy()
				return map_store_err(err)
			}
		}
		row.destroy()
	}
	gk := encode_stage_global_key()
	gv := encode_global_budget(GlobalStageBudget{})
	tx.put(gk, gv) or {
		unsafe {
			gk.free()
			gv.free()
		}
		return map_store_err(err)
	}
	unsafe {
		gk.free()
		gv.free()
	}
	_ = tx.commit() or { return map_store_err(err) }
	return removed
}

// staged_page_count returns the total session-wide durably staged pages currently
// pending merge (0 when no incomplete snapshots are staged).
pub fn (s &StagingSession) staged_page_count(ctx &bctx.Context, _ u64) !u64 {
	if !s.initialized || s.store == unsafe { nil } {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized staging session')
	}
	mut st := unsafe { s.store }
	mut tx := st.begin(ctx, storage.TxOptions{
		access:     .read_only
		isolation:  .snapshot_isolation
		durability: s.cfg.durability
	}) or { return map_store_err(err) }
	defer {
		tx.destroy()
	}
	gk := encode_stage_global_key()
	defer {
		unsafe { gk.free() }
	}
	mut r := tx.get(gk) or { return map_store_err(err) }
	defer {
		r.destroy()
	}
	if !r.is_found() {
		return 0
	}
	g := decode_global_budget(r.value_view())!
	return g.total_pages
}

// gc_tombstones reclaims causally stable tombstones under expected_epoch, failing closed
// with err_unsafe_gc_horizon whenever membership_epoch changed or the horizon is unsafe.
pub fn gc_tombstones(mut local syncdata.LocalReplica, stable_horizon &sclock.VectorClock, expected_epoch u64) !syncdata.GcReport {
	if !local.is_initialized() || stable_horizon == unsafe { nil }
		|| !stable_horizon.is_initialized() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized replica or gc horizon')
	}
	return local.gc_tombstones_for_epoch(stable_horizon, expected_epoch) or {
		c := errors.code_of(err)
		if c == syncdata.err_membership_epoch_mismatch || c == syncdata.err_unsafe_gc_horizon {
			errors.destroy_error(err)
			return errors.new_literal(err_unsafe_gc_horizon, .conflict, 'gc horizon invalidated by membership change or causal stability')
		}
		return map_sync_err(err)
	}
}
