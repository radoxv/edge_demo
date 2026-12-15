// Idempotent receiver-side inbox receipt tracking (Adv-C3 deadlock-free ordering).
module outbox

import base.errors
import storage

// begin_effect records a durable receipt for (e.source, e.id) inside the receiver's
// domain transaction so application effects execute at most once.
//
// Invariant (Adv-C3): ALWAYS inspects existing receipt/(source, id) and verifies its
// canonical SHA-256 digest BEFORE checking receipts_count >= limits.max_receipts.
// When the receiver is full at max_receipts, valid redeliveries still return .duplicate
// so the receiver can re-emit confirmation and drain sender quota without deadlocking.
pub fn begin_effect(mut tx storage.Transaction, e EventView, limits Limits) !StageResult {
	e.validate(limits)!
	receipt_key := encode_receipt_key(e.source, e.id, limits.max_key_bytes)!
	defer {
		if receipt_key.cap > 0 {
			unsafe { receipt_key.free() }
		}
	}
	iq_key := encode_ns_key(key_tag_inbox_quota, default_namespace, limits.max_key_bytes)!
	defer {
		if iq_key.cap > 0 {
			unsafe { iq_key.free() }
		}
	}

	dig := compute_event_digest(e)!
	d0, d1, d2, d3 := pack_digest_words(dig)

	// 1. Receipt + digest check STRICTLY BEFORE max_receipts check (Adv-C3).
	mut rc_res := tx.get(receipt_key) or { return map_storage_err(err) }
	defer {
		rc_res.destroy()
	}
	if rc_res.is_found() {
		mut existing := decode_receipt_record(rc_res.value_view())!
		defer {
			existing.destroy()
		}
		if digest_words_equal(existing.d0, existing.d1, existing.d2, existing.d3, d0, d1,
			d2, d3) {
			return .duplicate
		}
		return errors.new_literal(err_event_conflict, .conflict, 'inbox receipt conflict with differing digest')
	}

	// 2. Enforce max_receipts only for genuinely new (source, id) receipts.
	mut count := u64(0)
	mut iq_res := tx.get(iq_key) or { return map_storage_err(err) }
	defer {
		iq_res.destroy()
	}
	if iq_res.is_found() {
		count = decode_u64_record(iq_res.value_view(), `I`, `Q`, `R`, `1`)!
	}
	if count >= limits.max_receipts {
		return errors.new_literal(err_quota_exceeded, .limit_exceeded, 'inbox max_receipts quota exceeded')
	}
	new_count := checked_add_u64(count, 1)!

	rc_bytes := encode_receipt_record(e.seq, d0, d1, d2, d3, e.stream)
	defer {
		if rc_bytes.cap > 0 {
			unsafe { rc_bytes.free() }
		}
	}
	iq_bytes := encode_u64_record(`I`, `Q`, `R`, `1`, new_count)
	defer {
		if iq_bytes.cap > 0 {
			unsafe { iq_bytes.free() }
		}
	}
	tx.put(receipt_key, rc_bytes) or { return map_storage_err(err) }
	tx.put(iq_key, iq_bytes) or { return map_storage_err(err) }
	return .inserted
}

// read_inbox_count returns the committed/staged inbox receipt count inside tx.
pub fn read_inbox_count(mut tx storage.Transaction) !u64 {
	iq_key := encode_ns_key(key_tag_inbox_quota, default_namespace, 0)!
	defer {
		if iq_key.cap > 0 {
			unsafe { iq_key.free() }
		}
	}
	mut res := tx.get(iq_key) or { return map_storage_err(err) }
	defer {
		res.destroy()
	}
	if !res.is_found() {
		return 0
	}
	return decode_u64_record(res.value_view(), `I`, `Q`, `R`, `1`)
}

// lookup_receipt checks whether (source, id) has a recorded inbox receipt in tx.
pub fn lookup_receipt(mut tx storage.Transaction, source string, id string, limits Limits) !ReceiptLookup {
	limits.validate()!
	receipt_key := encode_receipt_key(source, id, limits.max_key_bytes)!
	defer {
		if receipt_key.cap > 0 {
			unsafe { receipt_key.free() }
		}
	}
	mut res := tx.get(receipt_key) or { return map_storage_err(err) }
	defer {
		res.destroy()
	}
	if !res.is_found() {
		return ReceiptLookup{}
	}
	mut rec := decode_receipt_record(res.value_view())!
	defer {
		rec.destroy()
	}
	return ReceiptLookup{
		found: true
		seq:   rec.seq
		d0:    rec.d0
		d1:    rec.d1
		d2:    rec.d2
		d3:    rec.d3
	}
}
