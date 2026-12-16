// Concrete OASIS MQTT 5.0 loopback TCP MqttProviderRef implementing CheckedPublishFn,
// PublishSize exact framing, max_inflight PUBACK gating, and pre-allocation inbound
// fixed-header validation via wire.mqtt.validate_inbound_fixed_header.
module relay

import base.context as bctx
import base.errors
import observe
import security.identity
import security.primitives
import sync
import tasks.resilience
import wire
import wire.mqtt

// Local stable error codes for module edge_demo.relay (260201..260299).
pub const err_invalid_config = 260201
pub const err_uninitialized = 260202
pub const err_closed = 260203
pub const err_not_connected = 260204
pub const err_protocol = 260205
pub const err_io_failed = 260206
pub const err_limit_exceeded = 260207
pub const err_overflow = 260208
pub const err_fenced = 260209
pub const err_fault_injected = 260210
pub const err_timeout = 260211
pub const err_invalid_envelope = 260212
pub const err_outbox_failed = 260213

// MqttTcpConfig configures a loopback MQTT 5.0 TCP transport provider.
// Zero values fail closed via validate().
pub struct MqttTcpConfig {
pub:
	port                 u16
	io_timeout_ms        i32
	max_buffered_inbound int
}

// validate checks that MqttTcpConfig fields are strictly positive.
pub fn (c MqttTcpConfig) validate() ! {
	if c.port == 0 || c.io_timeout_ms <= 0 || c.max_buffered_inbound <= 0 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'invalid mqtt tcp config')
	}
}

@[heap]
struct MqttTcpState {
mut:
	cfg         MqttTcpConfig
	mtx         &sync.Mutex = unsafe { nil }
	sock        LoopbackSock
	limits      mqtt.MqttLimits
	has_limits  bool
	next_pkt_id u16 = 1
	inbound_q   []mqtt.Message
	destroyed   bool
}

// MqttTcpTransport owns a loopback MQTT 5.0 TCP client session and exposes a
// zero-boxing wire.mqtt.MqttProviderRef supporting CheckedPublishFn.
// Single owner; destroy() after disconnecting the bound wire.mqtt.Client.
pub struct MqttTcpTransport {
mut:
	st          &MqttTcpState = unsafe { nil }
	initialized bool
}

// new_mqtt_tcp_transport allocates a validated MqttTcpTransport.
pub fn new_mqtt_tcp_transport(cfg MqttTcpConfig) !MqttTcpTransport {
	cfg.validate()!
	mut mtx := sync.new_mutex()
	mut q := []mqtt.Message{cap: cfg.max_buffered_inbound}
	unsafe { q.flags.set(.noslices) }
	st := &MqttTcpState{
		cfg:         cfg
		mtx:         mtx
		next_pkt_id: 1
		inbound_q:   q
	}
	return MqttTcpTransport{
		st:          st
		initialized: true
	}
}

// provider_ref returns a borrowed wire.mqtt.MqttProviderRef bound to t.
// Keep t alive until the consuming wire.mqtt.Client is destroyed.
pub fn (mut t MqttTcpTransport) provider_ref() !mqtt.MqttProviderRef {
	if !t.initialized || t.st == unsafe { nil } {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized mqtt tcp transport')
	}
	return mqtt.MqttProviderRef{
		self:                 voidptr(t.st)
		connect_fn:           mqtt_tcp_connect_cb
		subscribe_fn:         mqtt_tcp_subscribe_cb
		unsubscribe_fn:       mqtt_tcp_unsubscribe_cb
		publish_fn:           mqtt_tcp_publish_cb
		receive_fn:           mqtt_tcp_receive_cb
		disconnect_fn:        mqtt_tcp_disconnect_cb
		supports_tls:         false
		name:                 'edge-loopback-mqtt5-tcp'
		publish_checked_fn:   mqtt_tcp_publish_checked_cb
		supports_shared_subs: false
	}
}

// destroy closes any open socket and releases buffered inbound messages idempotently.
pub fn (mut t MqttTcpTransport) destroy() {
	if !t.initialized || t.st == unsafe { nil } {
		t.initialized = false
		return
	}
	t.initialized = false
	mut st := t.st
	t.st = unsafe { nil }
	st.mtx.lock()
	st.destroyed = true
	tcp_close(mut st.sock)
	for i := 0; i < st.inbound_q.len; i++ {
		st.inbound_q[i].destroy()
	}
	if st.inbound_q.cap > 0 {
		unsafe { st.inbound_q.free() }
	}
	st.inbound_q = []mqtt.Message{}
	st.mtx.unlock()
	st.mtx.destroy()
	unsafe {
		free(st.mtx)
		free(st)
	}
}

// Helper integer codecs for MQTT 5.0 wire framing (big-endian).
fn put_u16_be(mut dst []u8, off int, v u16) {
	dst[off] = u8((v >> 8) & 0xff)
	dst[off + 1] = u8(v & 0xff)
}

fn get_u16_be(src []u8, off int) u16 {
	return (u16(src[off]) << 8) | u16(src[off + 1])
}

fn put_u32_be(mut dst []u8, off int, v u32) {
	dst[off] = u8((v >> 24) & 0xff)
	dst[off + 1] = u8((v >> 16) & 0xff)
	dst[off + 2] = u8((v >> 8) & 0xff)
	dst[off + 3] = u8(v & 0xff)
}

fn write_mqtt_str(mut dst []u8, off int, s string) int {
	put_u16_be(mut dst, off, u16(s.len))
	for i := 0; i < s.len; i++ {
		dst[off + 2 + i] = s[i]
	}
	return off + 2 + s.len
}

fn decode_mqtt_str_owned(src []u8, off int, n int) string {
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

fn alloc_packet_id(mut st MqttTcpState) u16 {
	pid := st.next_pkt_id
	st.next_pkt_id = if st.next_pkt_id == max_u16 { u16(1) } else { st.next_pkt_id + 1 }
	return pid
}

fn encode_publish_packet(msg &mqtt.Message, props &mqtt.PublishProperties, size mqtt.PublishSize, pid u16) ![]u8 {
	if (!props.omit_topic_name && msg.topic.len > int(max_u16))
		|| props.correlation_data.len > int(max_u16) || props.content_type.len > int(max_u16) {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'mqtt publish field exceeds u16 wire length')
	}
	eff_resp_chk := if props.response_topic != '' {
		props.response_topic
	} else {
		msg.response_topic
	}
	if eff_resp_chk.len > int(max_u16) {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'mqtt response_topic exceeds u16 wire length')
	}
	for i := 0; i < props.user_properties.len; i++ {
		if props.user_properties[i].key.len > int(max_u16)
			|| props.user_properties[i].value.len > int(max_u16) {
			return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'mqtt user property exceeds u16 wire length')
		}
	}
	total := int(size.total_bytes)
	mut pkt := []u8{len: total, cap: total}
	mut ok := false
	defer {
		if !ok && pkt.cap > 0 {
			unsafe { pkt.free() }
		}
	}
	qos_bits := match msg.qos {
		.at_most_once_0 { u8(0) }
		.at_least_once_1 { u8(1) }
		.exactly_once_protocol_2 { u8(2) }
		.unset { u8(0) }
	}
	dup_bit := if msg.dup && qos_bits > 0 { u8(1) } else { u8(0) }
	ret_bit := if msg.retain { u8(1) } else { u8(0) }
	pkt[0] = u8(0x30) | (dup_bit << 3) | (qos_bits << 1) | ret_bit

	mut vbi_tmp := []u8{len: 4, cap: 4}
	defer {
		unsafe { vbi_tmp.free() }
	}
	rem_n := mqtt.encode_vbi_into(size.remaining_bytes, mut vbi_tmp)!
	for i := 0; i < rem_n; i++ {
		pkt[1 + i] = vbi_tmp[i]
	}
	mut pos := 1 + rem_n

	if props.omit_topic_name {
		put_u16_be(mut pkt, pos, 0)
		pos += 2
	} else {
		pos = write_mqtt_str(mut pkt, pos, msg.topic)
	}
	if qos_bits > 0 {
		put_u16_be(mut pkt, pos, pid)
		pos += 2
	}

	prop_n := mqtt.encode_vbi_into(size.properties_bytes, mut vbi_tmp)!
	for i := 0; i < prop_n; i++ {
		pkt[pos + i] = vbi_tmp[i]
	}
	pos += prop_n

	// Encode MQTT 5.0 §3.3.2.3 properties in exact wire_size order.
	if props.payload_format != .unset {
		pkt[pos] = 0x01
		pkt[pos + 1] = if props.payload_format == .utf8_text { u8(1) } else { u8(0) }
		pos += 2
	}
	if props.has_message_expiry {
		pkt[pos] = 0x02
		put_u32_be(mut pkt, pos + 1, props.message_expiry_sec)
		pos += 5
	}
	if props.topic_alias > 0 {
		pkt[pos] = 0x23
		put_u16_be(mut pkt, pos + 1, props.topic_alias)
		pos += 3
	}
	eff_resp := if props.response_topic != '' { props.response_topic } else { msg.response_topic }
	if eff_resp != '' {
		pkt[pos] = 0x08
		pos = write_mqtt_str(mut pkt, pos + 1, eff_resp)
	}
	if props.correlation_data.len > 0 {
		pkt[pos] = 0x09
		put_u16_be(mut pkt, pos + 1, u16(props.correlation_data.len))
		pos += 3
		for i := 0; i < props.correlation_data.len; i++ {
			pkt[pos + i] = props.correlation_data[i]
		}
		pos += props.correlation_data.len
	}
	if props.content_type != '' {
		pkt[pos] = 0x03
		pos = write_mqtt_str(mut pkt, pos + 1, props.content_type)
	}
	for i := 0; i < props.user_properties.len; i++ {
		up := props.user_properties[i]
		pkt[pos] = 0x26
		pos = write_mqtt_str(mut pkt, pos + 1, up.key)
		pos = write_mqtt_str(mut pkt, pos, up.value)
	}
	for i := 0; i < msg.payload.len; i++ {
		pkt[pos + i] = msg.payload[i]
	}
	pos += msg.payload.len
	if pos != total {
		return errors.new_literal(err_protocol, .corrupt, 'encoded mqtt publish length disagrees with PublishSize')
	}
	ok = true
	return pkt
}

// Read one complete MQTT 5.0 packet, validating the fixed header against limits
// BEFORE allocating the body buffer (enforcing wire.mqtt.validate_inbound_fixed_header)
// under a single monotonic deadline across both fixed header and body bytes.
fn read_mqtt_packet(sock LoopbackSock, limits mqtt.MqttLimits, timeout_ms i32) !(mqtt.InboundPacketHeader, []u8) {
	if timeout_ms <= 0 {
		return errors.new_literal(err_timeout, .timeout, 'loopback TCP packet read deadline exceeded')
	}
	start_ns := mono_now_ns()
	budget_ns := u64(timeout_ms) * u64(1_000_000)
	mut prefix := []u8{len: 5, cap: 5}
	defer {
		unsafe { prefix.free() }
	}
	rem0 := remaining_deadline_ms(start_ns, budget_ns)
	if rem0 <= 0 {
		return errors.new_literal(err_timeout, .timeout, 'loopback TCP packet read deadline exceeded')
	}
	tcp_read_exact(sock, mut prefix, 0, 1, rem0)!
	mut plen := 1
	for {
		if plen >= 5 {
			return errors.new_literal(mqtt.err_invalid_vbi, .corrupt, 'mqtt remaining length vbi exceeds 4 bytes')
		}
		rem_b := remaining_deadline_ms(start_ns, budget_ns)
		if rem_b <= 0 {
			return errors.new_literal(err_timeout, .timeout, 'loopback TCP packet read deadline exceeded')
		}
		tcp_read_exact(sock, mut prefix, plen, 1, rem_b)!
		b := prefix[plen]
		plen++
		if (b & 0x80) == 0 {
			break
		}
	}
	mut hdr_slice := []u8{len: plen, cap: plen}
	for i := 0; i < plen; i++ {
		hdr_slice[i] = prefix[i]
	}
	hdr := mqtt.validate_inbound_fixed_header(hdr_slice, limits) or {
		unsafe { hdr_slice.free() }
		return err
	}
	unsafe { hdr_slice.free() }

	rem := int(hdr.remaining_bytes)
	mut body := if rem > 0 { []u8{len: rem, cap: rem} } else { []u8{} }
	if rem > 0 {
		rem_body := remaining_deadline_ms(start_ns, budget_ns)
		if rem_body <= 0 {
			unsafe { body.free() }
			return errors.new_literal(err_timeout, .timeout, 'loopback TCP packet read deadline exceeded')
		}
		tcp_read_exact(sock, mut body, 0, rem, rem_body) or {
			unsafe { body.free() }
			return err
		}
	}
	return hdr, body
}

fn send_puback(sock LoopbackSock, pid u16) ! {
	mut ack := []u8{len: 4, cap: 4}
	defer {
		unsafe { ack.free() }
	}
	ack[0] = 0x40
	ack[1] = 0x02
	put_u16_be(mut ack, 2, pid)
	tcp_write_all(sock, ack)!
}

fn decode_publish_body(hdr mqtt.InboundPacketHeader, body []u8, limits mqtt.MqttLimits) !mqtt.Message {
	qos_bits := (hdr.flags >> 1) & 0x03
	qos := match qos_bits {
		0 { mqtt.Qos.at_most_once_0 }
		1 { mqtt.Qos.at_least_once_1 }
		else {
			return errors.new_literal(err_protocol, .corrupt, 'unsupported or invalid mqtt publish qos')
		}
	}
	dup := ((hdr.flags >> 3) & 0x01) != 0
	retain := (hdr.flags & 0x01) != 0
	if body.len < 2 {
		return errors.new_literal(err_protocol, .corrupt, 'truncated mqtt publish topic length')
	}
	tlen := int(get_u16_be(body, 0))
	mut pos := 2
	if tlen == 0 || body.len - pos < tlen {
		return errors.new_literal(err_protocol, .corrupt, 'truncated mqtt publish topic')
	}
	if limits.max_topic_bytes > 0 && tlen > limits.max_topic_bytes {
		return errors.new_literal(mqtt.err_limit_exceeded, .limit_exceeded, 'mqtt publish topic exceeds max_topic_bytes')
	}
	topic := decode_mqtt_str_owned(body, pos, tlen)
	defer {
		if topic.len > 0 {
			unsafe { topic.free() }
		}
	}
	pos += tlen

	mut pid := u16(0)
	if qos_bits > 0 {
		if body.len - pos < 2 {
			return errors.new_literal(err_protocol, .corrupt, 'truncated mqtt publish packet_id')
		}
		pid = get_u16_be(body, pos)
		if pid == 0 {
			return errors.new_literal(err_protocol, .corrupt, 'mqtt qos > 0 publish requires non-zero packet_id')
		}
		pos += 2
	}

	// Decode Properties Length VBI and extract response_topic (0x08) if present.
	if pos >= body.len {
		return errors.new_literal(err_protocol, .corrupt, 'truncated mqtt publish properties length')
	}
	rem_tail := body.len - pos
	mut prop_head := []u8{len: if rem_tail < 4 { rem_tail } else { 4 }, cap: 4}
	for i := 0; i < prop_head.len; i++ {
		prop_head[i] = body[pos + i]
	}
	prop_len_u32, prop_vbi_n := mqtt.decode_vbi(prop_head) or {
		unsafe { prop_head.free() }
		return err
	}
	unsafe { prop_head.free() }
	pos += prop_vbi_n
	prop_len := int(prop_len_u32)
	if body.len - pos < prop_len {
		return errors.new_literal(err_protocol, .corrupt, 'truncated mqtt publish properties')
	}
	prop_end := pos + prop_len
	mut resp_topic := ''
	defer {
		if resp_topic != '' {
			unsafe { resp_topic.free() }
		}
	}
	for pos < prop_end {
		pid_prop := body[pos]
		pos++
		match pid_prop {
			0x01 {
				if prop_end - pos < 1 || body[pos] > 1 {
					return errors.new_literal(err_protocol, .corrupt, 'invalid or truncated property 0x01')
				}
				pos += 1
			}
			0x02 {
				if prop_end - pos < 4 {
					return errors.new_literal(err_protocol, .corrupt, 'truncated property 0x02')
				}
				pos += 4
			}
			0x23 {
				if prop_end - pos < 2 {
					return errors.new_literal(err_protocol, .corrupt, 'truncated property 0x23')
				}
				pos += 2
			}
			0x08 {
				if prop_end - pos < 2 {
					return errors.new_literal(err_protocol, .corrupt, 'truncated response_topic len')
				}
				rlen := int(get_u16_be(body, pos))
				pos += 2
				if prop_end - pos < rlen {
					return errors.new_literal(err_protocol, .corrupt, 'truncated response_topic')
				}
				if limits.max_topic_bytes > 0 && rlen > limits.max_topic_bytes {
					return errors.new_literal(mqtt.err_limit_exceeded, .limit_exceeded, 'mqtt response_topic exceeds max_topic_bytes')
				}
				if resp_topic != '' {
					unsafe { resp_topic.free() }
				}
				resp_topic = decode_mqtt_str_owned(body, pos, rlen)
				pos += rlen
			}
			0x09, 0x03 {
				if prop_end - pos < 2 {
					return errors.new_literal(err_protocol, .corrupt, 'truncated binary/string property')
				}
				blen := int(get_u16_be(body, pos))
				pos += 2
				if prop_end - pos < blen {
					return errors.new_literal(err_protocol, .corrupt, 'truncated binary/string property data')
				}
				pos += blen
			}
			0x0b {
				// Subscription Identifier (Variable Byte Integer, 1..4 bytes).
				rem_s := prop_end - pos
				if rem_s <= 0 {
					return errors.new_literal(err_protocol, .corrupt, 'truncated subscription_id property')
				}
				mut sh := []u8{len: if rem_s < 4 { rem_s } else { 4 }, cap: 4}
				for i := 0; i < sh.len; i++ {
					sh[i] = body[pos + i]
				}
				_, svn := mqtt.decode_vbi(sh) or {
					unsafe { sh.free() }
					return err
				}
				unsafe { sh.free() }
				pos += svn
			}
			0x26 {
				if prop_end - pos < 2 {
					return errors.new_literal(err_protocol, .corrupt, 'truncated user property key len')
				}
				klen := int(get_u16_be(body, pos))
				pos += 2
				if prop_end - pos < klen || prop_end - pos - klen < 2 {
					return errors.new_literal(err_protocol, .corrupt, 'truncated user property')
				}
				pos += klen
				vlen := int(get_u16_be(body, pos))
				pos += 2
				if prop_end - pos < vlen {
					return errors.new_literal(err_protocol, .corrupt, 'truncated user property value')
				}
				pos += vlen
			}
			else {
				return errors.new_literal(err_protocol, .corrupt, 'unsupported mqtt publish property identifier')
			}
		}
	}

	pay_len := body.len - pos
	mut pay := if pay_len > 0 { []u8{len: pay_len, cap: pay_len} } else { []u8{} }
	for i := 0; i < pay_len; i++ {
		pay[i] = body[pos + i]
	}
	msg := mqtt.new_message(topic, pay, qos, retain, dup, pid, resp_topic) or {
		if pay.cap > 0 {
			unsafe { pay.free() }
		}
		return err
	}
	if pay.cap > 0 {
		unsafe { pay.free() }
	}
	return msg
}

fn clear_inbound_queue(mut st MqttTcpState) {
	for i := 0; i < st.inbound_q.len; i++ {
		st.inbound_q[i].destroy()
	}
	st.inbound_q.clear()
}

fn buffer_interleaved_publish(mut st MqttTcpState, hdr mqtt.InboundPacketHeader, body []u8) ! {
	// Reserve queue capacity STRICTLY BEFORE sending QoS 1 PUBACK (Adv-M6)!
	if st.inbound_q.len >= st.cfg.max_buffered_inbound {
		tcp_close(mut st.sock)
		return errors.new_literal(mqtt.err_limit_exceeded, .limit_exceeded, 'mqtt inbound buffer full')
	}
	mut msg := decode_publish_body(hdr, body, st.limits) or {
		tcp_close(mut st.sock)
		return err
	}
	if msg.qos == .at_least_once_1 && msg.packet_id > 0 {
		send_puback(st.sock, msg.packet_id) or {
			msg.destroy()
			tcp_close(mut st.sock)
			return err
		}
	}
	st.inbound_q << msg
}

// Provider callbacks bound to MqttTcpState.
fn mqtt_tcp_connect_cb(self voidptr, mut ctx bctx.Context, cfg &mqtt.ClientConfig, id &identity.Identity) ! {
	_ = id
	ctx.check()!
	if cfg.client_id.len > int(max_u16) {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'mqtt client_id exceeds u16 wire length')
	}
	rem_u64 := u64(11 + 2) + u64(cfg.client_id.len)
	if rem_u64 > u64(cfg.limits.max_remaining_bytes) {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'mqtt CONNECT exceeds max_remaining_bytes')
	}
	mut st := unsafe { &MqttTcpState(self) }
	st.mtx.lock()
	defer {
		st.mtx.unlock()
	}
	if st.destroyed {
		return errors.new_literal(err_not_connected, .closed, 'mqtt tcp transport destroyed')
	}
	if st.sock.is_valid() {
		tcp_close(mut st.sock)
	}
	// Reset stale buffered messages and packet IDs on clean reconnect (Adv-M8).
	clear_inbound_queue(mut st)
	st.next_pkt_id = 1
	st.limits = cfg.limits
	st.has_limits = true
	mut sock := tcp_dial_loopback(st.cfg.port)!

	// Build MQTT 5.0 CONNECT packet:
	// Variable header: "MQTT" (6B) + level 5 (1B) + flags (1B) + keepalive (2B) + props len 0 (1B) = 11B
	// Payload: client_id (2 + len)
	rem := u32(rem_u64)
	mut vbi_buf := []u8{len: 4, cap: 4}
	defer {
		unsafe { vbi_buf.free() }
	}
	vbi_n := mqtt.encode_vbi_into(rem, mut vbi_buf) or {
		tcp_close(mut sock)
		return err
	}
	total := 1 + vbi_n + int(rem)
	mut pkt := []u8{len: total, cap: total}
	defer {
		unsafe { pkt.free() }
	}
	pkt[0] = 0x10
	for i := 0; i < vbi_n; i++ {
		pkt[1 + i] = vbi_buf[i]
	}
	mut pos := 1 + vbi_n
	pos = write_mqtt_str(mut pkt, pos, 'MQTT')
	pkt[pos] = 5 // Protocol Level 5 (MQTT 5.0)
	pkt[pos + 1] = if cfg.clean_start { u8(0x02) } else { u8(0x00) }
	put_u16_be(mut pkt, pos + 2, cfg.keep_alive_sec)
	pkt[pos + 4] = 0 // Properties Length = 0
	pos += 5
	_ = write_mqtt_str(mut pkt, pos, cfg.client_id)

	tcp_write_all_bounded(sock, pkt, st.cfg.io_timeout_ms) or {
		tcp_close(mut sock)
		return err
	}
	hdr, body := read_mqtt_packet(sock, cfg.limits, st.cfg.io_timeout_ms) or {
		tcp_close(mut sock)
		return err
	}
	defer {
		if body.cap > 0 {
			unsafe { body.free() }
		}
	}
	// MQTT 5.0 CONNACK requires >= 3 bytes (ack flags <= 1, Session Present == 0 when clean_start, reason code == 0, valid properties VBI).
	if hdr.packet_type != .connack || body.len < 3 || body[0] > 1
		|| (cfg.clean_start && body[0] != 0) || body[1] != 0 {
		tcp_close(mut sock)
		return errors.new_literal(err_protocol, .unavailable, 'mqtt broker rejected CONNECT')
	}
	conn_tail := body.len - 2
	mut conn_ph := []u8{len: if conn_tail < 4 { conn_tail } else { 4 }, cap: 4}
	for i := 0; i < conn_ph.len; i++ {
		conn_ph[i] = body[2 + i]
	}
	conn_plen, conn_vn := mqtt.decode_vbi(conn_ph) or {
		unsafe { conn_ph.free() }
		tcp_close(mut sock)
		return err
	}
	unsafe { conn_ph.free() }
	if 2 + conn_vn + int(conn_plen) != body.len {
		tcp_close(mut sock)
		return errors.new_literal(err_protocol, .corrupt, 'malformed mqtt CONNACK properties length')
	}
	st.sock = sock
}

fn mqtt_tcp_subscribe_cb(self voidptr, mut ctx bctx.Context, filter string, qos mqtt.Qos) !mqtt.Qos {
	ctx.check()!
	mut st := unsafe { &MqttTcpState(self) }
	st.mtx.lock()
	defer {
		st.mtx.unlock()
	}
	if !st.sock.is_valid() {
		return errors.new_literal(err_not_connected, .closed, 'mqtt tcp transport not connected')
	}
	if filter == '' || filter.len > int(max_u16)
		|| (st.limits.max_topic_bytes > 0 && filter.len > st.limits.max_topic_bytes) {
		return errors.new_literal(mqtt.err_limit_exceeded, .limit_exceeded, 'mqtt subscribe filter exceeds limits')
	}
	pid := alloc_packet_id(mut st)
	qos_b := match qos {
		.at_most_once_0 { u8(0) }
		.at_least_once_1 { u8(1) }
		.exactly_once_protocol_2 { u8(2) }
		.unset { u8(1) }
	}
	// Variable header: pid(2) + props_len(1) + filter(2 + len) + options(1)
	rem := u32(2 + 1 + 2 + filter.len + 1)
	mut vbi_buf := []u8{len: 4, cap: 4}
	defer {
		unsafe { vbi_buf.free() }
	}
	vbi_n := mqtt.encode_vbi_into(rem, mut vbi_buf)!
	total := 1 + vbi_n + int(rem)
	mut pkt := []u8{len: total, cap: total}
	defer {
		unsafe { pkt.free() }
	}
	pkt[0] = 0x82
	for i := 0; i < vbi_n; i++ {
		pkt[1 + i] = vbi_buf[i]
	}
	mut pos := 1 + vbi_n
	put_u16_be(mut pkt, pos, pid)
	pkt[pos + 2] = 0 // Properties Length = 0
	pos += 3
	pos = write_mqtt_str(mut pkt, pos, filter)
	pkt[pos] = qos_b
	tcp_write_all_bounded(st.sock, pkt, st.cfg.io_timeout_ms) or {
		tcp_close(mut st.sock)
		return err
	}

	wait_start := mono_now_ns()
	wait_budget := u64(st.cfg.io_timeout_ms) * u64(1_000_000)
	for {
		ctx.check() or {
			tcp_close(mut st.sock)
			return err
		}
		rem_ms := remaining_deadline_ms(wait_start, wait_budget)
		if rem_ms <= 0 {
			tcp_close(mut st.sock)
			return errors.new_literal(err_timeout, .timeout, 'loopback TCP subscribe deadline exceeded')
		}
		hdr, body := read_mqtt_packet(st.sock, st.limits, rem_ms) or {
			tcp_close(mut st.sock)
			return err
		}
		if hdr.packet_type == .publish {
			buffer_interleaved_publish(mut st, hdr, body) or {
				if body.cap > 0 {
					unsafe { body.free() }
				}
				return err
			}
			if body.cap > 0 {
				unsafe { body.free() }
			}
			continue
		}
		if hdr.packet_type != .suback || body.len < 4 || get_u16_be(body, 0) != pid {
			if body.cap > 0 {
				unsafe { body.free() }
			}
			tcp_close(mut st.sock)
			return errors.new_literal(err_protocol, .unavailable, 'unexpected packet waiting for SUBACK')
		}
		// Skip SUBACK properties VBI to read exact single-filter reason code byte.
		rem_b := body.len - 2
		mut ph := []u8{len: if rem_b < 4 { rem_b } else { 4 }, cap: 4}
		for i := 0; i < ph.len; i++ {
			ph[i] = body[2 + i]
		}
		plen, vn := mqtt.decode_vbi(ph) or {
			unsafe { ph.free() }
			if body.cap > 0 {
				unsafe { body.free() }
			}
			tcp_close(mut st.sock)
			return err
		}
		unsafe { ph.free() }
		rc_off := 2 + vn + int(plen)
		if rc_off + 1 != body.len {
			if body.cap > 0 {
				unsafe { body.free() }
			}
			tcp_close(mut st.sock)
			return errors.new_literal(err_protocol, .corrupt, 'malformed SUBACK reason code cardinality')
		}
		rc := body[rc_off]
		if body.cap > 0 {
			unsafe { body.free() }
		}
		if rc > qos_b && rc < 0x80 {
			tcp_close(mut st.sock)
			return errors.new_literal(err_protocol, .corrupt, 'mqtt SUBACK granted QoS exceeds requested QoS')
		}
		return match rc {
			0 {
				mqtt.Qos.at_most_once_0
			}
			1 {
				mqtt.Qos.at_least_once_1
			}
			else {
				if rc < 0x80 {
					tcp_close(mut st.sock)
				}
				errors.new_literal(err_protocol, .unavailable, 'mqtt broker rejected or granted unsupported QoS in SUBSCRIBE')
			}
		}
	}
	return qos
}

fn mqtt_tcp_unsubscribe_cb(self voidptr, mut ctx bctx.Context, filter string) ! {
	ctx.check()!
	mut st := unsafe { &MqttTcpState(self) }
	st.mtx.lock()
	defer {
		st.mtx.unlock()
	}
	if !st.sock.is_valid() {
		return errors.new_literal(err_not_connected, .closed, 'mqtt tcp transport not connected')
	}
	if filter == '' || filter.len > int(max_u16)
		|| (st.limits.max_topic_bytes > 0 && filter.len > st.limits.max_topic_bytes) {
		return errors.new_literal(mqtt.err_limit_exceeded, .limit_exceeded, 'mqtt unsubscribe filter exceeds limits')
	}
	pid := alloc_packet_id(mut st)
	rem := u32(2 + 1 + 2 + filter.len)
	mut vbi_buf := []u8{len: 4, cap: 4}
	defer {
		unsafe { vbi_buf.free() }
	}
	vbi_n := mqtt.encode_vbi_into(rem, mut vbi_buf)!
	total := 1 + vbi_n + int(rem)
	mut pkt := []u8{len: total, cap: total}
	defer {
		unsafe { pkt.free() }
	}
	pkt[0] = 0xa2
	for i := 0; i < vbi_n; i++ {
		pkt[1 + i] = vbi_buf[i]
	}
	mut pos := 1 + vbi_n
	put_u16_be(mut pkt, pos, pid)
	pkt[pos + 2] = 0
	_ = write_mqtt_str(mut pkt, pos + 3, filter)
	tcp_write_all_bounded(st.sock, pkt, st.cfg.io_timeout_ms) or {
		tcp_close(mut st.sock)
		return err
	}

	wait_start := mono_now_ns()
	wait_budget := u64(st.cfg.io_timeout_ms) * u64(1_000_000)
	for {
		ctx.check() or {
			tcp_close(mut st.sock)
			return err
		}
		rem_ms := remaining_deadline_ms(wait_start, wait_budget)
		if rem_ms <= 0 {
			tcp_close(mut st.sock)
			return errors.new_literal(err_timeout, .timeout, 'loopback TCP unsubscribe deadline exceeded')
		}
		hdr, body := read_mqtt_packet(st.sock, st.limits, rem_ms) or {
			tcp_close(mut st.sock)
			return err
		}
		if hdr.packet_type == .publish {
			buffer_interleaved_publish(mut st, hdr, body) or {
				if body.cap > 0 {
					unsafe { body.free() }
				}
				return err
			}
			if body.cap > 0 {
				unsafe { body.free() }
			}
			continue
		}
		if hdr.packet_type != .unsuback || body.len < 4 || get_u16_be(body, 0) != pid {
			if body.cap > 0 {
				unsafe { body.free() }
			}
			tcp_close(mut st.sock)
			return errors.new_literal(err_protocol, .unavailable, 'unexpected packet waiting for UNSUBACK')
		}
		rem_b := body.len - 2
		mut ph := []u8{len: if rem_b < 4 { rem_b } else { 4 }, cap: 4}
		for i := 0; i < ph.len; i++ {
			ph[i] = body[2 + i]
		}
		plen, vn := mqtt.decode_vbi(ph) or {
			unsafe { ph.free() }
			if body.cap > 0 {
				unsafe { body.free() }
			}
			tcp_close(mut st.sock)
			return err
		}
		unsafe { ph.free() }
		rc_off := 2 + vn + int(plen)
		if rc_off + 1 != body.len || (body[rc_off] != 0x00 && body[rc_off] != 0x11) {
			if body.cap > 0 {
				unsafe { body.free() }
			}
			tcp_close(mut st.sock)
			return errors.new_literal(err_protocol, .unavailable, 'mqtt broker rejected UNSUBSCRIBE')
		}
		if body.cap > 0 {
			unsafe { body.free() }
		}
		return
	}
}

fn mqtt_tcp_publish_checked_cb(self voidptr, mut ctx bctx.Context, msg &mqtt.Message, props &mqtt.PublishProperties, size mqtt.PublishSize) !u16 {
	ctx.check()!
	// Reject QoS 2 and unnegotiated Topic Alias omission explicitly before sending (Adv-M9, Adv-M10).
	if msg.qos == .exactly_once_protocol_2 {
		return errors.new_literal(mqtt.err_not_supported, .unsupported, 'loopback mqtt tcp provider supports qos 0 and qos 1 only')
	}
	if props.omit_topic_name {
		return errors.new_literal(mqtt.err_not_supported, .unsupported, 'loopback mqtt tcp provider does not negotiate topic aliases')
	}
	mut st := unsafe { &MqttTcpState(self) }
	st.mtx.lock()
	defer {
		st.mtx.unlock()
	}
	if !st.sock.is_valid() {
		return errors.new_literal(err_not_connected, .closed, 'mqtt tcp transport not connected')
	}
	pid := if msg.qos == .at_most_once_0 { u16(0) } else { alloc_packet_id(mut st) }
	pkt := encode_publish_packet(msg, props, size, pid)!
	defer {
		if pkt.cap > 0 {
			unsafe { pkt.free() }
		}
	}
	tcp_write_all_bounded(st.sock, pkt, st.cfg.io_timeout_ms) or {
		tcp_close(mut st.sock)
		return err
	}

	if msg.qos == .at_most_once_0 {
		return 0
	}
	// Hold execution (and Client.max_inflight slot) until matching PUBACK completes.
	wait_start := mono_now_ns()
	wait_budget := u64(st.cfg.io_timeout_ms) * u64(1_000_000)
	for {
		ctx.check() or {
			tcp_close(mut st.sock)
			return err
		}
		rem_ms := remaining_deadline_ms(wait_start, wait_budget)
		if rem_ms <= 0 {
			tcp_close(mut st.sock)
			return errors.new_literal(err_timeout, .timeout, 'loopback TCP puback deadline exceeded')
		}
		hdr, body := read_mqtt_packet(st.sock, st.limits, rem_ms) or {
			tcp_close(mut st.sock)
			return err
		}
		if hdr.packet_type == .publish {
			buffer_interleaved_publish(mut st, hdr, body) or {
				if body.cap > 0 {
					unsafe { body.free() }
				}
				return err
			}
			if body.cap > 0 {
				unsafe { body.free() }
			}
			continue
		}
		if hdr.packet_type == .puback && body.len >= 2 && get_u16_be(body, 0) == pid {
			if body.len >= 4 {
				rem_p := body.len - 3
				mut pph := []u8{len: if rem_p < 4 { rem_p } else { 4 }, cap: 4}
				for i := 0; i < pph.len; i++ {
					pph[i] = body[3 + i]
				}
				p_plen, p_vn := mqtt.decode_vbi(pph) or {
					unsafe { pph.free() }
					if body.cap > 0 {
						unsafe { body.free() }
					}
					tcp_close(mut st.sock)
					return err
				}
				unsafe { pph.free() }
				if 3 + p_vn + int(p_plen) != body.len {
					if body.cap > 0 {
						unsafe { body.free() }
					}
					tcp_close(mut st.sock)
					return errors.new_literal(err_protocol, .corrupt, 'malformed PUBACK properties length')
				}
			}
			rc := if body.len >= 3 { body[2] } else { u8(0) }
			if body.cap > 0 {
				unsafe { body.free() }
			}
			if rc == 0x00 || rc == 0x10 {
				return pid
			}
			if rc < 0x80 {
				tcp_close(mut st.sock)
				return errors.new_literal(err_protocol, .corrupt, 'invalid PUBACK reason code')
			}
			return errors.new_literal(err_protocol, .unavailable, 'mqtt broker rejected PUBLISH in PUBACK')
		}
		if body.cap > 0 {
			unsafe { body.free() }
		}
		tcp_close(mut st.sock)
		return errors.new_literal(err_protocol, .unavailable, 'unexpected packet while waiting for PUBACK')
	}
	return pid
}

fn mqtt_tcp_publish_cb(self voidptr, mut ctx bctx.Context, msg &mqtt.Message) !u16 {
	props := mqtt.PublishProperties{}
	size := mqtt.publish_wire_size(msg, &props)!
	return mqtt_tcp_publish_checked_cb(self, mut ctx, msg, &props, size)
}

fn mqtt_tcp_receive_cb(self voidptr, mut ctx bctx.Context, limits mqtt.MqttLimits) !mqtt.Message {
	ctx.check()!
	mut st := unsafe { &MqttTcpState(self) }
	st.mtx.lock()
	defer {
		st.mtx.unlock()
	}
	if st.inbound_q.len > 0 {
		msg := st.inbound_q[0]
		for i := 1; i < st.inbound_q.len; i++ {
			st.inbound_q[i - 1] = st.inbound_q[i]
		}
		st.inbound_q.delete_last()
		return msg
	}
	if !st.sock.is_valid() {
		return errors.new_literal(err_not_connected, .closed, 'mqtt tcp transport not connected')
	}
	wait_start := mono_now_ns()
	wait_budget := u64(st.cfg.io_timeout_ms) * u64(1_000_000)
	for {
		ctx.check()!
		rem_ms := remaining_deadline_ms(wait_start, wait_budget)
		if rem_ms <= 0 {
			tcp_close(mut st.sock)
			return errors.new_literal(err_timeout, .timeout, 'loopback TCP receive deadline exceeded')
		}
		hdr, body := read_mqtt_packet(st.sock, limits, rem_ms) or {
			tcp_close(mut st.sock)
			return err
		}
		if hdr.packet_type == .publish {
			mut msg := decode_publish_body(hdr, body, limits) or {
				if body.cap > 0 {
					unsafe { body.free() }
				}
				tcp_close(mut st.sock)
				return err
			}
			if body.cap > 0 {
				unsafe { body.free() }
			}
			if msg.qos == .at_least_once_1 && msg.packet_id > 0 {
				send_puback(st.sock, msg.packet_id) or {
					msg.destroy()
					tcp_close(mut st.sock)
					return err
				}
			}
			return msg
		}
		if hdr.packet_type == .pingresp {
			if body.cap > 0 {
				unsafe { body.free() }
			}
			continue
		}
		if body.cap > 0 {
			unsafe { body.free() }
		}
		tcp_close(mut st.sock)
		return errors.new_literal(err_protocol, .unavailable, 'unexpected non-publish packet on receive')
	}
	return errors.new_literal(err_protocol, .unavailable, 'unreachable receive exit')
}

fn mqtt_tcp_disconnect_cb(self voidptr) ! {
	mut st := unsafe { &MqttTcpState(self) }
	st.mtx.lock()
	defer {
		st.mtx.unlock()
	}
	clear_inbound_queue(mut st)
	if st.sock.is_valid() {
		mut pkt := []u8{len: 2, cap: 2}
		pkt[0] = 0xe0
		pkt[1] = 0x00
		tcp_write_all_bounded(st.sock, pkt, 200) or { errors.destroy_error(err) }
		unsafe { pkt.free() }
		tcp_close(mut st.sock)
	}
}

// new_loopback_mqtt_client constructs a validated wire.mqtt.Client connected via provider
// to 127.0.0.1:<port>, freeing the temporary parsed Endpoint cleanly under -gc none.
pub fn new_loopback_mqtt_client(client_id string, port u16, limits mqtt.MqttLimits, clk observe.ClockRef, provider mqtt.MqttProviderRef) !mqtt.Client {
	if client_id == '' || port == 0 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'invalid loopback mqtt client config inputs')
	}
	uri := 'mqtt://127.0.0.1:${port}'
	defer {
		unsafe { uri.free() }
	}
	schemes := ['mqtt']
	mut ep := wire.parse_endpoint(uri, schemes, 256) or {
		unsafe { (&array(&schemes)).free() }
		return err
	}
	unsafe { (&array(&schemes)).free() }
	defer {
		ep.destroy()
	}
	cfg := mqtt.ClientConfig{
		client_id:          client_id
		endpoint:           ep
		tls:                wire.TlsPolicy{
			mode:        .disabled_plaintext_only
			min_version: .unset
		}
		reconnect:          wire.ReconnectPolicy{
			mode:  .backoff
			retry: resilience.RetryPolicy{
				idempotency:   .idempotent_only
				max_attempts:  3
				base_delay_ns: 10_000_000
				max_delay_ns:  100_000_000
				backoff:       .exponential
				jitter:        .none
				clock:         clk.mono_source()
				poll_step:     1_000_000
			}
		}
		keep_alive_mode:    .seconds
		keep_alive_sec:     30
		session_expiry_sec: 0
		clean_start:        true
		limits:             limits
		plaintext:          .allow_plaintext
		clock:              clk
	}
	return mqtt.new_client(cfg, provider)
}

// make_loopback_identity mints a validated short-lived HS256 Identity for loopback
// MQTT 5.0 sessions under the provided clock.
pub fn make_loopback_identity(sub string, clk observe.ClockRef) !identity.Identity {
	if sub == '' || !clk.is_valid() {
		return errors.new_literal(err_invalid_config, .invalid_input, 'invalid identity inputs')
	}
	now_ts := clk.now_wall()!
	now_sec := now_ts.unix_seconds()
	mut raw := []u8{len: 32, cap: 32}
	for i := 0; i < 32; i++ {
		raw[i] = u8(0x5a + i)
	}
	defer {
		unsafe { raw.free() }
	}
	mut key := &primitives.Key{}
	unsafe {
		*key = primitives.new_key(primitives.KeyConfig{
			key_id:      'edge-loopback-kid'
			algorithm:   .hmac_sha256
			usage:       .hmac_auth
			policy_mode: .standard_approved_only
		}, raw) or {
			free(key)
			return err
		}
	}
	defer {
		key.destroy()
		unsafe { free(key) }
	}
	issuers := ['https://edge.local']
	algs := [identity.TokenAlg.hs256]
	mut verifier := &identity.TokenVerifier{}
	unsafe {
		*verifier = identity.new_token_verifier(identity.VerifierConfig{
			allowed_issuers:    issuers
			expected_audience:  'edge.mqtt.local'
			allowed_algs:       algs
			max_clock_skew_sec: 30
			max_token_bytes:    4096
			require_nonce:      true
			require_jti:        true
			clock:              clk
		}) or {
			(&array(&issuers)).free()
			(&array(&algs)).free()
			free(verifier)
			return err
		}
		(&array(&issuers)).free()
		(&array(&algs)).free()
	}
	defer {
		verifier.destroy()
		unsafe { free(verifier) }
	}
	roles := ['edge-relay']
	tok := identity.sign_hs256_token(identity.ClaimsInput{
		key_id:   'edge-loopback-kid'
		sub:      sub
		iss:      'https://edge.local'
		aud:      'edge.mqtt.local'
		tenant:   'edge'
		jti:      'jti-edge-loopback'
		nonce:    'nonce-edge-loopback'
		exp_unix: now_sec + 3600
		has_nbf:  true
		nbf_unix: now_sec - 10
		has_iat:  true
		iat_unix: now_sec
		roles:    roles
	}, key, 4096) or {
		unsafe { (&array(&roles)).free() }
		return err
	}
	unsafe { (&array(&roles)).free() }
	defer {
		unsafe { tok.free() }
	}
	mut claims := &identity.Claims{}
	unsafe {
		*claims = verifier.verify_hs256(tok, 'https://edge.local', key, 'nonce-edge-loopback') or {
			free(claims)
			return err
		}
	}
	defer {
		claims.destroy()
		unsafe { free(claims) }
	}
	return claims.to_identity()
}
