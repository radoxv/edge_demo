// Deterministic single-threaded loopback (127.0.0.1) OASIS MQTT 5.0 TCP broker
// for self-contained Linux & Windows tests and local single-command relay runs.
module relay

import base.errors
import sync.stdatomic
import time
import wire.mqtt

// BrokerConfig bounds the in-process loopback MQTT 5.0 broker.
pub struct BrokerConfig {
pub:
	port              u16
	max_clients       int
	max_subs_per_conn int
	limits            mqtt.MqttLimits
}

// validate checks BrokerConfig bounds fail-closed.
pub fn (c BrokerConfig) validate() ! {
	if c.max_clients <= 0 || c.max_subs_per_conn <= 0 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'invalid broker config')
	}
	c.limits.validate() or {
		errors.destroy_error(err)
		return errors.new_literal(err_invalid_config, .invalid_input, 'invalid broker mqtt limits')
	}
}

struct BrokerClient {
mut:
	active    bool
	connected bool
	sock      LoopbackSock
	subs      []string
	sub_qoses []mqtt.Qos
	next_pid  u16 = 1
}

fn (mut bc BrokerClient) reset() {
	tcp_close(mut bc.sock)
	if bc.subs.cap > 0 {
		unsafe { bc.subs.free() }
	}
	if bc.sub_qoses.cap > 0 {
		unsafe { bc.sub_qoses.free() }
	}
	bc.subs = []string{}
	bc.sub_qoses = []mqtt.Qos{}
	bc.active = false
	bc.connected = false
	bc.next_pid = 1
}

@[heap]
struct BrokerState {
mut:
	cfg        BrokerConfig
	listener   LoopbackSock
	bound_port u16
	stop_flag  u64
	routed     u64
}

// LoopbackBroker runs an OASIS MQTT 5.0 TCP broker on 127.0.0.1:<port> on a single
// dedicated background thread for TSan-clean, zero-leak loopback testing.
// Single owner; call stop() / destroy() idempotently under -gc none.
pub struct LoopbackBroker {
mut:
	st          &BrokerState = unsafe { nil }
	th          thread
	running     bool
	initialized bool
}

// start_loopback_broker binds 127.0.0.1:<cfg.port> (0 = ephemeral OS port) and
// starts the MQTT 5.0 broker routing loop.
pub fn start_loopback_broker(cfg BrokerConfig) !LoopbackBroker {
	cfg.validate()!
	listener, bound_port := tcp_listen_loopback(cfg.port)!
	st := &BrokerState{
		cfg:        cfg
		listener:   listener
		bound_port: bound_port
		stop_flag:  0
		routed:     0
	}
	th := spawn broker_run_loop(st)
	return LoopbackBroker{
		st:          st
		th:          th
		running:     true
		initialized: true
	}
}

// port returns the bound 127.0.0.1 TCP port of b (0 if uninitialized).
pub fn (b &LoopbackBroker) port() u16 {
	if !b.initialized || b.st == unsafe { nil } {
		return 0
	}
	return b.st.bound_port
}

// routed_count returns the atomic count of MQTT PUBLISH messages fanned out by b.
pub fn (b &LoopbackBroker) routed_count() u64 {
	if !b.initialized || b.st == unsafe { nil } {
		return 0
	}
	return stdatomic.load_u64(&b.st.routed)
}

// stop signals the broker loop to exit, joins the broker thread, and closes the listener.
pub fn (mut b LoopbackBroker) stop() {
	if !b.initialized || b.st == unsafe { nil } {
		return
	}
	if b.running {
		stdatomic.store_u64(&b.st.stop_flag, 1)
		b.th.wait()
		b.running = false
	}
	tcp_close(mut b.st.listener)
}

// destroy stops the broker and frees its heap state idempotently under -gc none.
pub fn (mut b LoopbackBroker) destroy() {
	if !b.initialized {
		return
	}
	b.stop()
	b.initialized = false
	if b.st != unsafe { nil } {
		unsafe { free(b.st) }
		b.st = unsafe { nil }
	}
}

fn broker_send_connack(sock LoopbackSock) ! {
	mut pkt := []u8{len: 5, cap: 5}
	defer {
		unsafe { pkt.free() }
	}
	pkt[0] = 0x20 // CONNACK
	pkt[1] = 0x03 // Remaining length = 3
	pkt[2] = 0x00 // Connect Acknowledge Flags
	pkt[3] = 0x00 // Reason Code = Success
	pkt[4] = 0x00 // Properties Length = 0
	tcp_write_all(sock, pkt)!
}

fn broker_send_suback(sock LoopbackSock, pid u16, reason u8) ! {
	mut pkt := []u8{len: 6, cap: 6}
	defer {
		unsafe { pkt.free() }
	}
	pkt[0] = 0x90 // SUBACK
	pkt[1] = 0x04 // Remaining length = 4
	put_u16_be(mut pkt, 2, pid)
	pkt[4] = 0x00 // Properties Length = 0
	pkt[5] = reason
	tcp_write_all(sock, pkt)!
}

fn broker_send_unsuback(sock LoopbackSock, pid u16) ! {
	mut pkt := []u8{len: 6, cap: 6}
	defer {
		unsafe { pkt.free() }
	}
	pkt[0] = 0xb0 // UNSUBACK
	pkt[1] = 0x04
	put_u16_be(mut pkt, 2, pid)
	pkt[4] = 0x00 // Properties Length = 0
	pkt[5] = 0x00 // Success
	tcp_write_all(sock, pkt)!
}

fn broker_send_pingresp(sock LoopbackSock) ! {
	mut pkt := []u8{len: 2, cap: 2}
	defer {
		unsafe { pkt.free() }
	}
	pkt[0] = 0xd0
	pkt[1] = 0x00
	tcp_write_all(sock, pkt)!
}

fn broker_validate_connect(body []u8) ! {
	// MQTT 5.0 CONNECT variable header: "MQTT"(6B) + level(1B) + flags(1B) + keepalive(2B) + props VBI(>=1B) + client_id len(2B) >= 13B.
	if body.len < 13 {
		return errors.new_literal(err_protocol, .corrupt, 'truncated broker CONNECT')
	}
	if get_u16_be(body, 0) != 4 || body[2] != `M` || body[3] != `Q` || body[4] != `T`
		|| body[5] != `T` || body[6] != 5 {
		return errors.new_literal(err_protocol, .corrupt, 'unsupported MQTT protocol name or version in CONNECT')
	}
	// Reserved bit 0 must be 0; loopback broker does not accept Will or Username/Password flags.
	conn_flags := body[7]
	if (conn_flags & 0xfd) != 0 {
		return errors.new_literal(err_protocol, .corrupt, 'unsupported or invalid MQTT CONNECT flags')
	}
	rem_p := body.len - 10
	mut ph := []u8{len: if rem_p < 4 { rem_p } else { 4 }, cap: 4}
	for i := 0; i < ph.len; i++ {
		ph[i] = body[10 + i]
	}
	plen, vn := mqtt.decode_vbi(ph) or {
		unsafe { ph.free() }
		return err
	}
	unsafe { ph.free() }
	pos := 10 + vn + int(plen)
	if body.len - pos < 2 {
		return errors.new_literal(err_protocol, .corrupt, 'truncated broker CONNECT client_id length')
	}
	clen := int(get_u16_be(body, pos))
	if clen == 0 || pos + 2 + clen != body.len {
		return errors.new_literal(err_protocol, .corrupt, 'malformed broker CONNECT client_id payload')
	}
	cid := decode_mqtt_str_owned(body, pos + 2, clen)
	valid_cid := is_valid_mqtt_utf8(cid)
	unsafe { cid.free() }
	if !valid_cid {
		return errors.new_literal(err_protocol, .corrupt, 'invalid UTF-8 client_id in broker CONNECT')
	}
}

fn is_valid_mqtt_utf8(s string) bool {
	mut i := 0
	for i < s.len {
		b0 := s[i]
		if b0 < 0x80 {
			// MQTT 5.0 §1.5.4 forbids U+0000..U+001F and U+007F.
			if b0 < 0x20 || b0 == 0x7f {
				return false
			}
			i++
		} else if (b0 & 0xe0) == 0xc0 {
			if s.len - i < 2 {
				return false
			}
			b1 := s[i + 1]
			if (b1 & 0xc0) != 0x80 {
				return false
			}
			cp := (u32(b0 & 0x1f) << 6) | u32(b1 & 0x3f)
			// Reject overlong (< 0x80) and C1 control chars U+0080..U+009F.
			if cp < 0xa0 {
				return false
			}
			i += 2
		} else if (b0 & 0xf0) == 0xe0 {
			if s.len - i < 3 {
				return false
			}
			b1 := s[i + 1]
			b2 := s[i + 2]
			if (b1 & 0xc0) != 0x80 || (b2 & 0xc0) != 0x80 {
				return false
			}
			cp := (u32(b0 & 0x0f) << 12) | (u32(b1 & 0x3f) << 6) | u32(b2 & 0x3f)
			if cp < 0x800 || (cp >= 0xd800 && cp <= 0xdfff) || cp == 0xfffe || cp == 0xffff {
				return false
			}
			i += 3
		} else if (b0 & 0xf8) == 0xf0 {
			if s.len - i < 4 {
				return false
			}
			b1 := s[i + 1]
			b2 := s[i + 2]
			b3 := s[i + 3]
			if (b1 & 0xc0) != 0x80 || (b2 & 0xc0) != 0x80 || (b3 & 0xc0) != 0x80 {
				return false
			}
			cp := (u32(b0 & 0x07) << 18) | (u32(b1 & 0x3f) << 12) | (u32(b2 & 0x3f) << 6) | u32(b3 & 0x3f)
			if cp < 0x10000 || cp > 0x10ffff || (cp & 0xffff) >= 0xfffe {
				return false
			}
			i += 4
		} else {
			return false
		}
	}
	return true
}

fn is_valid_mqtt_filter(f string) bool {
	if f == '' || !is_valid_mqtt_utf8(f) {
		return false
	}
	// Reject shared subscriptions ($share/...) since supports_shared_subs == false.
	if f.len >= 7 && f[0] == `$` && f[1] == `s` && f[2] == `h` && f[3] == `a` && f[4] == `r`
		&& f[5] == `e` && f[6] == `/` {
		return false
	}
	for i := 0; i < f.len; i++ {
		c := f[i]
		if c == `#` {
			if i != f.len - 1 {
				return false
			}
			if i > 0 && f[i - 1] != `/` {
				return false
			}
		} else if c == `+` {
			if i > 0 && f[i - 1] != `/` {
				return false
			}
			if i + 1 < f.len && f[i + 1] != `/` {
				return false
			}
		}
	}
	return true
}

fn broker_handle_subscribe(mut cli BrokerClient, body []u8, max_subs int, max_topic_bytes int) ! {
	if body.len < 6 {
		return errors.new_literal(err_protocol, .corrupt, 'truncated broker SUBSCRIBE')
	}
	pid := get_u16_be(body, 0)
	if pid == 0 {
		return errors.new_literal(err_protocol, .corrupt, 'broker SUBSCRIBE requires non-zero packet_id')
	}
	rem_b := body.len - 2
	mut ph := []u8{len: if rem_b < 4 { rem_b } else { 4 }, cap: 4}
	for i := 0; i < ph.len; i++ {
		ph[i] = body[2 + i]
	}
	plen, vn := mqtt.decode_vbi(ph) or {
		unsafe { ph.free() }
		return err
	}
	unsafe { ph.free() }
	mut pos := 2 + vn + int(plen)
	if body.len - pos < 3 {
		return errors.new_literal(err_protocol, .corrupt, 'truncated broker SUBSCRIBE filter')
	}
	flen := int(get_u16_be(body, pos))
	pos += 2
	if flen == 0 || body.len - pos < flen + 1 || pos + flen + 1 != body.len {
		return errors.new_literal(err_protocol, .corrupt, 'invalid broker SUBSCRIBE filter length')
	}
	if max_topic_bytes > 0 && flen > max_topic_bytes {
		return errors.new_literal(mqtt.err_limit_exceeded, .limit_exceeded, 'broker SUBSCRIBE filter exceeds max_topic_bytes')
	}
	opts := body[pos + flen]
	qos_b := opts & 0x03
	retain_handling := (opts >> 4) & 0x03
	if qos_b == 3 || retain_handling == 3 || (opts & 0xc0) != 0 {
		return errors.new_literal(err_protocol, .corrupt, 'malformed broker SUBSCRIBE options')
	}
	filter := decode_mqtt_str_owned(body, pos, flen)
	if !is_valid_mqtt_filter(filter) {
		unsafe { filter.free() }
		return errors.new_literal(err_protocol, .corrupt, 'invalid MQTT topic filter in SUBSCRIBE')
	}
	granted := match qos_b {
		0 { mqtt.Qos.at_most_once_0 }
		1 { mqtt.Qos.at_least_once_1 }
		else { mqtt.Qos.at_least_once_1 }
	}
	mut updated := false
	for i := 0; i < cli.subs.len; i++ {
		if cli.subs[i] == filter {
			cli.sub_qoses[i] = granted
			updated = true
			break
		}
	}
	if updated {
		unsafe { filter.free() }
	} else {
		if cli.subs.len >= max_subs {
			unsafe { filter.free() }
			broker_send_suback(cli.sock, pid, 0x80)!
			return
		}
		cli.subs << filter
		cli.sub_qoses << granted
	}
	granted_b := if granted == .at_most_once_0 { u8(0) } else { u8(1) }
	broker_send_suback(cli.sock, pid, granted_b)!
}

fn broker_handle_unsubscribe(mut cli BrokerClient, body []u8, max_topic_bytes int) ! {
	if body.len < 5 {
		return errors.new_literal(err_protocol, .corrupt, 'truncated broker UNSUBSCRIBE')
	}
	pid := get_u16_be(body, 0)
	if pid == 0 {
		return errors.new_literal(err_protocol, .corrupt, 'broker UNSUBSCRIBE requires non-zero packet_id')
	}
	rem_b := body.len - 2
	mut ph := []u8{len: if rem_b < 4 { rem_b } else { 4 }, cap: 4}
	for i := 0; i < ph.len; i++ {
		ph[i] = body[2 + i]
	}
	plen, vn := mqtt.decode_vbi(ph) or {
		unsafe { ph.free() }
		return err
	}
	unsafe { ph.free() }
	mut pos := 2 + vn + int(plen)
	if body.len - pos < 2 {
		return errors.new_literal(err_protocol, .corrupt, 'truncated broker UNSUBSCRIBE filter')
	}
	flen := int(get_u16_be(body, pos))
	pos += 2
	if flen == 0 || body.len - pos < flen || pos + flen != body.len {
		return errors.new_literal(err_protocol, .corrupt, 'invalid broker UNSUBSCRIBE filter length')
	}
	if max_topic_bytes > 0 && flen > max_topic_bytes {
		return errors.new_literal(mqtt.err_limit_exceeded, .limit_exceeded, 'broker UNSUBSCRIBE filter exceeds max_topic_bytes')
	}
	filter := decode_mqtt_str_owned(body, pos, flen)
	defer {
		unsafe { filter.free() }
	}
	if !is_valid_mqtt_filter(filter) {
		return errors.new_literal(err_protocol, .corrupt, 'invalid MQTT topic filter in UNSUBSCRIBE')
	}
	for i := 0; i < cli.subs.len; i++ {
		if cli.subs[i] == filter {
			old := cli.subs[i]
			last := cli.subs.len - 1
			if i != last {
				cli.subs[i] = cli.subs[last]
				cli.sub_qoses[i] = cli.sub_qoses[last]
			}
			cli.subs.delete_last()
			cli.sub_qoses.delete_last()
			unsafe { old.free() }
			break
		}
	}
	broker_send_unsuback(cli.sock, pid)!
}

fn broker_fanout_publish(mut clients []BrokerClient, msg &mqtt.Message, st &BrokerState) {
	props := &mqtt.PublishProperties{}
	defer {
		unsafe { free(props) }
	}
	for i := 0; i < clients.len; i++ {
		if !clients[i].active {
			continue
		}
		mut matched := false
		mut max_sub_qos := mqtt.Qos.at_most_once_0
		// Compute maximum matching granted QoS across all matching filters (Adv-M11).
		for j := 0; j < clients[i].subs.len; j++ {
			ok := mqtt.topic_matches(clients[i].subs[j], msg.topic) or {
				errors.destroy_error(err)
				false
			}
			if ok {
				matched = true
				if clients[i].sub_qoses[j] == .at_least_once_1 {
					max_sub_qos = .at_least_once_1
				}
			}
		}
		if !matched {
			continue
		}
		target_qos := if msg.qos == .at_most_once_0 || max_sub_qos == .at_most_once_0 {
			mqtt.Qos.at_most_once_0
		} else {
			mqtt.Qos.at_least_once_1
		}
		pid := if target_qos == .at_most_once_0 {
			u16(0)
		} else {
			p := clients[i].next_pid
			clients[i].next_pid = if clients[i].next_pid == max_u16 {
				u16(1)
			} else {
				clients[i].next_pid + 1
			}
			p
		}
		mut out_msg := &mqtt.Message{}
		unsafe {
			*out_msg = mqtt.new_message(msg.topic, msg.payload, target_qos, msg.retain,
				false, pid, msg.response_topic) or {
				errors.destroy_error(err)
				free(out_msg)
				continue
			}
		}
		sz := mqtt.publish_wire_size(out_msg, props) or {
			errors.destroy_error(err)
			out_msg.destroy()
			unsafe { free(out_msg) }
			continue
		}
		pkt := encode_publish_packet(out_msg, props, sz, pid) or {
			errors.destroy_error(err)
			out_msg.destroy()
			unsafe { free(out_msg) }
			continue
		}
		out_msg.destroy()
		unsafe { free(out_msg) }
		tcp_write_all(clients[i].sock, pkt) or {
			errors.destroy_error(err)
			clients[i].reset()
			unsafe { pkt.free() }
			continue
		}
		unsafe { pkt.free() }
		mut st_mut := unsafe { st }
		stdatomic.add_u64(&st_mut.routed, 1)
	}
}

fn broker_run_loop(st_in &BrokerState) {
	mut st := unsafe { st_in }
	max_c := st.cfg.max_clients
	max_s := st.cfg.max_subs_per_conn
	mut clients := []BrokerClient{len: max_c, cap: max_c}
	defer {
		for i := 0; i < clients.len; i++ {
			if clients[i].active {
				clients[i].reset()
			}
		}
		unsafe { clients.free() }
	}

	for stdatomic.load_u64(&st.stop_flag) == 0 {
		// Accept any pending connection quickly.
		mut did_work := false
		if csock, accepted := tcp_accept_loopback(st.listener, 1) {
			if accepted {
				did_work = true
				mut placed := false
				for i := 0; i < clients.len; i++ {
					if !clients[i].active {
						mut s_arr := []string{cap: max_s}
						unsafe { s_arr.flags.set(.noslices) }
						mut q_arr := []mqtt.Qos{cap: max_s}
						unsafe { q_arr.flags.set(.noslices) }
						clients[i] = BrokerClient{
							active:    true
							sock:      csock
							subs:      s_arr
							sub_qoses: q_arr
							next_pid:  1
						}
						placed = true
						break
					}
				}
				if !placed {
					mut drop_sock := csock
					tcp_close(mut drop_sock)
				}
			}
		} else {
			errors.destroy_error(err)
		}

		// Service each connected client socket.
		for i := 0; i < clients.len; i++ {
			if !clients[i].active {
				continue
			}
			ready := tcp_poll_readable(clients[i].sock, 0) or {
				errors.destroy_error(err)
				clients[i].reset()
				continue
			}
			if ready == 0 {
				continue
			}
			did_work = true
			hdr, body := read_mqtt_packet(clients[i].sock, st.cfg.limits, 200) or {
				errors.destroy_error(err)
				clients[i].reset()
				continue
			}
			if !clients[i].connected && hdr.packet_type != .connect {
				clients[i].reset()
				if body.cap > 0 {
					unsafe { body.free() }
				}
				continue
			}
			match hdr.packet_type {
				.connect {
					if clients[i].connected {
						clients[i].reset()
					} else if _ := broker_validate_connect(body) {
						broker_send_connack(clients[i].sock) or {
							errors.destroy_error(err)
							clients[i].reset()
						}
						if clients[i].active {
							clients[i].connected = true
						}
					} else {
						errors.destroy_error(err)
						clients[i].reset()
					}
				}
				.subscribe {
					broker_handle_subscribe(mut clients[i], body, max_s, st.cfg.limits.max_topic_bytes) or {
						errors.destroy_error(err)
						clients[i].reset()
					}
				}
				.unsubscribe {
					broker_handle_unsubscribe(mut clients[i], body, st.cfg.limits.max_topic_bytes) or {
						errors.destroy_error(err)
						clients[i].reset()
					}
				}
				.publish {
					if mut msg := decode_publish_body(hdr, body, st.cfg.limits) {
						if msg.qos == .exactly_once_protocol_2 {
							msg.destroy()
							clients[i].reset()
						} else {
							broker_fanout_publish(mut clients, &msg, st)
							if msg.qos == .at_least_once_1 && msg.packet_id > 0 {
								send_puback(clients[i].sock, msg.packet_id) or {
									errors.destroy_error(err)
									clients[i].reset()
								}
							}
							msg.destroy()
						}
					} else {
						errors.destroy_error(err)
						clients[i].reset()
					}
				}
				.puback {
					// QoS 1 acknowledgement from subscriber.
				}
				.pingreq {
					broker_send_pingresp(clients[i].sock) or {
						errors.destroy_error(err)
						clients[i].reset()
					}
				}
				.disconnect {
					clients[i].reset()
				}
				else {
					clients[i].reset()
				}
			}
			if body.cap > 0 {
				unsafe { body.free() }
			}
		}
		if !did_work {
			time.sleep(1 * time.millisecond)
		}
	}
}
