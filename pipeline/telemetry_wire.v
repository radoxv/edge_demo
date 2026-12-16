// Deterministic observation payload codecs, separated measurement/reception time
// generator, redacted OTLP/HTTP telemetry harness with Collector-down isolation,
// and honest hardware energy probing (P14: energy_source: null when unavailable).
module pipeline

import base.clock as bclock
import base.context as bctx
import base.errors
import energy
import flow.window
import kernels.units
import math
import observations
import observations.provenance
import observations.quality
import observe
import observe.logs
import observe.traces
import otlphttp

// Canonical observation payload magic and minimum size (48 bytes).
pub const obs_payload_magic = [u8(`O`), `B`, `S`, `V`]!
pub const min_obs_payload_bytes = 48

// Base deterministic UTC epoch for lab runs (2025-01-01T00:00:00Z in nanoseconds).
pub const lab_base_epoch_ns = i64(1_735_689_600) * i64(1_000_000_000)

// ObsRecord holds one decoded physical sensor observation with explicit measurement time.
pub struct ObsRecord {
pub:
	stream_idx     u32
	seq            u64
	measurement_ns i64
	value          f64
	seed_tag       u64
}

fn put_u32_be_p(mut dst []u8, off int, v u32) {
	dst[off] = u8((v >> 24) & 0xff)
	dst[off + 1] = u8((v >> 16) & 0xff)
	dst[off + 2] = u8((v >> 8) & 0xff)
	dst[off + 3] = u8(v & 0xff)
}

fn get_u32_be_p(src []u8, off int) u32 {
	return (u32(src[off]) << 24) | (u32(src[off + 1]) << 16) | (u32(src[off + 2]) << 8) | u32(src[off + 3])
}

fn put_u64_be_p(mut dst []u8, off int, v u64) {
	dst[off] = u8((v >> 56) & 0xff)
	dst[off + 1] = u8((v >> 48) & 0xff)
	dst[off + 2] = u8((v >> 40) & 0xff)
	dst[off + 3] = u8((v >> 32) & 0xff)
	dst[off + 4] = u8((v >> 24) & 0xff)
	dst[off + 5] = u8((v >> 16) & 0xff)
	dst[off + 6] = u8((v >> 8) & 0xff)
	dst[off + 7] = u8(v & 0xff)
}

fn get_u64_be_p(src []u8, off int) u64 {
	return (u64(src[off]) << 56) | (u64(src[off + 1]) << 48) | (u64(src[off + 2]) << 40) | (u64(src[off + 3]) << 32) | (u64(src[off + 4]) << 24) | (u64(src[off + 5]) << 16) | (u64(src[off + 6]) << 8) | u64(src[off + 7])
}

fn splitmix64_p(x u64) u64 {
	mut z := x + u64(0x9e3779b97f4a7c15)
	z = (z ^ (z >> 30)) * u64(0xbf58476d1ce4e5b9)
	z = (z ^ (z >> 27)) * u64(0x94d049bb133111eb)
	return z ^ (z >> 31)
}

// encode_obs_payload encodes rec into an exact payload_bytes canonical OBSV frame.
pub fn encode_obs_payload(rec ObsRecord, payload_bytes int) ![]u8 {
	if payload_bytes < min_obs_payload_bytes || !math.is_finite(rec.value) {
		return errors.new_literal(err_invalid_config, .invalid_input, 'invalid observation payload parameters')
	}
	mut buf := []u8{len: payload_bytes, cap: payload_bytes}
	buf[0] = `O`
	buf[1] = `B`
	buf[2] = `S`
	buf[3] = `V`
	put_u32_be_p(mut buf, 4, rec.stream_idx)
	put_u64_be_p(mut buf, 8, rec.seq)
	put_u64_be_p(mut buf, 16, u64(rec.measurement_ns))
	put_u64_be_p(mut buf, 24, math.f64_bits(rec.value))
	put_u64_be_p(mut buf, 32, rec.seed_tag)
	put_u64_be_p(mut buf, 40, u64(payload_bytes))
	// Deterministic non-zero fill for remaining bytes up to payload_bytes.
	mut h := rec.seed_tag ^ rec.seq
	for i := 48; i < payload_bytes; i++ {
		if (i & 7) == 0 {
			h = splitmix64_p(h)
		}
		buf[i] = u8((h >> u64((i & 7) * 8)) & 0xff)
	}
	return buf
}

// validate_obs_payload_at checks an OBSV frame at offset off inside raw without heap allocation.
fn validate_obs_payload_at(raw []u8, off int) ! {
	if off < 0 || raw.len < off || raw.len - off < min_obs_payload_bytes {
		return errors.new_literal(err_verify_failed, .corrupt, 'invalid observation payload header')
	}
	if raw[off] != `O` || raw[off + 1] != `B` || raw[off + 2] != `S` || raw[off + 3] != `V` {
		return errors.new_literal(err_verify_failed, .corrupt, 'invalid observation payload header')
	}
	declared_len := get_u64_be_p(raw, off + 40)
	if declared_len != u64(raw.len - off) {
		return errors.new_literal(err_verify_failed, .corrupt, 'observation payload length mismatch')
	}
	val := math.f64_from_bits(get_u64_be_p(raw, off + 24))
	if !math.is_finite(val) {
		return errors.new_literal(err_verify_failed, .corrupt, 'non-finite observation value')
	}
}

// decode_obs_payload validates and decodes a canonical OBSV payload frame.
pub fn decode_obs_payload(raw []u8) !ObsRecord {
	validate_obs_payload_at(raw, 0)!
	val := math.f64_from_bits(get_u64_be_p(raw, 24))
	return ObsRecord{
		stream_idx:     get_u32_be_p(raw, 4)
		seq:            get_u64_be_p(raw, 8)
		measurement_ns: i64(get_u64_be_p(raw, 16))
		value:          val
		seed_tag:       get_u64_be_p(raw, 32)
	}
}

// generate_observation creates one deterministic validated Observation[f64]-checked
// ObsRecord for event index idx under seed and prof, separating measurement time
// (with controlled out-of-order and intentional late-data offsets) from wall/reception time.
pub fn generate_observation(seed u64, prof &Profile, idx u64) !ObsRecord {
	s_idx := u32(idx % u64(prof.streams))
	seq := (idx / u64(prof.streams)) + 1
	r1 := splitmix64_p(seed ^ (idx * u64(0x9e3779b97f4a7c15) + u64(1)))
	r2 := splitmix64_p(r1)

	// Base measurement timeline advances 100 ms per logical event index.
	base_ns := lab_base_epoch_ns + i64(idx) * i64(100_000_000)
	bucket := int(r1 % u64(1000))
	mut meas_ns := base_ns
	if bucket < prof.late_permille && idx > 100 {
		// Intentionally late beyond window_size + allowed_lateness + ooo_bound.
		late_shift_ms := prof.window_size_ms + prof.allowed_lateness_ms + 3000
		meas_ns = base_ns - late_shift_ms * i64(1_000_000)
	} else if bucket < prof.late_permille + prof.out_of_order_permille && idx > 5 {
		// Controlled out-of-order within [100 ms, 1500 ms] behind base_ns.
		jitter_ms := i64(100 + int(r2 % u64(1400)))
		meas_ns = base_ns - jitter_ms * i64(1_000_000)
	}

	// Physical temperature reading in Kelvin (290.0..320.0 K), validated via observations.
	val_k := 290.0 + f64(r2 % u64(3000)) / 100.0
	ts := window.ns_to_timestamp(meas_ns, .manual) or {
		errors.destroy_error(err)
		return errors.new_literal(err_window_failed, .invalid_input, 'invalid generated measurement timestamp')
	}
	st := provenance.from_wall(ts) or {
		errors.destroy_error(err)
		return errors.new_literal(err_window_failed, .invalid_input, 'invalid sample time provenance')
	}
	mut src := provenance.new_source('edge-sensor') or {
		errors.destroy_error(err)
		return errors.new_literal(err_window_failed, .invalid_input, 'invalid observation source')
	}
	defer {
		src.destroy()
	}
	mut obs := observations.new_observation[f64](val_k, src, st, units.unit_kelvin(),
		quality.valid()) or {
		errors.destroy_error(err)
		return errors.new_literal(err_window_failed, .invalid_input, 'observation validation failed')
	}
	obs.destroy()
	return ObsRecord{
		stream_idx:     s_idx
		seq:            seq
		measurement_ns: meas_ns
		value:          val_k
		seed_tag:       seed
	}
}

// EnergyProbeResult reports honest hardware energy availability (P14).
// When quality == .unavailable, has_source is false and JSON emits "energy_source": null.
pub struct EnergyProbeResult {
pub:
	quality    energy.MeasurementQuality
	has_source bool
	source_tag string
}

// probe_energy_source reports honest energy availability (P14 / Rev-M6).
// Emits .unavailable (energy_source: null) unless an actual hardware counter delta
// has been sampled and reported; never claims a sensor merely from file access bits.
pub fn probe_energy_source() EnergyProbeResult {
	return EnergyProbeResult{
		quality:    .unavailable
		has_source: false
		source_tag: ''
	}
}

// OtlpCaptureState records non-blocking OTLP/HTTP export requests and redaction verification.
pub struct OtlpCaptureState {
pub mut:
	collector_down bool
	trace_requests int
	log_requests   int
	failed_calls   int
	total_bytes    int
	secret_leaked  bool
	sentinel       string
}

fn bytes_contain_str(haystack []u8, needle string) bool {
	if needle == '' || needle.len > haystack.len {
		return false
	}
	lim := haystack.len - needle.len
	for i := 0; i <= lim; i++ {
		mut ok := true
		for j := 0; j < needle.len; j++ {
			if haystack[i + j] != needle[j] {
				ok = false
				break
			}
		}
		if ok {
			return true
		}
	}
	return false
}

fn otlp_transport_cb(user_data voidptr, req otlphttp.RequestView, mut _ []u8, mut _ bctx.Context) !otlphttp.HttpReply {
	mut st := unsafe { &OtlpCaptureState(user_data) }
	if st.sentinel.len > 0 && bytes_contain_str(req.body, st.sentinel) {
		st.secret_leaked = true
	}
	if st.collector_down {
		st.failed_calls++
		return otlphttp.HttpReply{
			status_code:  503
			content_type: otlphttp.protobuf_content_type
			body_len:     0
		}
	}
	if req.path == '/v1/traces' {
		st.trace_requests++
	} else if req.path == '/v1/logs' {
		st.log_requests++
	}
	st.total_bytes += req.body.len
	return otlphttp.HttpReply{
		status_code:  200
		content_type: otlphttp.protobuf_content_type
		body_len:     0
	}
}

fn otlp_noop_sleep_cb(_ voidptr, _ u64, mut _ bctx.Context) ! {
	// Zero-blocking deterministic wait hook so Collector-down isolation never stalls domain work.
}

// TelemetryReport summarizes non-blocking OTLP/HTTP telemetry emission and redaction checks.
pub struct TelemetryReport {
pub:
	sent           u64
	rejected       u64
	dropped_local  u64
	failed_calls   int
	trace_requests int
	log_requests   int
	secret_leaked  bool
}

// emit_run_telemetry wires observe.Redactor + traces.Tracer + logs.Logger into
// otlphttp.Exporter, emitting correlated run spans/logs with secret sentinels redacted.
// When collector_down == true, verifies Collector unavailability never blocks or fails callers!
pub fn emit_run_telemetry(prof &Profile, run_label string, event_count u64, collector_down bool, secret_sentinel string) !TelemetryReport {
	wall := bclock.new_timestamp(1_735_689_600, 0, 0, .utc_z, 0, .manual)!
	mut mc := bclock.new_manual_clock(wall, 1_000_000)!
	defer {
		mc.destroy()
	}
	clk := observe.manual_clock_ref(mc)!

	mut id_gen := observe.new_id_generator(41)!
	defer {
		id_gen.destroy()
	}
	mut s_keys := ['password', 'token', 'secret', 'api_token']
	defer {
		unsafe { (&array(&s_keys)).free() }
	}
	mut red := observe.new_redactor(observe.RedactionConfig{
		policy:          errors.RedactionPolicy{
			sensitive_keys: s_keys
			replacement:    '[REDACTED]'
		}
		max_key_bytes:   64
		max_value_bytes: 256
		max_input_bytes: 1024
		value_overflow:  .truncate
	})!
	defer {
		red.destroy()
	}

	mut cap := &OtlpCaptureState{
		collector_down: collector_down
		sentinel:       secret_sentinel
	}
	defer {
		unsafe { free(cap) }
	}
	mut res_attrs := [
		otlphttp.ResourceAttr{
			key:   'edge.profile'
			value: prof.profile_name
		},
	]
	defer {
		unsafe { res_attrs.free() }
	}
	mut exp := otlphttp.new_exporter_with_config(otlphttp.Config{
		limits:         otlphttp.Limits{
			max_queue_bytes: prof.otlp_max_queue_bytes
			max_batch_bytes: prof.otlp_max_batch_bytes
			max_reply_bytes: prof.otlp_max_reply_bytes
			max_attempts:    prof.otlp_max_attempts
		}
		service_name:   'radoxv-edge-demo'
		scope_name:     'edge_demo.pipeline'
		scope_version:  '0.1.1'
		resource_attrs: res_attrs
		retry_base_ms:  1
		retry_max_ms:   5
		clock:          clk
		jitter_seed:    41
		sleep_fn:       otlp_noop_sleep_cb
		sleep_data:     unsafe { nil }
	}, otlphttp.TransportRef{
		send_fn:   otlp_transport_cb
		user_data: voidptr(cap)
	})!
	defer {
		exp.destroy()
	}

	mut tracer := traces.new_tracer(traces.TracerConfig{
		scope_name:          'edge_demo.pipeline'
		sampler:             traces.SamplerConfig{
			kind: .always_on
		}
		max_attrs_per_span:  8
		max_events_per_span: 4
		max_attrs_per_event: 4
		max_name_bytes:      128
		overflow:            .truncate
		redactor:            red.ref()!
		clock:               clk
		id_gen:              id_gen.ref()!
		sink:                exp.span_sink()!
	})!
	defer {
		tracer.destroy()
	}

	mut logger := logs.new_logger(logs.LoggerConfig{
		target:            'edge_demo.pipeline'
		min_level:         .info
		max_attrs:         8
		max_message_bytes: 256
		overflow:          .truncate
		redactor:          red.ref()!
		clock:             clk
		sink:              exp.log_sink()!
	})!
	defer {
		logger.destroy()
	}

	mut span := tracer.start_span(run_label, .internal)!
	defer {
		span.destroy()
	}
	span.set_attr(observe.attr_int('edge.events', i64(event_count)))!
	if secret_sentinel != '' {
		span.set_attr(observe.attr_str('api_token', secret_sentinel))!
	}
	tc := span.context()

	mut log_attrs := [
		observe.attr_str('edge.phase', run_label),
		observe.attr_str('user_password', if secret_sentinel != '' {
			secret_sentinel
		} else {
			'none'
		}),
	]
	defer {
		unsafe { log_attrs.free() }
	}
	logger.emit_with_trace(.info, tc, 'edge pipeline phase completed', log_attrs)!
	span.set_status(.ok, '')!
	span.end()!

	mono_src := mc.monotonic_source()!
	mut dctx := bctx.background_with_clock(mono_src)!
	// Drain non-blocking: ignore transport error if collector_down so domain never blocks!
	mut rep := otlphttp.ExportReport{}
	if r := exp.drain(mut dctx) {
		rep = r
	} else {
		errors.destroy_error(err)
		rep = exp.report()
	}
	return TelemetryReport{
		sent:           rep.sent
		rejected:       rep.rejected
		dropped_local:  rep.dropped_local
		failed_calls:   cap.failed_calls
		trace_requests: cap.trace_requests
		log_requests:   cap.log_requests
		secret_leaked:  cap.secret_leaked
	}
}
