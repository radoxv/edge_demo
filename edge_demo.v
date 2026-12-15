// Module edge_demo is the root module of the reproducible Radox Edge consumer
// unifying transactional outbox/inbox (edge_demo.outbox), MQTT 5.0 relay
// (edge_demo.relay), CRDT peer anti-entropy sync (edge_demo.peers), and
// deterministic telemetry/windowing/manifest pipeline (edge_demo.pipeline).
module edge_demo

import base.errors

// version matches v.mod.
pub const version = '0.1.1'

// pinned_v_version matches .v-version.
pub const pinned_v_version = '0.5.3'

// pinned_bom_commit matches the pinned CI/release workflow commit SHA.
pub const pinned_bom_commit = '4fbeb81f79b3c6e5c6227416cc13dafcedaaaef2'

// manifest_schema identifies the canonical verify JSON output schema.
pub const manifest_schema = 'radoxv.run.v1'

// Local stable error codes for root module edge_demo (260001..260099).
pub const err_invalid_config = 260001
pub const err_uninitialized = 260002

// BuildInfo reports pinned version and BOM metadata for reproducible edge runs.
pub struct BuildInfo {
pub:
	version         string
	v_version       string
	bom_commit      string
	manifest_schema string
}

// build_info returns the immutable compile-time BuildInfo for edge_demo.
pub fn build_info() BuildInfo {
	return BuildInfo{
		version:         version
		v_version:       pinned_v_version
		bom_commit:      pinned_bom_commit
		manifest_schema: manifest_schema
	}
}

// validate_error_range verifies that code falls within edge_demo's allocated range 260000..261999.
pub fn validate_error_range(code int) ! {
	if code < 260000 || code > 261999 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'error code outside edge_demo range 260000..261999')
	}
}
