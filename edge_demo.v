// Module edge_demo is the root module of the reproducible Radox Edge consumer
// unifying transactional outbox/inbox (edge_demo.outbox), MQTT 5.0 relay
// (edge_demo.relay), CRDT peer anti-entropy sync (edge_demo.peers), and
// deterministic telemetry/windowing/manifest pipeline (edge_demo.pipeline).
module edge_demo

import base.errors

// version matches v.mod.
pub const version = '0.2.0'

// pinned_v_version matches .v-version.
pub const pinned_v_version = '0.5.3'

// pinned_workflow_commit matches the pinned shared CI/release workflow commit SHA.
pub const pinned_workflow_commit = '5309d4f66dfa646bd35dd25fee7a138ee4770799'

// pinned_bom_commit is a deprecated compatibility alias of pinned_workflow_commit.
// A library source file cannot pin a future distribution BOM commit; pass the consumer
// BOM commit explicitly to `edge verify --bom-commit <sha>` at runtime.
pub const pinned_bom_commit = pinned_workflow_commit

// build_deps_digest is an optional compile-time SHA-256 digest of resolved dependencies,
// injected via `-d edge_deps_digest=<64-hex>` (defaults to 'unknown' on isolated builds).
pub const build_deps_digest = $d('edge_deps_digest', 'unknown')

// manifest_schema identifies the canonical verify JSON output schema.
pub const manifest_schema = 'radoxv.run.v1'

// Local stable error codes for root module edge_demo (260001..260099).
pub const err_invalid_config = 260001
pub const err_uninitialized = 260002

// BuildInfo reports pinned version, workflow, and build-time provenance metadata.
pub struct BuildInfo {
pub:
	version         string
	v_version       string
	workflow_commit string
	deps_digest     string
	bom_commit      string
	manifest_schema string
}

// build_info returns the immutable compile-time BuildInfo for edge_demo.
pub fn build_info() BuildInfo {
	return BuildInfo{
		version:         version
		v_version:       pinned_v_version
		workflow_commit: pinned_workflow_commit
		deps_digest:     build_deps_digest
		bom_commit:      'unknown'
		manifest_schema: manifest_schema
	}
}

// validate_error_range verifies that code falls within edge_demo's allocated range 260000..261999.
pub fn validate_error_range(code int) ! {
	if code < 260000 || code > 261999 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'error code outside edge_demo range 260000..261999')
	}
}
