# Module `edge_demo`

Root Layer-0 module (`edge_demo.v`, error codes `260001..260099`).

## Public Surface

- `pub const version = '0.2.0'`
- `pub const pinned_v_version = '0.5.3'`
- `pub const pinned_workflow_commit = '5309d4f66dfa646bd35dd25fee7a138ee4770799'`
- `pub const pinned_bom_commit = pinned_workflow_commit` *(deprecated alias)*
- `pub const build_deps_digest = $d('edge_deps_digest', 'unknown')`
- `pub const manifest_schema = 'radoxv.run.v1'`
- `pub struct BuildInfo` and `pub fn build_info() BuildInfo`
- `pub fn validate_error_range(code int) !`
