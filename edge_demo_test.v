module edge_demo

import base.errors

fn test_build_info_and_error_range() ! {
	bi := build_info()
	assert bi.version == version
	assert bi.v_version == pinned_v_version
	assert bi.workflow_commit == pinned_workflow_commit
	assert bi.deps_digest == build_deps_digest
	assert bi.bom_commit == 'unknown'
	assert bi.manifest_schema == manifest_schema

	validate_error_range(260000)!
	validate_error_range(261999)!
	if _ := validate_error_range(259999) {
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_config
		errors.destroy_error(err)
	}
	if _ := validate_error_range(262000) {
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_config
		errors.destroy_error(err)
	}
}
