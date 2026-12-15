# Release Checklist — `radoxv/edge_demo`

1. Verify all pins: `.v-version` (`0.5.3`), `tools/v-commit`, `vlint.toml`
   (72 rules), `tools/drift/cli-version` (`0.15.0`), and
   `.github/workflows/ci.yml` (`v_deps` and workflow SHA). Run local gates:
   `V_C_ERROR_BUG_REPORT_DISABLED=1 make check`, `python3 tests/restart_driver.py`,
   and `v -os windows -check cmd/edge`.
2. Obtain explicit owner review and approval on `.drift/config.toml` and all
   four contracts under `.drift/contracts/` (`drift approve` executed strictly
   by the owner). Verify `make drift-gate` passes green with `0` survived mutants.
3. Verify green GitHub Actions CI (`ci / ci-gate`) on both `ubuntu-latest` and
   `windows-latest`, then apply branch/tag rulesets with
   `tools/harden-github-repo.sh --repo radoxv/edge_demo --ci-check "ci / ci-gate"`.
4. Build the reproducible source release archive and `SHA256SUMS` via
   `make package`, verifying `sha256sum --strict -c .build/dist/SHA256SUMS` and
   confirming zero `.drift/` entries and zero `.sha256` sidecars in `.build/dist`.
5. Confirm `CHANGELOG.md`, `README.md`, and `docs/evidence.md` match `HEAD`
   before creating the annotated `v0.1.0` tag and GitHub Release.
