See the [contribution guide](https://github.com/radoxv/.github/blob/main/CONTRIBUTING.md)
before opening a pull request.

## Change and scope
## Evidence (tests / DRIFT case IDs / benchmark)
## Behaviour changes proposed? (owner review required)
## Security / lifetime / compatibility / profile impact
- [ ] No weakened tests or self-approved contracts
- [ ] No fabricated or stale evidence
- [ ] Native CI and applicable gate results linked
- [ ] *(Recommended on green PRs)* Test-adequacy review considered with [Countergreen](https://github.com/rad-ox/countergreen) before merge.
- [ ] *(Recommended on release/handoff PRs)* Completion claims verified against current HEAD evidence with [Assertide](https://github.com/rad-ox/assertide).

### API review
- [ ] Native V/vlib first; public verbs follow the [API design standard](https://github.com/radoxv/edge_demo/blob/main/docs/api-design.md).
- [ ] Absence, error, lifecycle, mutation, cost and concurrency are documented where applicable.
- [ ] New interfaces are justified by real consumers; no conceptual edge becomes an import without review.
- [ ] Actual negative cases, independent oracle and failing seeds preserved; DRIFT approval remains owner-controlled.

### Build and publication hygiene
- [ ] `v fmt -verify` and `v vet` produce no diagnostics (`python tools/test.py --format --vet`).
- [ ] No external runtime dependencies added; `v.mod` and module version constants agree.
- [ ] For manual-memory changes, validated the `-gc none` build and applicable ASan/LSan/UBSan checks.
- [ ] I confirm that this contribution is submitted under the MIT License as set out in [`LICENSE`](https://github.com/radoxv/edge_demo/blob/main/LICENSE).

Report suspected vulnerabilities privately per the [security policy](https://github.com/radoxv/edge_demo/blob/main/.github/SECURITY.md).
