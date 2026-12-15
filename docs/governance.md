# Governance

- **Maintainer / Approver:** Lukasz Radkiewicz (`rad-ox`).
- **Behaviour Contract Authority:** `.drift/config.toml` and all files under
  `.drift/contracts/*.toml` require explicit owner consent (`drift approve`).
  Automated workflows and contributors never approve contracts on the owner's
  behalf.
- **Tooling & BOM Discipline:** Compiler version (`.v-version`, `tools/v-commit`),
  linter policy (`vlint.toml`), DRIFT CLI pin (`tools/drift/cli-version`), and
  reusable CI/release workflow commits (`.github/workflows/ci.yml`,
  `.github/workflows/release.yml`) are pinned explicitly and checked on every PR.
- **Mechanism / Policy Separation:** Workload counts, storage budgets, MQTT
  limits, and OTLP bounds live strictly in named profile files (`profiles/*.toml`)
  rather than hidden defaults in code.
