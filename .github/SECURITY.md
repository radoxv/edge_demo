# Security Policy

## Supported Versions

| Version | Security support |
| --- | --- |
| Current default branch (`main`) | Best-effort triage |
| Latest tagged release (see `v.mod` / Releases) | Security fixes as available |

## Reporting a Vulnerability

Do not disclose vulnerability details in public issues, discussions, or pull requests.
Use [GitHub Private Vulnerability Reporting](https://github.com/radoxv/edge_demo/security/advisories/new).
If private reporting is unavailable, follow the organization-level
[Security Policy](https://github.com/radoxv/.github/blob/main/SECURITY.md).

Include the affected version or commit, OS and architecture, V version (`v version`),
a minimal reproduction, and the impact and conditions needed to trigger it.
Sanitize attachments and logs before uploading.

## Security Model

- Verification runs offline with the pinned V toolchain; set
  `V_C_ERROR_BUG_REPORT_DISABLED=1` for direct V builds so compile snippets
  are not sent externally.
- Verify checksums for pinned toolchains, bridges, and release artifacts.
  Missing or invalid pins, approvals, or evidence fail closed.
- See [`docs/governance.md`](../docs/governance.md) and
  [`docs/release.md`](../docs/release.md) for repository controls.
