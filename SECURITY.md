# Security Policy

## Supported Versions

| Version | Supported |
| :--- | :---: |
| `2.0.x` | Yes |
| `< 2.0.0` | No (upgrade to `2.0.x`) |

## Reporting a Vulnerability

Please report security vulnerabilities privately — **do not** open a public GitHub issue for unpatched security bugs.

- **Email:** `jc@creativeuncommonssoftware.com`
- **Subject prefix:** `[SECURITY]` + repository name and version
- **Include:** reproduction steps, affected module/commit, impact assessment, and any suggested fix.

## Response & Patching Targets

These are best-effort open-source maintainer targets (not a commercial SLA contract unless agreed separately):

- **Acknowledgment:** within **48 hours**
- **Triage & severity assessment:** within **5 business days**
- **Critical / High remediation target:** within **7 days** of confirmed reproduction
- **Medium / Low remediation:** next minor or patch release
- **Disclosure:** coordinated disclosure once a fix and regression test are published on `main` and tagged.

## Supply-Chain & SBOM Provenance

- Core Python runtime packages use **zero third-party runtime dependencies** (Python standard library only, AST-verified via `zerostack doctor`).
- Rust parity crates (`*-rs`) declare explicit locked dependencies in `Cargo.lock`.
- Offline **CycloneDX 1.5** and **SPDX 2.3** SBOMs for `ZeroStack v2.0.0` are published under `sbom/` and attached to GitHub Releases.

## Honest Scope & Boundary Statement

ZeroStack provides technical control-plane software (policy enforcement, masking, read-only SQL defense-in-depth, egress pinning, budgets, killswitch, HITL, audit outbox, and golden evals). It does **not** hold SOC 2, ISO 27001, HIPAA, PCI-DSS, or FedRAMP certifications by itself; enterprise deployments must supply their own IdP, TLS termination, KMS/HSM, OS/VM sandbox isolation, database least-privilege roles, and organizational attestation (`externally_attested` in `zerostack arb-report`).
