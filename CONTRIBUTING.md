# Contributing to Creative UnCommons / ZeroStack

Thank you for contributing! All ZeroStack repositories are dual-licensed under **`MIT OR Apache-2.0`**.

## Core Engineering Rules

1. **Zero third-party Python runtime dependencies:** Core Python modules (`zerostack/`, `zeroguard-py/`, `zeromcp-py/`, `zeroleak-py/`, `zeroloop-py/`, `hypergate-py/`, `agenttrace-py/`) must remain 100% Python Standard Library (`>= 3.10`). Do not add `pip` runtime dependencies.
2. **No unapproved Cargo crates:** Keep Rust parity crates (`*-rs`) minimal and offline-testable (`cargo test --offline`).
3. **Fail-closed security invariants:** Never weaken policy checks, egress pinning, surrogate egress guards, RFC 8785 digests, or AST SQL validation. Add regression tests for every fix.
4. **Honest claims:** Do not claim external certifications, guaranteed vendor invoice caps, or non-repudiation on HMAC receipts.

## Pre-PR Verification

```bash
# Python conformance suite (from ZeroStack root)
python3 scripts/zerostack-check

# ZeroGuard Python + Rust parity (from ZeroGuard root)
python3 -m unittest tests/test_zeroguard.py -v
cd zeroguard-rs && cargo test --offline && cargo test --offline --release
```

## License

By submitting a pull request, you agree that your contributions will be licensed under both the [MIT License](LICENSE-MIT) and the [Apache License 2.0](LICENSE-APACHE).
