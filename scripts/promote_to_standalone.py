#!/usr/bin/env python3
"""
ZeroLoop Standalone Promotion Engine
====================================
Lifts ZeroLoop from the incubator into a pristine standalone repository.
"""

import sys
import os
import shutil
import subprocess
import argparse

INCUBATOR_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
WORKSPACE_ROOT = os.path.dirname(os.path.dirname(INCUBATOR_ROOT))
ROOT_WORKFLOW = os.path.join(WORKSPACE_ROOT, ".github", "workflows", "zeroloop_release.yml")

EXCLUDE_NAMES = {
    "__pycache__",
    ".DS_Store",
    "promote_to_standalone.py",
    "review_consensus_sentinel.py",
    "claude_cli_bridge.py",
    "codex_cli_bridge.py",
    "target",
    "dist",
}


def copy_tree_filtered(src_dir: str, dst_dir: str):
    os.makedirs(dst_dir, exist_ok=True)
    for entry in os.listdir(src_dir):
        if entry in EXCLUDE_NAMES or entry.endswith(".pyc"):
            continue
        s_path = os.path.join(src_dir, entry)
        d_path = os.path.join(dst_dir, entry)
        if os.path.isdir(s_path):
            copy_tree_filtered(s_path, d_path)
        else:
            shutil.copy2(s_path, d_path)


def normalize_text_file(file_path: str, replacements: list):
    if not os.path.exists(file_path):
        return
    with open(file_path, "r", encoding="utf-8") as f:
        content = f.read()
    for target, repl in replacements:
        content = content.replace(target, repl)
    with open(file_path, "w", encoding="utf-8") as f:
        f.write(content)


def main():
    parser = argparse.ArgumentParser(description="Promote ZeroLoop to a standalone open-source repository.")
    parser.add_argument(
        "--dest",
        default=os.path.abspath(os.path.join(WORKSPACE_ROOT, "dist_promoted", "ZeroLoop")),
        help="Target destination directory (default: dist_promoted/ZeroLoop)"
    )
    parser.add_argument(
        "--remote",
        default="git@github.com:creativeuncommons/ZeroLoop.git",
        help="Remote Git repository URL (default: git@github.com:creativeuncommons/ZeroLoop.git)"
    )
    parser.add_argument("--no-git", action="store_true", help="Skip git repository initialization")
    parser.add_argument("--no-test", action="store_true", help="Skip running tests in exported destination")
    parser.add_argument("--skip-byzantine-gate", action="store_true", help="Emergency override: skip mandatory Tri-Mode Byzantine Consensus Gate")

    args = parser.parse_args()
    dest = os.path.abspath(args.dest)

    print(f"🚀 Promoting ZeroLoop to standalone repository -> {dest}\n")

    if os.path.exists(dest):
        shutil.rmtree(dest)
    os.makedirs(dest, exist_ok=True)

    print("📦 Copying ZeroLoop source trees...")
    copy_tree_filtered(INCUBATOR_ROOT, dest)

    # Stage standalone GitHub Actions workflow
    print("⚙️ Staging .github/workflows/release.yml...")
    dest_workflow_dir = os.path.join(dest, ".github", "workflows")
    os.makedirs(dest_workflow_dir, exist_ok=True)
    dest_workflow = os.path.join(dest_workflow_dir, "release.yml")
    if os.path.exists(ROOT_WORKFLOW):
        shutil.copy2(ROOT_WORKFLOW, dest_workflow)
        normalize_text_file(dest_workflow, [
            ("0_Projects/ZeroLoop/", ""),
        ])
    else:
        # Create standard release workflow
        workflow_content = """name: ZeroLoop CI/CD & Release

on:
  push:
    branches: [ main ]
    tags: [ 'v*' ]
  pull_request:
    branches: [ main ]

jobs:
  python-test:
    name: Python Conformance & Unit Tests
    runs-on: ubuntu-latest
    strategy:
      matrix:
        python-version: ["3.10", "3.11", "3.12"]
    steps:
      - uses: actions/checkout@v4
      - name: Set up Python ${{ matrix.python-version }}
        uses: actions/setup-python@v5
        with:
          python-version: ${{ matrix.python-version }}
      - name: Run CI Conformance Grader
        run: python scripts/zeroloop-check --audit
      - name: Run Core Tests
        run: python tests/test_zeroloop.py
      - name: Run Integration Bridge Tests
        run: python tests/test_bridges.py

  rust-test:
    name: Rust Core Build & Conformance Tests
    runs-on: ${{ matrix.os }}
    strategy:
      matrix:
        os: [ubuntu-latest, macos-latest]
    steps:
      - uses: actions/checkout@v4
      - name: Set up Rust toolchain
        uses: dtolnay/rust-toolchain@stable
      - name: Check Rust Crate
        run: cd zeroloop-rs && cargo check
      - name: Build Release Binary
        run: cd zeroloop-rs && cargo build --release
"""
        with open(dest_workflow, "w", encoding="utf-8") as wf:
            wf.write(workflow_content)

    if not args.no_test:
        print("\n🧪 Running verification test suites in standalone export...")
        res1 = subprocess.run([sys.executable, os.path.join(dest, "tests", "test_zeroloop.py")], cwd=dest, capture_output=True, text=True)
        if res1.returncode != 0:
            print(f"❌ Core test failed:\n{res1.stderr}")
            sys.exit(1)
        res2 = subprocess.run([sys.executable, os.path.join(dest, "tests", "test_bridges.py")], cwd=dest, capture_output=True, text=True)
        if res2.returncode != 0:
            print(f"❌ Bridges test failed:\n{res2.stderr}")
            sys.exit(1)
        print("  ✅ All verification suites PASSED.")

    # Mandatory Tri-Mode Byzantine Consensus Gate Check
    if not args.skip_byzantine_gate:
        print("\n🏛️  Running Mandatory Tri-Mode Byzantine Consensus Gate (Code, Doc, UX)...")
        sentinel_path = os.path.join(INCUBATOR_ROOT, "review_consensus_sentinel.py")
        audits = [
            ("code", os.path.join(INCUBATOR_ROOT, "zeroloop-py", "zeroloop.py"), "ZeroLoop Core State Machine"),
            ("doc", os.path.join(INCUBATOR_ROOT, "USAGE.md"), "ZeroLoop USAGE Manual"),
            ("ux", os.path.join(INCUBATOR_ROOT, "scripts", "zeroloop-check"), "ZeroLoop CI Grader CLI"),
        ]
        for mode, target, title in audits:
            if not os.path.exists(target):
                continue
            print(f"  🔍 Auditing Mode {mode.upper()}: {title}...")
            res = subprocess.run(
                [sys.executable, sentinel_path, target, "--mode", mode, "--title", title],
                cwd=INCUBATOR_ROOT,
                capture_output=True,
                text=True
            )
            if res.returncode != 0:
                print(f"  ❌ BYZANTINE GATE REJECTED on Mode {mode.upper()}:\n{res.stdout}\n{res.stderr}")
                print(f"\n🛑 Standalone Promotion Aborted: ZeroLoop failed Mode {mode.upper()} Byzantine Consensus.")
                sys.exit(1)
            print(f"  ✅ Mode {mode.upper()} Approved by Byzantine Council.")
        print("  🎉 All 3 Byzantine Review Modes APPROVED (Code, Doc, UX).")
    else:
        print("\n⚠️ WARNING: Tri-Mode Byzantine Consensus Gate skipped via --skip-byzantine-gate flag.")

    if not args.no_git:
        print("\n🌱 Initializing pristine Git repository...")
        subprocess.run(["git", "init", "-b", "main"], cwd=dest, check=True, capture_output=True)
        subprocess.run(["git", "add", "."], cwd=dest, check=True)
        subprocess.run(["git", "commit", "-m", "feat: initial open-source release of ZeroLoop (v0.1.0)"], cwd=dest, check=True, capture_output=True)
        subprocess.run(["git", "tag", "v0.1.0"], cwd=dest, check=True)
        subprocess.run(["git", "remote", "add", "origin", args.remote], cwd=dest, check=True)
        print("  ✅ Pristine Git repository initialized with commit & tag v0.1.0.")

    print("\n" + "=" * 60)
    print("🎉 ZeroLoop STANDALONE PROMOTION COMPLETE")
    print(f"Export Location: {dest}")
    print("\nNext steps to publish:")
    print(f"  cd {dest} && git push -u origin main && git push origin v0.1.0")
    print("=" * 60)


if __name__ == "__main__":
    main()
