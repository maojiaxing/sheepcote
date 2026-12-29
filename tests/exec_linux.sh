#!/bin/sh
# Sheepcote-only Turn Execution regression. No external checkout or real agent.
set -eu
cd "$(dirname "$0")/.."
[ "$(uname -s)" = Linux ] || { echo 'Linux required' >&2; exit 1; }
node --version
node --check crates/sheepcote-runtime/tests/fixtures/managed_acp.cjs

export CARGO_PROFILE_TEST_DEBUG=0 CARGO_PROFILE_DEV_DEBUG=0 CARGO_INCREMENTAL=0
cargo test --offline --locked -p sheepcote-proto
cargo test --offline --locked -p sheepcote-runtime --lib --test managed_acp \
    --test turn_execution_v1 --test agent_harness_acp --test cloud_worker_architecture -- --skip real_pi_
cargo test --offline --locked -p sheepcote --test parity_stage2_stub --test exec_linux
