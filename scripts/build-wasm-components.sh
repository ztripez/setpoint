#!/usr/bin/env bash
# @locus component: setpoint.reference_build
# @locus depends: setpoint.module_tooling
# @locus depends: setpoint.label_guest

# Build reference policies through the same toolchain used by external modules.
set -euo pipefail
cd "$(dirname "$0")/.."
wasm_target_dir="${CARGO_TARGET_DIR:-$PWD/target}"
mkdir -p "$wasm_target_dir/wasm-components"
wasm_target_dir="$(cd "$wasm_target_dir" && pwd)"
for policy in artist-first title-first; do
    features=()
    if [[ "$policy" == title-first ]]; then features=(--features title-first); fi
    artifact="$(cargo run --quiet --locked -p cargo-setpoint -- build \
        --manifest-path consumers/wasm-labels/guest/Cargo.toml \
        --target-dir "$wasm_target_dir/guest" \
        --out-dir "$wasm_target_dir/setpoint" "${features[@]}")"
    # Stable demo filenames are convenience copies; durable requests pin their bytes.
    cp "$artifact/module.wasm" "$wasm_target_dir/wasm-components/$policy.wasm"
done
