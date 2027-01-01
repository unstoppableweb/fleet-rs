#!/bin/sh
set -eu
cd "$(dirname "$0")"
case "$(wasm-tools --version)" in
  'wasm-tools 1.264.0 '*) ;;
  *) echo 'Use wasm-tools 1.264.0.' >&2; exit 1 ;;
esac
export RUSTFLAGS="${RUSTFLAGS:-} --remap-path-prefix=${CARGO_HOME:-$HOME/.cargo}=/cargo --remap-path-prefix=$PWD=/checklist"
target=${CARGO_TARGET_DIR:-../../../target}
cargo build --locked --release --target wasm32-unknown-unknown --target-dir "$target"
wasm-tools component new "$target/wasm32-unknown-unknown/release/checklist.wasm" -o ../checklist/extension.wasm
wasm-tools component targets --world saved-extension ../../../wit ../checklist/extension.wasm
