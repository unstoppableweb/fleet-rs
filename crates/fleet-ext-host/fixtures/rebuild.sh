#!/bin/sh
set -eu
cd "$(dirname "$0")"
case "$(wasm-tools --version)" in
  'wasm-tools 1.264.0 '*) ;;
  *) echo 'Use wasm-tools 1.264.0.' >&2; exit 1 ;;
esac
for name in guest refused; do
  wasm-tools parse "$name.wat" -o "$name.wasm"
  wasm-tools validate "$name.wasm"
done
wasm-tools component targets --world extension ../../../wit guest.wasm
shasum -a 256 guest.wasm refused.wasm > SHA256SUMS
