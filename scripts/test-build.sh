#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
root=$(mktemp -d)
trap 'rm -rf "$root"' EXIT
export CARGO_TARGET_DIR="$root/target" FLEET_HOME="$root/home"
export PATH="$root/bin:$PATH"
out="$CARGO_TARGET_DIR/debug"
mkdir -p "$root/bin" "$root/scripts" "$out"
cp scripts/build.sh "$root/scripts/"
printf '%s\n' '#!/bin/sh' 'echo "$@" > "$CARGO_TARGET_DIR/args"' > "$root/bin/cargo"
for file in "$root/bin/fleet-ext-host" "$out/fleetd" "$out/fleet" "$out/fleet-ext-host"; do
  echo "$file" > "$file"
done
chmod +x "$root/bin/"* "$out/"*

build() {
  bash "$root/scripts/build.sh" --debug --no-gui --install "$@"
}

build "$root/plain"
[[ $(cat "$CARGO_TARGET_DIR/args") != *ext-host* ]]
[[ -x "$root/plain/fleetd" && ! -e "$root/plain/fleet-ext-host" && ! -L "$root/plain/fleet-ext-host" ]]
build "$root/with host" --ext-host
args=$(cat "$CARGO_TARGET_DIR/args")
[[ $args == *'-p fleet-ext-host'* && $args == *'--features fleetd/ext-host'* ]]
for bin in fleetd fleet fleet-ext-host; do
  [[ -x "$root/with host/$bin" && ! -L "$root/with host/$bin" ]]
  cmp "$out/$bin" "$root/with host/$bin"
done

mv "$out/fleet-ext-host" "$root/saved"
if build "$root/missing" --ext-host; then exit 1; fi
ln -s "$root/saved" "$out/fleet-ext-host"
if build "$root/linked" --ext-host; then exit 1; fi
[[ ! -e "$root/missing/fleetd" && ! -e "$root/linked/fleetd" ]]
mv "$root/saved" "$out/fleet-ext-host"
ln -s "$root/bin/fleet-ext-host" "$root/plain/fleet-ext-host"
if build "$root/plain" --ext-host; then exit 1; fi
[[ -L "$root/plain/fleet-ext-host" ]]
printf '%s\n' '#!/bin/sh' 'echo unsupported' > "$root/bin/uname"
chmod +x "$root/bin/uname"
if build "$root/unsupported" --ext-host; then exit 1; fi
[[ ! -e "$root/unsupported/fleetd" ]]
