#!/usr/bin/env bash
# Build fleet from this checkout: the daemon (fleetd), the CLI (fleet) and, on
# macOS, the desktop app (fleet-gui). Optionally install them into a bin dir.
#
#   scripts/build.sh                    # release build into target/release
#   scripts/build.sh --install          # ...and copy into ~/.local/bin
#   scripts/build.sh --install /opt/bin # ...or into a directory of your choice
#   scripts/build.sh --debug --no-gui   # quick debug build, no desktop app
#   scripts/build.sh --ext-host         # include the extension worker (Linux and macOS)
#
# The three binaries are kept side by side because `fleet` and `fleet-gui`
# start `fleetd` from their own directory when it is not already running.
set -euo pipefail
cd "$(dirname "$0")/.."

usage() { sed -n '2,10p' "$0" | sed 's/^# \{0,1\}//'; }

profile=release
gui=auto
ext_host=no
install_dir=
while [ $# -gt 0 ]; do
  case "$1" in
    --debug) profile=debug ;;
    --no-gui) gui=no ;;
    --gui) gui=yes ;;
    --ext-host) ext_host=yes ;;
    --install)
      install_dir="$HOME/.local/bin"
      if [ $# -gt 1 ] && [ "${2#-}" = "$2" ]; then install_dir="$2"; shift; fi
      ;;
    -h|--help) usage; exit 0 ;;
    *) echo "build.sh: unknown option '$1'" >&2; usage >&2; exit 2 ;;
  esac
  shift
done

if ! command -v cargo >/dev/null; then
  echo "build.sh: cargo not found. Install Rust with rustup: https://rustup.rs" >&2
  exit 1
fi
# The desktop app is macOS-only for now (ARCHITECTURE section 13).
if [ "$gui" = auto ]; then
  if [ "$(uname -s)" = Darwin ]; then gui=yes; else gui=no; fi
fi
if [ "$gui" = yes ] && [ "$(uname -s)" = Darwin ] && ! xcode-select -p >/dev/null 2>&1; then
  echo "build.sh: the desktop app needs the Xcode Command Line Tools: xcode-select --install" >&2
  exit 1
fi

bins=(fleetd fleet)
packages=(-p fleetd -p fleet)
if [ "$gui" = yes ]; then
  bins+=(fleet-gui)
  packages+=(-p fleet-gui)
fi

flags=(--locked)
[ "$profile" = release ] && flags+=(--release)
target_dir="${CARGO_TARGET_DIR:-target}/$profile"
if [ "$ext_host" = yes ]; then
  case "$(uname -s)" in
    Darwin|Linux) ;;
    *) echo 'build.sh: --ext-host requires Linux or macOS' >&2; exit 1 ;;
  esac
  if [ -L "$target_dir/fleet-ext-host" ]; then
    echo 'build.sh: the extension worker must not be a symlink' >&2
    exit 1
  fi
  bins=(fleet-ext-host "${bins[@]}")
  packages+=(-p fleet-ext-host --features fleetd/ext-host)
fi

echo "==> building ${bins[*]} ($profile)"
# The build id (commit, and whether the tree is dirty) is computed by
# scripts/build-id.rs, which cargo re-runs only when the commit changes:
# touching it makes the dirty flag reflect this tree. (No rebuild follows when
# the id comes out the same.)
touch scripts/build-id.rs
cargo build "${flags[@]}" "${packages[@]}"

for bin in "${bins[@]}"; do
  [ -x "$target_dir/$bin" ] || { echo "build.sh: $target_dir/$bin was not produced" >&2; exit 1; }
  if [ "$ext_host" = yes ]; then
    if [ ! -f "$target_dir/$bin" ] || [ -L "$target_dir/$bin" ]; then
      echo "build.sh: $target_dir/$bin must be a regular file" >&2
      exit 1
    fi
    if [ -n "$install_dir" ] && { [ -L "$install_dir/$bin" ] || [ -d "$install_dir/$bin" ]; }; then
      echo "build.sh: refusing to replace a link or directory at $install_dir/$bin" >&2
      exit 1
    fi
  fi
done

# A daemon keeps running the binary it was started from, so installing new
# binaries leaves it stale. Say so when one started from $1 is running for the
# default data root; never restart it (it may be mid-turn).
note_stale_daemon() {
  local dir home pid exe
  dir=$(cd "$1" && pwd)
  home="${FLEET_HOME:-$HOME/.fleet}"
  [ -f "$home/run/daemon.json" ] || return 0
  pid=$(sed -n 's/.*"pid": *\([0-9][0-9]*\).*/\1/p' "$home/run/daemon.json" | head -n 1)
  [ -n "$pid" ] && kill -0 "$pid" 2>/dev/null || return 0
  exe=$(readlink "/proc/$pid/exe" 2>/dev/null || ps -p "$pid" -o comm= 2>/dev/null || true)
  exe=${exe% (deleted)}
  [ "$exe" = "$dir/fleetd" ] || return 0
  echo
  echo "note: fleetd (pid $pid) is still running the previous build."
  echo "      The person can run \`$dir/fleet daemon restart\` to switch (running sessions are"
  echo "      parked and continue on your next message; a turn in progress is cut off)."
}

if [ -n "$install_dir" ]; then
  mkdir -p "$install_dir"
  stage=$(mktemp -d "$install_dir/.fleet.XXXXXXXX")
  trap 'rm -rf "$stage"' EXIT
  for bin in "${bins[@]}"; do
    cp "$target_dir/$bin" "$stage/$bin"
    mv -f "$stage/$bin" "$install_dir/$bin"
  done
  echo "==> installed ${bins[*]} into $install_dir"
  case ":$PATH:" in
    *":$install_dir:"*) ;;
    *) echo "    note: $install_dir is not on your PATH; add it, e.g. export PATH=\"$install_dir:\$PATH\"" ;;
  esac
  where="$install_dir"
  note_stale_daemon "$install_dir"
else
  echo "==> built ${bins[*]} in $target_dir"
  where="$target_dir"
fi

echo
echo "Next:"
echo "  $where/fleet status          # starts the daemon"
[ "$gui" = yes ] && echo "  $where/fleet-gui            # the desktop app"
echo "  $where/fleet --help"
