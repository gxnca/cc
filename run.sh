#!/bin/bash
# Entry point used by the test bench:
#   ./run.sh broker|publisher|subscriber --id <id> --config <absolute path>
# Compiles src/ (only when needed, and only once even if three roles start at
# the same time), then replaces itself with the compiled binary.
set -euo pipefail

# Resolve our own directory; never assume the caller's working directory.
here=$(cd "$(dirname "$0")" && pwd)

# Never let `go` download a toolchain: the grading machine has no network.
export GOTOOLCHAIN=local

# The build cache defaults to ~/.cache/go-build; fall back to /tmp if HOME is
# unset or its cache dir is not writable.
if [ -z "${GOCACHE:-}" ]; then
	cache="${XDG_CACHE_HOME:-${HOME:-/nonexistent}/.cache}/go-build"
	if ! mkdir -p "$cache" 2>/dev/null || [ ! -w "$cache" ]; then
		export GOCACHE="/tmp/cc-gocache-$(id -u)"
	fi
fi

# Put the binary next to us if we can write there, else in a per-checkout
# directory under /tmp (keyed by a checksum of $here so copies don't collide).
bindir="$here/bin"
if ! mkdir -p "$bindir" 2>/dev/null || [ ! -w "$bindir" ]; then
	bindir="/tmp/cc-$(id -u)-$(printf %s "$here" | cksum | cut -d' ' -f1)/bin"
	mkdir -p "$bindir"
fi
bin="$bindir/cc"

# mkdir is atomic and needs nothing beyond coreutils; flock may not be on the
# grading image. A lock older than any real build was left by a killed build.
# Its age decides, not a PID: nodes may not share a PID namespace.
lock="$bindir/.build.lock.d"
stale_lock_minutes=5

# Stale if the binary is missing or anything under src/ (files or directories,
# so deletions count too) is newer than it.
needs_build() {
	[ ! -x "$bin" ] || [ -n "$(find "$here/src" -newer "$bin" -print -quit)" ]
}

if needs_build; then
	# The three roles may start at the same instant. The first mkdir wins and
	# builds; the others wait, and stop waiting as soon as the binary is fresh.
	# The subshell releases the lock before `exec` below.
	(
		until mkdir "$lock" 2>/dev/null; do
			needs_build || exit 0
			if [ -n "$(find "$lock" -maxdepth 0 -mmin +"$stale_lock_minutes" -print 2>/dev/null)" ]; then
				rmdir "$lock" 2>/dev/null || true
			fi
			sleep 0.1
		done
		trap 'rm -f "${tmp:-}"; rmdir "$lock" 2>/dev/null || true' EXIT
		if needs_build; then
			echo "run.sh: building $bin" >&2
			# Build to a temp file in the same directory, then rename: mv within
			# one filesystem is atomic, so nobody ever execs a half-written binary.
			tmp=$(mktemp "$bindir/.cc.XXXXXX")
			(cd "$here/src" && go build -o "$tmp" .)
			mv -f "$tmp" "$bin"
		fi
	)
fi

# exec replaces this shell with the binary (same PID, same process group), so
# the test bench's SIGTERM/SIGSTOP/SIGCONT reach the real process directly.
exec "$bin" "$@"
