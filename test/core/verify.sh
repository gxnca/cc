#!/bin/bash
# Checks that every LAN reaches every other one in the running CORE session
# (PDF section 5.1: "confirm it with ping and traceroute"). Run inside the VM.
#
#   ./verify.sh [session-dir]     default: newest /tmp/pycore.*
set -u
dir=${1:-$(ls -dt /tmp/pycore.* 2>/dev/null | head -1)}
[ -d "$dir" ] || { echo "no CORE session dir found (is the session started?)" >&2; exit 2; }
echo "session dir: $dir"

# innode NODE CMD...: run a command inside a CORE node
innode() { local n=$1; shift; sudo vcmd -c "$dir/$n" -- "$@"; }

fail=0
check() { # from-node to-ip label
	if innode "$1" ping -c 2 -W 2 "$2" >/dev/null 2>&1; then
		printf '  ok    %-8s -> %-12s (%s)\n' "$1" "$2" "$3"
	else
		printf '  FAIL  %-8s -> %-12s (%s)\n' "$1" "$2" "$3"; fail=1
	fi
}

echo "ping across LANs:"
check pub1  10.0.3.20 "pub1 -> broker1 (over L1)"
check pub1  10.0.4.20 "pub1 -> broker2"
check pub1  10.0.5.20 "pub1 -> broker3"
check sub1  10.0.3.20 "sub1 -> broker1"
check sub1  10.0.4.20 "sub1 -> broker2"
check sub1  10.0.5.20 "sub1 -> broker3"
check broker1 10.0.4.20 "broker1 -> broker2"
check broker2 10.0.5.20 "broker2 -> broker3"
check broker1 10.0.5.20 "broker1 -> broker3 (ring, via r1 or r3)"
check pub1  10.0.2.31 "pub1 -> sub1 (both on r1, different LANs)"

echo "traceroute pub1 -> broker1 (expect r1 then r2 over L1):"
innode pub1 traceroute -n -w 1 10.0.3.20
echo "traceroute broker1 -> broker3:"
innode broker1 traceroute -n -w 1 10.0.5.20

[ $fail -eq 0 ] && echo "ALL OK" || echo "SOME CHECKS FAILED (wait for OSPF, or see topology)"
exit $fail
