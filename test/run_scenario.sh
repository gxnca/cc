#!/bin/bash
# Runs the test scenarios locally, with broker1, pub1 and sub1 on loopback.
#
#   test/run_scenario.sh <scenario>... | all
#
# Deletes bin/, starts the three roles together through run.sh, stops sub1 if the
# scenario asks for it, waits for everyone to finish and checks the results.
# Output goes to /tmp/cc-tp2-test/<scenario>/, or to $CC_TEST_OUT if it is set.
set -uo pipefail

repo=$(cd "$(dirname "$0")/.." && pwd)
scenarios_dir="$repo/test/scenarios"
out_root="${CC_TEST_OUT:-/tmp/cc-tp2-test}"
all_scenarios=(first-publication burst loss short-freeze long-freeze)
roles=(broker1 pub1 sub1)
declare -A role_kind=([broker1]=broker [pub1]=publisher [sub1]=subscriber)

now_ms() { date +%s%3N; }

# seconds_ms FILE KEY: reads a key in seconds from a config and prints it in ms
seconds_ms() {
	awk -F= -v key="$2" '
		{ name = $1; gsub(/[ \t]/, "", name) }
		name == key { value = $2; sub(/#.*/, "", value); printf "%d\n", value * 1000; exit }
	' "$1"
}

run_one() {
	local name=$1
	local scenario_dir="$scenarios_dir/$name"
	if [ ! -f "$scenario_dir/scenario.env" ]; then
		echo "unknown scenario: $name" >&2
		return 2
	fi
	local description="" g2_topics="" freeze_after_lines="" freeze_seconds=""
	source "$scenario_dir/scenario.env"

	local out="$out_root/$name"
	rm -rf "$out"
	mkdir -p "$out"
	echo "=== $name: $description"
	if tc qdisc show dev lo 2>/dev/null | grep -q netem; then
		echo "    lo: $(tc qdisc show dev lo | grep netem)"
	fi

	# The configs have CORE addresses, so we use copies pointing to 127.0.0.1 and logging to $out
	local role
	for role in "${roles[@]}"; do
		sed -e 's/10\.0\.3\.20/127.0.0.1/g' -e "s|/tmp/tp2/|$out/|" "$scenario_dir/$role.conf" >"$out/$role.conf"
	done
	local broker_duration_ms sub_duration_ms evict_after_ms
	broker_duration_ms=$(seconds_ms "$out/broker1.conf" duration)
	sub_duration_ms=$(seconds_ms "$out/sub1.conf" duration)
	evict_after_ms=$(seconds_ms "$out/broker1.conf" evict_after)

	# Like the test bench: no binary yet, all three at the same time, from another folder
	rm -rf "$repo/bin"
	cd "$out" || return 2
	local -A pid started_ms ended_ms exit_code
	for role in "${roles[@]}"; do
		started_ms[$role]=$(now_ms)
		"$repo/run.sh" "${role_kind[$role]}" --id "$role" --config "$out/$role.conf" >"$out/$role.stderr" 2>&1 &
		pid[$role]=$!
	done

	# run.sh uses exec, so once sub1 is logging its pid is the subscriber itself
	local freezer=""
	if [ -n "$freeze_seconds" ]; then
		(
			give_up=$(($(now_ms) + 60000))
			until [ -f "$out/sub1.log" ] && [ "$(wc -l <"$out/sub1.log")" -ge "$freeze_after_lines" ]; do
				[ "$(now_ms)" -lt "$give_up" ] || exit 0
				sleep 0.05
			done
			now_ms >"$out/freeze_start_ms"
			kill -STOP "${pid[sub1]}"
			sleep "$freeze_seconds"
			kill -CONT "${pid[sub1]}"
		) &
		freezer=$!
	fi

	# Kill anything still running 60 s after the longest duration (stderr hidden to avoid a "Terminated" message)
	local limit_seconds=$(((broker_duration_ms > sub_duration_ms ? broker_duration_ms : sub_duration_ms) / 1000 + 60))
	(
		sleep "$limit_seconds"
		kill -CONT "${pid[sub1]}"
		kill -KILL "${pid[@]}"
	) 2>/dev/null &
	local watchdog=$!

	local finished status running
	while :; do
		running=()
		for role in "${roles[@]}"; do
			[ -n "${exit_code[$role]:-}" ] || running+=("${pid[$role]}")
		done
		[ ${#running[@]} -gt 0 ] || break
		wait -n -p finished "${running[@]}"
		status=$?
		for role in "${roles[@]}"; do
			if [ "${pid[$role]}" = "$finished" ]; then
				exit_code[$role]=$status
				ended_ms[$role]=$(now_ms)
			fi
		done
	done
	pkill -P "$watchdog" 2>/dev/null
	kill "$watchdog" 2>/dev/null
	wait "$watchdog" 2>/dev/null
	[ -z "$freezer" ] || wait "$freezer" 2>/dev/null

	local failures=()
	local builds
	builds=$(cat "$out"/*.stderr | grep -c "run.sh: building")
	[ "$builds" -eq 1 ] || failures+=("built $builds times, want exactly once")

	local elapsed_ms
	for role in "${roles[@]}"; do
		elapsed_ms=$((ended_ms[$role] - started_ms[$role]))
		printf "    %-8s exit %-3s after %6.1f s\n" "$role" "${exit_code[$role]}" "$(awk -v ms="$elapsed_ms" 'BEGIN { print ms / 1000 }')"
		[ "${exit_code[$role]}" -eq 0 ] || failures+=("$role exited with ${exit_code[$role]} (137 means it was killed)")
	done
	# Our times include the build, so we can only check they did not finish too early
	[ $((ended_ms[broker1] - started_ms[broker1])) -ge "$broker_duration_ms" ] || failures+=("broker1 exited before its duration")
	[ $((ended_ms[sub1] - started_ms[sub1])) -ge "$sub_duration_ms" ] || failures+=("sub1 exited before its duration")

	local check_args=()
	local topic
	for topic in $g2_topics; do
		check_args+=(--g2 "$topic")
	done
	if [ -n "$freeze_seconds" ]; then
		if [ ! -f "$out/freeze_start_ms" ]; then
			failures+=("sub1 never logged $freeze_after_lines lines, so it was never stopped")
		elif [ $((freeze_seconds * 1000)) -gt "$evict_after_ms" ]; then
			# sub1 should be evicted about evict_after after the freeze; we give it one extra second
			check_args+=(--cutoff $(($(cat "$out/freeze_start_ms") + evict_after_ms + 1000)))
		fi
	fi
	"$repo/test/check_logs.sh" "${check_args[@]}" "$out/pub1.log" "$out/sub1.log" >"$out/check.txt"
	local check_status=$?
	sed 's/^/    /' "$out/check.txt"
	[ "$check_status" -eq 0 ] || failures+=("log check failed")

	if [ ${#failures[@]} -eq 0 ]; then
		echo "PASS $name   (logs and stderr in $out)"
		return 0
	fi
	printf "    %s\n" "${failures[@]}"
	echo "FAIL $name   (logs and stderr in $out)"
	return 1
}

if [ $# -eq 0 ]; then
	sed -n '4p' "$0" >&2
	exit 2
fi
[ "$1" != all ] || set -- "${all_scenarios[@]}"

failed=0
for scenario in "$@"; do
	run_one "$scenario" || failed=1
	echo
done
exit "$failed"
