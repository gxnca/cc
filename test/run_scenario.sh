#!/bin/bash
# Runs the test scenarios locally, with broker1, pub1 and the scenario's subscribers on loopback.
#
#   test/run_scenario.sh <scenario>... | all
#
# Deletes bin/, starts every role together through run.sh, stops a subscriber if the
# scenario asks for it, waits for everyone to finish and checks the results.
# Output goes to /tmp/cc-tp2-test/<scenario>/, or to $CC_TEST_OUT if it is set.
set -uo pipefail

repo=$(cd "$(dirname "$0")/.." && pwd)
scenarios_dir="$repo/test/scenarios"
out_root="${CC_TEST_OUT:-/tmp/cc-tp2-test}"
all_scenarios=(first-publication burst loss short-freeze long-freeze fan-out overlapping-filters independence g2-loss)

now_ms() { date +%s%3N; }

# seconds_ms FILE KEY: reads a key in seconds from a config and prints it in ms
seconds_ms() {
	awk -F= -v key="$2" '
		{ name = $1; gsub(/[ \t]/, "", name) }
		name == key { value = $2; sub(/#.*/, "", value); printf "%d\n", value * 1000; exit }
	' "$1"
}

# role_kind ID: the run.sh role of an id like broker1, pub1 or sub3
role_kind() {
	case "$1" in
	broker*) echo broker ;;
	pub*) echo publisher ;;
	sub*) echo subscriber ;;
	esac
}

# publisher_ms PUB_CONF: how long the publisher runs, in ms: start_after, then its slowest flow, then drain
publisher_ms() {
	awk -F= '
		{ sub(/#.*/, ""); name = $1; gsub(/[ \t]/, "", name) }
		name == "start_after" || name == "drain" { total += $2 }
		name == "publish" {
			count = rate = 0
			words = split($2, word, " ")
			for (i = 2; i <= words; i++) {
				if (word[i] ~ /^count=/) count = substr(word[i], 7)
				if (word[i] ~ /^rate=/) rate = substr(word[i], 6)
			}
			if (rate > 0 && count / rate > slowest) slowest = count / rate
		}
		END { printf "%d\n", (total + slowest) * 1000 }
	' "$1"
}

run_one() {
	local name=$1
	local scenario_dir="$scenarios_dir/$name"
	if [ ! -f "$scenario_dir/scenario.env" ]; then
		echo "unknown scenario: $name" >&2
		return 2
	fi
	local description="" freeze_subscriber="sub1" freeze_after_lines="" freeze_seconds="" max_delay_ms="" no_duplicates=""
	source "$scenario_dir/scenario.env"

	local out="$out_root/$name"
	rm -rf "$out"
	mkdir -p "$out"
	echo "=== $name: $description"
	local netem
	netem=$(tc qdisc show dev lo 2>/dev/null | grep netem)
	if [ -n "$netem" ]; then
		echo "    lo: $netem"
		# With loss or delay, G1 duplicates and slower deliveries are normal, so these checks would fail
		if [ -n "$no_duplicates" ] || [ -n "$max_delay_ms" ]; then
			echo "SKIP $name   (needs no netem on lo)"
			return 0
		fi
	fi

	local subscribers=() file
	for file in "$scenario_dir"/sub*.conf; do
		subscribers+=("$(basename "$file" .conf)")
	done
	local roles=(broker1 pub1 "${subscribers[@]}")
	if [ -n "$freeze_seconds" ] && [ ! -f "$scenario_dir/$freeze_subscriber.conf" ]; then
		echo "FAIL $name   (freeze_subscriber=$freeze_subscriber has no config)"
		return 1
	fi

	# The configs have CORE addresses, so we use copies pointing to 127.0.0.1 and logging to $out
	local role
	for role in "${roles[@]}"; do
		sed -e 's/10\.0\.3\.20/127.0.0.1/g' -e "s|/tmp/tp2/|$out/|" "$scenario_dir/$role.conf" >"$out/$role.conf"
	done
	local evict_after_ms longest_ms=0
	local -A duration_ms
	evict_after_ms=$(seconds_ms "$out/broker1.conf" evict_after)
	for role in broker1 "${subscribers[@]}"; do
		duration_ms[$role]=$(seconds_ms "$out/$role.conf" duration)
		[ "${duration_ms[$role]}" -le "$longest_ms" ] || longest_ms=${duration_ms[$role]}
	done
	local pub_ms
	pub_ms=$(publisher_ms "$out/pub1.conf")
	[ "$pub_ms" -le "$longest_ms" ] || longest_ms=$pub_ms

	# Like the test bench: no binary yet, everyone at the same time, from another folder
	rm -rf "$repo/bin"
	cd "$out" || return 2
	local -A pid started_ms ended_ms exit_code
	for role in "${roles[@]}"; do
		started_ms[$role]=$(now_ms)
		"$repo/run.sh" "$(role_kind "$role")" --id "$role" --config "$out/$role.conf" >"$out/$role.stderr" 2>&1 &
		pid[$role]=$!
	done

	# run.sh uses exec, so once the subscriber is logging its pid is the subscriber itself
	local freezer=""
	if [ -n "$freeze_seconds" ]; then
		(
			frozen_log="$out/$freeze_subscriber.log"
			give_up=$(($(now_ms) + 60000))
			until [ -f "$frozen_log" ] && [ "$(wc -l <"$frozen_log")" -ge "$freeze_after_lines" ]; do
				[ "$(now_ms)" -lt "$give_up" ] || exit 0
				sleep 0.05
			done
			frozen_at=$(now_ms)
			kill -STOP "${pid[$freeze_subscriber]}" || exit 0
			echo "$frozen_at" >"$out/freeze_start_ms"
			sleep "$freeze_seconds"
			kill -CONT "${pid[$freeze_subscriber]}"
		) &
		freezer=$!
	fi

	# Kill anything still running 60 s after the longest role should have ended (stderr hidden to avoid a "Terminated" message)
	(
		sleep $((longest_ms / 1000 + 60))
		kill -CONT "${pid[@]}"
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
		# Our times include the build, so we can only check they did not finish too early
		if [ -n "${duration_ms[$role]:-}" ] && [ "$elapsed_ms" -lt "${duration_ms[$role]}" ]; then
			failures+=("$role exited before its duration")
		fi
	done

	if [ -n "$freeze_seconds" ] && [ ! -f "$out/freeze_start_ms" ]; then
		failures+=("$freeze_subscriber never logged $freeze_after_lines lines, so it was never stopped")
	fi

	local subscriber check_args check_status
	for subscriber in "${subscribers[@]}"; do
		check_args=()
		[ -z "$no_duplicates" ] || check_args+=(--no-duplicates)
		if [ -n "$freeze_seconds" ] && [ "$subscriber" = "$freeze_subscriber" ]; then
			if [ -f "$out/freeze_start_ms" ] && [ $((freeze_seconds * 1000)) -gt "$evict_after_ms" ]; then
				# It should be evicted about evict_after after the freeze; we give it one extra second
				check_args+=(--cutoff $(($(cat "$out/freeze_start_ms") + evict_after_ms + 1000)))
			fi
		elif [ -n "$max_delay_ms" ]; then
			check_args+=(--max-delay "$max_delay_ms")
		fi
		echo "    -- $subscriber"
		"$repo/test/check_logs.sh" "${check_args[@]}" "$out/pub1.conf" "$out/$subscriber.conf" "$out/pub1.log" "$out/$subscriber.log" >"$out/$subscriber.check.txt"
		check_status=$?
		sed 's/^/       /' "$out/$subscriber.check.txt"
		[ "$check_status" -eq 0 ] || failures+=("log check failed for $subscriber")
	done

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
