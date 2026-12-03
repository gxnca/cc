#!/bin/bash
# Runs the test scenarios locally, with broker1, pub1 and the scenario's subscribers on loopback.
#
#   test/run_scenario.sh <scenario>... | all
#
# Deletes bin/, starts every role together through run.sh, stops a role if the
# scenario asks for it, waits for everyone to finish and checks the results.
# Output goes to /tmp/cc-tp2-test/<scenario>/, or to $CC_TEST_OUT if it is set.
set -uo pipefail

repo=$(cd "$(dirname "$0")/.." && pwd)
scenarios_dir="$repo/test/scenarios"
out_root="${CC_TEST_OUT:-/tmp/cc-tp2-test}"
all_scenarios=(
	first-publication burst loss short-freeze long-freeze fan-out overlapping-filters independence g2-loss
	multi-broker-line multi-broker-burst multi-broker-freeze multi-broker-late-join multi-broker-unsubscribe multi-broker-mid-run
	broker-short-freeze broker-long-freeze
)

now_ms() { date +%s%3N; }

# A role waiting for the build polls every second, so a subscriber starts up to ~1 s after bin/cc is written;
# publications this close to an at action may or may not be logged.
at_edge_ms=1500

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

# subscription_args SUB_CONF PUB_CONF START_MS: the --window, --edge and --g2 options for check_logs.sh, one per
# line. START_MS is when the subscriber process started, which at counts from; a subscribe key holds from the
# start, an at subscribe opens a window and an at unsubscribe closes it, so a scenario lists each filter's at
# entries in time order. A topic is G2 when the flow is qos=2 and so is the strongest filter of the subscriber
# that ever matches it, so a scenario never lowers the qos a topic is held with.
subscription_args() {
	awk -v start_ms="$3" -v edge_ms="$at_edge_ms" '
		function matches(filter, topic) {
			if (filter ~ /\/\*$/) return index(topic, substr(filter, 1, length(filter) - 1)) == 1
			return filter == topic
		}
		function open_window(filter, from, qos) {
			if (filter in openFrom) return
			openFrom[filter] = from
			if (qos > strongestQoS[filter]) strongestQoS[filter] = qos
		}
		function close_window(filter, until) {
			if (!(filter in openFrom)) return
			windows[++windowCount] = filter SUBSEP openFrom[filter] SUBSEP until
			delete openFrom[filter]
		}
		{
			equals = index($0, "=")
			if (equals == 0) next
			key = substr($0, 1, equals - 1)
			gsub(/[ \t]/, "", key)
			value = substr($0, equals + 1)
			sub(/#.*/, "", value)
			words = split(value, word, " ")
			qos = 0
			for (i = 2; i <= words; i++) if (word[i] ~ /^qos=/) qos = substr(word[i], 5) + 0
		}
		FILENAME == ARGV[1] && key == "subscribe" { open_window(word[1], "-", qos) }
		FILENAME == ARGV[1] && key == "at" {
			at_ms = sprintf("%d", start_ms + word[1] * 1000)
			action = word[2]
			if (action ~ /^subscribe=/) open_window(substr(action, 11), at_ms, qos)
			else if (action ~ /^unsubscribe=/) close_window(substr(action, 13), at_ms)
		}
		FILENAME == ARGV[2] && key == "publish" { flowQoS[word[1]] = qos }
		END {
			for (filter in openFrom) close_window(filter, "-")
			for (i = 1; i <= windowCount; i++) {
				split(windows[i], bounds, SUBSEP)
				print "--window"; print bounds[1]; print bounds[2]; print bounds[3]
			}
			print "--edge"; print edge_ms
			for (topic in flowQoS) {
				strongest = 0
				for (filter in strongestQoS) if (matches(filter, topic) && strongestQoS[filter] > strongest) strongest = strongestQoS[filter]
				if (strongest == 2 && flowQoS[topic] == 2) { print "--g2"; print topic }
			}
		}
	' "$1" "$2"
}

run_one() {
	local name=$1
	local scenario_dir="$scenarios_dir/$name"
	if [ ! -f "$scenario_dir/scenario.env" ]; then
		echo "unknown scenario: $name" >&2
		return 2
	fi
	local description="" freeze_role="sub1" freeze_trigger="" freeze_after_lines="" freeze_seconds="" max_delay_ms="" no_duplicates=""
	source "$scenario_dir/scenario.env"
	# A broker writes no log, so freezing one needs another role's log to count lines
	[ -n "$freeze_trigger" ] || freeze_trigger=$freeze_role

	local out="$out_root/$name"
	rm -rf "$out"
	mkdir -p "$out"
	echo "=== $name: $description"
	if tc qdisc show dev lo 2>/dev/null | grep -q netem; then
		echo "    lo: $(tc qdisc show dev lo | grep netem)"
	fi

	local brokers=() publishers=() subscribers=() file
	for file in "$scenario_dir"/broker*.conf; do
		[ -f "$file" ] && brokers+=("$(basename "$file" .conf)")
	done
	for file in "$scenario_dir"/pub*.conf; do
		[ -f "$file" ] && publishers+=("$(basename "$file" .conf)")
	done
	for file in "$scenario_dir"/sub*.conf; do
		[ -f "$file" ] && subscribers+=("$(basename "$file" .conf)")
	done
	local roles=("${brokers[@]}" "${publishers[@]}" "${subscribers[@]}")

	# The configs have CORE addresses, so we use copies pointing to 127.0.0.1 and logging to $out
	local role
	for role in "${roles[@]}"; do
		sed -E -e 's/10\.[0-9]+\.[0-9]+\.[0-9]+/127.0.0.1/g' -e "s|/tmp/tp2/|$out/|" "$scenario_dir/$role.conf" >"$out/$role.conf"
	done
	local evict_after_ms longest_ms=0
	local -A duration_ms
	evict_after_ms=$(seconds_ms "$out/${brokers[0]}.conf" evict_after)
	for role in "${brokers[@]}" "${subscribers[@]}"; do
		duration_ms[$role]=$(seconds_ms "$out/$role.conf" duration)
		[ "${duration_ms[$role]}" -le "$longest_ms" ] || longest_ms=${duration_ms[$role]}
	done

	# Like the test bench: no binary yet, everyone at the same time, from another folder
	rm -rf "$repo/bin"
	cd "$out" || return 2
	local -A pid started_ms ended_ms exit_code
	for role in "${roles[@]}"; do
		started_ms[$role]=$(now_ms)
		"$repo/run.sh" "$(role_kind "$role")" --id "$role" --config "$out/$role.conf" >"$out/$role.stderr" 2>&1 &
		pid[$role]=$!
	done

	# run.sh uses exec right after the build, so once a role is logging the frozen role's pid is its binary
	local freezer=""
	if [ -n "$freeze_seconds" ]; then
		(
			trigger_log="$out/$freeze_trigger.log"
			give_up=$(($(now_ms) + 60000))
			until [ -f "$trigger_log" ] && [ "$(wc -l <"$trigger_log")" -ge "$freeze_after_lines" ]; do
				[ "$(now_ms)" -lt "$give_up" ] || exit 0
				sleep 0.05
			done
			now_ms >"$out/freeze_start_ms"
			kill -STOP "${pid[$freeze_role]}"
			sleep "$freeze_seconds"
			kill -CONT "${pid[$freeze_role]}"
		) &
		freezer=$!
	fi

	# Kill anything still running 60 s after the longest duration (stderr hidden to avoid a "Terminated" message)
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
		failures+=("$freeze_trigger never logged $freeze_after_lines lines, so $freeze_role was never stopped")
	fi

	local subscriber check_args check_status built_ms
	built_ms=$(date -r "$repo/bin/cc" +%s%3N)
	for subscriber in "${subscribers[@]}"; do
		mapfile -t check_args < <(subscription_args "$out/$subscriber.conf" "$out/pub1.conf" "$built_ms")
		[ -z "$no_duplicates" ] || check_args+=(--no-duplicates)
		if [ -n "$freeze_seconds" ] && [ "$subscriber" = "$freeze_role" ]; then
			if [ -f "$out/freeze_start_ms" ] && [ $((freeze_seconds * 1000)) -gt "$evict_after_ms" ]; then
				# It should be evicted about evict_after after the freeze; we give it one extra second
				check_args+=(--cutoff $(($(cat "$out/freeze_start_ms") + evict_after_ms + 1000)))
			fi
		elif [ -n "$max_delay_ms" ]; then
			check_args+=(--max-delay "$max_delay_ms")
		fi
		echo "    -- $subscriber"
		"$repo/test/check_logs.sh" "${check_args[@]}" "$out/pub1.log" "$out/$subscriber.log" >"$out/$subscriber.check.txt"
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
