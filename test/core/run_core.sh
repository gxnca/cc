#!/bin/bash
# Runs test scenarios inside the running CORE session. Every role of a scenario
# (broker1, pub1, sub1, sub2, ...) runs in the CORE node with the same name.
# Run as root inside the VM:   sudo ./run_core.sh <scenario>... | all
#
# Same logic as cc/test/run_scenario.sh, but with vcmd instead of loopback.
# Logs go to /tmp/tp2 (nodes share the VM's /tmp), copied to /tmp/tp2-out/<scenario>.
# (The old 5-scenario version is run_core_v1.sh.)
#
# Optional environment:  LOSS=5%  loss on link L1 for every scenario (LOSS=0 = none)
#                        REPO=... CORE_DIR=...
set -uo pipefail
export LC_ALL=C

repo=${REPO:-/home/core/cc}
dir=${CORE_DIR:-$(ls -dt /tmp/pycore.* 2>/dev/null | head -1)}
[ -d "$dir" ] || { echo "no CORE session dir" >&2; exit 2; }
[ "$(id -u)" -eq 0 ] || { echo "run as root (sudo)" >&2; exit 2; }
scen_dir="$repo/test/scenarios"
shopt -s nullglob

# --- "all" = every folder in test/scenarios; the known ones first, in this order
preferred=(first-publication burst loss short-freeze long-freeze fan-out overlapping-filters independence g2-loss)
all_scenarios() {
	local s d
	for s in "${preferred[@]}"; do [ -f "$scen_dir/$s/scenario.env" ] && echo "$s"; done
	for d in "$scen_dir"/*/; do
		s=$(basename "$d")
		case " ${preferred[*]} " in *" $s "*) continue ;; esac
		[ -f "$d/scenario.env" ] && echo "$s"
	done
}

# --- packet loss on L1 (r1 10.0.11.1 <-> r2 10.0.11.2), both directions.
# LOSS=10% is applied automatically for "loss" and "g2-loss"; LOSS=0 disables it.
loss_iface() { vcmd -c "$dir/$1" -- ip -o -4 addr show | awk -v ip="$2/" 'index($4, ip) == 1 {print $2; exit}'; }
loss_set() { # uses LOSS_ON=on|off and LOSS_PCT
	local pair node ip ifc
	for pair in "r1 10.0.11.1" "r2 10.0.11.2"; do
		node=${pair% *}; ip=${pair#* }; ifc=$(loss_iface "$node" "$ip")
		[ -n "$ifc" ] || { echo "no interface with $ip on $node" >&2; continue; }
		if [ "$LOSS_ON" = on ]; then
			vcmd -c "$dir/$node" -- tc qdisc replace dev "$ifc" root netem loss "$LOSS_PCT"
			echo "    L1: $node $ifc netem loss $LOSS_PCT"
		else
			vcmd -c "$dir/$node" -- tc qdisc del dev "$ifc" root 2>/dev/null
		fi
	done
}
LOSS_ON=off; LOSS_PCT=0
# on exit (also Ctrl-C): remove loss, and un-freeze any subscriber still stopped
trap 'LOSS_ON=off; loss_set; pkill -CONT -f "bin/cc subscriber" 2>/dev/null' EXIT

# --- small helpers
now_ms() { date +%s%3N; }
# cfg_ms FILE KEY: a number of seconds in a config, printed in ms (nothing if the key is missing)
cfg_ms() { awk -F= -v k="$2" '{n=$1; gsub(/[ \t]/,"",n)} n==k {v=$2; sub(/#.*/,"",v); printf "%d\n", v*1000; exit}' "$1"; }
# cfg_str FILE KEY: a text value in a config (like the log path)
cfg_str() { awk -F= -v k="$2" '{n=$1; gsub(/[ \t]/,"",n)} n==k {v=$2; sub(/#.*/,"",v); gsub(/^[ \t]+|[ \t]+$/,"",v); print v; exit}' "$1"; }
# role_kind ID: the run.sh role of broker1 / pub1 / sub3
role_kind() { case "$1" in broker*) echo broker ;; pub*) echo publisher ;; sub*) echo subscriber ;; esac; }

# subscription_args SUB_CONF PUB_CONF: the --filter and --g2 options for check_logs.sh, one per line
# (copied from cc/test/run_scenario.sh). A topic is G2 when the flow is qos=2 and
# so is the strongest filter of the subscriber that matches it.
subscription_args() {
	awk '
		function matches(filter, topic) {
			if (filter ~ /\/\*$/) return index(topic, substr(filter, 1, length(filter) - 1)) == 1
			return filter == topic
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
		FILENAME == ARGV[1] && key == "subscribe" { filterQoS[word[1]] = qos; print "--filter"; print word[1] }
		FILENAME == ARGV[2] && key == "publish" { flowQoS[word[1]] = qos }
		END {
			for (topic in flowQoS) {
				strongest = 0
				for (filter in filterQoS) if (matches(filter, topic) && filterQoS[filter] > strongest) strongest = filterQoS[filter]
				if (strongest == 2 && flowQoS[topic] == 2) { print "--g2"; print topic }
			}
		}
	' "$1" "$2"
}

[ $# -ge 1 ] || { echo "usage: $0 <scenario>... | all" >&2; echo "scenarios: $(all_scenarios | tr '\n' ' ')" >&2; exit 2; }
if [ "$1" = all ]; then mapfile -t list < <(all_scenarios); else list=("$@"); fi

rc=0; passed=(); failed=()
for name in "${list[@]}"; do
	sd="$scen_dir/$name"
	[ -f "$sd/scenario.env" ] || { echo "unknown scenario $name" >&2; rc=1; failed+=("$name"); continue; }
	description="" freeze_subscriber="sub1" freeze_after_lines="" freeze_seconds="" max_delay_ms="" no_duplicates=""
	source "$sd/scenario.env"
	echo "=== $name: $description"

	# roles = every config in the scenario folder; the node has the same name
	subs=(); pubs=()
	for f in "$sd"/sub*.conf; do subs+=("$(basename "$f" .conf)"); done
	for f in "$sd"/pub*.conf; do pubs+=("$(basename "$f" .conf)"); done
	roles=(broker1 "${pubs[@]}" "${subs[@]}")
	missing=""
	for r in "${roles[@]}"; do
		[ -f "$sd/$r.conf" ] || missing="$missing $r.conf(file)"
		[ -e "$dir/$r" ] || missing="$missing $r(node)"
	done
	if [ -n "$missing" ] || [ ${#pubs[@]} -eq 0 ] || [ ${#subs[@]} -eq 0 ]; then
		echo "    FAIL: $name: missing:${missing:- a publisher or subscriber config}"
		rc=1; failed+=("$name"); continue
	fi

	rm -rf /tmp/tp2; mkdir -p /tmp/tp2; chmod 777 /tmp/tp2
	out=/tmp/tp2-out/$name; rm -rf "$out"; mkdir -p "$out"

	LOSS_PCT=${LOSS:-}
	if [ -z "$LOSS_PCT" ]; then
		case $name in loss|g2-loss) LOSS_PCT=10% ;; *) LOSS_PCT=0 ;; esac
	fi
	LOSS_ON=off; loss_set                      # always start from a clean link
	loss_active=no
	case $LOSS_PCT in 0|0%) ;; *) LOSS_ON=on; loss_set; loss_active=yes ;; esac

	# times from the configs (ms)
	evict_ms=$(cfg_ms "$sd/broker1.conf" evict_after)
	longest_ms=0
	declare -A dur=()
	for r in broker1 "${subs[@]}"; do
		dur[$r]=$(cfg_ms "$sd/$r.conf" duration)
		[ "${dur[$r]:-0}" -le "$longest_ms" ] || longest_ms=${dur[$r]}
	done

	# start every role at the same time; each wrapper saves exit code and end time
	cd / || exit 2    # roles must not depend on the working directory
	declare -A t0=() t1=() code=()
	pids=()
	for r in "${roles[@]}"; do
		t0[$r]=$(now_ms)
		(
			vcmd -c "$dir/$r" -- "$repo/run.sh" "$(role_kind "$r")" --id "$r" --config "$sd/$r.conf" \
				>"$out/$r.stderr" 2>&1
			echo $? >"$out/$r.exit"; now_ms >"$out/$r.end_ms"
		) &
		pids+=($!)
	done

	# freeze one subscriber (freeze_subscriber, default sub1) after N log lines
	if [ -n "$freeze_seconds" ]; then
		(
			flog=$(cfg_str "$sd/$freeze_subscriber.conf" log); flog=${flog:-/tmp/tp2/$freeze_subscriber.log}
			give_up=$(($(now_ms) + 60000))
			until [ -f "$flog" ] && [ "$(wc -l <"$flog")" -ge "$freeze_after_lines" ]; do
				[ "$(now_ms)" -lt "$give_up" ] || exit 0
				sleep 0.05
			done
			now_ms >"$out/freeze_start_ms"
			# the real subscriber process: `cc subscriber --id sub1 ...` (not the vcmd wrapper)
			pkill -STOP -f "bin/cc subscriber --id $freeze_subscriber --config"
			sleep "$freeze_seconds"
			pkill -CONT -f "bin/cc subscriber --id $freeze_subscriber --config"
		) &
		pids+=($!)
	fi

	# watchdog: 60 s after the longest duration, kill whatever is still running
	( sleep $((longest_ms / 1000 + 60)); pkill -CONT -f "$repo/bin/cc "; pkill -KILL -f "$repo/bin/cc " ) 2>/dev/null &
	watchdog=$!

	wait "${pids[@]}" 2>/dev/null
	pkill -P "$watchdog" 2>/dev/null; kill "$watchdog" 2>/dev/null; wait "$watchdog" 2>/dev/null

	fails=()
	for r in "${roles[@]}"; do
		code[$r]=$(cat "$out/$r.exit" 2>/dev/null || echo "?")
		t1[$r]=$(cat "$out/$r.end_ms" 2>/dev/null || now_ms)
		el=$((t1[$r] - t0[$r]))
		printf "    %-8s exit %-3s after %6.1f s\n" "$r" "${code[$r]}" "$(awk -v ms="$el" 'BEGIN{print ms/1000}')"
		[ "${code[$r]}" = 0 ] || fails+=("$r exited ${code[$r]} (137 = killed)")
		# broker and subscribers must not leave before their duration
		if [ -n "${dur[$r]:-}" ] && [ "$el" -lt "${dur[$r]}" ]; then fails+=("$r exited before its duration"); fi
	done

	if [ -n "$freeze_seconds" ] && [ ! -f "$out/freeze_start_ms" ]; then
		fails+=("$freeze_subscriber never logged $freeze_after_lines lines, never frozen")
	fi

	# collect logs: everything in /tmp/tp2 (the *.log files) goes to $out
	cp /tmp/tp2/*.log "$out"/ 2>/dev/null
	# one publisher log and one publisher config for check_logs (several publishers: merged)
	pub_log=$(cfg_str "$sd/${pubs[0]}.conf" log); pub_log=${pub_log:-/tmp/tp2/${pubs[0]}.log}
	pub_conf="$sd/${pubs[0]}.conf"
	if [ ${#pubs[@]} -gt 1 ]; then
		: >"$out/pubs.log"; : >"$out/pubs.conf"
		for r in "${pubs[@]}"; do
			cat "$out/$r.log" >>"$out/pubs.log" 2>/dev/null; cat "$sd/$r.conf" >>"$out/pubs.conf"
		done
		pub_log=$out/pubs.log; pub_conf=$out/pubs.conf
	fi
	echo "    ${pubs[*]} log: $(wc -l <"$pub_log" 2>/dev/null || echo 0) lines"

	# check every subscriber (same arguments as cc/test/run_scenario.sh)
	for s in "${subs[@]}"; do
		slog=$(cfg_str "$sd/$s.conf" log); slog=${slog:-/tmp/tp2/$s.log}
		mapfile -t args < <(subscription_args "$sd/$s.conf" "$pub_conf")
		if [ "$loss_active" = no ]; then
			[ -z "$no_duplicates" ] || args+=(--no-duplicates)
		elif [ -n "$no_duplicates$max_delay_ms" ]; then
			echo "    (loss is on: --no-duplicates / --max-delay not used)"
		fi
		if [ -n "$freeze_seconds" ] && [ "$s" = "$freeze_subscriber" ]; then
			if [ -f "$out/freeze_start_ms" ] && [ $((freeze_seconds * 1000)) -gt "$evict_ms" ]; then
				# evicted about evict_after after the freeze, plus one extra second
				args+=(--cutoff $(($(cat "$out/freeze_start_ms") + evict_ms + 1000)))
			fi
		elif [ -n "$max_delay_ms" ] && [ "$loss_active" = no ]; then
			args+=(--max-delay "$max_delay_ms")
		fi
		echo "    -- $s: $(wc -l <"$slog" 2>/dev/null || echo 0) lines"
		bash "$repo/test/check_logs.sh" "${args[@]}" "$pub_log" "$slog" >"$out/$s.check.txt" 2>&1
		st=$?
		sed 's/^/       /' "$out/$s.check.txt"
		[ "$st" -eq 0 ] || fails+=("log check failed for $s")
	done

	if [ ${#fails[@]} -eq 0 ]; then
		echo "    PASS: $name   (logs and stderr in $out)"; passed+=("$name")
	else
		echo "    FAIL: $name: ${fails[*]}   (logs and stderr in $out)"; rc=1; failed+=("$name")
	fi
	LOSS_ON=off; loss_set
	unset dur t0 t1 code
	echo
done

total=$((${#passed[@]} + ${#failed[@]}))
echo "SUMMARY: ${#passed[@]}/$total passed${failed[*]:+, FAILED: ${failed[*]}}"
exit $rc
