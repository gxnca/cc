#!/bin/bash
# Compares a publisher log with the log of one subscriber.
#
#   check_logs.sh [--cutoff MS | --max-delay MS] [--no-duplicates] PUB_CONF SUB_CONF PUB_LOG SUB_LOG
#
# The configs give the flows (topic and qos) and the subscriber's filters (filter and qos). The subscriber
# should get only the topics that match one of its filters. A topic is G2 for it, so it can't have duplicates,
# when the flow is qos=2 and so is the strongest filter that matches it; other topics are G1 and can.
# --cutoff MS      the subscriber was evicted at this time: nothing published after it can be in its log,
#                  and messages before it may be missing
# --max-delay MS   every message has to arrive within this many ms of being published
#                  (not with --cutoff: an evicted subscriber was stopped, so its delays mean nothing)
# --no-duplicates  no duplicates at all, not even G1 (only makes sense without packet loss)
# Without --cutoff every message it should get must be in its log. Exits 0 if everything is fine, 1 if not.
set -euo pipefail

usage() {
	sed -n '4p' "$0" >&2
	exit 2
}

cutoff=""
max_delay=""
no_duplicates=""
while [ $# -gt 4 ]; do
	case "$1" in
	--cutoff) cutoff="$2"; shift 2 ;;
	--max-delay) max_delay="$2"; shift 2 ;;
	--no-duplicates) no_duplicates=yes; shift ;;
	*) usage ;;
	esac
done
[ $# -eq 4 ] || usage
[ -z "$cutoff" ] || [ -z "$max_delay" ] || usage

# Each log line is "<timestamp_ms> <id> <topic> <msg_id>", and (topic, msg_id) identifies a message
awk -v cutoff="$cutoff" -v max_delay="$max_delay" -v no_duplicates="$no_duplicates" '
# The rules of section 3.4: a topic has three levels and no "*"; a filter is a topic, "a/b/*" or "a/*"
function validTopic(topic) { return topic ~ /^[^\/*]+\/[^\/*]+\/[^\/*]+$/ }
function validFilter(filter) { return validTopic(filter) || filter ~ /^[^\/*]+(\/[^\/*]+)?\/\*$/ }
function matches(filter, topic) {
	if (filter ~ /\/\*$/) return index(topic, substr(filter, 1, length(filter) - 1)) == 1
	return filter == topic
}
# strongest(topic): the highest qos of the filters matching topic, -1 if none match
function strongest(topic,    filter, best) {
	best = -1
	for (filter in filterQoS) if (matches(filter, topic) && filterQoS[filter] > best) best = filterQoS[filter]
	return best
}
function subscribed(topic) { return strongest(topic) >= 0 }
function isG2(topic) { return flowQoS[topic] == 2 && strongest(topic) == 2 }
function bad(message) { print "check_logs.sh: " message > "/dev/stderr"; badConfig = 1; exit 2 }

# A config line is "key = value qos=N ...", with "#" starting a comment
FILENAME == ARGV[1] || FILENAME == ARGV[2] {
	sub(/#.*/, "")
	equals = index($0, "=")
	if (equals == 0) next
	key = substr($0, 1, equals - 1)
	gsub(/[ \t]/, "", key)
	words = split(substr($0, equals + 1), word, " ")
	qos = 0
	for (i = 2; i <= words; i++) if (word[i] ~ /^qos=/) qos = substr(word[i], 5) + 0
}
FILENAME == ARGV[1] && key == "publish" {
	if (!validTopic(word[1])) bad("not a topic: " word[1])
	flowQoS[word[1]] = qos
	next
}
FILENAME == ARGV[2] && key == "subscribe" {
	if (!validFilter(word[1])) bad("not a filter: " word[1])
	if (!(word[1] in filterQoS) || qos > filterQoS[word[1]]) filterQoS[word[1]] = qos
	next
}
FILENAME == ARGV[2] && key == "at" { bad("subscribers with at actions are not supported") }
FILENAME == ARGV[1] || FILENAME == ARGV[2] { next }

FILENAME == ARGV[3] {
	published++
	if (subscribed($3)) publishedAt[$3 " " $4] = $1
	next
}
{
	key = $3 " " $4
	if (!subscribed($3)) { notSubscribed++; next }
	if (!(key in publishedAt)) { notPublished++; next }
	if (!(key in copies) || $1 < firstLoggedAt[key]) firstLoggedAt[key] = $1
	copies[key]++
}
END {
	if (badConfig) exit 2
	# copies only holds keys published for this subscriber; the rest were counted above
	for (publication in copies) {
		delivered++
		if (copies[publication] > 1) {
			split(publication, fields, " ")
			if (isG2(fields[1])) g2Duplicates += copies[publication] - 1
			else g1Duplicates += copies[publication] - 1
		}
	}
	for (publication in publishedAt) {
		expected++
		if (cutoff != "" && publishedAt[publication] > cutoff) {
			afterCutoff++
			if (publication in copies) loggedAfterCutoff++
		} else if (!(publication in copies)) {
			missing++
		} else {
			delay = firstLoggedAt[publication] - publishedAt[publication]
			if (delay > slowest) slowest = delay
		}
	}

	printf "published                %d\n", published
	printf "for this subscriber      %d\n", expected
	printf "delivered (distinct)     %d\n", delivered
	printf "missing                  %d\n", missing
	printf "G1 duplicate lines       %d\n", g1Duplicates
	printf "G2 duplicate lines       %d\n", g2Duplicates
	printf "not subscribed, logged   %d\n", notSubscribed
	printf "logged, never published  %d\n", notPublished
	printf "slowest delivery         %d ms\n", slowest
	if (cutoff != "") {
		printf "published after cutoff   %d\n", afterCutoff
		printf "  of which logged        %d\n", loggedAfterCutoff
	}

	failed = 0
	if (published == 0) { print "FAIL: the publisher log is empty"; failed = 1 }
	if (g2Duplicates > 0) { print "FAIL: a G2 publication was logged more than once"; failed = 1 }
	if (no_duplicates != "" && g1Duplicates > 0) { print "FAIL: a publication was logged more than once"; failed = 1 }
	if (notSubscribed > 0) { print "FAIL: the subscriber got topics it did not subscribe to"; failed = 1 }
	if (notPublished > 0) { print "FAIL: the subscriber logged something never published"; failed = 1 }
	if (cutoff == "" && missing > 0) { print "FAIL: publications are missing"; failed = 1 }
	if (cutoff != "" && afterCutoff == 0) { print "FAIL: nothing was published after the cutoff, so eviction was not tested"; failed = 1 }
	if (cutoff != "" && loggedAfterCutoff > 0) { print "FAIL: publications made after eviction were logged"; failed = 1 }
	if (max_delay != "" && slowest > max_delay) { print "FAIL: a publication took longer than " max_delay " ms to arrive"; failed = 1 }
	exit failed
}
' "$@"
