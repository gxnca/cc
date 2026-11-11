#!/bin/bash
# Compares a publisher log with the log of one subscriber.
#
#   check_logs.sh [--filter FILTER]... [--g2 TOPIC]... [--cutoff MS] [--max-delay MS] [--no-duplicates] PUB_LOG SUB_LOG
#
# --filter FILTER  a filter of the subscriber ("a/b/c" or "a/*"); it should get only the topics that match one.
#                  Without any --filter it should get every topic
# --g2 TOPIC       this topic is G2, so it can't have duplicates (other topics are G1 and can)
# --cutoff MS      the subscriber was evicted at this time: nothing published after it can be in its log,
#                  and messages before it may be missing
# --max-delay MS   every message has to arrive within this many ms of being published
# --no-duplicates  no duplicates at all, not even G1 (only makes sense without packet loss)
# Without --cutoff every message it should get must be in its log. Exits 0 if everything is fine, 1 if not.
set -euo pipefail

usage() {
	sed -n '4p' "$0" >&2
	exit 2
}

filters=""
g2_topics=""
cutoff=""
max_delay=""
no_duplicates=""
while [ $# -gt 2 ]; do
	case "$1" in
	--filter) filters="$filters $2"; shift 2 ;;
	--g2) g2_topics="$g2_topics $2"; shift 2 ;;
	--cutoff) cutoff="$2"; shift 2 ;;
	--max-delay) max_delay="$2"; shift 2 ;;
	--no-duplicates) no_duplicates=yes; shift ;;
	*) usage ;;
	esac
done
[ $# -eq 2 ] || usage
publisher_log=$1
subscriber_log=$2

# Each log line is "<timestamp_ms> <id> <topic> <msg_id>", and (topic, msg_id) identifies a message
awk -v filters="$filters" -v g2_topics="$g2_topics" -v cutoff="$cutoff" -v max_delay="$max_delay" -v no_duplicates="$no_duplicates" '
function subscribed(topic,    index_, filter) {
	if (filterCount == 0) return 1
	for (index_ = 1; index_ <= filterCount; index_++) {
		filter = filterList[index_]
		if (filter ~ /\/\*$/) {
			if (index(topic, substr(filter, 1, length(filter) - 1)) == 1) return 1
		} else if (filter == topic) {
			return 1
		}
	}
	return 0
}
BEGIN {
	filterCount = split(filters, filterList, " ")
	split(g2_topics, topics, " ")
	for (index_ in topics) isG2[topics[index_]] = 1
}
FILENAME == ARGV[1] {
	published++
	if (subscribed($3)) publishedAt[$3 " " $4] = $1
	next
}
{
	key = $3 " " $4
	if (!(key in copies) || $1 < firstLoggedAt[key]) firstLoggedAt[key] = $1
	copies[key]++
	if (!subscribed($3)) notSubscribed++
	else if (!(key in publishedAt)) notPublished++
}
END {
	for (publication in copies) {
		delivered++
		if (copies[publication] > 1) {
			split(publication, fields, " ")
			if (fields[1] in isG2) g2Duplicates += copies[publication] - 1
			else g1Duplicates += copies[publication] - 1
		}
	}
	for (publication in publishedAt) {
		expected++
		if (publication in copies) {
			delay = firstLoggedAt[publication] - publishedAt[publication]
			if (delay > slowest) slowest = delay
		}
		if (cutoff != "" && publishedAt[publication] > cutoff) {
			afterCutoff++
			if (publication in copies) loggedAfterCutoff++
		} else if (!(publication in copies)) {
			missing++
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
' "$publisher_log" "$subscriber_log"
