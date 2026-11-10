#!/bin/bash
# Compares a publisher log with a subscriber log (the subscriber must be subscribed to all its topics).
#
#   check_logs.sh [--g2 TOPIC]... [--cutoff MS] PUB_LOG SUB_LOG
#
# --g2 TOPIC   this topic is G2, so it can't have duplicates (other topics are G1 and can)
# --cutoff MS  the subscriber was evicted at this time: nothing published after it can be in its log,
#              and messages before it may be missing
# Without --cutoff every message must be in the subscriber log. Exits 0 if everything is fine, 1 if not.
set -euo pipefail

usage() {
	sed -n '4p' "$0" >&2
	exit 2
}

g2_topics=""
cutoff=""
while [ $# -gt 2 ]; do
	case "$1" in
	--g2) g2_topics="$g2_topics $2"; shift 2 ;;
	--cutoff) cutoff="$2"; shift 2 ;;
	*) usage ;;
	esac
done
[ $# -eq 2 ] || usage
publisher_log=$1
subscriber_log=$2

# Each log line is "<timestamp_ms> <id> <topic> <msg_id>", and (topic, msg_id) identifies a message
awk -v g2_topics="$g2_topics" -v cutoff="$cutoff" '
BEGIN {
	split(g2_topics, topics, " ")
	for (index_ in topics) isG2[topics[index_]] = 1
}
FILENAME == ARGV[1] {
	publishedAt[$3 " " $4] = $1
	published++
	next
}
{
	copies[$3 " " $4]++
	if (!(($3 " " $4) in publishedAt)) notPublished++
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
		if (cutoff != "" && publishedAt[publication] > cutoff) {
			afterCutoff++
			if (publication in copies) loggedAfterCutoff++
		} else if (!(publication in copies)) {
			missing++
		}
	}

	printf "published               %d\n", published
	printf "delivered (distinct)    %d\n", delivered
	printf "missing                 %d\n", missing
	printf "G1 duplicate lines      %d\n", g1Duplicates
	printf "G2 duplicate lines      %d\n", g2Duplicates
	printf "logged, never published %d\n", notPublished
	if (cutoff != "") {
		printf "published after cutoff  %d\n", afterCutoff
		printf "  of which logged       %d\n", loggedAfterCutoff
	}

	failed = 0
	if (published == 0) { print "FAIL: the publisher log is empty"; failed = 1 }
	if (g2Duplicates > 0) { print "FAIL: a G2 publication was logged more than once"; failed = 1 }
	if (notPublished > 0) { print "FAIL: the subscriber logged something never published"; failed = 1 }
	if (cutoff == "" && missing > 0) { print "FAIL: publications are missing"; failed = 1 }
	if (cutoff != "" && afterCutoff == 0) { print "FAIL: nothing was published after the cutoff, so eviction was not tested"; failed = 1 }
	if (cutoff != "" && loggedAfterCutoff > 0) { print "FAIL: publications made after eviction were logged"; failed = 1 }
	exit failed
}
' "$publisher_log" "$subscriber_log"
