package main

import (
	"fmt"
	"io"
	"os"
	"slices"
	"strconv"
	"strings"
	"text/tabwriter"
)

// atEdgeMs is how far from an at action a publication may or may not be logged: a role waiting for the build starts up to ~1 s after bin/cc is written.
const atEdgeMs = 1500

// logLine is one line of a publisher or subscriber log: "<timestamp_ms> <id> <topic> <message_id>".
type logLine struct {
	timestampMs int64
	id          string
	topic       string
	messageID   string
}

// publicationKey identifies a publication across logs, since two publishers never share a topic.
type publicationKey struct {
	topic     string
	messageID string
}

func (line logLine) key() publicationKey {
	return publicationKey{topic: line.topic, messageID: line.messageID}
}

// window is a span of publication times in which a subscriber holds filter; 0 means no bound.
type window struct {
	filter  string
	fromMs  int64
	untilMs int64
}

type expectation struct {
	windows      []window
	edgeMs       int64
	g2Topics     map[string]bool
	cutoffMs     int64
	maxDelayMs   int64
	noDuplicates bool
}

type counts struct {
	published         int
	expected          int
	received          int
	delivered         int
	missing           int
	g1Duplicates      int
	g2Duplicates      int
	notSubscribed     int
	notPublished      int
	atEdge            int
	atEdgeLogged      int
	slowestMs         int64
	checkedCutoff     bool
	afterCutoff       int
	loggedAfterCutoff int
}

// topicReport is one topic of a subscriber's report; received counts the expected publications it logged.
type topicReport struct {
	topic      string
	g2         bool
	expected   int
	received   int
	missing    int
	duplicates int
	delaysMs   []int64
}

type report struct {
	counts
	topics []topicReport
	// delaysMs holds, sorted, how long each expected publication took to its first logged copy.
	delaysMs []int64
	// drainedMs is how long after the last expected publication every expected one had been logged; -1 if some never was.
	drainedMs int64
	failures  []string
}

// readLog reads a log and rejects any line not in the format of the brief.
func readLog(path string) ([]logLine, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	if len(data) == 0 {
		return nil, nil
	}
	var lines []logLine
	for number, text := range strings.Split(strings.TrimSuffix(string(data), "\n"), "\n") {
		fields := strings.Split(text, " ")
		timestampMs, err := strconv.ParseInt(fields[0], 10, 64)
		if len(fields) != 4 || err != nil || fields[1] == "" || fields[2] == "" || fields[3] == "" {
			return nil, fmt.Errorf("%s line %d is not \"<timestamp_ms> <id> <topic> <message_id>\": %q", path, number+1, text)
		}
		lines = append(lines, logLine{timestampMs: timestampMs, id: fields[1], topic: fields[2], messageID: fields[3]})
	}
	return lines, nil
}

// matches reports whether filter ("a/b/c" or "a/*") matches topic.
func matches(filter, topic string) bool {
	if strings.HasSuffix(filter, "/*") {
		return strings.HasPrefix(topic, strings.TrimSuffix(filter, "*"))
	}
	return filter == topic
}

// holds reports whether a filter matching topic is held at publishedMs once each window bound moves inwards by marginMs; no windows means every topic is held.
func (expect expectation) holds(topic string, publishedMs, marginMs int64) bool {
	if len(expect.windows) == 0 {
		return true
	}
	for _, held := range expect.windows {
		if !matches(held.filter, topic) {
			continue
		}
		if held.fromMs != 0 && publishedMs < held.fromMs+marginMs {
			continue
		}
		if held.untilMs != 0 && publishedMs >= held.untilMs-marginMs {
			continue
		}
		return true
	}
	return false
}

// compareLogs checks a subscriber's deliveries against the publications; publication time decides, so one sent before an unsubscribe may arrive after it.
func compareLogs(publications, deliveries []logLine, expect expectation) report {
	result := report{counts: counts{published: len(publications), checkedCutoff: expect.cutoffMs != 0}, drainedMs: -1}
	publishedAt := make(map[publicationKey]int64, len(publications))
	required := make(map[publicationKey]bool)
	atEdge := make(map[publicationKey]bool)
	for _, publication := range publications {
		publishedAt[publication.key()] = publication.timestampMs
		if expect.holds(publication.topic, publication.timestampMs, expect.edgeMs) {
			required[publication.key()] = true
		} else if expect.holds(publication.topic, publication.timestampMs, -expect.edgeMs) {
			atEdge[publication.key()] = true
		}
	}
	result.atEdge = len(atEdge)

	copies := make(map[publicationKey]int)
	firstLoggedAt := make(map[publicationKey]int64)
	for _, delivery := range deliveries {
		key := delivery.key()
		if first, seen := firstLoggedAt[key]; !seen || delivery.timestampMs < first {
			firstLoggedAt[key] = delivery.timestampMs
		}
		copies[key]++
		publishedMs, wasPublished := publishedAt[key]
		if !wasPublished {
			result.notPublished++
		} else if !expect.holds(delivery.topic, publishedMs, -expect.edgeMs) {
			result.notSubscribed++
		}
	}

	byTopic := make(map[string]*topicReport)
	topicOf := func(topic string) *topicReport {
		if byTopic[topic] == nil {
			byTopic[topic] = &topicReport{topic: topic, g2: expect.g2Topics[topic]}
		}
		return byTopic[topic]
	}
	result.delivered = len(copies)
	for key, count := range copies {
		if expect.g2Topics[key.topic] {
			result.g2Duplicates += count - 1
		} else {
			result.g1Duplicates += count - 1
		}
		topicOf(key.topic).duplicates += count - 1
		if atEdge[key] {
			result.atEdgeLogged++
		}
	}

	var lastPublishedMs, lastFirstLoggedMs int64
	for key := range required {
		topic := topicOf(key.topic)
		result.expected++
		topic.expected++
		lastPublishedMs = max(lastPublishedMs, publishedAt[key])
		firstMs, delivered := firstLoggedAt[key]
		if delivered {
			delay := firstMs - publishedAt[key]
			result.received++
			topic.received++
			topic.delaysMs = append(topic.delaysMs, delay)
			result.delaysMs = append(result.delaysMs, delay)
			result.slowestMs = max(result.slowestMs, delay)
			lastFirstLoggedMs = max(lastFirstLoggedMs, firstMs)
		}
		if expect.cutoffMs != 0 && publishedAt[key] > expect.cutoffMs {
			result.afterCutoff++
			if delivered {
				result.loggedAfterCutoff++
			}
		} else if !delivered {
			result.missing++
			topic.missing++
		}
	}
	if result.expected > 0 && result.received == result.expected {
		result.drainedMs = lastFirstLoggedMs - lastPublishedMs
	}

	slices.Sort(result.delaysMs)
	for _, topic := range byTopic {
		slices.Sort(topic.delaysMs)
		result.topics = append(result.topics, *topic)
	}
	slices.SortFunc(result.topics, func(first, second topicReport) int { return strings.Compare(first.topic, second.topic) })
	result.failures = failuresOf(result, expect)
	return result
}

// percentileMs is the nearest-rank percentile of sorted delays, or -1 when there are none.
func percentileMs(sortedDelays []int64, percent int) int64 {
	if len(sortedDelays) == 0 {
		return -1
	}
	rank := (percent*len(sortedDelays) + 99) / 100
	return sortedDelays[max(rank, 1)-1]
}

// formatMs prints a time in ms, or "-" for the -1 of a time that was not measured.
func formatMs(milliseconds int64) string {
	if milliseconds < 0 {
		return "-"
	}
	return fmt.Sprintf("%d ms", milliseconds)
}

func failuresOf(result report, expect expectation) []string {
	var failures []string
	fail := func(failed bool, message string) {
		if failed {
			failures = append(failures, message)
		}
	}
	fail(result.published == 0, "the publisher log is empty")
	fail(result.g2Duplicates > 0, "a G2 publication was logged more than once")
	fail(expect.noDuplicates && result.g1Duplicates > 0, "a publication was logged more than once")
	fail(result.notSubscribed > 0, "the subscriber got topics it did not subscribe to")
	fail(result.notPublished > 0, "the subscriber logged something never published")
	fail(expect.cutoffMs == 0 && result.missing > 0, "publications are missing")
	fail(expect.cutoffMs != 0 && result.afterCutoff == 0, "nothing was published after the cutoff, so eviction was not tested")
	fail(expect.cutoffMs != 0 && result.loggedAfterCutoff > 0, "publications made after eviction were logged")
	fail(expect.maxDelayMs != 0 && result.slowestMs > expect.maxDelayMs, fmt.Sprintf("a publication took longer than %d ms to arrive", expect.maxDelayMs))
	return failures
}

func (result report) write(output io.Writer, indent string) {
	topicWidth := len("topic")
	for _, topic := range result.topics {
		topicWidth = max(topicWidth, len(topic.topic))
	}
	table := tabwriter.NewWriter(output, 0, 0, 2, ' ', tabwriter.AlignRight)
	fmt.Fprintf(table, "%s%-*s\tqos\texpected\treceived\tmissing\tdups\tp50\tp95\tmax\t\n", indent, topicWidth, "topic")
	for _, topic := range result.topics {
		qos := "G1"
		if topic.g2 {
			qos = "G2"
		}
		fmt.Fprintf(table, "%s%-*s\t%s\t%d\t%d\t%d\t%d\t%s\t%s\t%s\t\n", indent, topicWidth, topic.topic, qos, topic.expected, topic.received,
			topic.missing, topic.duplicates, formatMs(percentileMs(topic.delaysMs, 50)), formatMs(percentileMs(topic.delaysMs, 95)),
			formatMs(percentileMs(topic.delaysMs, 100)))
	}
	fmt.Fprintf(table, "%s%-*s\t\t%d\t%d\t%d\t%d\t%s\t%s\t%s\t\n", indent, topicWidth, "all", result.expected, result.received, result.missing,
		result.g1Duplicates+result.g2Duplicates, formatMs(percentileMs(result.delaysMs, 50)), formatMs(percentileMs(result.delaysMs, 95)),
		formatMs(percentileMs(result.delaysMs, 100)))
	table.Flush()

	if result.drainedMs >= 0 {
		fmt.Fprintf(output, "%slast delivery %d ms after the last publication\n", indent, result.drainedMs)
	}
	fmt.Fprintf(output, "%sG1 duplicates %d, G2 duplicates %d, not subscribed but logged %d, never published but logged %d\n", indent,
		result.g1Duplicates, result.g2Duplicates, result.notSubscribed, result.notPublished)
	if result.atEdge > 0 {
		fmt.Fprintf(output, "%sat an at action's edge %d, of which logged %d (either is fine)\n", indent, result.atEdge, result.atEdgeLogged)
	}
	if result.checkedCutoff {
		fmt.Fprintf(output, "%sevicted: %d published after the cutoff, %d of them logged; missing before it is allowed\n", indent,
			result.afterCutoff, result.loggedAfterCutoff)
	}
	for _, failure := range result.failures {
		fmt.Fprintf(output, "%sFAIL: %s\n", indent, failure)
	}
}

// expectationFor builds a subscriber's windows from its config, at actions counted from startMs in time order; a topic is G2 if its flow and the strongest filter that ever matches it are qos 2.
func expectationFor(subscriber roleConfig, flows []flow, startMs int64) expectation {
	expect := expectation{edgeMs: atEdgeMs, g2Topics: make(map[string]bool)}
	openSince := make(map[string]int64)
	strongestQoS := make(map[string]int)
	open := func(filter string, fromMs int64, qos int) {
		if _, isOpen := openSince[filter]; !isOpen {
			openSince[filter] = fromMs
		}
		strongestQoS[filter] = max(strongestQoS[filter], qos)
	}
	for _, held := range subscriber.subscribe {
		open(held.filter, 0, held.qos)
	}
	actions := slices.Clone(subscriber.at)
	slices.SortStableFunc(actions, func(first, second timedAction) int { return int(first.afterMs - second.afterMs) })
	for _, action := range actions {
		actionMs := startMs + action.afterMs
		if !action.unsubscribe {
			open(action.filter, actionMs, action.qos)
		} else if fromMs, isOpen := openSince[action.filter]; isOpen {
			expect.windows = append(expect.windows, window{filter: action.filter, fromMs: fromMs, untilMs: actionMs})
			delete(openSince, action.filter)
		}
	}
	for filter, fromMs := range openSince {
		expect.windows = append(expect.windows, window{filter: filter, fromMs: fromMs})
	}

	for _, published := range flows {
		strongest := 0
		for filter, qos := range strongestQoS {
			if matches(filter, published.topic) {
				strongest = max(strongest, qos)
			}
		}
		if published.qos == 2 && strongest == 2 {
			expect.g2Topics[published.topic] = true
		}
	}
	return expect
}
