package main

import (
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"testing"
)

// publishedEverySecond returns publications of topic with message ids 1..count, id n published at n*1000 ms.
func publishedEverySecond(topic string, count int) []logLine {
	var lines []logLine
	for messageID := 1; messageID <= count; messageID++ {
		lines = append(lines, logLine{timestampMs: int64(messageID) * 1000, id: "pub1", topic: topic, messageID: strconv.Itoa(messageID)})
	}
	return lines
}

// deliveredIDs returns deliveries of topic logged 5 ms after each id was published, one line per id given.
func deliveredIDs(topic string, messageIDs ...int) []logLine {
	var lines []logLine
	for _, messageID := range messageIDs {
		lines = append(lines, logLine{timestampMs: int64(messageID)*1000 + 5, id: "sub1", topic: topic, messageID: strconv.Itoa(messageID)})
	}
	return lines
}

func TestCompareLogs(t *testing.T) {
	const topic = "north/station7/humidity"
	everyTopic := expectation{}
	// a/* held from 4000 to 7000 ms with a 500 ms edge: ids 5 and 6 are required, 4 and 7 optional, the rest forbidden.
	midRun := expectation{windows: []window{{filter: "north/*", fromMs: 4000, untilMs: 7000}}, edgeMs: 500}
	g2 := expectation{g2Topics: map[string]bool{topic: true}}

	testCases := []struct {
		name       string
		expect     expectation
		deliveries []logLine
		want       counts
		failures   []string
	}{
		{
			name:       "everything once",
			expect:     everyTopic,
			deliveries: deliveredIDs(topic, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10),
			want:       counts{received: 10, published: 10, expected: 10, delivered: 10, slowestMs: 5},
		},
		{
			name:       "one missing",
			expect:     everyTopic,
			deliveries: deliveredIDs(topic, 1, 2, 3, 4, 5, 6, 7, 8, 9),
			want:       counts{received: 9, published: 10, expected: 10, delivered: 9, missing: 1, slowestMs: 5},
			failures:   []string{"publications are missing"},
		},
		{
			name:       "G1 duplicate is allowed",
			expect:     everyTopic,
			deliveries: deliveredIDs(topic, 1, 2, 3, 3, 4, 5, 6, 7, 8, 9, 10),
			want:       counts{received: 10, published: 10, expected: 10, delivered: 10, g1Duplicates: 1, slowestMs: 5},
		},
		{
			name:       "G1 duplicate fails without loss",
			expect:     expectation{noDuplicates: true},
			deliveries: deliveredIDs(topic, 1, 2, 3, 3, 4, 5, 6, 7, 8, 9, 10),
			want:       counts{received: 10, published: 10, expected: 10, delivered: 10, g1Duplicates: 1, slowestMs: 5},
			failures:   []string{"a publication was logged more than once"},
		},
		{
			name:       "G2 duplicate fails",
			expect:     g2,
			deliveries: deliveredIDs(topic, 1, 2, 3, 3, 3, 4, 5, 6, 7, 8, 9, 10),
			want:       counts{received: 10, published: 10, expected: 10, delivered: 10, g2Duplicates: 2, slowestMs: 5},
			failures:   []string{"a G2 publication was logged more than once"},
		},
		{
			name:       "window with its edges logged",
			expect:     midRun,
			deliveries: deliveredIDs(topic, 4, 5, 6, 7),
			want:       counts{received: 2, atEdgeLogged: 2, published: 10, expected: 2, delivered: 4, atEdge: 2, slowestMs: 5},
		},
		{
			name:       "window with its edges not logged",
			expect:     midRun,
			deliveries: deliveredIDs(topic, 5, 6),
			want:       counts{received: 2, published: 10, expected: 2, delivered: 2, atEdge: 2, slowestMs: 5},
		},
		{
			name:       "window missing a required one",
			expect:     midRun,
			deliveries: deliveredIDs(topic, 4, 5),
			want:       counts{received: 1, atEdgeLogged: 1, published: 10, expected: 2, delivered: 2, missing: 1, atEdge: 2, slowestMs: 5},
			failures:   []string{"publications are missing"},
		},
		{
			name:       "logged after the unsubscribe",
			expect:     midRun,
			deliveries: deliveredIDs(topic, 5, 6, 8),
			want:       counts{received: 2, published: 10, expected: 2, delivered: 3, notSubscribed: 1, atEdge: 2, slowestMs: 5},
			failures:   []string{"the subscriber got topics it did not subscribe to"},
		},
		{
			name:       "logged before the subscribe",
			expect:     midRun,
			deliveries: deliveredIDs(topic, 3, 5, 6),
			want:       counts{received: 2, published: 10, expected: 2, delivered: 3, notSubscribed: 1, atEdge: 2, slowestMs: 5},
			failures:   []string{"the subscriber got topics it did not subscribe to"},
		},
		{
			name:       "topic of another filter",
			expect:     expectation{windows: []window{{filter: "south/*"}}},
			deliveries: deliveredIDs(topic, 1),
			want:       counts{received: 0, published: 10, delivered: 1, notSubscribed: 1},
			failures:   []string{"the subscriber got topics it did not subscribe to"},
		},
		{
			name:       "never published",
			expect:     everyTopic,
			deliveries: append(deliveredIDs(topic, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10), deliveredIDs("south/station2/wind", 1)...),
			want:       counts{received: 10, published: 10, expected: 10, delivered: 11, notPublished: 1, slowestMs: 5},
			failures:   []string{"the subscriber logged something never published"},
		},
		{
			// Evicted at 6500 ms: ids 7..10 come after it, and ids before it may be missing.
			name:       "evicted, nothing logged after the cutoff",
			expect:     expectation{cutoffMs: 6500},
			deliveries: deliveredIDs(topic, 1, 2, 3),
			want:       counts{received: 3, published: 10, expected: 10, delivered: 3, missing: 3, slowestMs: 5, checkedCutoff: true, afterCutoff: 4},
		},
		{
			name:       "evicted, but logged after the cutoff",
			expect:     expectation{cutoffMs: 6500},
			deliveries: deliveredIDs(topic, 1, 2, 3, 8),
			want:       counts{received: 4, published: 10, expected: 10, delivered: 4, missing: 3, slowestMs: 5, checkedCutoff: true, afterCutoff: 4, loggedAfterCutoff: 1},
			failures:   []string{"publications made after eviction were logged"},
		},
		{
			name:       "too slow",
			expect:     expectation{maxDelayMs: 4},
			deliveries: deliveredIDs(topic, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10),
			want:       counts{received: 10, published: 10, expected: 10, delivered: 10, slowestMs: 5},
			failures:   []string{"a publication took longer than 4 ms to arrive"},
		},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			got := compareLogs(publishedEverySecond(topic, 10), testCase.deliveries, testCase.expect)
			if !slices.Equal(got.failures, testCase.failures) {
				t.Errorf("failures = %q, want %q", got.failures, testCase.failures)
			}
			if got.counts != testCase.want {
				t.Errorf("counts = %+v\nwant     %+v", got.counts, testCase.want)
			}
		})
	}
}

func TestCompareLogsPerTopicLatencyAndDrain(t *testing.T) {
	publications := append(publishedEverySecond("north/station7/temperature", 4), publishedEverySecond("north/station7/humidity", 4)...)
	deliveries := []logLine{
		{timestampMs: 1010, topic: "north/station7/temperature", messageID: "1"},
		{timestampMs: 2020, topic: "north/station7/temperature", messageID: "2"},
		{timestampMs: 2500, topic: "north/station7/temperature", messageID: "2"},
		{timestampMs: 3030, topic: "north/station7/temperature", messageID: "3"},
		{timestampMs: 4400, topic: "north/station7/temperature", messageID: "4"},
		{timestampMs: 1001, topic: "north/station7/humidity", messageID: "1"},
		{timestampMs: 2002, topic: "north/station7/humidity", messageID: "2"},
		{timestampMs: 3003, topic: "north/station7/humidity", messageID: "3"},
	}
	got := compareLogs(publications, deliveries, expectation{g2Topics: map[string]bool{"north/station7/humidity": true}})

	want := []topicReport{
		{topic: "north/station7/humidity", g2: true, expected: 4, received: 3, missing: 1, delaysMs: []int64{1, 2, 3}},
		{topic: "north/station7/temperature", expected: 4, received: 4, duplicates: 1, delaysMs: []int64{10, 20, 30, 400}},
	}
	if !reflect.DeepEqual(got.topics, want) {
		t.Errorf("topics = %+v\nwant     %+v", got.topics, want)
	}
	if !slices.Equal(got.delaysMs, []int64{1, 2, 3, 10, 20, 30, 400}) {
		t.Errorf("delaysMs = %v", got.delaysMs)
	}
	// north/station7/humidity 4 never arrived, so the log never drained.
	if got.drainedMs != -1 {
		t.Errorf("drainedMs with one missing = %d, want -1", got.drainedMs)
	}
	// Once it arrives everything has: the last publications are at 4000 ms and the last first copy is logged at 4400 ms.
	deliveries = append(deliveries, logLine{timestampMs: 4004, topic: "north/station7/humidity", messageID: "4"})
	if drained := compareLogs(publications, deliveries, expectation{}).drainedMs; drained != 400 {
		t.Errorf("drainedMs = %d, want 400", drained)
	}
}

func TestPercentileMs(t *testing.T) {
	var oneToHundred []int64
	for delay := int64(1); delay <= 100; delay++ {
		oneToHundred = append(oneToHundred, delay)
	}
	for _, testCase := range []struct {
		delays  []int64
		percent int
		want    int64
	}{
		{oneToHundred, 50, 50},
		{oneToHundred, 95, 95},
		{oneToHundred, 100, 100},
		{[]int64{7}, 50, 7},
		{[]int64{1, 2, 3}, 50, 2},
		{nil, 50, -1},
	} {
		if got := percentileMs(testCase.delays, testCase.percent); got != testCase.want {
			t.Errorf("percentileMs(%v, %d) = %d, want %d", testCase.delays, testCase.percent, got, testCase.want)
		}
	}
}

func TestCompareLogsWithEmptyPublisherLogFails(t *testing.T) {
	got := compareLogs(nil, nil, expectation{})
	if !slices.Equal(got.failures, []string{"the publisher log is empty"}) {
		t.Errorf("failures = %q", got.failures)
	}
}

func TestExpectationFor(t *testing.T) {
	const startMs = 100000
	subscriber, err := parseRoleConfig([]byte(`# sub1
broker_control = 10.0.5.20:7330
duration       = 20
subscribe      = north/* qos=1                       # from the start
at             = 11 unsubscribe=north/*
at             = 9 subscribe=south/station2/pressure qos=2
at             = 12 unsubscribe=east/*               # never held
`))
	if err != nil {
		t.Fatal(err)
	}
	flows := []flow{
		{topic: "north/station7/temperature", qos: 1},
		{topic: "south/station2/pressure", qos: 2},
		{topic: "north/station7/humidity", qos: 2},
	}
	got := expectationFor(subscriber, flows, startMs)

	wantWindows := []window{
		{filter: "north/*", untilMs: startMs + 11000},
		{filter: "south/station2/pressure", fromMs: startMs + 9000},
	}
	if !sameWindows(got.windows, wantWindows) {
		t.Errorf("windows = %+v, want %+v", got.windows, wantWindows)
	}
	// north/station7/humidity is a G2 flow, but sub1 only holds it with a G1 filter.
	if !got.g2Topics["south/station2/pressure"] || got.g2Topics["north/station7/humidity"] || len(got.g2Topics) != 1 {
		t.Errorf("g2Topics = %v, want only south/station2/pressure", got.g2Topics)
	}
	if got.edgeMs != atEdgeMs {
		t.Errorf("edgeMs = %d, want %d", got.edgeMs, atEdgeMs)
	}
}

func TestExpectationForOverlappingFiltersTakesTheStrongestQoS(t *testing.T) {
	subscriber := roleConfig{subscribe: []subscription{{filter: "north/*", qos: 1}, {filter: "north/station7/humidity", qos: 2}}}
	got := expectationFor(subscriber, []flow{{topic: "north/station7/humidity", qos: 2}}, 0)
	if !got.g2Topics["north/station7/humidity"] {
		t.Errorf("g2Topics = %v, want north/station7/humidity", got.g2Topics)
	}
}

func sameWindows(got, want []window) bool {
	byFilter := func(first, second window) int {
		if first.filter < second.filter {
			return -1
		}
		if first.filter > second.filter {
			return 1
		}
		return 0
	}
	got, want = slices.Clone(got), slices.Clone(want)
	slices.SortFunc(got, byFilter)
	slices.SortFunc(want, byFilter)
	return slices.Equal(got, want)
}

func TestReadLog(t *testing.T) {
	folder := t.TempDir()
	good := filepath.Join(folder, "good.log")
	os.WriteFile(good, []byte("1764770000123 sub1 north/station7/humidity 7\n"), 0o644)
	lines, err := readLog(good)
	if err != nil || len(lines) != 1 || lines[0] != (logLine{timestampMs: 1764770000123, id: "sub1", topic: "north/station7/humidity", messageID: "7"}) {
		t.Errorf("readLog = %+v, %v", lines, err)
	}

	empty := filepath.Join(folder, "empty.log")
	os.WriteFile(empty, nil, 0o644)
	if lines, err := readLog(empty); err != nil || len(lines) != 0 {
		t.Errorf("empty log = %+v, %v; want no lines", lines, err)
	}

	for name, content := range map[string]string{
		"three fields":       "1764770000123 sub1 7\n",
		"seconds with comma": "1764770000,123 sub1 north/station7/humidity 7\n",
		"two spaces":         "1764770000123  sub1 north/station7/humidity 7\n",
	} {
		path := filepath.Join(folder, "bad.log")
		os.WriteFile(path, []byte(content), 0o644)
		if _, err := readLog(path); err == nil {
			t.Errorf("%s: readLog accepted %q", name, content)
		}
	}
}

func TestParseWindow(t *testing.T) {
	got, err := parseWindow("north/*,-,1764770011000")
	if err != nil || got != (window{filter: "north/*", untilMs: 1764770011000}) {
		t.Errorf("parseWindow = %+v, %v", got, err)
	}
	if _, err := parseWindow("north/*,1"); err == nil {
		t.Error("parseWindow accepted two parts")
	}
}

func TestLoopbackConfig(t *testing.T) {
	got := string(loopbackConfig([]byte("broker_control = 10.0.3.20:7310\nlog = /tmp/tp2/sub1.log\n"), "/tmp/out", "127.0.3.1"))
	want := "broker_control = 127.0.3.1:7310\nlog = /tmp/out/sub1.log\n"
	if got != want {
		t.Errorf("loopbackConfig = %q, want %q", got, want)
	}
}
