package main

import (
	"encoding/csv"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"text/tabwriter"
)

// runRecord is one scenario run at one packet loss rate.
type runRecord struct {
	loss     string
	scenario string
	result   scenarioResult
}

type runTotals struct {
	subscribers  int
	expected     int
	received     int
	missing      int
	g1Duplicates int
	g2Duplicates int
	delaysMs     []int64
	drainedMs    int64
	notes        []string
}

func totalsOf(result scenarioResult) runTotals {
	totals := runTotals{subscribers: len(result.subscribers), drainedMs: -1}
	for _, subscriber := range result.subscribers {
		check, checked := result.checks[subscriber]
		if result.skipped {
			continue
		}
		if !checked {
			totals.notes = append(totals.notes, subscriber+" not checked")
			continue
		}
		totals.expected += check.expected
		totals.received += check.received
		totals.missing += check.missing
		totals.g1Duplicates += check.g1Duplicates
		totals.g2Duplicates += check.g2Duplicates
		totals.delaysMs = append(totals.delaysMs, check.delaysMs...)
		totals.drainedMs = max(totals.drainedMs, check.drainedMs)
		if check.checkedCutoff {
			totals.notes = append(totals.notes, subscriber+" evicted")
		}
	}
	slices.Sort(totals.delaysMs)
	return totals
}

// progress prints the PROGRESS section: one numbered line per finished run, and its details too when verbose.
type progress struct {
	output        io.Writer
	total         int
	done          int
	scenarioWidth int
	verbose       bool
}

func newProgress(output io.Writer, total int, scenarios []string, verbose bool) *progress {
	tracker := &progress{output: output, total: total, verbose: verbose}
	for _, name := range scenarios {
		tracker.scenarioWidth = max(tracker.scenarioWidth, len(name))
	}
	fmt.Fprintln(output, "PROGRESS")
	return tracker
}

// finished returns the callback runScenarios calls as each run of a round at loss ends.
func (tracker *progress) finished(loss string) func(name string, result scenarioResult, details []byte) {
	return func(name string, result scenarioResult, details []byte) {
		tracker.done++
		if tracker.verbose {
			fmt.Fprintf(tracker.output, "\n%s\n", details)
		}
		fmt.Fprintf(tracker.output, "  [%*d/%d]  %4s  %-*s  %s  %6.1f s\n", len(strconv.Itoa(tracker.total)), tracker.done, tracker.total,
			loss+"%", tracker.scenarioWidth, name, verdictOf(result), result.wallTime.Seconds())
	}
}

// note prints a line about the run as a whole in the PROGRESS section, such as a loss rate that could not be set.
func (tracker *progress) note(format string, arguments ...any) {
	fmt.Fprintf(tracker.output, "  "+format+"\n", arguments...)
}

// writeSummary prints the RESULTS table, the FAILURES grouped by run and a closing count, and saves them as summary.txt, with summary.csv and topics.csv, in outRoot.
func writeSummary(outRoot string, records []runRecord, output io.Writer) error {
	summaryText, err := os.Create(filepath.Join(outRoot, "summary.txt"))
	if err != nil {
		return err
	}
	defer summaryText.Close()
	both := io.MultiWriter(output, summaryText)
	fmt.Fprintln(output)
	fmt.Fprintln(both, "RESULTS")

	scenarioWidth := len("scenario")
	for _, record := range records {
		scenarioWidth = max(scenarioWidth, len(record.scenario))
	}
	table := tabwriter.NewWriter(both, 0, 0, 2, ' ', tabwriter.AlignRight)
	fmt.Fprintf(table, "  loss\t%-*s\tresult\tsubs\texpected\treceived\tmissing\tg1_dups\tg2_dups\tp50\tp95\tmax\tdrained\tpub_time\t  notes\n", scenarioWidth, "scenario")
	for _, record := range records {
		totals := totalsOf(record.result)
		fmt.Fprintf(table, "  %s%%\t%-*s\t%s\t%d\t%d\t%d\t%d\t%d\t%d\t%s\t%s\t%s\t%s\t%.1f s\t  %s\n", record.loss, scenarioWidth, record.scenario,
			verdictOf(record.result), totals.subscribers, totals.expected, totals.received, totals.missing, totals.g1Duplicates,
			totals.g2Duplicates, formatMs(percentileMs(totals.delaysMs, 50)), formatMs(percentileMs(totals.delaysMs, 95)),
			formatMs(percentileMs(totals.delaysMs, 100)), formatMs(totals.drainedMs), float64(record.result.publisherTimeMs)/1000,
			strings.Join(totals.notes, ", "))
	}
	table.Flush()
	writeFailures(both, records, scenarioWidth)

	counts := map[string]int{}
	for _, record := range records {
		counts[verdictOf(record.result)]++
	}
	fmt.Fprintf(both, "\n%d runs: %d passed, %d failed, %d skipped. Tables in %s (summary.txt, summary.csv, topics.csv)\n",
		len(records), counts["PASS"], counts["FAIL"], counts["SKIP"], outRoot)

	if err := writeSummaryCSV(filepath.Join(outRoot, "summary.csv"), records); err != nil {
		return err
	}
	return writeTopicsCSV(filepath.Join(outRoot, "topics.csv"), records)
}

// writeFailures prints the FAILURES section: each failed run with where its details are, then its reasons.
func writeFailures(output io.Writer, records []runRecord, scenarioWidth int) {
	var failed []runRecord
	for _, record := range records {
		if len(record.result.failures) > 0 {
			failed = append(failed, record)
		}
	}
	if len(failed) == 0 {
		fmt.Fprintln(output, "\nFAILURES: none")
		return
	}
	fmt.Fprintf(output, "\nFAILURES: %d run(s)\n", len(failed))
	for _, record := range failed {
		fmt.Fprintf(output, "  %4s  %-*s  details in %s\n", record.loss+"%", scenarioWidth, record.scenario, record.result.detailsPath)
		for _, failure := range record.result.failures {
			fmt.Fprintf(output, "          %s\n", failure)
		}
	}
}

func verdictOf(result scenarioResult) string {
	if result.skipped {
		return "SKIP"
	}
	if result.passed {
		return "PASS"
	}
	return "FAIL"
}

// csvMs writes a time in ms as a bare number, or empty for one that was not measured.
func csvMs(milliseconds int64) string {
	if milliseconds < 0 {
		return ""
	}
	return strconv.FormatInt(milliseconds, 10)
}

func writeSummaryCSV(path string, records []runRecord) error {
	rows := [][]string{{"loss_percent", "scenario", "result", "subscribers", "expected", "received", "missing", "g1_dups", "g2_dups",
		"p50_ms", "p95_ms", "max_ms", "drained_ms", "pub_time_ms", "notes"}}
	for _, record := range records {
		totals := totalsOf(record.result)
		rows = append(rows, []string{record.loss, record.scenario, verdictOf(record.result), strconv.Itoa(totals.subscribers),
			strconv.Itoa(totals.expected), strconv.Itoa(totals.received), strconv.Itoa(totals.missing), strconv.Itoa(totals.g1Duplicates),
			strconv.Itoa(totals.g2Duplicates), csvMs(percentileMs(totals.delaysMs, 50)), csvMs(percentileMs(totals.delaysMs, 95)),
			csvMs(percentileMs(totals.delaysMs, 100)), csvMs(totals.drainedMs), strconv.FormatInt(record.result.publisherTimeMs, 10),
			strings.Join(totals.notes, "; ")})
	}
	return writeCSV(path, rows)
}

func writeTopicsCSV(path string, records []runRecord) error {
	rows := [][]string{{"loss_percent", "scenario", "subscriber", "topic", "qos", "expected", "received", "missing", "dups",
		"p50_ms", "p95_ms", "max_ms"}}
	for _, record := range records {
		for _, subscriber := range record.result.subscribers {
			for _, topic := range record.result.checks[subscriber].topics {
				qos := "G1"
				if topic.g2 {
					qos = "G2"
				}
				rows = append(rows, []string{record.loss, record.scenario, subscriber, topic.topic, qos, strconv.Itoa(topic.expected),
					strconv.Itoa(topic.received), strconv.Itoa(topic.missing), strconv.Itoa(topic.duplicates),
					csvMs(percentileMs(topic.delaysMs, 50)), csvMs(percentileMs(topic.delaysMs, 95)), csvMs(percentileMs(topic.delaysMs, 100))})
			}
		}
	}
	return writeCSV(path, rows)
}

func writeCSV(path string, rows [][]string) error {
	file, err := os.Create(path)
	if err != nil {
		return err
	}
	writer := csv.NewWriter(file)
	writer.WriteAll(rows)
	if err := writer.Error(); err != nil {
		file.Close()
		return err
	}
	return file.Close()
}
