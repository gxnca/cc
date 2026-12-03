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

// writeSummary prints one row per run and every FAIL reason, and saves them as summary.txt, summary.csv and topics.csv in outRoot.
func writeSummary(outRoot string, records []runRecord, output io.Writer) error {
	summaryText, err := os.Create(filepath.Join(outRoot, "summary.txt"))
	if err != nil {
		return err
	}
	defer summaryText.Close()
	both := io.MultiWriter(output, summaryText)

	scenarioWidth := len("scenario")
	for _, record := range records {
		scenarioWidth = max(scenarioWidth, len(record.scenario))
	}
	table := tabwriter.NewWriter(both, 0, 0, 2, ' ', tabwriter.AlignRight)
	fmt.Fprintf(table, "loss\t%-*s\tresult\tsubs\texpected\treceived\tmissing\tg1_dups\tg2_dups\tp50\tp95\tmax\tdrained\tpub_time\t  notes\n", scenarioWidth, "scenario")
	for _, record := range records {
		totals := totalsOf(record.result)
		fmt.Fprintf(table, "%s%%\t%-*s\t%s\t%d\t%d\t%d\t%d\t%d\t%d\t%s\t%s\t%s\t%s\t%.1f s\t  %s\n", record.loss, scenarioWidth, record.scenario,
			verdictOf(record.result), totals.subscribers, totals.expected, totals.received, totals.missing, totals.g1Duplicates,
			totals.g2Duplicates, formatMs(percentileMs(totals.delaysMs, 50)), formatMs(percentileMs(totals.delaysMs, 95)),
			formatMs(percentileMs(totals.delaysMs, 100)), formatMs(totals.drainedMs), float64(record.result.publisherTimeMs)/1000,
			strings.Join(totals.notes, ", "))
	}
	table.Flush()
	for _, record := range records {
		for _, failure := range record.result.failures {
			fmt.Fprintf(both, "%s%% %s: %s\n", record.loss, record.scenario, failure)
		}
	}

	if err := writeSummaryCSV(filepath.Join(outRoot, "summary.csv"), records); err != nil {
		return err
	}
	return writeTopicsCSV(filepath.Join(outRoot, "topics.csv"), records)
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
