// Command scenario runs the test scenarios on loopback and checks subscriber logs against publisher logs.
//
//	go -C test run ./scenario [-out DIR] all | <scenario>...
//	go -C test run ./scenario [-out DIR] -loss 0,5,10,20 <scenario>...
//	go -C test run ./scenario check [options] PUB_LOG... SUB_LOG
package main

import (
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
)

func main() {
	os.Exit(run(os.Args[1:]))
}

func run(arguments []string) int {
	if len(arguments) > 0 && arguments[0] == "check" {
		return runCheck(arguments[1:])
	}
	flags := flag.NewFlagSet("scenario", flag.ContinueOnError)
	flags.Usage = func() {
		fmt.Fprintln(flags.Output(), "usage: go -C test run ./scenario [-v] [-out DIR] [-parallel N] [-loss RATES] all | <scenario>...")
		fmt.Fprintln(flags.Output(), "       go -C test run ./scenario check -h")
		flags.PrintDefaults()
	}
	outRoot := flags.String("out", "/tmp/cc-tp2-test", "folder for each run's configs, logs, stderr and checks")
	parallel := flags.Int("parallel", 0, "how many scenarios run at the same time; 0 runs them all at once, 1 one after another (for latency numbers to report)")
	verbose := flags.Bool("v", false, "also print each run's details (roles, per-topic table) as it ends; they are always saved in its folder as details.txt")
	lossRates := flags.String("loss", "", "comma-separated packet loss rates in % to run each scenario at on lo (needs sudo), e.g. 0,5,10,20")
	if err := flags.Parse(arguments); err != nil {
		return 2
	}
	scenarios := flags.Args()
	if len(scenarios) == 0 {
		flags.Usage()
		return 2
	}
	repo, err := findRepo()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	if scenarios[0] == "all" {
		if scenarios, err = listScenarios(repo); err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 2
		}
	}
	lock, err := lockRuns(runLockPath)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	defer lock.Close()
	if *lossRates != "" {
		return runSweep(repo, *outRoot, strings.Split(*lossRates, ","), scenarios, *parallel, *verbose, os.Stdout)
	}

	loss := lossOnLoopback()
	tracker := newProgress(os.Stdout, len(scenarios), scenarios, *verbose)
	results, err := runScenarios(repo, *outRoot, scenarios, *parallel, tracker.finished(loss))
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	status := 0
	var records []runRecord
	for index, name := range scenarios {
		if !results[index].passed {
			status = 1
		}
		records = append(records, runRecord{loss: loss, scenario: name, result: results[index]})
	}
	if err := writeSummary(*outRoot, records, os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	return status
}

// findRepo walks up from the working directory to the folder holding run.sh and test/scenarios.
func findRepo() (string, error) {
	folder, err := os.Getwd()
	if err != nil {
		return "", err
	}
	for {
		if _, err := os.Stat(filepath.Join(folder, "run.sh")); err == nil {
			if _, err := os.Stat(filepath.Join(folder, "test", "scenarios")); err == nil {
				return folder, nil
			}
		}
		parent := filepath.Dir(folder)
		if parent == folder {
			return "", errors.New("run it from inside the repository: no run.sh with test/scenarios above the working directory")
		}
		folder = parent
	}
}

// runLockPath is held by the run in progress, since two runs share the ports, bin/ and the output folder.
const runLockPath = "/tmp/cc-tp2-scenario.lock"

// lockRuns takes the run lock or fails if another run holds it; the kernel releases it when the process ends, however it ends.
func lockRuns(path string) (*os.File, error) {
	lock, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		lock.Close()
		return nil, fmt.Errorf("another scenario run is going (it holds %s); wait for it to end", path)
	}
	return lock, nil
}

// repeated collects a flag given several times.
type repeated []string

func (values *repeated) String() string { return strings.Join(*values, " ") }

func (values *repeated) Set(value string) error {
	*values = append(*values, value)
	return nil
}

// runCheck compares logs by hand, e.g. after a run in CORE; it exits 0 if the subscriber's log is right, 1 if not.
func runCheck(arguments []string) int {
	flags := flag.NewFlagSet("check", flag.ContinueOnError)
	flags.Usage = func() {
		fmt.Fprintln(flags.Output(), "usage: go -C test run ./scenario check [options] PUB_LOG... SUB_LOG")
		fmt.Fprintln(flags.Output(), "Without -filter or -window the subscriber should get every topic. Paths are read from the test folder, so pass absolute ones.")
		flags.PrintDefaults()
	}
	var filters, windows, g2Topics repeated
	flags.Var(&filters, "filter", "a filter the subscriber held the whole run (\"a/b/c\" or \"a/*\"); repeat for each")
	flags.Var(&windows, "window", "FILTER,FROM_MS,UNTIL_MS: a filter held only between two Unix ms times (\"-\" for no bound), for at actions")
	edgeMs := flags.Int64("edge", 0, "publications this many ms from a window bound may or may not be logged")
	flags.Var(&g2Topics, "g2", "a topic delivered as G2, so it can't have duplicates; repeat for each")
	cutoffMs := flags.Int64("cutoff", 0, "Unix ms the subscriber was evicted at: nothing published later may be logged, earlier ones may be missing")
	maxDelayMs := flags.Int64("max-delay", 0, "every publication has to arrive within this many ms")
	noDuplicates := flags.Bool("no-duplicates", false, "no duplicates at all, not even G1 (only without packet loss)")
	if err := flags.Parse(arguments); err != nil {
		return 2
	}
	if flags.NArg() < 2 {
		flags.Usage()
		return 2
	}

	expect := expectation{edgeMs: *edgeMs, g2Topics: make(map[string]bool), cutoffMs: *cutoffMs, maxDelayMs: *maxDelayMs, noDuplicates: *noDuplicates}
	for _, filter := range filters {
		expect.windows = append(expect.windows, window{filter: filter})
	}
	for _, text := range windows {
		held, err := parseWindow(text)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 2
		}
		expect.windows = append(expect.windows, held)
	}
	for _, topic := range g2Topics {
		expect.g2Topics[topic] = true
	}

	paths := flags.Args()
	var publications []logLine
	for _, path := range paths[:len(paths)-1] {
		lines, err := readLog(path)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 2
		}
		publications = append(publications, lines...)
	}
	deliveries, err := readLog(paths[len(paths)-1])
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	check := compareLogs(publications, deliveries, expect)
	check.write(os.Stdout, "")
	if len(check.failures) > 0 {
		return 1
	}
	return 0
}

// parseWindow reads "FILTER,FROM_MS,UNTIL_MS", with "-" for a bound that is not there.
func parseWindow(text string) (window, error) {
	parts := strings.Split(text, ",")
	if len(parts) != 3 {
		return window{}, fmt.Errorf("-window %q: want FILTER,FROM_MS,UNTIL_MS", text)
	}
	held := window{filter: parts[0]}
	for index, bound := range []*int64{&held.fromMs, &held.untilMs} {
		if parts[index+1] == "-" {
			continue
		}
		value, err := strconv.ParseInt(parts[index+1], 10, 64)
		if err != nil {
			return window{}, fmt.Errorf("-window %q: %w", text, err)
		}
		*bound = value
	}
	return held, nil
}
