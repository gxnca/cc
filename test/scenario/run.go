package main

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"
)

// listScenarios returns every folder in test/scenarios, by phase and then by name.
func listScenarios(repo string) ([]string, error) {
	entries, err := os.ReadDir(filepath.Join(repo, "test", "scenarios"))
	if err != nil {
		return nil, err
	}
	phases := make(map[string]int)
	var names []string
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		settings, err := readScenarioSettings(filepath.Join(repo, "test", "scenarios", entry.Name(), "scenario.env"))
		if err != nil {
			return nil, err
		}
		phases[entry.Name()] = settings.phase
		names = append(names, entry.Name())
	}
	slices.SortFunc(names, func(first, second string) int {
		if phases[first] != phases[second] {
			return phases[first] - phases[second]
		}
		return strings.Compare(first, second)
	})
	return names, nil
}

const freezeGiveUp = 60 * time.Second

// watchdogGrace is how long after the longest duration every role still running is killed.
const watchdogGrace = 60 * time.Second

type scenarioResult struct {
	passed          bool
	skipped         bool
	wallTime        time.Duration
	detailsPath     string
	failures        []string
	subscribers     []string
	checks          map[string]report
	publisherTimeMs int64
}

type roleExit struct {
	role    string
	code    int
	endedAt time.Time
}

// roleKind is the run.sh role of an id like broker1, pub1 or sub3.
func roleKind(role string) string {
	switch {
	case strings.HasPrefix(role, "broker"):
		return "broker"
	case strings.HasPrefix(role, "pub"):
		return "publisher"
	default:
		return "subscriber"
	}
}

// rolesOf lists a scenario's roles from its config files, brokers first and subscribers last.
func rolesOf(scenarioDir string) (brokers, publishers, subscribers []string, err error) {
	paths, err := filepath.Glob(filepath.Join(scenarioDir, "*.conf"))
	if err != nil {
		return nil, nil, nil, err
	}
	for _, path := range paths {
		role := strings.TrimSuffix(filepath.Base(path), ".conf")
		switch roleKind(role) {
		case "broker":
			brokers = append(brokers, role)
		case "publisher":
			publishers = append(publishers, role)
		default:
			subscribers = append(subscribers, role)
		}
	}
	if len(brokers) == 0 || len(publishers) == 0 {
		return nil, nil, nil, fmt.Errorf("%s needs at least one broker and one publisher config", scenarioDir)
	}
	return brokers, publishers, subscribers, nil
}

// runScenario runs one scenario on loopback the way the test bench does and checks every subscriber's log.
func runScenario(repo, outRoot, name, address string, output io.Writer) (scenarioResult, error) {
	scenarioDir := filepath.Join(repo, "test", "scenarios", name)
	settings, err := readScenarioSettings(filepath.Join(scenarioDir, "scenario.env"))
	if errors.Is(err, fs.ErrNotExist) {
		return scenarioResult{}, fmt.Errorf("unknown scenario: %s", name)
	}
	if err != nil {
		return scenarioResult{}, err
	}
	brokers, publishers, subscribers, err := rolesOf(scenarioDir)
	if err != nil {
		return scenarioResult{}, err
	}
	roles := slices.Concat(brokers, publishers, subscribers)
	if settings.freezeSeconds > 0 && (!slices.Contains(roles, settings.freezeRole) || !slices.Contains(roles, settings.freezeTrigger)) {
		return scenarioResult{}, fmt.Errorf("%s: freeze_role %s or freeze_trigger %s is not one of its roles", name, settings.freezeRole, settings.freezeTrigger)
	}

	outDir := filepath.Join(outRoot, name)
	fmt.Fprintf(output, "=== %s: %s\n", name, settings.description)
	if loss := lossOnLoopback(); loss != "0" && settings.expectsNoLoss() {
		fmt.Fprintf(output, "SKIP %s   (its checks expect no loss, and lo has %s%%)\n", name, loss)
		return scenarioResult{passed: true, skipped: true, subscribers: subscribers, checks: map[string]report{}}, nil
	}

	configs := make(map[string]roleConfig, len(roles))
	for _, role := range roles {
		original, err := os.ReadFile(filepath.Join(scenarioDir, role+".conf"))
		if err != nil {
			return scenarioResult{}, err
		}
		rewritten := loopbackConfig(original, outDir, address)
		if err := os.WriteFile(filepath.Join(outDir, role+".conf"), rewritten, 0o644); err != nil {
			return scenarioResult{}, err
		}
		if configs[role], err = parseRoleConfig(rewritten); err != nil {
			return scenarioResult{}, fmt.Errorf("%s.conf: %w", role, err)
		}
	}
	for _, publisher := range publishers {
		fmt.Fprintf(output, "    load     %s: %s\n", publisher, describeLoad(configs[publisher]))
	}
	fmt.Fprintf(output, "    network  %d broker(s), %d subscriber(s) on loopback, %s%% loss\n", len(brokers), len(subscribers), lossOnLoopback())

	var longestMs int64
	for _, role := range slices.Concat(brokers, subscribers) {
		longestMs = max(longestMs, configs[role].durationMs)
	}

	// Like the test bench: the delivered files with no binary yet, every role at the same time, from another folder.
	runDir := deliveryDir(outDir)
	commands := make(map[string]*exec.Cmd, len(roles))
	startedAt := make(map[string]time.Time, len(roles))
	for _, role := range roles {
		stderrFile, err := os.Create(filepath.Join(outDir, role+".stderr"))
		if err != nil {
			return scenarioResult{}, err
		}
		defer stderrFile.Close()
		command := exec.Command(filepath.Join(runDir, "run.sh"), roleKind(role), "--id", role, "--config", filepath.Join(outDir, role+".conf"))
		command.Dir = outDir
		command.Stdout = stderrFile
		command.Stderr = stderrFile
		startedAt[role] = time.Now()
		if err := command.Start(); err != nil {
			return scenarioResult{}, fmt.Errorf("starting %s: %w", role, err)
		}
		commands[role] = command
	}

	exits := make(chan roleExit, len(roles))
	for role, command := range commands {
		go func() {
			command.Wait()
			exits <- roleExit{role: role, code: exitCode(command.ProcessState), endedAt: time.Now()}
		}()
	}

	freezeStarts := make(chan time.Time, 1)
	if settings.freezeSeconds > 0 {
		go func() {
			freezeStarts <- freezeWhenLogged(filepath.Join(outDir, settings.freezeTrigger+".log"), settings.freezeAfterLines,
				commands[settings.freezeRole].Process, time.Duration(settings.freezeSeconds*float64(time.Second)))
		}()
	}

	watchdog := time.AfterFunc(time.Duration(longestMs)*time.Millisecond+watchdogGrace, func() {
		for _, command := range commands {
			command.Process.Signal(syscall.SIGCONT)
			command.Process.Kill()
		}
	})
	ended := make(map[string]roleExit, len(roles))
	for range roles {
		exit := <-exits
		ended[exit.role] = exit
	}
	watchdog.Stop()
	var freezeStartedAt time.Time
	if settings.freezeSeconds > 0 {
		freezeStartedAt = <-freezeStarts
	}

	result := scenarioResult{subscribers: subscribers, checks: make(map[string]report)}
	fail := func(format string, arguments ...any) {
		result.failures = append(result.failures, fmt.Sprintf(format, arguments...))
	}

	if builds := countBuilds(outDir, roles); builds != 1 {
		fail("built %d times, want exactly once", builds)
	}
	for _, role := range roles {
		elapsed := ended[role].endedAt.Sub(startedAt[role])
		planned := ""
		if duration := configs[role].durationMs; duration != 0 {
			planned = fmt.Sprintf("  (duration %g s)", float64(duration)/1000)
		}
		fmt.Fprintf(output, "    %-8s exit %-3d %6.1f s%s\n", role, ended[role].code, elapsed.Seconds(), planned)
		if ended[role].code != 0 {
			fail("%s exited with %d (137 means it was killed)", role, ended[role].code)
		}
		// The time includes the build, so it can only show that a role ended too early.
		if duration := configs[role].durationMs; duration != 0 && elapsed.Milliseconds() < duration {
			fail("%s exited before its duration", role)
		}
		if roleKind(role) == "publisher" {
			result.publisherTimeMs = max(result.publisherTimeMs, elapsed.Milliseconds())
		}
	}
	if settings.freezeSeconds > 0 && freezeStartedAt.IsZero() {
		fail("%s never logged %d lines, so %s was never stopped", settings.freezeTrigger, settings.freezeAfterLines, settings.freezeRole)
	}

	binaryInfo, err := os.Stat(filepath.Join(runDir, "bin", "cc"))
	if err != nil {
		fail("no binary after the run: %v", err)
		return finish(result, name, outDir, output), nil
	}
	builtAtMs := binaryInfo.ModTime().UnixMilli()

	var publications []logLine
	var flows []flow
	for _, publisher := range publishers {
		lines, err := readLog(filepath.Join(outDir, publisher+".log"))
		if err != nil {
			fail("%v", err)
		}
		publications = append(publications, lines...)
		flows = append(flows, configs[publisher].publish...)
	}

	evictAfterMs := configs[brokers[0]].evictAfterMs
	for _, subscriber := range subscribers {
		expect := expectationFor(configs[subscriber], flows, builtAtMs)
		expect.noDuplicates = settings.noDuplicates
		if subscriber == settings.freezeRole && settings.freezeSeconds > 0 {
			if !freezeStartedAt.IsZero() && settings.freezeSeconds*1000 > float64(evictAfterMs) {
				// It should be evicted about evict_after after the freeze; one extra second for the broker's check.
				expect.cutoffMs = freezeStartedAt.UnixMilli() + evictAfterMs + 1000
			}
		} else {
			expect.maxDelayMs = settings.maxDelayMs
		}

		fmt.Fprintf(output, "    -- %s  %s\n", subscriber, describeFilters(configs[subscriber]))
		deliveries, err := readLog(filepath.Join(outDir, subscriber+".log"))
		if err != nil {
			fail("%s: %v", subscriber, err)
			continue
		}
		check := compareLogs(publications, deliveries, expect)
		result.checks[subscriber] = check
		check.write(output, "       ")
		checkFile, err := os.Create(filepath.Join(outDir, subscriber+".check.txt"))
		if err == nil {
			check.write(checkFile, "")
			checkFile.Close()
		}
		for _, failure := range check.failures {
			fail("%s: %s", subscriber, failure)
		}
	}
	return finish(result, name, outDir, output), nil
}

func finish(result scenarioResult, name, outDir string, output io.Writer) scenarioResult {
	result.passed = len(result.failures) == 0
	verdict := "PASS"
	if !result.passed {
		verdict = "FAIL"
		for _, failure := range result.failures {
			fmt.Fprintf(output, "    %s\n", failure)
		}
	}
	fmt.Fprintf(output, "%s %s   (logs and stderr in %s)\n", verdict, name, outDir)
	return result
}

// deliveryDir is where a scenario's copy of run.sh and src/ is.
func deliveryDir(outDir string) string {
	return filepath.Join(outDir, "delivery")
}

// prepareOutDir empties a scenario's output folder and copies run.sh and src/ into it.
func prepareOutDir(repo, outDir string) error {
	if err := os.RemoveAll(outDir); err != nil {
		return err
	}
	if err := os.MkdirAll(outDir, 0o755); err != nil {
		return err
	}
	_, err := copyDelivery(repo, deliveryDir(outDir))
	return err
}

// copyDelivery copies run.sh and src/ to runDir, so each scenario builds and runs its own copy, as the bench runs the delivered archive.
func copyDelivery(repo, runDir string) (string, error) {
	if err := os.CopyFS(filepath.Join(runDir, "src"), os.DirFS(filepath.Join(repo, "src"))); err != nil {
		return "", err
	}
	script, err := os.ReadFile(filepath.Join(repo, "run.sh"))
	if err != nil {
		return "", err
	}
	return runDir, os.WriteFile(filepath.Join(runDir, "run.sh"), script, 0o755)
}

// runScenarios runs scenarios at most parallel at a time (0 for all at once), each on its own loopback address, saves each one's details in its folder and hands them to finished, whole, as it ends.
func runScenarios(repo, outRoot string, names []string, parallel int, finished func(name string, result scenarioResult, details []byte)) ([]scenarioResult, error) {
	if len(names) > 254 {
		return nil, fmt.Errorf("%d scenarios, but there are only 254 loopback addresses 127.0.N.1 to give them", len(names))
	}
	if parallel <= 0 || parallel > len(names) {
		parallel = len(names)
	}
	// Every copy is written before any role starts: a fork while this process holds run.sh open for writing makes its exec fail with "text file busy".
	for _, name := range names {
		if _, err := os.Stat(filepath.Join(repo, "test", "scenarios", name, "scenario.env")); err != nil {
			return nil, fmt.Errorf("unknown scenario: %s", name)
		}
		if err := prepareOutDir(repo, filepath.Join(outRoot, name)); err != nil {
			return nil, err
		}
	}
	results := make([]scenarioResult, len(names))
	failures := make([]error, len(names))
	slots := make(chan struct{}, parallel)
	var reporting sync.Mutex
	var running sync.WaitGroup
	for index, name := range names {
		running.Add(1)
		go func() {
			defer running.Done()
			slots <- struct{}{}
			defer func() { <-slots }()
			var details bytes.Buffer
			startedAt := time.Now()
			results[index], failures[index] = runScenario(repo, outRoot, name, fmt.Sprintf("127.0.%d.1", index+1), &details)
			if failures[index] != nil {
				return
			}
			results[index].wallTime = time.Since(startedAt)
			results[index].detailsPath = filepath.Join(outRoot, name, "details.txt")
			if err := os.WriteFile(results[index].detailsPath, details.Bytes(), 0o644); err != nil {
				failures[index] = err
				return
			}
			reporting.Lock()
			defer reporting.Unlock()
			finished(name, results[index], details.Bytes())
		}()
	}
	running.Wait()
	return results, errors.Join(failures...)
}

// exitCode is the role's exit status, or 128 + the signal that killed it, as a shell reports it.
func exitCode(state *os.ProcessState) int {
	if status, ok := state.Sys().(syscall.WaitStatus); ok && status.Signaled() {
		return 128 + int(status.Signal())
	}
	return state.ExitCode()
}

func countBuilds(outDir string, roles []string) int {
	builds := 0
	for _, role := range roles {
		stderr, _ := os.ReadFile(filepath.Join(outDir, role+".stderr"))
		builds += strings.Count(string(stderr), "run.sh: building")
	}
	return builds
}

// freezeWhenLogged stops process once triggerLog has lines lines, resumes it after hold and returns when it stopped; zero if the log never got there.
func freezeWhenLogged(triggerLog string, lines int, process *os.Process, hold time.Duration) time.Time {
	giveUpAt := time.Now().Add(freezeGiveUp)
	for time.Now().Before(giveUpAt) {
		logged, _ := os.ReadFile(triggerLog)
		if strings.Count(string(logged), "\n") >= lines {
			stoppedAt := time.Now()
			process.Signal(syscall.SIGSTOP)
			time.Sleep(hold)
			process.Signal(syscall.SIGCONT)
			return stoppedAt
		}
		time.Sleep(50 * time.Millisecond)
	}
	return time.Time{}
}
