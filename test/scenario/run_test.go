package main

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func TestListScenariosOrdersByPhaseThenName(t *testing.T) {
	repo := t.TempDir()
	for name, phase := range map[string]string{"zeta": "1", "alpha": "4", "beta": "2", "gamma": "2"} {
		folder := filepath.Join(repo, "test", "scenarios", name)
		os.MkdirAll(folder, 0o755)
		os.WriteFile(filepath.Join(folder, "scenario.env"), []byte(`description="x"`+"\nphase=\""+phase+"\"\n"), 0o644)
	}
	got, err := listScenarios(repo)
	if want := []string{"zeta", "beta", "gamma", "alpha"}; err != nil || !slices.Equal(got, want) {
		t.Errorf("listScenarios = %v, %v; want %v", got, err, want)
	}
}

func TestEveryScenarioHasAPhase(t *testing.T) {
	names, err := listScenarios("../..")
	if err != nil {
		t.Fatal(err)
	}
	if len(names) == 0 || names[0] != "first-publication" {
		t.Errorf("listScenarios = %v, want first-publication (phase 1) first", names)
	}
}

func TestReadScenarioSettingsRequiresAPhase(t *testing.T) {
	path := filepath.Join(t.TempDir(), "scenario.env")
	os.WriteFile(path, []byte(`description="no phase"`+"\n"), 0o644)
	if _, err := readScenarioSettings(path); err == nil {
		t.Error("readScenarioSettings accepted a scenario.env without a phase")
	}
}

func TestExpectsNoLoss(t *testing.T) {
	for _, testCase := range []struct {
		settings scenarioSettings
		want     bool
	}{
		{scenarioSettings{}, false},
		{scenarioSettings{noDuplicates: true}, true},
		{scenarioSettings{maxDelayMs: 500}, true},
	} {
		if got := testCase.settings.expectsNoLoss(); got != testCase.want {
			t.Errorf("%+v.expectsNoLoss() = %v, want %v", testCase.settings, got, testCase.want)
		}
	}
}

func TestLockRunsRefusesASecondRunUntilTheFirstEnds(t *testing.T) {
	path := filepath.Join(t.TempDir(), "run.lock")
	first, err := lockRuns(path)
	if err != nil {
		t.Fatal(err)
	}
	if second, err := lockRuns(path); err == nil {
		second.Close()
		t.Fatal("a second run took the lock while the first held it")
	}
	first.Close()
	third, err := lockRuns(path)
	if err != nil {
		t.Fatalf("the lock was not released when the first run ended: %v", err)
	}
	third.Close()
}

func TestCopyDeliveryCopiesRunScriptAndSourceOnly(t *testing.T) {
	repo := t.TempDir()
	os.MkdirAll(filepath.Join(repo, "src", "broker"), 0o755)
	os.MkdirAll(filepath.Join(repo, "bin"), 0o755)
	os.WriteFile(filepath.Join(repo, "run.sh"), []byte("#!/bin/bash\n"), 0o755)
	os.WriteFile(filepath.Join(repo, "src", "broker", "broker.go"), []byte("package broker\n"), 0o644)
	os.WriteFile(filepath.Join(repo, "bin", "cc"), []byte("old binary"), 0o755)

	runDir, err := copyDelivery(repo, filepath.Join(t.TempDir(), "delivery"))
	if err != nil {
		t.Fatal(err)
	}
	if info, err := os.Stat(filepath.Join(runDir, "run.sh")); err != nil || info.Mode().Perm()&0o100 == 0 {
		t.Errorf("run.sh in the copy is missing or not executable: %v", err)
	}
	if source, err := os.ReadFile(filepath.Join(runDir, "src", "broker", "broker.go")); err != nil || string(source) != "package broker\n" {
		t.Errorf("src/broker/broker.go in the copy = %q, %v", source, err)
	}
	if _, err := os.Stat(filepath.Join(runDir, "bin")); err == nil {
		t.Error("the copy has a bin/, so its first run would not build")
	}
	if _, err := os.Stat(filepath.Join(repo, "bin", "cc")); err != nil {
		t.Errorf("the repo's own bin/cc was touched: %v", err)
	}
}

func TestWriteSummarySeparatesResultsFromFailures(t *testing.T) {
	outRoot := t.TempDir()
	records := []runRecord{
		{loss: "0", scenario: "fan-out", result: scenarioResult{passed: true}},
		{loss: "30", scenario: "g2-loss", result: scenarioResult{detailsPath: "/out/g2-loss/details.txt",
			failures: []string{"sub1: publications are missing", "sub2 exited with 1 (137 means it was killed)"}}},
		{loss: "30", scenario: "independence", result: scenarioResult{passed: true, skipped: true}},
	}
	var printed strings.Builder
	if err := writeSummary(outRoot, records, &printed); err != nil {
		t.Fatal(err)
	}
	text := printed.String()

	results, failures, closing := strings.Index(text, "RESULTS"), strings.Index(text, "FAILURES: 1 run(s)"), strings.Index(text, "3 runs: 1 passed, 1 failed, 1 skipped.")
	if results < 0 || failures < results || closing < failures {
		t.Fatalf("want RESULTS, then FAILURES: 1 run(s), then the count, got:\n%s", text)
	}
	failureSection := text[failures:closing]
	for _, want := range []string{"30%  g2-loss       details in /out/g2-loss/details.txt", "sub1: publications are missing", "sub2 exited with 1"} {
		if !strings.Contains(failureSection, want) {
			t.Errorf("FAILURES section lacks %q:\n%s", want, failureSection)
		}
	}
	if strings.Contains(failureSection, "fan-out") || strings.Contains(failureSection, "independence") {
		t.Errorf("FAILURES lists a run that did not fail:\n%s", failureSection)
	}
	saved, _ := os.ReadFile(filepath.Join(outRoot, "summary.txt"))
	if !strings.HasPrefix(string(saved), "RESULTS") || !strings.Contains(string(saved), "FAILURES: 1 run(s)") {
		t.Errorf("summary.txt should hold the same sections, got:\n%s", saved)
	}
}

func TestWriteSummaryWithoutFailuresSaysSo(t *testing.T) {
	var printed strings.Builder
	if err := writeSummary(t.TempDir(), []runRecord{{loss: "0", scenario: "burst", result: scenarioResult{passed: true}}}, &printed); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(printed.String(), "FAILURES: none") {
		t.Errorf("want FAILURES: none, got:\n%s", printed.String())
	}
}
