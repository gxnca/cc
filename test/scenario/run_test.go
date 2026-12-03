package main

import (
	"os"
	"path/filepath"
	"slices"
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
