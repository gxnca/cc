package common

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

func readLogLines(t *testing.T, path string) []string {
	t.Helper()
	contents, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return strings.Split(strings.TrimSuffix(string(contents), "\n"), "\n")
}

func TestWriteFormatsLineBeforeClose(t *testing.T) {
	path := filepath.Join(t.TempDir(), "pub1.log")
	log, err := OpenLog(path, "pub1")
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()

	before := time.Now().UnixMilli()
	if err := log.Write("north/station7/temperature", 42); err != nil {
		t.Fatal(err)
	}
	after := time.Now().UnixMilli()

	// The file is still open: the line must already be on disk
	fields := strings.Fields(readLogLines(t, path)[0])
	if len(fields) != 4 {
		t.Fatalf("expected 4 fields, got %q", fields)
	}
	timestamp, err := strconv.ParseInt(fields[0], 10, 64)
	if err != nil {
		t.Fatal(err)
	}
	if timestamp < before || timestamp > after {
		t.Fatalf("timestamp %d is not wall clock milliseconds in [%d, %d]", timestamp, before, after)
	}
	if !slices.Equal(fields[1:], []string{"pub1", "north/station7/temperature", "42"}) {
		t.Fatalf("unexpected fields: %q", fields)
	}
}

func TestOpenLogReplacesEarlierRun(t *testing.T) {
	path := filepath.Join(t.TempDir(), "pub1.log")
	if err := os.WriteFile(path, []byte("1 pub1 old/run/line 1\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	log, err := OpenLog(path, "pub1")
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()
	if err := log.Write("new/run/line", 1); err != nil {
		t.Fatal(err)
	}

	lines := readLogLines(t, path)
	if len(lines) != 1 || !strings.HasSuffix(lines[0], " pub1 new/run/line 1") {
		t.Fatalf("expected only the new line, got %q", lines)
	}
}

func TestConcurrentWritesKeepWholeLines(t *testing.T) {
	path := filepath.Join(t.TempDir(), "pub1.log")
	log, err := OpenLog(path, "pub1")
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()

	const writers, linesPerWriter = 8, 200
	var running sync.WaitGroup
	for writer := range writers {
		running.Go(func() {
			topic := fmt.Sprintf("north/station%d/temperature", writer)
			for line := range linesPerWriter {
				if err := log.Write(topic, uint32(line)); err != nil {
					t.Error(err)
				}
			}
		})
	}
	running.Wait()

	lines := readLogLines(t, path)
	if len(lines) != writers*linesPerWriter {
		t.Fatalf("expected %d lines, got %d", writers*linesPerWriter, len(lines))
	}
	for _, line := range lines {
		if len(strings.Fields(line)) != 4 {
			t.Fatalf("mixed line: %q", line)
		}
	}
}
