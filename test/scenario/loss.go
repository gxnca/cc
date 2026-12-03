package main

import (
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
)

// netemOnLoopback returns lo's netem qdisc line, or "" if lo loses no packets.
func netemOnLoopback() string {
	qdiscs, _ := exec.Command("tc", "qdisc", "show", "dev", "lo").Output()
	for _, line := range strings.Split(string(qdiscs), "\n") {
		if strings.Contains(line, "netem") {
			return line
		}
	}
	return ""
}

// lossOnLoopback is the packet loss netem applies on lo, in %, or "0".
func lossOnLoopback() string {
	fields := strings.Fields(netemOnLoopback())
	for index, field := range fields {
		if field == "loss" && index+1 < len(fields) {
			return strings.TrimSuffix(fields[index+1], "%")
		}
	}
	return "0"
}

// sudo runs a command as root on the user's terminal, so sudo can ask for the password.
func sudo(arguments ...string) error {
	command := exec.Command("sudo", arguments...)
	command.Stdin, command.Stdout, command.Stderr = os.Stdin, os.Stderr, os.Stderr
	return command.Run()
}

// setLoss makes lo drop percent of its packets; "0" removes the loss.
func setLoss(percent string) error {
	if percent == "0" {
		return clearLoss()
	}
	return sudo("tc", "qdisc", "replace", "dev", "lo", "root", "netem", "loss", percent+"%")
}

func clearLoss() error {
	if netemOnLoopback() == "" {
		return nil
	}
	return sudo("tc", "qdisc", "del", "dev", "lo", "root")
}

// requireNetem asks for sudo and checks for netem once, before any run.
func requireNetem(rates []string) error {
	if netemOnLoopback() != "" {
		return errors.New("lo already has a netem qdisc; remove it first: sudo tc qdisc del dev lo root")
	}
	for _, rate := range rates {
		if rate == "0" {
			continue
		}
		if err := sudo("-v"); err != nil {
			return fmt.Errorf("sudo: %w", err)
		}
		if err := sudo("tc", "qdisc", "replace", "dev", "lo", "root", "netem", "loss", "0%"); err != nil {
			return errors.New("netem is not available; after a kernel upgrade, reboot (or load sch_netem for the running kernel)")
		}
		return clearLoss()
	}
	return nil
}

// runSweep runs each scenario at each loss rate on lo; it returns 1 only if a rate could not be set, since a FAIL at high loss is a result.
func runSweep(repo, outRoot string, rates, scenarios []string, output io.Writer) int {
	if err := requireNetem(rates); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	interrupts := make(chan os.Signal, 1)
	signal.Notify(interrupts, os.Interrupt, syscall.SIGTERM)
	go func() {
		<-interrupts
		clearLoss()
		os.Exit(130)
	}()
	defer clearLoss()

	var records []runRecord
	status := 0
	for _, rate := range rates {
		if err := setLoss(rate); err != nil {
			fmt.Fprintf(os.Stderr, "could not set %s%% loss on lo, so the sweep stopped here\n", rate)
			status = 1
			break
		}
		rateDir := filepath.Join(outRoot, "loss-"+rate)
		if err := os.MkdirAll(rateDir, 0o755); err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 2
		}
		for _, name := range scenarios {
			details, err := os.Create(filepath.Join(rateDir, name+".txt"))
			if err != nil {
				fmt.Fprintln(os.Stderr, err)
				return 2
			}
			result, err := runScenario(repo, rateDir, name, details)
			details.Close()
			if err != nil {
				fmt.Fprintln(os.Stderr, err)
				return 2
			}
			fmt.Fprintf(output, "%s%% %s: %s (details in %s)\n", rate, name, verdictOf(result), details.Name())
			records = append(records, runRecord{loss: rate, scenario: name, result: result})
		}
	}
	fmt.Fprintln(output)
	if err := writeSummary(outRoot, records, output); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	return status
}
