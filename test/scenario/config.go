package main

import (
	"fmt"
	"os"
	"regexp"
	"strconv"
	"strings"
)

// subscription is a subscribe key: a filter held from the start.
type subscription struct {
	filter string
	qos    int
}

// timedAction is an at key: a subscribe or unsubscribe afterMs after the subscriber starts.
type timedAction struct {
	afterMs     int64
	unsubscribe bool
	filter      string
	qos         int
}

// flow is a publish key: count publications of topic at rate per second.
type flow struct {
	topic string
	qos   int
	count int
	rate  string
}

type roleConfig struct {
	durationMs   int64
	evictAfterMs int64
	subscribe    []subscription
	at           []timedAction
	publish      []flow
}

// scenarioSettings holds a scenario.env: what to freeze and which stricter checks to run.
type scenarioSettings struct {
	description      string
	phase            int
	freezeRole       string
	freezeTrigger    string
	freezeAfterLines int
	freezeSeconds    float64
	maxDelayMs       int64
	noDuplicates     bool
}

var coreAddress = regexp.MustCompile(`10\.[0-9]+\.[0-9]+\.[0-9]+`)

// expectsNoLoss reports whether the scenario's checks only hold without packet loss, where G1 duplicates and slow deliveries are normal.
func (settings scenarioSettings) expectsNoLoss() bool {
	return settings.noDuplicates || settings.maxDelayMs != 0
}

// loopbackConfig rewrites a scenario config for a local run: CORE addresses become address and logs go to outDir.
func loopbackConfig(config []byte, outDir, address string) []byte {
	rewritten := coreAddress.ReplaceAll(config, []byte(address))
	return []byte(strings.ReplaceAll(string(rewritten), "/tmp/tp2/", outDir+"/"))
}

// parseRoleConfig reads the brief's format: "key = term name=value...", with # comments.
func parseRoleConfig(config []byte) (roleConfig, error) {
	var parsed roleConfig
	for number, line := range strings.Split(string(config), "\n") {
		line, _, _ = strings.Cut(line, "#")
		key, value, found := strings.Cut(line, "=")
		fields := strings.Fields(value)
		if !found || len(fields) == 0 {
			continue
		}
		term, options := fields[0], parseOptions(fields[1:])
		var err error
		switch strings.TrimSpace(key) {
		case "duration":
			parsed.durationMs, err = secondsToMs(term)
		case "evict_after":
			parsed.evictAfterMs, err = secondsToMs(term)
		case "subscribe":
			parsed.subscribe = append(parsed.subscribe, subscription{filter: term, qos: atoiOrZero(options["qos"])})
		case "publish":
			parsed.publish = append(parsed.publish, flow{topic: term, qos: atoiOrZero(options["qos"]), count: atoiOrZero(options["count"]), rate: options["rate"]})
		case "at":
			action := timedAction{qos: atoiOrZero(options["qos"])}
			action.afterMs, err = secondsToMs(term)
			if filter, isUnsubscribe := options["unsubscribe"]; isUnsubscribe {
				action.unsubscribe, action.filter = true, filter
			} else {
				action.filter = options["subscribe"]
			}
			parsed.at = append(parsed.at, action)
		}
		if err != nil {
			return roleConfig{}, fmt.Errorf("line %d: %w", number+1, err)
		}
	}
	return parsed, nil
}

func parseOptions(words []string) map[string]string {
	options := make(map[string]string, len(words))
	for _, word := range words {
		name, value, _ := strings.Cut(word, "=")
		options[name] = value
	}
	return options
}

func secondsToMs(seconds string) (int64, error) {
	value, err := strconv.ParseFloat(seconds, 64)
	if err != nil {
		return 0, err
	}
	return int64(value*1000 + 0.5), nil
}

func qosName(qos int) string {
	return fmt.Sprintf("G%d", qos)
}

// describeLoad lists a publisher's flows, e.g. "north/station7/humidity G2 100 @ 5/s".
func describeLoad(publisher roleConfig) string {
	var flows []string
	for _, published := range publisher.publish {
		flows = append(flows, fmt.Sprintf("%s %s %d @ %s/s", published.topic, qosName(published.qos), published.count, published.rate))
	}
	return strings.Join(flows, ", ")
}

// describeFilters lists a subscriber's filters and timed actions, e.g. "north/* G1, at 9 s +south/* G2, at 11 s -north/*".
func describeFilters(subscriber roleConfig) string {
	var filters []string
	for _, held := range subscriber.subscribe {
		filters = append(filters, held.filter+" "+qosName(held.qos))
	}
	for _, action := range subscriber.at {
		if action.unsubscribe {
			filters = append(filters, fmt.Sprintf("at %g s -%s", float64(action.afterMs)/1000, action.filter))
		} else {
			filters = append(filters, fmt.Sprintf("at %g s +%s %s", float64(action.afterMs)/1000, action.filter, qosName(action.qos)))
		}
	}
	return strings.Join(filters, ", ")
}

func atoiOrZero(text string) int {
	value, _ := strconv.Atoi(text)
	return value
}

// readScenarioSettings reads a scenario.env of KEY="value" lines; phase is required, freeze_role defaults to sub1 and freeze_trigger to freeze_role.
func readScenarioSettings(path string) (scenarioSettings, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return scenarioSettings{}, err
	}
	settings := scenarioSettings{freezeRole: "sub1"}
	for number, line := range strings.Split(string(data), "\n") {
		key, value, found := strings.Cut(strings.TrimSpace(line), "=")
		if !found || strings.HasPrefix(key, "#") {
			continue
		}
		value = strings.Trim(value, `"`)
		if value == "" {
			continue
		}
		switch key {
		case "description":
			settings.description = value
		case "phase":
			settings.phase, err = strconv.Atoi(value)
		case "freeze_role":
			settings.freezeRole = value
		case "freeze_trigger":
			settings.freezeTrigger = value
		case "freeze_after_lines":
			settings.freezeAfterLines, err = strconv.Atoi(value)
		case "freeze_seconds":
			settings.freezeSeconds, err = strconv.ParseFloat(value, 64)
		case "max_delay_ms":
			settings.maxDelayMs, err = strconv.ParseInt(value, 10, 64)
		case "no_duplicates":
			settings.noDuplicates = true
		default:
			err = fmt.Errorf("unknown key %q", key)
		}
		if err != nil {
			return scenarioSettings{}, fmt.Errorf("%s line %d: %w", path, number+1, err)
		}
	}
	if settings.phase == 0 {
		return scenarioSettings{}, fmt.Errorf("%s has no phase", path)
	}
	if settings.freezeTrigger == "" {
		settings.freezeTrigger = settings.freezeRole
	}
	return settings, nil
}
