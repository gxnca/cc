package common

import (
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"cc/protocol"
)

// The three example configs of the assignment (Figura 4), verbatim.
const (
	broker1 = `# broker1 — em 10.0.3.20
bind         = 10.0.3.20
control_port = 7310
data_port    = 7311
duration     = 60
evict_after = 5
`
	pub1 = `# pub1 — em 10.0.1.10
broker_control = 10.0.3.20:7310
log            = /tmp/tp2/pub1.log
start_after    = 2
drain          = 10
publish        = north/station7/temperature qos=1 count=200 rate=10
publish        = north/station7/humidity qos=2 count=100 rate=5
`
	sub1 = `# sub1 — em 10.0.2.31
broker_control = 10.0.3.20:7310
log            = /tmp/tp2/sub1.log
duration       = 45
subscribe      = north/station7/humidity qos=2                  # no arranque
at             = 20 unsubscribe=north/station7/humidity         # aos 20 s, cancela
at             = 25 subscribe=north/station7/temperature qos=1 # aos 25 s, subscreve
`
)

func load(t *testing.T, content string) Config {
	t.Helper()
	path := filepath.Join(t.TempDir(), "cfg")
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	c, err := LoadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestLoadConfig(t *testing.T) {
	tests := []struct {
		name string
		in   string
		want Config
	}{
		{"broker", broker1, Config{
			Bind:        "10.0.3.20",
			ControlPort: 7310,
			DataPort:    7311,
			Duration:    60 * time.Second,
			EvictAfter:  5 * time.Second,
		}},
		{"publisher", pub1, Config{
			BrokerControl: "10.0.3.20:7310",
			Log:           "/tmp/tp2/pub1.log",
			StartAfter:    2 * time.Second,
			Drain:         10 * time.Second,
			Publish: []Flow{
				{Topic: "north/station7/temperature", QoS: protocol.G1, Count: 200, Rate: 10},
				{Topic: "north/station7/humidity", QoS: protocol.G2, Count: 100, Rate: 5},
			},
		}},
		{"subscriber", sub1, Config{
			BrokerControl: "10.0.3.20:7310",
			Log:           "/tmp/tp2/sub1.log",
			Duration:      45 * time.Second,
			Subscribe:     []Sub{{Filter: "north/station7/humidity", QoS: protocol.G2}},
			At: []At{
				{After: 20 * time.Second, Unsubscribe: true, Filter: "north/station7/humidity"},
				{After: 25 * time.Second, Filter: "north/station7/temperature", QoS: protocol.G1},
			},
		}},
		{"seconds that are inexact in binary", "duration = 1.001\ndrain = 0.1\n", Config{
			Duration: 1001 * time.Millisecond,
			Drain:    100 * time.Millisecond,
		}},
		{"fractional seconds and rate, peers in order", `
duration = 2.5
publish  = a/b/c qos=2 count=3 rate=0.5
peer = 10.0.4.1:7310
peer = 10.0.4.2:7310
at = 1.5 subscribe=a/* qos=2
`, Config{
			Duration: 2500 * time.Millisecond,
			Peers:    []string{"10.0.4.1:7310", "10.0.4.2:7310"},
			Publish:  []Flow{{Topic: "a/b/c", QoS: protocol.G2, Count: 3, Rate: 0.5}},
			At:       []At{{After: 1500 * time.Millisecond, Filter: "a/*", QoS: protocol.G2}},
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := load(t, tt.in); !reflect.DeepEqual(got, tt.want) {
				t.Errorf("got  %+v\nwant %+v", got, tt.want)
			}
		})
	}
}
