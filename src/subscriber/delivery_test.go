package subscriber

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"cc/common"
	"cc/protocol"
)

const (
	humidity    = "north/station7/humidity"
	temperature = "north/station7/temperature"
)

func openTestLog(t *testing.T) (*common.Log, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "sub1.log")
	deliveryLog, err := common.OpenLog(path, "sub1")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { deliveryLog.Close() })
	return deliveryLog, path
}

// loggedDeliveries returns the "<topic> <msg_id>" part of every log line.
func loggedDeliveries(t *testing.T, path string) []string {
	t.Helper()
	contents, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var deliveries []string
	for line := range strings.Lines(string(contents)) {
		fields := strings.Fields(line)
		deliveries = append(deliveries, fields[2]+" "+fields[3])
	}
	return deliveries
}

func TestDeliverAppliesTheGuaranteeOfEachDelivery(t *testing.T) {
	testCases := []struct {
		name     string
		arrivals []protocol.Data
		want     []string
	}{
		{
			"G1 duplicate is logged twice",
			[]protocol.Data{{QoS: protocol.G1, Topic: temperature, MsgID: 7}, {QoS: protocol.G1, Topic: temperature, MsgID: 7}},
			[]string{temperature + " 7", temperature + " 7"},
		},
		{
			"G2 duplicate is logged once",
			[]protocol.Data{{QoS: protocol.G2, Topic: humidity, MsgID: 7}, {QoS: protocol.G2, Topic: humidity, MsgID: 7}, {QoS: protocol.G2, Topic: humidity, MsgID: 7}},
			[]string{humidity + " 7"},
		},
		{
			"G2 with different msg_id are different publications",
			[]protocol.Data{{QoS: protocol.G2, Topic: humidity, MsgID: 7}, {QoS: protocol.G2, Topic: humidity, MsgID: 8}},
			[]string{humidity + " 7", humidity + " 8"},
		},
		{
			"G2 with the same msg_id on another topic is another publication",
			[]protocol.Data{{QoS: protocol.G2, Topic: humidity, MsgID: 7}, {QoS: protocol.G2, Topic: temperature, MsgID: 7}},
			[]string{humidity + " 7", temperature + " 7"},
		},
		{
			"G1 leaves no state behind for a later G2",
			[]protocol.Data{{QoS: protocol.G1, Topic: humidity, MsgID: 7}, {QoS: protocol.G2, Topic: humidity, MsgID: 7}},
			[]string{humidity + " 7", humidity + " 7"},
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			deliveryLog, path := openTestLog(t)
			recorder := newDeliveryRecorder(deliveryLog)

			for _, arrival := range testCase.arrivals {
				if err := recorder.deliver(arrival); err != nil {
					t.Fatal(err)
				}
			}

			if got := loggedDeliveries(t, path); !slices.Equal(got, testCase.want) {
				t.Fatalf("log = %q, want %q", got, testCase.want)
			}
		})
	}
}

func TestDeliverReportsLogWriteFailure(t *testing.T) {
	deliveryLog, _ := openTestLog(t)
	recorder := newDeliveryRecorder(deliveryLog)
	deliveryLog.Close()

	if err := recorder.deliver(protocol.Data{QoS: protocol.G1, Topic: temperature, MsgID: 1}); err == nil {
		t.Fatal("deliver = nil, want the log write error")
	}
}
