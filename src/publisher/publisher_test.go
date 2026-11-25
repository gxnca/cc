package publisher

import (
	"errors"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"cc/common"
	"cc/protocol"
)

var testBrokerData = netip.MustParseAddrPort("127.0.0.1:7311")

// fakeSender records sent datagrams, fails from failFromSend on, and reports pendingCounts in turn.
type fakeSender struct {
	mutex            sync.Mutex
	sent             []protocol.Data
	batches          [][]protocol.Data
	failFromSend     int
	pendingCounts    []int
	holdSend         chan struct{} // when non-nil, SendBatch blocks until closed
	logPath          string        // when set, SendBatch records in sentBeforeLogged every item not yet in this log
	sentBeforeLogged []string
}

func (sender *fakeSender) SendBatch(peer netip.AddrPort, batch []protocol.Data) error {
	if sender.holdSend != nil {
		<-sender.holdSend
	}
	sender.mutex.Lock()
	defer sender.mutex.Unlock()
	if sender.logPath != "" {
		contents, _ := os.ReadFile(sender.logPath)
		for _, data := range batch {
			publication := " " + data.Topic + " " + strconv.Itoa(int(data.MsgID)) + "\n"
			if !strings.Contains(string(contents), publication) {
				sender.sentBeforeLogged = append(sender.sentBeforeLogged, strings.TrimSpace(publication))
			}
		}
	}
	if sender.failFromSend > 0 && len(sender.sent)+len(batch) >= sender.failFromSend {
		return errors.New("send failed")
	}
	sender.sent = append(sender.sent, batch...)
	sender.batches = append(sender.batches, append([]protocol.Data(nil), batch...))
	return nil
}

func (sender *fakeSender) WaitForWindow(peer netip.AddrPort) error { return nil }

func (sender *fakeSender) Unacked(peer netip.AddrPort) (int, time.Time) {
	sender.mutex.Lock()
	defer sender.mutex.Unlock()
	if len(sender.pendingCounts) == 0 {
		return 0, time.Time{}
	}
	pending := sender.pendingCounts[0]
	if len(sender.pendingCounts) > 1 {
		sender.pendingCounts = sender.pendingCounts[1:]
	}
	return pending, time.Time{}
}

func newTestPublisher(t *testing.T, sender eventSender) (*flowPublisher, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "pub1.log")
	publicationLog, err := common.OpenLog(path, "pub1")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { publicationLog.Close() })
	return &flowPublisher{sender: sender, brokerData: testBrokerData, publicationLog: publicationLog}, path
}

// loggedPublications returns the "<topic> <msg_id>" part of every log line.
func loggedPublications(t *testing.T, path string) []string {
	t.Helper()
	contents, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var publications []string
	for line := range strings.Lines(string(contents)) {
		fields := strings.Fields(line)
		publications = append(publications, fields[2]+" "+fields[3])
	}
	return publications
}

func TestPublishAndConfirmReportsReadLoopFailure(t *testing.T) {
	readFailure := errors.New("read failed")
	config := common.Config{Drain: 200 * time.Millisecond}

	testCases := []struct {
		name         string
		sender       *fakeSender
		serveFailure error
		want         string
	}{
		{"read loop healthy", &fakeSender{pendingCounts: []int{0}}, nil, ""},
		{"read loop failed", &fakeSender{pendingCounts: []int{1}}, readFailure, "event read loop: read failed"},
		{"read loop failure outranks send failure", &fakeSender{failFromSend: 1, pendingCounts: []int{0}}, readFailure, "event read loop: read failed"},
		{"send failure alone", &fakeSender{failFromSend: 1, pendingCounts: []int{0}}, nil, "send failed"},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			flows, _ := newTestPublisher(t, testCase.sender)
			serveFailure := make(chan error, 1)
			if testCase.serveFailure != nil {
				serveFailure <- testCase.serveFailure
			}

			config.Publish = []common.Flow{{Topic: "north/station7/temperature", QoS: protocol.G1, Count: 1, Rate: 100}}
			err := flows.publishAndConfirm(config, serveFailure)

			got := ""
			if err != nil {
				got = err.Error()
			}
			if got != testCase.want {
				t.Fatalf("publishAndConfirm = %q, want %q", got, testCase.want)
			}
		})
	}
}

func TestPublishAndConfirmStopsAtDrainWhenBrokerIsSilent(t *testing.T) {
	hold := make(chan struct{})
	t.Cleanup(func() { close(hold) })
	sender := &fakeSender{holdSend: hold, pendingCounts: []int{1}}
	flows, _ := newTestPublisher(t, sender)
	config := common.Config{
		Drain:   100 * time.Millisecond,
		Publish: []common.Flow{{Topic: "north/station7/temperature", QoS: protocol.G1, Count: 5, Rate: 1000}},
	}

	start := time.Now()
	done := make(chan error, 1)
	go func() { done <- flows.publishAndConfirm(config, make(chan error)) }()

	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
		if elapsed := time.Since(start); elapsed < config.Drain {
			t.Fatalf("returned after %v, before drain", elapsed)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("publisher still waiting 2 s after a 100 ms drain, with the broker silent")
	}
}

func TestPublishAllSendsAndLogsEveryMessageOnce(t *testing.T) {
	sender := &fakeSender{}
	flows, path := newTestPublisher(t, sender)
	sender.logPath = path

	err := flows.publishAll([]common.Flow{
		{Topic: "north/station7/temperature", QoS: protocol.G1, Count: 30, Rate: 2000},
		{Topic: "north/station7/humidity", QoS: protocol.G2, Count: 20, Rate: 2000},
	}, time.Second)
	if err != nil {
		t.Fatal(err)
	}

	if len(sender.sent) != 50 {
		t.Fatalf("expected 50 datagrams, got %d", len(sender.sent))
	}
	if len(sender.sentBeforeLogged) > 0 {
		t.Fatalf("sent before being logged: %v", sender.sentBeforeLogged)
	}

	var msgIDs []uint32
	var sentPublications []string
	for _, data := range sender.sent {
		msgIDs = append(msgIDs, data.MsgID)
		sentPublications = append(sentPublications, data.Topic+" "+strconv.Itoa(int(data.MsgID)))

		expectedQoS := protocol.G1
		if data.Topic == "north/station7/humidity" {
			expectedQoS = protocol.G2
		}
		if data.QoS != expectedQoS {
			t.Fatalf("%s sent with qos %d", data.Topic, data.QoS)
		}
		if len(data.Payload) == 0 || len(data.Payload) >= 100 {
			t.Fatalf("payload of %d bytes", len(data.Payload))
		}
	}

	slices.Sort(msgIDs)
	for index, msgID := range msgIDs {
		if msgID != uint32(index+1) {
			t.Fatalf("msg_ids are not 1..50 without gaps: %v", msgIDs)
		}
	}

	logged := loggedPublications(t, path)
	slices.Sort(logged)
	slices.Sort(sentPublications)
	if !slices.Equal(logged, sentPublications) {
		t.Fatalf("log and datagrams differ:\nlog:  %v\nsent: %v", logged, sentPublications)
	}
}

func TestPublishAllKeepsRateAndRunsFlowsInParallel(t *testing.T) {
	flows, _ := newTestPublisher(t, &fakeSender{})

	// Each flow alone takes 5 intervals of 20ms, so 100ms
	start := time.Now()
	err := flows.publishAll([]common.Flow{
		{Topic: "north/station7/temperature", QoS: protocol.G1, Count: 6, Rate: 50},
		{Topic: "north/station7/humidity", QoS: protocol.G1, Count: 6, Rate: 50},
	}, time.Second)
	if err != nil {
		t.Fatal(err)
	}

	elapsed := time.Since(start)
	if elapsed < 95*time.Millisecond {
		t.Fatalf("published too fast: %v", elapsed)
	}
	if elapsed >= 190*time.Millisecond {
		t.Fatalf("flows did not overlap: %v", elapsed)
	}
}

func TestPublishFlowStopsAtSendFailure(t *testing.T) {
	sender := &fakeSender{failFromSend: 3}
	flows, path := newTestPublisher(t, sender)

	err := flows.publishAll([]common.Flow{
		{Topic: "north/station7/temperature", QoS: protocol.G1, Count: 1000, Rate: 2000},
	}, time.Second)
	if err == nil {
		t.Fatal("expected the send error")
	}

	logged := loggedPublications(t, path)
	for _, data := range sender.sent {
		if publication := data.Topic + " " + strconv.Itoa(int(data.MsgID)); !slices.Contains(logged, publication) {
			t.Fatalf("%s was sent but not logged; log: %v", publication, logged)
		}
	}
	if len(logged) >= 1000 {
		t.Fatalf("flow did not stop on send failure, logged %d messages", len(logged))
	}
}

func TestWaitForConfirmation(t *testing.T) {
	tests := []struct {
		name          string
		pendingCounts []int
		drain         time.Duration
		minimum       time.Duration
		maximum       time.Duration
	}{
		{"nothing pending returns at once", []int{0}, time.Second, 0, 15 * time.Millisecond},
		{"returns when the last ACK arrives", []int{2, 1, 0}, time.Second, 2 * confirmationPollInterval, 200 * time.Millisecond},
		{"gives up when drain passes", []int{1}, 100 * time.Millisecond, 100 * time.Millisecond, 200 * time.Millisecond},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			sender := &fakeSender{pendingCounts: test.pendingCounts}

			start := time.Now()
			waitForConfirmation(sender, testBrokerData, test.drain)

			if elapsed := time.Since(start); elapsed < test.minimum || elapsed > test.maximum {
				t.Fatalf("took %v, expected between %v and %v", elapsed, test.minimum, test.maximum)
			}
		})
	}
}

// TestPublishAllBundlesWhatQueuesWhileSending holds the first send, so the publications queued meanwhile must go out together.
func TestPublishAllBundlesWhatQueuesWhileSending(t *testing.T) {
	hold := make(chan struct{})
	sender := &fakeSender{holdSend: hold}
	flows, _ := newTestPublisher(t, sender)

	published := make(chan error, 1)
	go func() {
		published <- flows.publishAll([]common.Flow{
			{Topic: "flow/1", QoS: protocol.G1, Count: 1, Rate: 1000},
			{Topic: "flow/2", QoS: protocol.G1, Count: 1, Rate: 1000},
			{Topic: "flow/3", QoS: protocol.G1, Count: 1, Rate: 1000},
		}, time.Second)
	}()

	time.Sleep(20 * time.Millisecond)
	close(hold)

	select {
	case err := <-published:
		if err != nil {
			t.Fatalf("publishAll: %v", err)
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("publishAll did not return")
	}

	if len(sender.sent) != 3 {
		t.Fatalf("sent %d publications, want 3", len(sender.sent))
	}
	if !slices.ContainsFunc(sender.batches, func(batch []protocol.Data) bool { return len(batch) > 1 }) {
		t.Fatalf("no publications sent together: %+v", sender.batches)
	}
}

// TestOutboxWaitForBundle: an idle link sends at once; a busy one waits up to hold for more, unless more than one BUNDLE is already queued.
func TestOutboxWaitForBundle(t *testing.T) {
	const hold = 200 * time.Millisecond
	publication := protocol.Data{QoS: protocol.G1, Topic: "north/station7/temperature", Payload: []byte("reading=1")}
	testCases := []struct {
		name      string
		linkBusy  bool
		queued    int
		wantAtMin time.Duration
		wantAtMax time.Duration
	}{
		{"idle link, one queued", false, 1, 0, hold / 2},
		{"busy link, one queued", true, 1, hold, 10 * hold},
		{"busy link, more than a BUNDLE queued", true, 100, 0, hold / 2},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			outbox := newPublisherOutbox()
			outbox.hold = hold
			for range testCase.queued {
				if err := outbox.Enqueue(publication); err != nil {
					t.Fatal(err)
				}
			}
			start := time.Now()
			if !outbox.WaitForBundle(func() bool { return testCase.linkBusy }) {
				t.Fatal("WaitForBundle = false with publications queued")
			}
			if waited := time.Since(start); waited < testCase.wantAtMin || waited > testCase.wantAtMax {
				t.Errorf("waited %v, want between %v and %v", waited, testCase.wantAtMin, testCase.wantAtMax)
			}
		})
	}

	t.Run("busy link, outbox closed during the hold", func(t *testing.T) {
		outbox := newPublisherOutbox()
		outbox.hold = hold
		if err := outbox.Enqueue(publication); err != nil {
			t.Fatal(err)
		}
		time.AfterFunc(hold/10, outbox.Close)
		start := time.Now()
		if !outbox.WaitForBundle(func() bool { return true }) {
			t.Fatal("WaitForBundle = false with a publication still queued")
		}
		if waited := time.Since(start); waited > hold/2 {
			t.Errorf("waited %v after Close, want the hold cut short", waited)
		}
	})
}
