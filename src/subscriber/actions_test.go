package subscriber

import (
	"bytes"
	"sync"
	"testing"
	"time"

	"cc/common"
	"cc/protocol"
)

// timedFrame is one frame written by the scheduler and when it was written.
type timedFrame struct {
	frame   protocol.Control
	written time.Time
}

// recordingControl decodes and timestamps every frame written to it.
type recordingControl struct {
	mutex  sync.Mutex
	frames []timedFrame
}

func (control *recordingControl) Write(data []byte) (int, error) {
	frame, err := protocol.ReadFrame(bytes.NewReader(data))
	if err != nil {
		return 0, err
	}
	control.mutex.Lock()
	defer control.mutex.Unlock()
	control.frames = append(control.frames, timedFrame{frame: frame, written: time.Now()})
	return len(data), nil
}

func (control *recordingControl) written() []timedFrame {
	control.mutex.Lock()
	defer control.mutex.Unlock()
	return append([]timedFrame(nil), control.frames...)
}

func TestRunTimedActionsSendsInTimeOrderAtTheirTimes(t *testing.T) {
	start := time.Now().Add(-30 * time.Millisecond)
	actions := []common.At{
		{After: 90 * time.Millisecond, Filter: "a/*", QoS: protocol.G1},
		{After: 60 * time.Millisecond, Unsubscribe: true, Filter: "b/*"},
		{After: 60 * time.Millisecond, Filter: "b/*", QoS: protocol.G2},
		{After: 10 * time.Millisecond, Filter: "already/due/*", QoS: protocol.G1},
	}
	control := &recordingControl{}

	called := time.Now()
	runTimedActions(control, start, actions, make(chan struct{}))

	wantOrder := []common.At{actions[3], actions[1], actions[2], actions[0]}
	written := control.written()
	if len(written) != len(wantOrder) {
		t.Fatalf("wrote %d frames, want %d", len(written), len(wantOrder))
	}
	for index, want := range wantOrder {
		var wantFrame protocol.Control = protocol.Subscribe{Filter: want.Filter, QoS: want.QoS}
		if want.Unsubscribe {
			wantFrame = protocol.Unsubscribe{Filter: want.Filter}
		}
		if written[index].frame != wantFrame {
			t.Fatalf("frame %d = %#v, want %#v", index, written[index].frame, wantFrame)
		}
		earliest := start.Add(want.After)
		if earliest.Before(called) {
			earliest = called
		}
		if lateness := written[index].written.Sub(earliest); lateness < 0 || lateness > 30*time.Millisecond {
			t.Fatalf("frame %d written %v after it was due, want within [0, 30ms]", index, lateness)
		}
	}
}

func TestRunTimedActionsStopsWhenStopCloses(t *testing.T) {
	actions := []common.At{
		{After: 0, Filter: "now/*", QoS: protocol.G1},
		{After: time.Hour, Filter: "never/*", QoS: protocol.G1},
	}
	control := &recordingControl{}
	stop := make(chan struct{})

	finished := make(chan struct{})
	go func() {
		runTimedActions(control, time.Now(), actions, stop)
		close(finished)
	}()

	time.Sleep(20 * time.Millisecond)
	close(stop)
	select {
	case <-finished:
	case <-time.After(time.Second):
		t.Fatal("runTimedActions kept running after stop closed")
	}

	if written := control.written(); len(written) != 1 || written[0].frame != (protocol.Subscribe{Filter: "now/*", QoS: protocol.G1}) {
		t.Fatalf("wrote %+v, want only the entry already due", written)
	}
}
