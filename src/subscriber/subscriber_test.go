package subscriber

import (
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"cc/protocol"
)

// fakeBroker accepts one SubControl session and hands every frame after HELLO to the test.
type fakeBroker struct {
	controlAddress string
	dataSocket     net.PacketConn
	subscriberData chan netip.AddrPort
	sessions       chan net.Conn
	frames         chan protocol.Control
	closed         chan error
}

func startFakeBroker(t *testing.T) *fakeBroker {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	dataSocket, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		listener.Close()
		dataSocket.Close()
	})

	broker := &fakeBroker{
		controlAddress: listener.Addr().String(),
		dataSocket:     dataSocket,
		subscriberData: make(chan netip.AddrPort, 1),
		sessions:       make(chan net.Conn, 1),
		frames:         make(chan protocol.Control, 16),
		closed:         make(chan error, 1),
	}

	go func() {
		session, err := listener.Accept()
		if err != nil {
			return
		}
		defer session.Close()
		broker.sessions <- session

		message, err := protocol.ReadFrame(session)
		hello, isHello := message.(protocol.Hello)
		if err != nil || !isHello || hello.Role != protocol.RoleSubscriber {
			broker.closed <- fmt.Errorf("first frame (%#v, %v), want a subscriber HELLO", message, err)
			return
		}
		broker.subscriberData <- netip.AddrPortFrom(netip.MustParseAddr("127.0.0.1"), hello.UDPPort)
		dataPort := uint16(dataSocket.LocalAddr().(*net.UDPAddr).Port)
		if err := protocol.WriteFrame(session, protocol.HelloOK{DataPort: dataPort}); err != nil {
			broker.closed <- err
			return
		}

		for {
			frame, err := protocol.ReadFrame(session)
			if err != nil {
				broker.closed <- err
				return
			}
			broker.frames <- frame
		}
	}()
	return broker
}

// nextFrame returns the next frame the subscriber sent, failing the test if none arrives.
func (broker *fakeBroker) nextFrame(t *testing.T) protocol.Control {
	t.Helper()
	select {
	case frame := <-broker.frames:
		return frame
	case err := <-broker.closed:
		t.Fatalf("session ended (%v) while waiting for a frame", err)
	case <-time.After(2 * time.Second):
		t.Fatal("no frame from the subscriber")
	}
	return nil
}

// writeData sends publication to the subscriber without waiting for its ACK.
func (broker *fakeBroker) writeData(t *testing.T, to netip.AddrPort, publication protocol.Data) {
	t.Helper()
	datagram, err := publication.Encode()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := broker.dataSocket.WriteTo(datagram, net.UDPAddrFromAddrPort(to)); err != nil {
		t.Fatal(err)
	}
}

// sendData sends publication to the subscriber and returns the seq of the ACK that comes back.
func (broker *fakeBroker) sendData(t *testing.T, to netip.AddrPort, publication protocol.Data) uint32 {
	t.Helper()
	broker.writeData(t, to, publication)

	buffer := make([]byte, 64)
	broker.dataSocket.SetReadDeadline(time.Now().Add(2 * time.Second))
	length, _, err := broker.dataSocket.ReadFrom(buffer)
	if err != nil {
		t.Fatalf("no ACK for %+v: %v", publication, err)
	}
	event, err := protocol.DecodeEvent(buffer[:length])
	ack, isAck := event.(protocol.Ack)
	if err != nil || !isAck {
		t.Fatalf("got (%#v, %v), want an ACK", event, err)
	}
	return ack.Seq
}

func writeTestConfig(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "sub1.conf")
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestRunSubscribesRunsActionsLogsDeliveriesAndSaysByeAtDuration(t *testing.T) {
	broker := startFakeBroker(t)
	logPath := filepath.Join(t.TempDir(), "sub1.log")
	configPath := writeTestConfig(t, fmt.Sprintf(`broker_control = %s
log            = %s
duration       = 0.5
subscribe      = north/station7/humidity qos=2
subscribe      = north/* qos=1
at             = 0.2 unsubscribe=north/*
at             = 0.2 subscribe=south/* qos=2
at             = 10 subscribe=after/duration/* qos=1
`, broker.controlAddress, logPath))

	start := time.Now()
	runResult := make(chan error, 1)
	go func() { runResult <- Run("sub1", configPath) }()

	wantSubscriptions := []protocol.Control{
		protocol.Subscribe{Filter: "north/station7/humidity", QoS: protocol.G2},
		protocol.Subscribe{Filter: "north/*", QoS: protocol.G1},
	}
	for _, want := range wantSubscriptions {
		if got := broker.nextFrame(t); got != want {
			t.Fatalf("frame %#v, want %#v", got, want)
		}
	}

	subscriberData := <-broker.subscriberData
	arrivals := []protocol.Data{
		{QoS: protocol.G2, Seq: 0, MsgID: 7, Topic: humidity},
		{QoS: protocol.G2, Seq: 0, MsgID: 7, Topic: humidity},
		{QoS: protocol.G1, Seq: 1, MsgID: 8, Topic: temperature},
		{QoS: protocol.G1, Seq: 1, MsgID: 8, Topic: temperature},
	}
	for _, arrival := range arrivals {
		if ackSeq := broker.sendData(t, subscriberData, arrival); ackSeq != arrival.Seq {
			t.Fatalf("ACK seq %d, want %d", ackSeq, arrival.Seq)
		}
	}

	wantActions := []protocol.Control{
		protocol.Unsubscribe{Filter: "north/*"},
		protocol.Subscribe{Filter: "south/*", QoS: protocol.G2},
	}
	for _, want := range wantActions {
		if got := broker.nextFrame(t); got != want {
			t.Fatalf("frame %#v, want %#v", got, want)
		}
	}
	if sinceStart := time.Since(start); sinceStart < 200*time.Millisecond {
		t.Fatalf("at actions sent after %v, before their 0.2 s", sinceStart)
	}

	if frame := broker.nextFrame(t); frame != (protocol.Bye{}) {
		t.Fatalf("frame %#v, want BYE", frame)
	}
	select {
	case err := <-runResult:
		if err != nil {
			t.Fatalf("Run = %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not return after BYE")
	}
	if elapsed := time.Since(start); elapsed < 500*time.Millisecond {
		t.Fatalf("Run returned after %v, before duration", elapsed)
	}
	if err := <-broker.closed; !errors.Is(err, io.EOF) {
		t.Fatalf("session ended with %v, want a clean close after BYE", err)
	}

	want := []string{humidity + " 7", temperature + " 8", temperature + " 8"}
	if got := loggedDeliveries(t, logPath); !slices.Equal(got, want) {
		t.Fatalf("log = %q, want %q", got, want)
	}
}

func TestRunStopsLoggingWhenTheBrokerEndsTheSessionAndExitsAtDuration(t *testing.T) {
	broker := startFakeBroker(t)
	logPath := filepath.Join(t.TempDir(), "sub1.log")
	configPath := writeTestConfig(t, fmt.Sprintf(`broker_control = %s
log            = %s
duration       = 0.6
subscribe      = north/* qos=1
`, broker.controlAddress, logPath))

	start := time.Now()
	runResult := make(chan error, 1)
	go func() { runResult <- Run("sub1", configPath) }()

	broker.nextFrame(t)
	subscriberData := <-broker.subscriberData
	broker.sendData(t, subscriberData, protocol.Data{QoS: protocol.G1, Seq: 0, MsgID: 1, Topic: temperature})

	session := <-broker.sessions
	session.Close()
	time.Sleep(50 * time.Millisecond)
	broker.writeData(t, subscriberData, protocol.Data{QoS: protocol.G1, Seq: 1, MsgID: 2, Topic: temperature})

	select {
	case err := <-runResult:
		if err != nil {
			t.Fatalf("Run = %v, want nil after the broker ended the session", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not return")
	}
	if elapsed := time.Since(start); elapsed < 600*time.Millisecond {
		t.Fatalf("Run returned after %v, before duration", elapsed)
	}

	want := []string{temperature + " 1"}
	if got := loggedDeliveries(t, logPath); !slices.Equal(got, want) {
		t.Fatalf("log = %q, want %q: nothing published after the session closed may be logged", got, want)
	}
}
