package transport

import (
	"math/rand/v2"
	"net"
	"net/netip"
	"syscall"
	"testing"
	"time"

	"cc/protocol"
)

func TestSeqBefore(t *testing.T) {
	for _, tc := range []struct {
		a, b uint32
		want bool
	}{
		{0xFFFFFFFF, 0, true},
		{0, 0xFFFFFFFF, false},
		{1, 2, true},
		{2, 1, false},
		{5, 5, false},
	} {
		if got := seqBefore(tc.a, tc.b); got != tc.want {
			t.Errorf("seqBefore(%#x, %#x) = %v, want %v", tc.a, tc.b, got, tc.want)
		}
	}
}

func listen(t *testing.T) (net.PacketConn, netip.AddrPort) {
	t.Helper()
	pc, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	return pc, pc.LocalAddr().(*net.UDPAddr).AddrPort()
}

func TestSendServeLossy(t *testing.T) {
	cfg := Config{Window: 4, RTO: 20 * time.Millisecond, MaxRetries: 100}
	pcA, addrA := listen(t)
	pcB, addrB := listen(t)
	a := New(NewLossy(pcA, 0.2, 0.1, 0.1, rand.New(rand.NewPCG(1, 2))), cfg)
	b := New(NewLossy(pcB, 0.2, 0.1, 0.1, rand.New(rand.NewPCG(3, 4))), cfg)
	a.AddPeer(addrB)
	b.AddPeer(addrA)

	got := make(chan protocol.Data, 10000)
	errs := make(chan error, 2)
	go func() { errs <- a.Serve(func(netip.AddrPort, protocol.Data) {}) }()
	go func() { errs <- b.Serve(func(_ netip.AddrPort, d protocol.Data) { got <- d }) }()

	const N = 100
	for i := range N {
		if err := a.Send(addrB, protocol.Data{QoS: protocol.G1, MsgID: uint32(i), Topic: "north/s1/temp", Payload: []byte{byte(i)}}); err != nil {
			t.Fatal(err)
		}
	}

	seen := map[uint32]bool{}
	deadline := time.After(10 * time.Second)
	for len(seen) < N {
		select {
		case d := <-got:
			// a's seq counter for b starts at 0, so seq must equal msg_id on
			// every copy, retransmissions included.
			if d.Seq != d.MsgID || d.Payload[0] != byte(d.MsgID) || d.Topic != "north/s1/temp" {
				t.Fatalf("bad datagram %+v", d)
			}
			seen[d.MsgID] = true
		case <-deadline:
			t.Fatalf("delivered %d of %d", len(seen), N)
		}
	}
	for end := time.Now().Add(5 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		if n, _ := a.Unacked(addrB); n == 0 {
			break
		} else if time.Now().After(end) {
			t.Fatalf("Unacked = %d", n)
		}
	}

	a.Close()
	b.Close()
	for range 2 {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
}

// TestUnackedSilenceStartsAtFirstSend proves idle time does not count as silence and retransmissions do not reset it.
func TestUnackedSilenceStartsAtFirstSend(t *testing.T) {
	socket, _ := listen(t)
	silentPeerSocket, silentPeer := listen(t)
	defer silentPeerSocket.Close()
	connection := New(socket, Config{Window: 2, RTO: 5 * time.Millisecond, MaxRetries: 1000})
	defer connection.Close()
	connection.AddPeer(silentPeer)

	time.Sleep(30 * time.Millisecond)
	if waiting, silentSince := connection.Unacked(silentPeer); waiting != 0 || !silentSince.IsZero() {
		t.Fatalf("idle peer: Unacked = %d, %v, want 0 and the zero time", waiting, silentSince)
	}

	publication := protocol.Data{QoS: protocol.G1, MsgID: 1, Topic: "north/s1/temp"}
	beforeSend := time.Now()
	if err := connection.Send(silentPeer, publication); err != nil {
		t.Fatal(err)
	}
	afterSend := time.Now()

	time.Sleep(30 * time.Millisecond)
	waiting, silentSince := connection.Unacked(silentPeer)
	if waiting != 1 {
		t.Fatalf("waiting = %d, want 1", waiting)
	}
	if silentSince.Before(beforeSend) || silentSince.After(afterSend) {
		t.Fatalf("silentSince = %v, want the first send, between %v and %v", silentSince, beforeSend, afterSend)
	}

	if err := connection.Send(silentPeer, publication); err != nil {
		t.Fatal(err)
	}
	beforeAck := time.Now()
	connection.ack(silentPeer, 1)
	if waiting, silentSince = connection.Unacked(silentPeer); waiting != 1 || silentSince.Before(beforeAck) {
		t.Fatalf("after an ACK: Unacked = %d, %v, want 1 and a time after %v", waiting, silentSince, beforeAck)
	}
}

// TestUnlimitedRetriesLastUntilPeerRemoved proves a silent peer keeps being retried, and only RemovePeer stops it.
func TestUnlimitedRetriesLastUntilPeerRemoved(t *testing.T) {
	socket, _ := listen(t)
	silentPeerSocket, silentPeer := listen(t)
	defer silentPeerSocket.Close()
	connection := New(socket, Config{Window: 1, RTO: 5 * time.Millisecond, MaxRetries: UnlimitedRetries})
	defer connection.Close()
	connection.AddPeer(silentPeer)

	if err := connection.Send(silentPeer, protocol.Data{QoS: protocol.G1, MsgID: 1, Topic: "north/s1/temp"}); err != nil {
		t.Fatal(err)
	}

	buffer := make([]byte, 1500)
	silentPeerSocket.SetReadDeadline(time.Now().Add(2 * time.Second))
	for copies := 0; copies < 10; copies++ {
		if _, _, err := silentPeerSocket.ReadFrom(buffer); err != nil {
			t.Fatalf("got %d copies, want 10: %v", copies, err)
		}
	}
	if waiting, _ := connection.Unacked(silentPeer); waiting != 1 {
		t.Fatalf("waiting = %d after retries, want 1", waiting)
	}

	connection.RemovePeer(silentPeer)
	silentPeerSocket.SetReadDeadline(time.Now().Add(20 * time.Millisecond))
	for {
		if _, _, err := silentPeerSocket.ReadFrom(buffer); err != nil {
			break
		}
	}
	silentPeerSocket.SetReadDeadline(time.Now().Add(30 * time.Millisecond))
	if _, _, err := silentPeerSocket.ReadFrom(buffer); err == nil {
		t.Fatal("datagram retransmitted after RemovePeer")
	}
}

// failingWrites fails its first failuresLeft writes; Conn only writes while holding its lock.
type failingWrites struct {
	net.PacketConn
	failuresLeft int
}

func (socket *failingWrites) WriteTo(datagram []byte, address net.Addr) (int, error) {
	if socket.failuresLeft > 0 {
		socket.failuresLeft--
		return 0, syscall.ENETUNREACH
	}
	return socket.PacketConn.WriteTo(datagram, address)
}

// TestSendSurvivesFailedWrite proves a failed first write is not reported and the datagram still arrives by retransmission.
func TestSendSurvivesFailedWrite(t *testing.T) {
	socket, _ := listen(t)
	receiverSocket, receiver := listen(t)
	defer receiverSocket.Close()
	connection := New(&failingWrites{PacketConn: socket, failuresLeft: 1}, Config{Window: 1, RTO: 5 * time.Millisecond, MaxRetries: 100})
	defer connection.Close()
	connection.AddPeer(receiver)

	if err := connection.Send(receiver, protocol.Data{QoS: protocol.G1, MsgID: 1, Topic: "north/s1/temp"}); err != nil {
		t.Fatalf("Send = %v, want nil because the datagram stays pending", err)
	}

	buffer := make([]byte, 1500)
	receiverSocket.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, _, err := receiverSocket.ReadFrom(buffer); err != nil {
		t.Fatalf("datagram never retransmitted: %v", err)
	}
}

// TestWaitForWindow proves the wait ends when an ACK frees the slot and fails when the peer goes away.
func TestWaitForWindow(t *testing.T) {
	socket, _ := listen(t)
	silentPeerSocket, silentPeer := listen(t)
	defer silentPeerSocket.Close()
	connection := New(socket, Config{Window: 1, RTO: time.Second, MaxRetries: 3})
	defer connection.Close()
	connection.AddPeer(silentPeer)

	if err := connection.WaitForWindow(silentPeer); err != nil {
		t.Fatalf("empty window: %v", err)
	}

	publication := protocol.Data{QoS: protocol.G1, MsgID: 1, Topic: "north/s1/temp"}
	waitResult := make(chan error, 1)
	startWait := func() { go func() { waitResult <- connection.WaitForWindow(silentPeer) }() }

	if err := connection.Send(silentPeer, publication); err != nil {
		t.Fatal(err)
	}
	startWait()
	select {
	case err := <-waitResult:
		t.Fatalf("full window: wait returned %v, want it to block", err)
	case <-time.After(30 * time.Millisecond):
	}
	connection.ack(silentPeer, 0)
	if err := <-waitResult; err != nil {
		t.Fatalf("after ACK: %v", err)
	}

	if err := connection.Send(silentPeer, publication); err != nil {
		t.Fatal(err)
	}
	startWait()
	time.Sleep(10 * time.Millisecond)
	connection.RemovePeer(silentPeer)
	if err := <-waitResult; err == nil {
		t.Fatal("after RemovePeer: wait returned nil, want an error")
	}
}

func TestDial(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	hellos := make(chan protocol.Control, 1)
	go func() {
		s, err := ln.Accept()
		if err != nil {
			return
		}
		defer s.Close()
		m, _ := protocol.ReadFrame(s)
		hellos <- m
		protocol.WriteFrame(s, protocol.HelloOK{DataPort: 4242})
		protocol.ReadFrame(s) // hold the session open until the client closes
	}()

	pc, _ := listen(t)
	c := New(pc, Config{Window: 1, RTO: time.Second, MaxRetries: 3})
	defer c.Close()
	ctrl, data, err := Dial(ln.Addr().String(), protocol.RoleSubscriber, "sub1", c)
	if err != nil {
		t.Fatal(err)
	}
	defer ctrl.Close()

	want := protocol.Hello{Role: protocol.RoleSubscriber, UDPPort: c.LocalPort(), ID: "sub1"}
	if h := <-hellos; h != want {
		t.Fatalf("broker got %+v, want %+v", h, want)
	}
	if data != netip.MustParseAddrPort("127.0.0.1:4242") {
		t.Fatalf("brokerData = %v", data)
	}
	if !c.known(data) {
		t.Fatal("Dial did not AddPeer the broker data address")
	}
}
