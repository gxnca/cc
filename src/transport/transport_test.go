package transport

import (
	"bytes"
	"math/rand/v2"
	"net"
	"net/netip"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"cc/protocol"
)

func listen(t *testing.T) (net.PacketConn, netip.AddrPort) {
	t.Helper()
	pc, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	return pc, pc.LocalAddr().(*net.UDPAddr).AddrPort()
}

func TestSendServeLossy(t *testing.T) {
	config := Config{MaxRetries: 100}
	senderSocket, senderAddress := listen(t)
	receiverSocket, receiverAddress := listen(t)
	sender := New(&lossySocket{PacketConn: senderSocket, drop: 0.2, duplicate: 0.1, reorder: 0.1, random: rand.New(rand.NewPCG(1, 2))}, config)
	receiver := New(&lossySocket{PacketConn: receiverSocket, drop: 0.2, duplicate: 0.1, reorder: 0.1, random: rand.New(rand.NewPCG(3, 4))}, config)
	sender.AddPeer(receiverAddress)
	receiver.AddPeer(senderAddress)

	delivered := make(chan protocol.Data, 10000)
	serveResults := make(chan error, 2)
	go func() { serveResults <- sender.Serve(func(netip.AddrPort, protocol.Data) {}) }()
	go func() {
		serveResults <- receiver.Serve(func(_ netip.AddrPort, publication protocol.Data) { delivered <- publication })
	}()

	const publications = 100
	for msgID := range uint32(publications) {
		if err := sender.Send(receiverAddress, protocol.Data{QoS: protocol.G1, MsgID: msgID, Topic: "north/s1/temp", Payload: []byte{byte(msgID)}}); err != nil {
			t.Fatal(err)
		}
	}

	seen := map[uint32]bool{}
	deadline := time.After(10 * time.Second)
	for len(seen) < publications {
		select {
		case publication := <-delivered:
			// The sender's seq counter for the receiver starts at 0, so seq must equal msg_id on every copy, retransmissions included
			if publication.Seq != publication.MsgID || publication.Payload[0] != byte(publication.MsgID) || publication.Topic != "north/s1/temp" {
				t.Fatalf("bad datagram %+v", publication)
			}
			seen[publication.MsgID] = true
		case <-deadline:
			t.Fatalf("delivered %d of %d", len(seen), publications)
		}
	}
	for end := time.Now().Add(5 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		if waiting, _ := sender.Unacked(receiverAddress); waiting == 0 {
			break
		} else if time.Now().After(end) {
			t.Fatalf("Unacked = %d", waiting)
		}
	}

	sender.Close()
	receiver.Close()
	for range 2 {
		if err := <-serveResults; err != nil {
			t.Fatal(err)
		}
	}
}

// TestUnackedSilenceStartsAtFirstSend proves idle time does not count as silence and retransmissions do not reset it.
func TestUnackedSilenceStartsAtFirstSend(t *testing.T) {
	socket, _ := listen(t)
	silentPeerSocket, silentPeer := listen(t)
	defer silentPeerSocket.Close()
	connection := New(socket, Config{MaxRetries: 1000})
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
	connection.ack(silentPeer, 1, 0)
	if waiting, silentSince = connection.Unacked(silentPeer); waiting != 1 || silentSince.Before(beforeAck) {
		t.Fatalf("after an ACK: Unacked = %d, %v, want 1 and a time after %v", waiting, silentSince, beforeAck)
	}
}

// TestUnlimitedRetriesLastUntilPeerRemoved proves a silent peer keeps being retried, and only RemovePeer stops it.
func TestUnlimitedRetriesLastUntilPeerRemoved(t *testing.T) {
	socket, _ := listen(t)
	silentPeerSocket, silentPeer := listen(t)
	defer silentPeerSocket.Close()
	connection := New(socket, Config{MaxRetries: UnlimitedRetries})
	defer connection.Close()
	connection.AddPeer(silentPeer)
	connection.peers[silentPeer].rto = 5 * time.Millisecond

	if err := connection.Send(silentPeer, protocol.Data{QoS: protocol.G1, MsgID: 1, Topic: "north/s1/temp"}); err != nil {
		t.Fatal(err)
	}

	buffer := make([]byte, 1500)
	silentPeerSocket.SetReadDeadline(time.Now().Add(2 * time.Second))
	for copies := 0; copies < 6; copies++ {
		if _, _, err := silentPeerSocket.ReadFrom(buffer); err != nil {
			t.Fatalf("got %d copies, want 6: %v", copies, err)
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
	connection := New(&failingWrites{PacketConn: socket, failuresLeft: 1}, Config{MaxRetries: 100})
	defer connection.Close()
	connection.AddPeer(receiver)
	connection.peers[receiver].rto = 5 * time.Millisecond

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
	connection := New(socket, Config{MaxRetries: 3})
	defer connection.Close()
	connection.AddPeer(silentPeer)
	connection.peers[silentPeer].rto = time.Second

	if err := connection.WaitForWindow(silentPeer); err != nil {
		t.Fatalf("empty window: %v", err)
	}

	publication := protocol.Data{QoS: protocol.G1, MsgID: 1, Topic: "north/s1/temp"}
	waitResult := make(chan error, 1)
	startWait := func() { go func() { waitResult <- connection.WaitForWindow(silentPeer) }() }

	for range window {
		if err := connection.Send(silentPeer, publication); err != nil {
			t.Fatal(err)
		}
	}
	startWait()
	select {
	case err := <-waitResult:
		t.Fatalf("full window: wait returned %v, want it to block", err)
	case <-time.After(30 * time.Millisecond):
	}
	connection.ack(silentPeer, 0, 0)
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

func TestWindowDoesNotShrinkAfterRetransmissions(t *testing.T) {
	socket, _ := listen(t)
	silentPeerSocket, silentPeer := listen(t)
	defer silentPeerSocket.Close()
	connection := New(socket, Config{MaxRetries: UnlimitedRetries})
	defer connection.Close()
	connection.AddPeer(silentPeer)
	connection.peers[silentPeer].rto = 5 * time.Millisecond

	publication := protocol.Data{QoS: protocol.G1, MsgID: 1, Topic: "north/s1/temp"}
	requireFullWindowSent := func(when string) {
		t.Helper()
		sendResult := make(chan error, 1)
		go func() {
			for range window {
				if err := connection.Send(silentPeer, publication); err != nil {
					sendResult <- err
					return
				}
			}
			sendResult <- nil
		}()
		select {
		case err := <-sendResult:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(time.Second):
			t.Fatalf("%s: a full window of %d datagrams did not fit", when, window)
		}
	}

	requireFullWindowSent("first window")
	time.Sleep(30 * time.Millisecond)
	for seq := range uint32(window) {
		connection.ack(silentPeer, seq, 0)
	}
	requireFullWindowSent("after every datagram was retransmitted")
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
	c := New(pc, Config{})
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
	c.mu.Lock()
	added := c.peers[data] != nil
	c.mu.Unlock()
	if !added {
		t.Fatal("Dial did not AddPeer the broker data address")
	}
}

func TestUpdateRTT(t *testing.T) {
	socket, _ := listen(t)
	connection := New(socket, Config{MaxRetries: 3})
	defer connection.Close()
	peerAddress := netip.MustParseAddrPort("127.0.0.1:9999")
	connection.AddPeer(peerAddress)
	estimator := connection.peers[peerAddress]

	if estimator.rto != time.Second {
		t.Fatalf("rto before any sample = %v, want 1s", estimator.rto)
	}

	// First sample: srtt = 10, rttvar = 5, rto = 10 + 4*5
	estimator.updateRTT(10 * time.Millisecond)
	if estimator.srtt != 10*time.Millisecond || estimator.rttvar != 5*time.Millisecond || estimator.rto != 30*time.Millisecond {
		t.Fatalf("1st sample: srtt=%v rttvar=%v rto=%v, want 10ms 5ms 30ms", estimator.srtt, estimator.rttvar, estimator.rto)
	}

	// rttvar = 3/4*5 + 1/4*|10-20| = 6.25, srtt = 7/8*10 + 1/8*20 = 11.25, rto = 11.25 + 4*6.25
	estimator.updateRTT(20 * time.Millisecond)
	if estimator.srtt != 11250*time.Microsecond || estimator.rttvar != 6250*time.Microsecond || estimator.rto != 36250*time.Microsecond {
		t.Fatalf("2nd sample: srtt=%v rttvar=%v rto=%v, want 11.25ms 6.25ms 36.25ms", estimator.srtt, estimator.rttvar, estimator.rto)
	}

	testCases := []struct {
		name    string
		sample  time.Duration
		wantRTO time.Duration
	}{
		{"tiny RTT is raised to minRTO", 100 * time.Microsecond, minRTO},
		{"huge RTT is capped at maxRTO", 5 * time.Second, maxRTO},
	}
	for _, testCase := range testCases {
		fresh := &peer{}
		fresh.updateRTT(testCase.sample)
		if fresh.rto != testCase.wantRTO {
			t.Fatalf("%s: rto = %v, want %v", testCase.name, fresh.rto, testCase.wantRTO)
		}
	}

	connection.mu.Lock()
	estimator.pending[1] = &pending{
		encoded:         []byte{1, 2, 3},
		sentAt:          time.Now().Add(-50 * time.Millisecond),
		retransmissions: 1,
		timer:           time.AfterFunc(time.Hour, func() {}),
	}
	connection.mu.Unlock()
	connection.ack(peerAddress, 1, 0)

	connection.mu.Lock()
	defer connection.mu.Unlock()
	if estimator.srtt != 11250*time.Microsecond || estimator.rto != 36250*time.Microsecond {
		t.Fatalf("ACK of a retransmitted datagram changed the estimate (Karn): srtt=%v rto=%v", estimator.srtt, estimator.rto)
	}
}

func TestTimeoutDoublesIntervalUpToMaxRTO(t *testing.T) {
	socket, _ := listen(t)
	silentPeerSocket, silentPeer := listen(t)
	defer silentPeerSocket.Close()
	connection := New(socket, Config{MaxRetries: UnlimitedRetries})
	defer connection.Close()
	connection.AddPeer(silentPeer)
	destination := connection.peers[silentPeer]
	destination.rto = 100 * time.Millisecond

	if err := connection.Send(silentPeer, protocol.Data{QoS: protocol.G1, MsgID: 1, Topic: "north/s1/temp"}); err != nil {
		t.Fatal(err)
	}
	connection.mu.Lock()
	destination.pending[0].timer.Stop()
	connection.mu.Unlock()

	for _, wantInterval := range []time.Duration{200 * time.Millisecond, 400 * time.Millisecond, 800 * time.Millisecond, time.Second, time.Second} {
		connection.timeout(silentPeer, destination, 0)
		connection.mu.Lock()
		gotInterval := destination.pending[0].interval
		destination.pending[0].timer.Stop()
		connection.mu.Unlock()
		if gotInterval != wantInterval {
			t.Fatalf("interval after a timeout = %v, want %v", gotInterval, wantInterval)
		}
	}
}

// TestLossDelayCoversJitter feeds RTTs of 12 and 28 ms (a 20 ms link with jitter): a datagram as slow as the slowest of them must not count as lost.
func TestLossDelayCoversJitter(t *testing.T) {
	destination := &peer{}
	for sample := range 21 { // ends on a 12 ms sample
		destination.updateRTT(time.Duration(12+16*(sample%2)) * time.Millisecond)
	}
	if lossDelay := destination.lossDelay(); lossDelay < 28*time.Millisecond {
		t.Fatalf("lossDelay = %v, below the 28 ms RTTs already seen", lossDelay)
	}
}

func TestFastRetransmit(t *testing.T) {
	senderSocket, _ := listen(t)
	receiverSocket, receiverAddress := listen(t)
	defer receiverSocket.Close()
	connection := New(senderSocket, Config{MaxRetries: 3})
	defer connection.Close()
	connection.AddPeer(receiverAddress)
	destination := connection.peers[receiverAddress]
	destination.updateRTT(10 * time.Millisecond)
	destination.rto = time.Hour // only fast retransmits may resend in this test

	for seq := range uint32(3) {
		publication := protocol.Data{QoS: protocol.G1, MsgID: seq, Topic: "test/s/t", Payload: []byte{byte(seq)}}
		if err := connection.Send(receiverAddress, publication); err != nil {
			t.Fatal(err)
		}
	}
	buffer := make([]byte, 1500)
	for range 3 {
		receiverSocket.SetReadDeadline(time.Now().Add(500 * time.Millisecond))
		if _, _, err := receiverSocket.ReadFrom(buffer); err != nil {
			t.Fatal(err)
		}
	}
	requireNothingResent := func(why string) {
		t.Helper()
		receiverSocket.SetReadDeadline(time.Now().Add(15 * time.Millisecond))
		if _, _, err := receiverSocket.ReadFrom(buffer); err == nil {
			t.Fatal(why)
		}
	}

	connection.ack(receiverAddress, 0, 0)
	connection.ack(receiverAddress, 2, 0)
	requireNothingResent("seq 1 resent before lossDelay passed since its send")

	connection.mu.Lock()
	destination.pending[1].lastSent = time.Now().Add(-destination.lossDelay() - 5*time.Millisecond)
	intervalBefore := destination.pending[1].interval
	connection.checkFastRetransmit(destination, receiverAddress, 3)
	intervalAfter := destination.pending[1].interval
	connection.mu.Unlock()

	receiverSocket.SetReadDeadline(time.Now().Add(100 * time.Millisecond))
	length, _, err := receiverSocket.ReadFrom(buffer)
	if err != nil {
		t.Fatalf("seq 1 not resent after lossDelay: %v", err)
	}
	event, err := protocol.DecodeEvent(buffer[:length])
	if err != nil {
		t.Fatal(err)
	}
	if data, isData := event.(protocol.Data); !isData || data.Seq != 1 {
		t.Fatalf("resent %+v, want seq 1", event)
	}
	if intervalAfter != intervalBefore {
		t.Fatalf("fast retransmit changed the timer interval from %v to %v; only a timer expiry doubles it", intervalBefore, intervalAfter)
	}

	connection.mu.Lock()
	connection.checkFastRetransmit(destination, receiverAddress, 4)
	connection.mu.Unlock()
	requireNothingResent("seq 1 resent again before lossDelay passed since the fast retransmit")
}

// TestSendBatchDeliversEveryPublicationWithOneACK sends a lone publication and a BUNDLE of three, and expects every publication delivered and nothing left pending.
func TestSendBatchDeliversEveryPublicationWithOneACK(t *testing.T) {
	senderSocket, senderAddr := listen(t)
	receiverSocket, receiverAddr := listen(t)
	defer senderSocket.Close()
	defer receiverSocket.Close()

	sender := New(senderSocket, Config{MaxRetries: 3})
	receiver := New(receiverSocket, Config{MaxRetries: 3})
	defer sender.Close()
	defer receiver.Close()

	sender.AddPeer(receiverAddr)
	receiver.AddPeer(senderAddr)

	delivered := make(chan protocol.Data, 10)
	go func() { _ = sender.Serve(func(netip.AddrPort, protocol.Data) {}) }()
	go func() {
		_ = receiver.Serve(func(_ netip.AddrPort, publication protocol.Data) { delivered <- publication })
	}()

	single := []protocol.Data{{QoS: protocol.G1, MsgID: 10, Topic: "temp", Payload: []byte("25")}}
	if err := sender.SendBatch(receiverAddr, single); err != nil {
		t.Fatalf("SendBatch 1 item: %v", err)
	}
	select {
	case publication := <-delivered:
		if publication.MsgID != 10 || publication.Topic != "temp" || string(publication.Payload) != "25" {
			t.Fatalf("unexpected single delivery: %+v", publication)
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("timeout waiting for single delivery")
	}

	batch := []protocol.Data{
		{QoS: protocol.G1, MsgID: 21, Topic: "sensor/1", Payload: []byte("val1")},
		{QoS: protocol.G2, MsgID: 22, Topic: "sensor/2", Payload: []byte("val2")},
		{QoS: protocol.G1, MsgID: 23, Topic: "sensor/3", Payload: []byte("val3")},
	}
	if err := sender.SendBatch(receiverAddr, batch); err != nil {
		t.Fatalf("SendBatch multiple: %v", err)
	}

	seen := map[uint32]protocol.Data{}
	deadline := time.After(500 * time.Millisecond)
	for len(seen) < len(batch) {
		select {
		case publication := <-delivered:
			seen[publication.MsgID] = publication
		case <-deadline:
			t.Fatalf("timeout: delivered %d of %d items", len(seen), len(batch))
		}
	}

	for _, want := range batch {
		got, found := seen[want.MsgID]
		if !found {
			t.Fatalf("missing delivery for MsgID %d", want.MsgID)
		}
		if got.Topic != want.Topic || !bytes.Equal(got.Payload, want.Payload) || got.QoS != want.QoS {
			t.Errorf("got %+v, want %+v", got, want)
		}
	}

	for deadline := time.Now().Add(500 * time.Millisecond); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		if unacked, _ := sender.Unacked(receiverAddr); unacked == 0 {
			break
		}
	}
	if unacked, _ := sender.Unacked(receiverAddr); unacked != 0 {
		t.Fatalf("unacked = %d, want 0 after bundle ACKed", unacked)
	}
}

// TestReceivedBitmap feeds seqs to recordReceived and checks the bitmap of the last one: bit i = seq-1-i was received.
func TestReceivedBitmap(t *testing.T) {
	testCases := []struct {
		name string
		seqs []uint32
		want uint8
	}{
		{"first seq", []uint32{5}, 0},
		{"in order", []uint32{0, 1, 2}, 0b11},
		{"gap", []uint32{0, 2}, 0b10},
		{"late arrival", []uint32{0, 1, 3, 2}, 0b11},
		{"duplicate of an old seq", []uint32{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 1}, 0b1},
		{"across wraparound", []uint32{0xFFFFFFFE, 0xFFFFFFFF, 0, 1}, 0b111},
		{"jump past the history", []uint32{0, 1, 2, 100}, 0},
		{"older than the history reads as missing", []uint32{1, 2, 3, 4, 5, 6, 7, 8, 70, 9}, 0b11},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			socket, _ := listen(t)
			connection := New(socket, Config{})
			defer connection.Close()
			source := netip.MustParseAddrPort("127.0.0.1:4000")
			connection.AddPeer(source)

			var received uint8
			for _, seq := range testCase.seqs {
				var known bool
				if received, known = connection.recordReceived(source, seq); !known {
					t.Fatal("added peer reported unknown")
				}
			}
			if received != testCase.want {
				t.Fatalf("bitmap = %08b, want %08b", received, testCase.want)
			}
		})
	}
}

// TestAddPeerForgetsReceivedSeqs: a new session from a known address restarts at seq 0, so the old session's seqs must not be reported.
func TestAddPeerForgetsReceivedSeqs(t *testing.T) {
	socket, _ := listen(t)
	connection := New(socket, Config{})
	defer connection.Close()
	source := netip.MustParseAddrPort("127.0.0.1:4000")
	connection.AddPeer(source)
	for seq := range uint32(3) {
		connection.recordReceived(source, seq)
	}

	connection.AddPeer(source)
	if received, _ := connection.recordReceived(source, 3); received != 0 {
		t.Fatalf("bitmap = %08b after AddPeer, want 0: seqs 0..2 came from the old session", received)
	}
}

// dropFirstWrite loses the first datagram written, so the receiver's first ACK never arrives.
type dropFirstWrite struct {
	net.PacketConn
	dropped atomic.Bool
}

func (socket *dropFirstWrite) WriteTo(datagram []byte, address net.Addr) (int, error) {
	if socket.dropped.CompareAndSwap(false, true) {
		return len(datagram), nil
	}
	return socket.PacketConn.WriteTo(datagram, address)
}

// TestLostAckCoveredByNextAck loses the ACK of seq 0: the ACK of seq 1 must confirm it through its bitmap, so seq 0 is not resent.
func TestLostAckCoveredByNextAck(t *testing.T) {
	senderSocket, senderAddr := listen(t)
	receiverSocket, receiverAddr := listen(t)
	sender := New(senderSocket, Config{MaxRetries: UnlimitedRetries})
	receiver := New(&dropFirstWrite{PacketConn: receiverSocket}, Config{})
	defer sender.Close()
	defer receiver.Close()
	sender.AddPeer(receiverAddr)
	receiver.AddPeer(senderAddr)
	sender.mu.Lock()
	sender.peers[receiverAddr].rto = time.Hour // with no RTT sample lossDelay is 1 ms, so only fast retransmit could resend
	sender.mu.Unlock()

	delivered := make(chan protocol.Data, 10)
	go sender.Serve(func(netip.AddrPort, protocol.Data) {})
	go receiver.Serve(func(_ netip.AddrPort, publication protocol.Data) { delivered <- publication })

	for msgID := range uint32(2) {
		if err := sender.Send(receiverAddr, protocol.Data{QoS: protocol.G1, MsgID: msgID, Topic: "north/s1/temp"}); err != nil {
			t.Fatal(err)
		}
		select {
		case <-delivered:
		case <-time.After(500 * time.Millisecond):
			t.Fatalf("msg_id %d not delivered", msgID)
		}
		time.Sleep(5 * time.Millisecond) // past lossDelay, so seq 0 would be fast-retransmitted if still pending
	}

	select {
	case publication := <-delivered:
		t.Fatalf("seq %d resent although the next ACK reported it received", publication.Seq)
	case <-time.After(50 * time.Millisecond):
	}
	if unacked, _ := sender.Unacked(receiverAddr); unacked != 0 {
		t.Fatalf("unacked = %d, want 0", unacked)
	}
}
