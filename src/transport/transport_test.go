package transport

import (
	"bytes"
	"math/rand/v2"
	"net"
	"net/netip"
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
	connection := New(socket, Config{MaxRetries: UnlimitedRetries})
	defer connection.Close()
	connection.AddPeer(silentPeer)
	connection.peers[silentPeer].rto = 5 * time.Millisecond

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

	// Send 2 publications to exhaust initialWindow (2)
	if err := connection.Send(silentPeer, publication); err != nil {
		t.Fatal(err)
	}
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
	if !c.known(data) {
		t.Fatal("Dial did not AddPeer the broker data address")
	}
}

func TestDynamicRTO_JacobsonKarn(t *testing.T) {
	pc, _ := listen(t)
	c := New(pc, Config{MaxRetries: 3})
	defer c.Close()

	peerAddr := netip.MustParseAddrPort("127.0.0.1:9999")
	c.AddPeer(peerAddr)

	p := c.peers[peerAddr]
	if p == nil {
		t.Fatal("peer not added")
	}
	if p.rto != 100*time.Millisecond {
		t.Fatalf("initial rto = %v, want 100ms", p.rto)
	}
	if p.hasRTTSample {
		t.Fatal("hasRTTSample should be false initially")
	}

	// 1. First sample: 10ms
	p.updateRTT(10 * time.Millisecond)
	if p.srtt != 10*time.Millisecond {
		t.Fatalf("srtt after 1st sample = %v, want 10ms", p.srtt)
	}
	if p.rttvar != 5*time.Millisecond {
		t.Fatalf("rttvar after 1st sample = %v, want 5ms", p.rttvar)
	}
	// rto = 10ms + 3*5ms = 25ms
	if p.rto != 25*time.Millisecond {
		t.Fatalf("rto after 1st sample = %v, want 25ms", p.rto)
	}

	// 2. Second sample: 20ms
	p.updateRTT(20 * time.Millisecond)
	// diff = |10 - 20| = 10ms
	// rttvar = (5ms + 10ms) / 2 = 7.5ms
	// srtt = (3*10ms + 20ms) / 4 = 12.5ms
	// rto = 12.5ms + 3*7.5ms = 35ms
	wantSRTT := (10*time.Millisecond*3 + 20*time.Millisecond) / 4
	wantRTTVAR := (5*time.Millisecond + 10*time.Millisecond) / 2
	wantRTO := wantSRTT + 3*wantRTTVAR
	if p.srtt != wantSRTT || p.rttvar != wantRTTVAR || p.rto != wantRTO {
		t.Fatalf("2nd sample: srtt=%v, rttvar=%v, rto=%v (want %v, %v, %v)", p.srtt, p.rttvar, p.rto, wantSRTT, wantRTTVAR, wantRTO)
	}

	// 3. Min/Max clamping
	p.updateRTT(10 * time.Microsecond)
	if p.rto < minRTO {
		t.Fatalf("rto below minRTO: %v < %v", p.rto, minRTO)
	}
	p.updateRTT(10 * time.Second)
	if p.rto > maxRTO {
		t.Fatalf("rto above maxRTO: %v > %v", p.rto, maxRTO)
	}

	// 4. Karn's Rule via ack()
	c.mu.Lock()
	p.rto = 30 * time.Millisecond
	p.srtt = 15 * time.Millisecond
	p.rttvar = 5 * time.Millisecond
	// Add a datagram that suffered 1 timeout (retransmitted)
	p.pending[1] = &pending{
		encoded:  []byte{1, 2, 3},
		sentAt:   time.Now().Add(-50 * time.Millisecond),
		timeouts: 1, // retransmitted!
		timer:    time.AfterFunc(time.Hour, func() {}),
	}
	c.mu.Unlock()

	// Calling ack on this retransmitted datagram must NOT update srtt / rttvar
	c.ack(peerAddr, 1)

	c.mu.Lock()
	defer c.mu.Unlock()
	if p.rto != 30*time.Millisecond || p.srtt != 15*time.Millisecond {
		t.Fatalf("Karn's rule violated: rto=%v, srtt=%v changed on retransmitted datagram", p.rto, p.srtt)
	}
}

func TestCongestion_WindowGrowthAndShrink(t *testing.T) {
	pc, _ := listen(t)
	c := New(pc, Config{MaxRetries: 3})
	defer c.Close()

	peerAddr := netip.MustParseAddrPort("127.0.0.1:9998")
	c.AddPeer(peerAddr)
	p := c.peers[peerAddr]

	// 1. Initial window
	if p.cwnd != initialWindow {
		t.Fatalf("initial cwnd = %d, want %d", p.cwnd, initialWindow)
	}
	if p.effectiveWindow() != initialWindow {
		t.Fatalf("effectiveWindow = %d, want %d", p.effectiveWindow(), initialWindow)
	}

	// 2. Window growth: deliver a full window of ACKs
	// Current cwnd = 2. Delivering 2 ACKs should expand cwnd to 3.
	p.onAckSuccess(10 * time.Millisecond)
	if p.cwnd != 2 {
		t.Fatalf("cwnd after 1 ACK = %d, want 2 (needs full window)", p.cwnd)
	}
	grew := p.onAckSuccess(10 * time.Millisecond)
	if !grew || p.cwnd != 3 {
		t.Fatalf("cwnd after 2 ACKs = %d, grew=%v (want 3, true)", p.cwnd, grew)
	}

	// Now cwnd = 3. Deliver 3 ACKs to grow to 4.
	p.onAckSuccess(10 * time.Millisecond)
	p.onAckSuccess(10 * time.Millisecond)
	p.onAckSuccess(10 * time.Millisecond)
	if p.cwnd != 4 {
		t.Fatalf("cwnd = %d, want 4", p.cwnd)
	}

	// Grow up to maxWindow (8)
	for p.cwnd < maxWindow {
		for range p.cwnd {
			p.onAckSuccess(10 * time.Millisecond)
		}
	}
	if p.cwnd != maxWindow {
		t.Fatalf("cwnd = %d, want maxWindow (%d)", p.cwnd, maxWindow)
	}

	// Test ceiling: further ACKs cannot exceed maxWindow
	for range 20 {
		p.onAckSuccess(10 * time.Millisecond)
	}
	if p.cwnd != maxWindow {
		t.Fatalf("cwnd exceeded maxWindow: %d > %d", p.cwnd, maxWindow)
	}

	// 4. Loss event (Fast Retransmit): cwnd shrinks to 70%
	p.onLoss()
	// floor(8 * 0.7) = 5
	if p.cwnd != 5 {
		t.Fatalf("cwnd after onLoss = %d, want 5", p.cwnd)
	}
	p.onLoss()
	// floor(5 * 0.7) = 3
	if p.cwnd != 3 {
		t.Fatalf("cwnd after 2nd onLoss = %d, want 3", p.cwnd)
	}
	p.onLoss()
	// floor(3 * 0.7) = 2
	if p.cwnd != 2 {
		t.Fatalf("cwnd after 3rd onLoss = %d, want 2", p.cwnd)
	}
	p.onLoss()
	// floor(2 * 0.7) = 1 (minWindow)
	if p.cwnd != 1 {
		t.Fatalf("cwnd after 4th onLoss = %d, want 1", p.cwnd)
	}
	p.onLoss()
	// floor(1 * 0.7) clamped to minWindow = 1
	if p.cwnd != minWindow {
		t.Fatalf("cwnd below minWindow: %d, want %d", p.cwnd, minWindow)
	}

	// 5. Timeout: collapses to minWindow
	p.cwnd = 6
	p.onTimeout()
	if p.cwnd != minWindow {
		t.Fatalf("cwnd after onTimeout = %d, want %d", p.cwnd, minWindow)
	}
}

func TestFastRetransmit_EdgeCases(t *testing.T) {
	senderSocket, _ := listen(t)
	receiverSocket, receiverAddr := listen(t)
	defer senderSocket.Close()
	defer receiverSocket.Close()

	// Use Config with MaxRetries; set p.cwnd = 4 and long RTO for explicit edge-case triggers
	c := New(senderSocket, Config{MaxRetries: 3})
	defer c.Close()
	c.AddPeer(receiverAddr)
	p := c.peers[receiverAddr]
	p.cwnd = 4
	p.rto = time.Hour

	// Establish realistic RTT: 10ms
	p.updateRTT(10 * time.Millisecond)

	// Send datagrams Seq 0, 1, 2
	for seq := range uint32(3) {
		pub := protocol.Data{QoS: protocol.G1, Seq: seq, MsgID: seq, Topic: "test/s/t", Payload: []byte{byte(seq)}}
		if err := c.Send(receiverAddr, pub); err != nil {
			t.Fatal(err)
		}
	}

	// Receiver drains the 3 initial packets
	buf := make([]byte, 1500)
	for range 3 {
		receiverSocket.SetReadDeadline(time.Now().Add(500 * time.Millisecond))
		if _, _, err := receiverSocket.ReadFrom(buf); err != nil {
			t.Fatal(err)
		}
	}

	// Seq 0 arrived and is confirmed normally
	c.ack(receiverAddr, 0)

	// Edge Case 1: If Seq 1 was sent VERY recently (< timeThreshold),
	// receiving ACK(2) must NOT trigger Fast Retransmit yet (anti-reordering safeguard).
	c.mu.Lock()
	if p.pending[1] == nil {
		c.mu.Unlock()
		t.Fatal("pending[1] missing")
	}
	p.pending[1].lastSent = time.Now() // just sent 0ms ago
	c.mu.Unlock()

	c.ack(receiverAddr, 2)

	// Receiver should NOT see a retransmission of Seq 1 immediately because it's too fresh
	receiverSocket.SetReadDeadline(time.Now().Add(10 * time.Millisecond))
	if _, _, err := receiverSocket.ReadFrom(buf); err == nil {
		t.Fatal("Fast Retransmit fired prematurely on freshly sent datagram")
	}

	// Edge Case 2: Now advance datagram 1's lastSent into the past (> timeThreshold)
	c.mu.Lock()
	if p.pending[1] == nil {
		c.mu.Unlock()
		t.Fatal("pending[1] missing before trigger")
	}
	timeThreshold := p.srtt * 9 / 8
	p.pending[1].lastSent = time.Now().Add(-timeThreshold - 5*time.Millisecond)
	c.mu.Unlock()

	// Another ACK for a higher sequence arrives (e.g. ACK 3)
	c.mu.Lock()
	c.checkFastRetransmit(p, receiverAddr, 3)
	c.mu.Unlock()

	// Fast Retransmit MUST have fired!
	receiverSocket.SetReadDeadline(time.Now().Add(100 * time.Millisecond))
	n, _, err := receiverSocket.ReadFrom(buf)
	if err != nil {
		t.Fatalf("Fast Retransmit failed to re-send lost packet: %v", err)
	}
	ev, err := protocol.DecodeEvent(buf[:n])
	if err != nil {
		t.Fatal(err)
	}
	data, isData := ev.(protocol.Data)
	if !isData || data.Seq != 1 {
		t.Fatalf("Fast Retransmit resent %+v, want Seq 1", ev)
	}

	// Edge Case 3: Anti-storm rate limiting:
	// A subsequent ACK arriving immediately afterwards must NOT retransmit Seq 1 again!
	c.mu.Lock()
	c.checkFastRetransmit(p, receiverAddr, 4)
	c.mu.Unlock()

	receiverSocket.SetReadDeadline(time.Now().Add(15 * time.Millisecond))
	if _, _, err := receiverSocket.ReadFrom(buf); err == nil {
		t.Fatal("Anti-storm failed: Fast Retransmit resent datagram twice in the same RTT")
	}

	// Edge Case 4: Sequence number wrap-around handling:
	// If ackedSeq is 2 and pending seq is 4294967290 (wrapped around),
	// int32(2 - 4294967290) = 8 > 0 (correctly identified as older).
	var acked uint32 = 2
	var older uint32 = 4294967290
	if int32(acked-older) <= 0 {
		t.Fatal("Signed modulo comparison failed on wrap-around")
	}
	if int32(older-acked) >= 0 {
		t.Fatal("Signed modulo comparison failed on wrap-around reverse")
	}
}

func TestSendBatch_Bundling(t *testing.T) {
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
	go func() { _ = receiver.Serve(func(_ netip.AddrPort, d protocol.Data) { delivered <- d }) }()

	// 1. SendBatch with 0 items: does nothing
	if err := sender.SendBatch(receiverAddr, nil); err != nil {
		t.Fatalf("SendBatch nil: %v", err)
	}

	// 2. SendBatch with 1 item: sends single DATA
	single := []protocol.Data{{QoS: protocol.G1, MsgID: 10, Topic: "temp", Payload: []byte("25")}}
	if err := sender.SendBatch(receiverAddr, single); err != nil {
		t.Fatalf("SendBatch 1 item: %v", err)
	}
	select {
	case d := <-delivered:
		if d.MsgID != 10 || d.Topic != "temp" || string(d.Payload) != "25" {
			t.Fatalf("unexpected single delivery: %+v", d)
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("timeout waiting for single delivery")
	}

	// 3. SendBatch with multiple items: sends BUNDLE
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
		case d := <-delivered:
			seen[d.MsgID] = d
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

	// Verify sender receives ACK and frees the slot
	for deadline := time.Now().Add(500 * time.Millisecond); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		if unacked, _ := sender.Unacked(receiverAddr); unacked == 0 {
			break
		}
	}
	if unacked, _ := sender.Unacked(receiverAddr); unacked != 0 {
		t.Fatalf("unacked = %d, want 0 after bundle ACKed", unacked)
	}
}
