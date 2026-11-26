package broker

import (
	"fmt"
	"io"
	"net"
	"net/netip"
	"sync"
	"testing"
	"time"

	"cc/common"
	"cc/protocol"
	"cc/transport"
)

// helper to create a running broker on dynamic ports for integration testing.
func startTestBroker(t *testing.T, id string, peers []string, existingListener ...net.Listener) (*Broker, string, *transport.Conn) {
	t.Helper()
	return startTestBrokerBound(t, id, "127.0.0.1", peers, existingListener...)
}

// startTestBrokerBound is startTestBroker with bind set in the broker's config; the sockets still listen on loopback.
func startTestBrokerBound(t *testing.T, id, bind string, peers []string, existingListener ...net.Listener) (*Broker, string, *transport.Conn) {
	t.Helper()

	var tcpListener net.Listener
	var err error
	if len(existingListener) > 0 && existingListener[0] != nil {
		tcpListener = existingListener[0]
	} else {
		tcpListener, err = net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("failed to listen tcp: %v", err)
		}
	}
	tcpPort := tcpListener.Addr().(*net.TCPAddr).Port

	udpConn, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		tcpListener.Close()
		t.Fatalf("failed to listen udp: %v", err)
	}
	udpPort := udpConn.LocalAddr().(*net.UDPAddr).Port

	cfg := common.Config{
		Bind:        bind,
		ControlPort: tcpPort,
		DataPort:    udpPort,
		Duration:    10 * time.Second,
		EvictAfter:  2 * time.Second,
		Peers:       peers,
	}

	b := NewBroker(cfg)
	b.id = id
	trans := transport.New(udpConn)
	b.transport = trans
	b.tcpListener = tcpListener

	go func() {
		_ = trans.Serve(b.Deliver)
	}()
	go b.AcceptTCP()
	go b.EvictionLoop()
	go b.ConnectPeers()

	tcpAddr := fmt.Sprintf("127.0.0.1:%d", tcpPort)
	return b, tcpAddr, trans
}

// TestFederation_ThreeBrokersLine_MultiHopDelivery tests that a publication on broker 1
// hops across broker 2 and reaches a subscriber on broker 3 end-to-end.
func TestFederation_ThreeBrokersLine_MultiHopDelivery(t *testing.T) {
	// Start 3 brokers: b1 connects to b2, b3 connects to b2
	b2, b2Addr, _ := startTestBroker(t, "b2", nil)
	defer b2.Close()

	b1, _, b1Trans := startTestBroker(t, "b1", []string{b2Addr})
	defer b1.Close()

	b3, b3Addr, _ := startTestBroker(t, "b3", []string{b2Addr})
	defer b3.Close()

	// Wait for peer connections to establish
	waitForPeers(t, b2, 2, 2*time.Second)

	// 2. Connect sub3 to broker 3
	subSocket, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	subTrans := transport.New(subSocket)
	defer subTrans.Close()

	var receivedMu sync.Mutex
	var received []protocol.Data
	receivedCond := sync.NewCond(&receivedMu)

	go func() {
		_ = subTrans.Serve(func(_ netip.AddrPort, pub protocol.Data) {
			receivedMu.Lock()
			received = append(received, pub)
			receivedCond.Broadcast()
			receivedMu.Unlock()
		})
	}()

	subCtrl, _, err := transport.Dial(b3Addr, protocol.RoleSubscriber, "sub3", subTrans)
	if err != nil {
		t.Fatalf("sub3 dial failed: %v", err)
	}
	defer subCtrl.Close()

	// sub3 subscribes to sensors/temp/*
	err = protocol.WriteFrame(subCtrl, protocol.Subscribe{
		Filter: "sensors/temp/*",
		QoS:    protocol.G2,
	})
	if err != nil {
		t.Fatalf("sub3 subscribe failed: %v", err)
	}

	// Allow propagation across b3 -> b2 -> b1
	time.Sleep(100 * time.Millisecond)

	// 3. Connect pub1 to broker 1 and publish
	pubSocket, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	pubTrans := transport.New(pubSocket)
	defer pubTrans.Close()
	go func() { _ = pubTrans.Serve(func(netip.AddrPort, protocol.Data) {}) }()

	pubCtrl, pubBrokerData, err := transport.Dial(fmt.Sprintf("127.0.0.1:%d", b1.cfg.ControlPort), protocol.RolePublisher, "pub1", pubTrans)
	if err != nil {
		t.Fatalf("pub1 dial failed: %v", err)
	}
	defer pubCtrl.Close()

	// Send 5 publications
	for i := 1; i <= 5; i++ {
		pub := protocol.Data{
			QoS:     protocol.G2,
			MsgID:   uint32(i),
			Topic:   "sensors/temp/room1",
			Payload: []byte(fmt.Sprintf("temp=%d", i+20)),
		}
		if err := pubTrans.Send(pubBrokerData, pub); err != nil {
			t.Fatalf("pub1 send failed: %v", err)
		}
	}

	// 4. Verify sub3 receives all 5 publications across the 3 brokers
	receivedMu.Lock()
	deadline := time.Now().Add(2 * time.Second)
	for len(received) < 5 && time.Now().Before(deadline) {
		receivedCond.Wait()
	}
	count := len(received)
	receivedMu.Unlock()

	if count != 5 {
		t.Fatalf("expected sub3 to receive 5 publications across 3 brokers, got %d", count)
	}
	for i, d := range received {
		if d.MsgID != uint32(i+1) {
			t.Errorf("received[%d].MsgID = %d, want %d", i, d.MsgID, i+1)
		}
		if d.Topic != "sensors/temp/room1" {
			t.Errorf("received[%d].Topic = %q, want sensors/temp/room1", i, d.Topic)
		}
	}
	_ = b1Trans
}

// TestFederation_UnsubscribeStopsUpstreamTraffic verifies that an unsubscribe on broker 3
// propagates back to broker 1, preventing further publications from being sent.
func TestFederation_UnsubscribeStopsUpstreamTraffic(t *testing.T) {
	b2, b2Addr, _ := startTestBroker(t, "b2", nil)
	defer b2.Close()

	b1, _, b1Trans := startTestBroker(t, "b1", []string{b2Addr})
	defer b1.Close()

	b3, b3Addr, _ := startTestBroker(t, "b3", []string{b2Addr})
	defer b3.Close()

	waitForPeers(t, b2, 2, 2*time.Second)

	// Sub3 on broker 3
	subSocket, _ := net.ListenPacket("udp", "127.0.0.1:0")
	subTrans := transport.New(subSocket)
	defer subTrans.Close()
	var received []protocol.Data
	var mu sync.Mutex
	go func() {
		_ = subTrans.Serve(func(_ netip.AddrPort, pub protocol.Data) {
			mu.Lock()
			received = append(received, pub)
			mu.Unlock()
		})
	}()

	subCtrl, _, err := transport.Dial(b3Addr, protocol.RoleSubscriber, "sub3", subTrans)
	if err != nil {
		t.Fatal(err)
	}
	defer subCtrl.Close()

	_ = protocol.WriteFrame(subCtrl, protocol.Subscribe{Filter: "alerts/*", QoS: protocol.G1})
	time.Sleep(100 * time.Millisecond)

	// Pub1 on broker 1
	pubSocket, _ := net.ListenPacket("udp", "127.0.0.1:0")
	pubTrans := transport.New(pubSocket)
	defer pubTrans.Close()
	go func() { _ = pubTrans.Serve(func(netip.AddrPort, protocol.Data) {}) }()

	pubCtrl, pubBrokerData, err := transport.Dial(fmt.Sprintf("127.0.0.1:%d", b1.cfg.ControlPort), protocol.RolePublisher, "pub1", pubTrans)
	if err != nil {
		t.Fatal(err)
	}
	defer pubCtrl.Close()

	// First publish: should arrive
	_ = pubTrans.Send(pubBrokerData, protocol.Data{QoS: protocol.G1, MsgID: 10, Topic: "alerts/fire"})
	time.Sleep(100 * time.Millisecond)

	mu.Lock()
	countBefore := len(received)
	mu.Unlock()
	if countBefore != 1 {
		t.Fatalf("expected 1 publication before unsubscribe, got %d", countBefore)
	}

	// Now sub3 unsubscribes
	_ = protocol.WriteFrame(subCtrl, protocol.Unsubscribe{Filter: "alerts/*"})
	time.Sleep(100 * time.Millisecond)

	// Pub1 sends second publish
	_ = pubTrans.Send(pubBrokerData, protocol.Data{QoS: protocol.G1, MsgID: 11, Topic: "alerts/fire"})
	time.Sleep(100 * time.Millisecond)

	mu.Lock()
	countAfter := len(received)
	mu.Unlock()
	if countAfter != 1 {
		t.Fatalf("expected NO new publications after unsubscribe, got %d total", countAfter)
	}
	_ = b1Trans
}

// TestFederation_LateJoinInitialSync verifies that if subscriber exists on broker 1
// before broker 2 connects, broker 2 gets synced on connection and can route to it.
func TestFederation_LateJoinInitialSync(t *testing.T) {
	// Broker 1 starts with no peers
	b1, b1Addr, _ := startTestBroker(t, "b1", nil)
	defer b1.Close()

	// Sub1 subscribes on broker 1
	subSocket, _ := net.ListenPacket("udp", "127.0.0.1:0")
	subTrans := transport.New(subSocket)
	defer subTrans.Close()
	var received []protocol.Data
	var mu sync.Mutex
	go func() {
		_ = subTrans.Serve(func(_ netip.AddrPort, pub protocol.Data) {
			mu.Lock()
			received = append(received, pub)
			mu.Unlock()
		})
	}()

	subCtrl, _, err := transport.Dial(b1Addr, protocol.RoleSubscriber, "sub1", subTrans)
	if err != nil {
		t.Fatal(err)
	}
	defer subCtrl.Close()

	_ = protocol.WriteFrame(subCtrl, protocol.Subscribe{Filter: "weather/*", QoS: protocol.G2})

	// Broker 2 connects to Broker 1 AFTER sub1 has already subscribed!
	b2, b2Addr, _ := startTestBroker(t, "b2", []string{b1Addr})
	defer b2.Close()

	waitForPeers(t, b1, 1, 2*time.Second)

	// Pub2 connects to Broker 2 and publishes
	pubSocket, _ := net.ListenPacket("udp", "127.0.0.1:0")
	pubTrans := transport.New(pubSocket)
	defer pubTrans.Close()
	go func() { _ = pubTrans.Serve(func(netip.AddrPort, protocol.Data) {}) }()

	pubCtrl, pubBrokerData, err := transport.Dial(b2Addr, protocol.RolePublisher, "pub2", pubTrans)
	if err != nil {
		t.Fatal(err)
	}
	defer pubCtrl.Close()

	_ = pubTrans.Send(pubBrokerData, protocol.Data{QoS: protocol.G2, MsgID: 99, Topic: "weather/rain", Payload: []byte("heavy")})
	time.Sleep(150 * time.Millisecond)

	mu.Lock()
	count := len(received)
	mu.Unlock()
	if count != 1 {
		t.Fatalf("expected sub1 to receive publication via synced peer, got %d", count)
	}
}

// TestFederation_SplitHorizonNoLoops verifies that when two brokers have subscribers
// for the same topic, a publication does not echo back in an infinite loop.
func TestFederation_SplitHorizonNoLoops(t *testing.T) {
	b2, b2Addr, _ := startTestBroker(t, "b2", nil)
	defer b2.Close()

	b1, b1Addr, _ := startTestBroker(t, "b1", []string{b2Addr})
	defer b1.Close()

	waitForPeers(t, b2, 1, 2*time.Second)

	// Sub1 on broker 1
	sub1Socket, _ := net.ListenPacket("udp", "127.0.0.1:0")
	sub1Trans := transport.New(sub1Socket)
	defer sub1Trans.Close()
	var sub1Received []protocol.Data
	var mu1 sync.Mutex
	go func() {
		_ = sub1Trans.Serve(func(_ netip.AddrPort, pub protocol.Data) {
			mu1.Lock()
			sub1Received = append(sub1Received, pub)
			mu1.Unlock()
		})
	}()

	sub1Ctrl, _, err := transport.Dial(b1Addr, protocol.RoleSubscriber, "sub1", sub1Trans)
	if err != nil {
		t.Fatal(err)
	}
	defer sub1Ctrl.Close()
	_ = protocol.WriteFrame(sub1Ctrl, protocol.Subscribe{Filter: "metrics/*", QoS: protocol.G1})

	// Sub2 on broker 2
	sub2Socket, _ := net.ListenPacket("udp", "127.0.0.1:0")
	sub2Trans := transport.New(sub2Socket)
	defer sub2Trans.Close()
	var sub2Received []protocol.Data
	var mu2 sync.Mutex
	go func() {
		_ = sub2Trans.Serve(func(_ netip.AddrPort, pub protocol.Data) {
			mu2.Lock()
			sub2Received = append(sub2Received, pub)
			mu2.Unlock()
		})
	}()

	sub2Ctrl, _, err := transport.Dial(b2Addr, protocol.RoleSubscriber, "sub2", sub2Trans)
	if err != nil {
		t.Fatal(err)
	}
	defer sub2Ctrl.Close()
	_ = protocol.WriteFrame(sub2Ctrl, protocol.Subscribe{Filter: "metrics/*", QoS: protocol.G1})

	time.Sleep(100 * time.Millisecond)

	// Pub1 on broker 1 publishes
	pubSocket, _ := net.ListenPacket("udp", "127.0.0.1:0")
	pubTrans := transport.New(pubSocket)
	defer pubTrans.Close()
	go func() { _ = pubTrans.Serve(func(netip.AddrPort, protocol.Data) {}) }()

	pubCtrl, pubBrokerData, err := transport.Dial(b1Addr, protocol.RolePublisher, "pub1", pubTrans)
	if err != nil {
		t.Fatal(err)
	}
	defer pubCtrl.Close()

	_ = pubTrans.Send(pubBrokerData, protocol.Data{QoS: protocol.G1, MsgID: 42, Topic: "metrics/cpu"})
	time.Sleep(150 * time.Millisecond)

	mu1.Lock()
	count1 := len(sub1Received)
	mu1.Unlock()

	mu2.Lock()
	count2 := len(sub2Received)
	mu2.Unlock()

	if count1 != 1 {
		t.Fatalf("sub1 should receive exactly 1 copy (no loop echoes), got %d", count1)
	}
	if count2 != 1 {
		t.Fatalf("sub2 should receive exactly 1 copy, got %d", count2)
	}
}

// TestFederation_SilentPeerIsNotEvicted verifies that a neighbour silent for longer than evict_after keeps its session and its queue.
func TestFederation_SilentPeerIsNotEvicted(t *testing.T) {
	broker := createTestBroker()
	broker.cfg.EvictAfter = 100 * time.Millisecond

	peerServer, peerClient := net.Pipe()
	defer peerServer.Close()
	defer peerClient.Close()
	peerAddr := netip.MustParseAddrPort("127.0.0.1:8001")
	peer := NewPeerSession("silentPeer", peerServer, peerAddr)
	broker.peers["silentPeer"] = peer
	broker.trie.AddSubscription(peer.subSession, "north/*", protocol.G1)
	broker.transport.(*fakeTransport).SetUnacked(peerAddr, 5, time.Now().Add(-200*time.Millisecond))

	broker.CheckEvictions()

	if !peer.subSession.Enqueue(protocol.Data{QoS: protocol.G1, MsgID: 1, Topic: "north/temp"}) {
		t.Fatal("the silent neighbour's session was closed")
	}
}

// waitForPeers polls until broker has the expected number of connected peers or times out.
func waitForPeers(t *testing.T, b *Broker, expected int, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		b.mu.RLock()
		count := len(b.peers)
		b.mu.RUnlock()
		if count >= expected {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("broker %s timed out waiting for %d peers", b.id, expected)
}

// TestFederation_MutualPeering_ThreeBrokersLine verifies that 3 brokers configured with
// mutual peers (b1 <-> b2 <-> b3) resolve simultaneous connects cleanly and deliver multi-hop.
func TestFederation_MutualPeering_ThreeBrokersLine(t *testing.T) {
	// Pre-create listeners so we know all addresses before starting
	l1, _ := net.Listen("tcp", "127.0.0.1:0")
	b1Addr := l1.Addr().String()

	l2, _ := net.Listen("tcp", "127.0.0.1:0")
	b2Addr := l2.Addr().String()

	l3, _ := net.Listen("tcp", "127.0.0.1:0")
	b3Addr := l3.Addr().String()

	// b1 connects to b2
	b1, _, _ := startTestBroker(t, "b1", []string{b2Addr}, l1)
	defer b1.Close()

	// b2 connects to both b1 and b3 (mutual peering!)
	b2, _, _ := startTestBroker(t, "b2", []string{b1Addr, b3Addr}, l2)
	defer b2.Close()

	// b3 connects to b2
	b3, actualB3Addr, _ := startTestBroker(t, "b3", []string{b2Addr}, l3)
	defer b3.Close()

	waitForPeers(t, b1, 1, 3*time.Second)
	waitForPeers(t, b2, 2, 3*time.Second)
	waitForPeers(t, b3, 1, 3*time.Second)

	// Connect sub3 to broker 3
	subSocket, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	subTrans := transport.New(subSocket)
	defer subTrans.Close()

	var receivedMu sync.Mutex
	var received []protocol.Data
	receivedCond := sync.NewCond(&receivedMu)

	go func() {
		_ = subTrans.Serve(func(_ netip.AddrPort, pub protocol.Data) {
			receivedMu.Lock()
			received = append(received, pub)
			receivedCond.Broadcast()
			receivedMu.Unlock()
		})
	}()

	subCtrl, _, err := transport.Dial(actualB3Addr, protocol.RoleSubscriber, "sub3", subTrans)
	if err != nil {
		t.Fatalf("sub3 dial failed: %v", err)
	}
	defer subCtrl.Close()

	err = protocol.WriteFrame(subCtrl, protocol.Subscribe{Filter: "mutual/test/*", QoS: protocol.G2})
	if err != nil {
		t.Fatal(err)
	}

	time.Sleep(100 * time.Millisecond)

	// Connect pub1 to broker 1 and publish
	pubSocket, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	pubTrans := transport.New(pubSocket)
	defer pubTrans.Close()
	go func() { _ = pubTrans.Serve(func(netip.AddrPort, protocol.Data) {}) }()

	pubCtrl, pubBrokerData, err := transport.Dial(fmt.Sprintf("127.0.0.1:%d", b1.cfg.ControlPort), protocol.RolePublisher, "pub1", pubTrans)
	if err != nil {
		t.Fatalf("pub1 dial failed: %v", err)
	}
	defer pubCtrl.Close()

	for i := 1; i <= 3; i++ {
		pub := protocol.Data{
			QoS:     protocol.G2,
			MsgID:   uint32(i),
			Topic:   "mutual/test/room",
			Payload: []byte("ping"),
		}
		if err := pubTrans.Send(pubBrokerData, pub); err != nil {
			t.Fatalf("pub1 send failed: %v", err)
		}
	}

	receivedMu.Lock()
	deadline := time.Now().Add(2 * time.Second)
	for len(received) < 3 && time.Now().Before(deadline) {
		receivedCond.Wait()
	}
	count := len(received)
	receivedMu.Unlock()

	if count != 3 {
		t.Fatalf("expected 3 publications delivered across mutual peering chain, got %d", count)
	}
}

// TestFederation_G2SubscriberAfterG1GetsG2 verifies that a G2 subscriber on b2 that joins after a G1 subscriber on the same filter gets b1's G2 publications as G2.
func TestFederation_G2SubscriberAfterG1GetsG2(t *testing.T) {
	b2, b2Addr, _ := startTestBroker(t, "b2", nil)
	defer b2.Close()
	b1, b1Addr, _ := startTestBroker(t, "b1", []string{b2Addr})
	defer b1.Close()
	waitForPeers(t, b2, 1, 2*time.Second)

	subscriberG1 := startTestClient(t, b2Addr, protocol.RoleSubscriber, "subG1")
	subscriberG2 := startTestClient(t, b2Addr, protocol.RoleSubscriber, "subG2")
	subscriberG1.subscribe(t, "north/*", protocol.G1)
	waitUntil(t, func() bool { return forwardsToPeer(b1, "north/temp") })
	subscriberG2.subscribe(t, "north/*", protocol.G2)
	waitUntil(t, func() bool { return deliversLocally(b2, "subG2", "north/temp") })

	publisher := startTestClient(t, b1Addr, protocol.RolePublisher, "pub1")
	publisher.publish(t, protocol.Data{QoS: protocol.G2, MsgID: 1, Topic: "north/temp", Payload: []byte("x")})

	received := subscriberG2.waitForReceived(t, 1)
	if received[0].QoS != protocol.G2 {
		t.Fatalf("subG2 got qos %d, want G2", received[0].QoS)
	}
}

// testClient is a publisher or subscriber over loopback that records the publications it receives.
type testClient struct {
	control    net.Conn
	events     *transport.Conn
	brokerData netip.AddrPort

	mu       sync.Mutex
	received []protocol.Data
}

// startTestClient opens a UDP socket and runs the SubControl handshake with the broker at brokerAddr as role.
func startTestClient(t *testing.T, brokerAddr string, role protocol.Role, id string) *testClient {
	t.Helper()
	socket, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	client := &testClient{events: transport.New(socket)}
	go func() {
		_ = client.events.Serve(func(_ netip.AddrPort, publication protocol.Data) {
			client.mu.Lock()
			client.received = append(client.received, publication)
			client.mu.Unlock()
		})
	}()
	client.control, client.brokerData, err = transport.Dial(brokerAddr, role, id, client.events)
	if err != nil {
		_ = client.events.Close()
		t.Fatalf("%s dial: %v", id, err)
	}
	t.Cleanup(func() {
		_ = client.control.Close()
		_ = client.events.Close()
	})
	return client
}

// subscribe sends SUBSCRIBE for filter with qos.
func (client *testClient) subscribe(t *testing.T, filter string, qos protocol.QoS) {
	t.Helper()
	if err := protocol.WriteFrame(client.control, protocol.Subscribe{Filter: filter, QoS: qos}); err != nil {
		t.Fatal(err)
	}
}

// publish sends publication to the client's broker.
func (client *testClient) publish(t *testing.T, publication protocol.Data) {
	t.Helper()
	if err := client.events.Send(client.brokerData, publication); err != nil {
		t.Fatal(err)
	}
}

// waitForReceived returns the received publications once there are count of them, failing after 2 s.
func (client *testClient) waitForReceived(t *testing.T, count int) []protocol.Data {
	t.Helper()
	var received []protocol.Data
	waitUntil(t, func() bool {
		client.mu.Lock()
		defer client.mu.Unlock()
		received = append([]protocol.Data(nil), client.received...)
		return len(received) >= count
	})
	return received
}

// waitUntil polls condition every 10 ms and fails the test if it is still false after 2 s.
func waitUntil(t *testing.T, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for !condition() {
		if time.Now().After(deadline) {
			t.Fatal("condition still false after 2 s")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// forwardsToPeer reports whether broker forwards a publication on topic to any neighbour.
func forwardsToPeer(broker *Broker, topic string) bool {
	broker.mu.RLock()
	defer broker.mu.RUnlock()
	for _, peer := range broker.peers {
		if broker.trie.IsSubscribed(peer.subSession, topic) {
			return true
		}
	}
	return false
}

// deliversLocally reports whether broker delivers a publication on topic to its subscriber id.
func deliversLocally(broker *Broker, id, topic string) bool {
	broker.mu.RLock()
	defer broker.mu.RUnlock()
	subscriber := broker.subscribers[id]
	return subscriber != nil && broker.trie.IsSubscribed(subscriber, topic)
}

// TestFederation_NeighbourUnsubscribeKeepsLocalSubscriber verifies that b3's last subscriber dropping a filter does not cut off b2's own subscriber on it.
func TestFederation_NeighbourUnsubscribeKeepsLocalSubscriber(t *testing.T) {
	b1Addr, b2Addr, b3Addr, b1, _, _ := startTestLine(t)
	subscriber2 := startTestClient(t, b2Addr, protocol.RoleSubscriber, "sub2")
	subscriber3 := startTestClient(t, b3Addr, protocol.RoleSubscriber, "sub3")
	subscriber2.subscribe(t, "north/*", protocol.G2)
	waitUntil(t, func() bool { return forwardsToPeer(b1, "north/temp") })
	subscriber3.subscribe(t, "north/*", protocol.G2)
	subscriber3.unsubscribe(t, "north/*")
	subscriber3.subscribe(t, "marker/*", protocol.G1)
	waitUntil(t, func() bool { return forwardsToPeer(b1, "marker/x") })

	publisher := startTestClient(t, b1Addr, protocol.RolePublisher, "pub1")
	publisher.publish(t, protocol.Data{QoS: protocol.G2, MsgID: 1, Topic: "north/temp", Payload: []byte("x")})
	subscriber2.waitForReceived(t, 1)
}

// TestFederation_LocalUnsubscribeKeepsDownstreamSubscriber verifies that b2's last local subscriber dropping a filter does not cut off b3's subscriber routed through b2.
func TestFederation_LocalUnsubscribeKeepsDownstreamSubscriber(t *testing.T) {
	b1Addr, b2Addr, b3Addr, b1, _, _ := startTestLine(t)
	subscriber2 := startTestClient(t, b2Addr, protocol.RoleSubscriber, "sub2")
	subscriber3 := startTestClient(t, b3Addr, protocol.RoleSubscriber, "sub3")
	subscriber3.subscribe(t, "north/*", protocol.G2)
	waitUntil(t, func() bool { return forwardsToPeer(b1, "north/temp") })
	subscriber2.subscribe(t, "north/*", protocol.G2)
	subscriber2.unsubscribe(t, "north/*")
	subscriber2.subscribe(t, "marker/*", protocol.G1)
	waitUntil(t, func() bool { return forwardsToPeer(b1, "marker/x") })

	publisher := startTestClient(t, b1Addr, protocol.RolePublisher, "pub1")
	publisher.publish(t, protocol.Data{QoS: protocol.G2, MsgID: 1, Topic: "north/temp", Payload: []byte("x")})
	subscriber3.waitForReceived(t, 1)
}

// TestFederation_UnsubscribeOfUnheldFilterKeepsOthers verifies that an UNSUBSCRIBE for a filter its subscriber never had changes nothing for another subscriber on it.
func TestFederation_UnsubscribeOfUnheldFilterKeepsOthers(t *testing.T) {
	b1Addr, b2Addr, _, b1, _, _ := startTestLine(t)
	subscriberA := startTestClient(t, b2Addr, protocol.RoleSubscriber, "subA")
	subscriberB := startTestClient(t, b2Addr, protocol.RoleSubscriber, "subB")
	subscriberA.subscribe(t, "north/*", protocol.G2)
	waitUntil(t, func() bool { return forwardsToPeer(b1, "north/temp") })
	subscriberB.unsubscribe(t, "north/*")
	subscriberB.subscribe(t, "marker/*", protocol.G1)
	waitUntil(t, func() bool { return forwardsToPeer(b1, "marker/x") })

	publisher := startTestClient(t, b1Addr, protocol.RolePublisher, "pub1")
	publisher.publish(t, protocol.Data{QoS: protocol.G2, MsgID: 1, Topic: "north/temp", Payload: []byte("x")})
	subscriberA.waitForReceived(t, 1)
}

// TestFederation_RepeatedSubscribeThenUnsubscribeWithdraws verifies that one UNSUBSCRIBE withdraws a filter its subscriber sent SUBSCRIBE for twice.
func TestFederation_RepeatedSubscribeThenUnsubscribeWithdraws(t *testing.T) {
	_, b2Addr, _, b1, _, _ := startTestLine(t)
	subscriber := startTestClient(t, b2Addr, protocol.RoleSubscriber, "sub2")
	subscriber.subscribe(t, "north/*", protocol.G1)
	subscriber.subscribe(t, "north/*", protocol.G2)
	waitUntil(t, func() bool { return forwardsToPeer(b1, "north/temp") })
	subscriber.unsubscribe(t, "north/*")
	waitUntil(t, func() bool { return !forwardsToPeer(b1, "north/temp") })
}

// TestFederation_LostNeighbourWithdrawsItsFilters verifies that when b3 goes away, b2 withdraws from b1 the filters only b3 needed.
func TestFederation_LostNeighbourWithdrawsItsFilters(t *testing.T) {
	_, _, b3Addr, b1, _, b3 := startTestLine(t)
	subscriber3 := startTestClient(t, b3Addr, protocol.RoleSubscriber, "sub3")
	subscriber3.subscribe(t, "north/*", protocol.G2)
	waitUntil(t, func() bool { return forwardsToPeer(b1, "north/temp") })
	b3.Close()
	waitUntil(t, func() bool { return !forwardsToPeer(b1, "north/temp") })
}

// startTestLine starts b1 - b2 - b3, with b1 and b3 dialing b2, and waits until both links are up.
func startTestLine(t *testing.T) (b1Addr, b2Addr, b3Addr string, b1, b2, b3 *Broker) {
	t.Helper()
	b2, b2Addr, _ = startTestBroker(t, "b2", nil)
	b1, b1Addr, _ = startTestBroker(t, "b1", []string{b2Addr})
	b3, b3Addr, _ = startTestBroker(t, "b3", []string{b2Addr})
	t.Cleanup(func() {
		b1.Close()
		b2.Close()
		b3.Close()
	})
	waitForPeers(t, b2, 2, 2*time.Second)
	waitForPeers(t, b1, 1, 2*time.Second)
	waitForPeers(t, b3, 1, 2*time.Second)
	return b1Addr, b2Addr, b3Addr, b1, b2, b3
}

// unsubscribe sends UNSUBSCRIBE for filter.
func (client *testClient) unsubscribe(t *testing.T, filter string) {
	t.Helper()
	if err := protocol.WriteFrame(client.control, protocol.Unsubscribe{Filter: filter}); err != nil {
		t.Fatal(err)
	}
}

// TestFederation_RedialReplacesStaleSession verifies that when a link drops without the accepting broker noticing, the dialer's next session replaces the stale one instead of being refused.
func TestFederation_RedialReplacesStaleSession(t *testing.T) {
	brokerX, addrX, _ := startTestBroker(t, "x", nil)
	defer brokerX.Close()
	brokerY, addrY, _ := startTestBroker(t, "y", nil)
	defer brokerY.Close()
	dialer, acceptor, acceptorAddr := brokerX, brokerY, addrY
	if brokerX.cfg.DataPort < brokerY.cfg.DataPort {
		dialer, acceptor, acceptorAddr = brokerY, brokerX, addrX
	}

	proxy := startTestTCPProxy(t, acceptorAddr)
	go dialer.connectPeer(proxy.listener.Addr().String())
	waitForPeers(t, acceptor, 1, 2*time.Second)
	waitForPeers(t, dialer, 1, 2*time.Second)

	proxy.cutDialerSide()
	acceptorControl := fmt.Sprintf("127.0.0.1:%d", acceptor.cfg.ControlPort)
	subscriber := startTestClient(t, acceptorControl, protocol.RoleSubscriber, "sub1")
	subscriber.subscribe(t, "north/*", protocol.G2)
	waitUntil(t, func() bool { return forwardsToPeer(dialer, "north/temp") })

	dialerControl := fmt.Sprintf("127.0.0.1:%d", dialer.cfg.ControlPort)
	publisher := startTestClient(t, dialerControl, protocol.RolePublisher, "pub1")
	publisher.publish(t, protocol.Data{QoS: protocol.G2, MsgID: 1, Topic: "north/temp", Payload: []byte("x")})
	subscriber.waitForReceived(t, 1)
}

// TestFederation_RefusedDialerRedialsWhenWinnerEnds verifies that a broker whose dial lost the tie-break dials again once the winning session ends, so the link comes back even if the winner's side cannot redial.
func TestFederation_RefusedDialerRedialsWhenWinnerEnds(t *testing.T) {
	brokerX, addrX, _ := startTestBroker(t, "x", nil)
	defer brokerX.Close()
	brokerY, addrY, _ := startTestBroker(t, "y", nil)
	defer brokerY.Close()
	lower, higher, lowerAddr, higherAddr := brokerX, brokerY, addrX, addrY
	if brokerY.cfg.DataPort < brokerX.cfg.DataPort {
		lower, higher, lowerAddr, higherAddr = brokerY, brokerX, addrY, addrX
	}

	proxy := startTestTCPProxy(t, higherAddr)
	go lower.connectPeer(proxy.listener.Addr().String())
	waitForPeers(t, higher, 1, 2*time.Second)
	winner := onlyPeerSession(higher)
	go higher.connectPeer(lowerAddr)
	time.Sleep(300 * time.Millisecond)
	if onlyPeerSession(higher) != winner {
		t.Fatal("the higher broker's dial replaced the lower broker's session")
	}

	proxy.close()
	waitUntil(t, func() bool {
		peer := onlyPeerSession(higher)
		return peer != nil && peer != winner && peer.dialedByUs
	})
}

// testTCPProxy forwards each connection it accepts to target.
type testTCPProxy struct {
	listener net.Listener
	target   string

	mu          sync.Mutex
	dialerSides []net.Conn
	targetSides []net.Conn
}

// startTestTCPProxy listens on loopback and forwards every accepted connection to target until the test ends.
func startTestTCPProxy(t *testing.T, target string) *testTCPProxy {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	proxy := &testTCPProxy{listener: listener, target: target}
	go proxy.forward()
	t.Cleanup(proxy.close)
	return proxy
}

// close stops accepting and closes both ends of every connection, so each side sees its session end.
func (proxy *testTCPProxy) close() {
	_ = proxy.listener.Close()
	proxy.mu.Lock()
	defer proxy.mu.Unlock()
	for _, conn := range append(proxy.dialerSides, proxy.targetSides...) {
		_ = conn.Close()
	}
}

// forward accepts connections and copies bytes both ways without ever closing the target's side, so a cut stays invisible to the target.
func (proxy *testTCPProxy) forward() {
	for {
		dialerSide, err := proxy.listener.Accept()
		if err != nil {
			return
		}
		targetSide, err := net.Dial("tcp", proxy.target)
		if err != nil {
			_ = dialerSide.Close()
			continue
		}
		proxy.mu.Lock()
		proxy.dialerSides = append(proxy.dialerSides, dialerSide)
		proxy.targetSides = append(proxy.targetSides, targetSide)
		proxy.mu.Unlock()
		go func() { _, _ = io.Copy(targetSide, dialerSide) }()
		go func() { _, _ = io.Copy(dialerSide, targetSide) }()
	}
}

// cutDialerSide closes the dialer's end of every connection so far and leaves the target's end open and silent, like a link that dropped without the target noticing.
func (proxy *testTCPProxy) cutDialerSide() {
	proxy.mu.Lock()
	defer proxy.mu.Unlock()
	for _, conn := range proxy.dialerSides {
		_ = conn.Close()
	}
	proxy.dialerSides = nil
}

// TestFederation_MutualPeersWithWildcardBindKeepOneSession verifies that two brokers bound to 0.0.0.0 that list each other settle on one session and keep it.
func TestFederation_MutualPeersWithWildcardBindKeepOneSession(t *testing.T) {
	listenerA, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	listenerB, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	brokerA, _, _ := startTestBrokerBound(t, "a", "0.0.0.0", []string{listenerB.Addr().String()}, listenerA)
	defer brokerA.Close()
	brokerB, _, _ := startTestBrokerBound(t, "b", "0.0.0.0", []string{listenerA.Addr().String()}, listenerB)
	defer brokerB.Close()
	waitForPeers(t, brokerA, 1, 2*time.Second)
	waitForPeers(t, brokerB, 1, 2*time.Second)
	time.Sleep(500 * time.Millisecond)

	sessionA, sessionB := onlyPeerSession(brokerA), onlyPeerSession(brokerB)
	for deadline := time.Now().Add(time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		if onlyPeerSession(brokerA) != sessionA || onlyPeerSession(brokerB) != sessionB || sessionA == nil || sessionB == nil {
			t.Fatal("the session between a and b keeps changing or is gone")
		}
	}
}

// onlyPeerSession returns broker's single neighbour session, or nil if it has none.
func onlyPeerSession(broker *Broker) *PeerSession {
	broker.mu.RLock()
	defer broker.mu.RUnlock()
	for _, peer := range broker.peers {
		return peer
	}
	return nil
}
