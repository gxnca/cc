package tests

import (
	"errors"
	"net"
	"net/netip"
	"os"
	"testing"
	"time"

	"cc/broker"
	"cc/common"
	"cc/protocol"
)

// helper to instantiate a test broker with a fake transport
func createTestBroker() *broker.Broker {
	cfg := common.Config{
		Bind:        "127.0.0.1",
		ControlPort: 5000,
		DataPort:    6000,
		EvictAfter:  2 * time.Second,
		Duration:    10 * time.Second,
	}
	b := broker.NewBroker(cfg)
	b.Transport = newFakeTransport()
	return b
}

// loopbackTCPPair returns both ends of a real TCP connection on 127.0.0.1, since HandleClient takes the client IP from it.
func loopbackTCPPair(t *testing.T) (client, server net.Conn) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer listener.Close()

	client, err = net.Dial("tcp", listener.Addr().String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	server, err = listener.Accept()
	if err != nil {
		t.Fatalf("accept: %v", err)
	}
	t.Cleanup(func() {
		client.Close()
		server.Close()
	})
	return client, server
}

// TestHandleClient_PublisherLifecycle tests complete publisher lifecycle:
// HELLO -> HELLO_OK -> registered -> BYE -> cleaned up.
func TestHandleClient_PublisherLifecycle(t *testing.T) {
	b := createTestBroker()
	clientConn, serverConn := loopbackTCPPair(t)
	defer clientConn.Close()

	// Launch server handler
	go b.HandleClient(serverConn)

	// 1. Client sends HELLO as publisher
	hello := protocol.Hello{
		Role:    protocol.RolePublisher,
		UDPPort: 7000,
		ID:      "pub1",
	}
	if err := protocol.WriteFrame(clientConn, hello); err != nil {
		t.Fatalf("failed to write HELLO: %v", err)
	}

	// 2. Client receives HELLO_OK
	reply, err := protocol.ReadFrame(clientConn)
	if err != nil {
		t.Fatalf("failed to read HELLO_OK: %v", err)
	}
	helloOK, ok := reply.(protocol.HelloOK)
	if !ok || helloOK.DataPort != 6000 {
		t.Fatalf("unexpected HELLO_OK reply: %+v", reply)
	}

	// Wait briefly for registration
	time.Sleep(20 * time.Millisecond)

	b.Mu.RLock()
	pubSession, exists := b.PubSessions["pub1"]
	b.Mu.RUnlock()
	if !exists || pubSession == nil {
		t.Fatalf("expected publisher to be registered in PubSessions")
	}

	// 3. Client sends BYE
	if err := protocol.WriteFrame(clientConn, protocol.Bye{}); err != nil {
		t.Fatalf("failed to write BYE: %v", err)
	}

	// Wait for handler to exit and run defer cleanup
	time.Sleep(30 * time.Millisecond)

	b.Mu.RLock()
	_, stillExists := b.PubSessions["pub1"]
	b.Mu.RUnlock()
	if stillExists {
		t.Fatalf("expected publisher to be removed after BYE")
	}
}

// TestHandleClient_SubscriberLifecycle tests complete subscriber lifecycle:
// HELLO -> HELLO_OK -> SUBSCRIBE -> UNSUBSCRIBE -> BYE.
func TestHandleClient_SubscriberLifecycle(t *testing.T) {
	b := createTestBroker()
	clientConn, serverConn := loopbackTCPPair(t)
	defer clientConn.Close()

	go b.HandleClient(serverConn)

	// 1. HELLO handshake
	hello := protocol.Hello{
		Role:    protocol.RoleSubscriber,
		UDPPort: 8000,
		ID:      "sub1",
	}
	if err := protocol.WriteFrame(clientConn, hello); err != nil {
		t.Fatalf("failed to send HELLO: %v", err)
	}

	reply, err := protocol.ReadFrame(clientConn)
	if err != nil {
		t.Fatalf("failed to read HELLO_OK: %v", err)
	}
	if _, ok := reply.(protocol.HelloOK); !ok {
		t.Fatalf("expected HELLO_OK, got %T", reply)
	}

	time.Sleep(20 * time.Millisecond)

	b.Mu.RLock()
	subSession, exists := b.Subscribers["sub1"]
	b.Mu.RUnlock()
	if !exists || subSession == nil {
		t.Fatalf("expected subscriber in Subscribers map")
	}

	// 2. SUBSCRIBE frame
	subMsg := protocol.Subscribe{
		Filter: "north/*",
		QoS:    protocol.G2,
	}
	if err := protocol.WriteFrame(clientConn, subMsg); err != nil {
		t.Fatalf("failed to send SUBSCRIBE: %v", err)
	}

	time.Sleep(20 * time.Millisecond)

	// Verify Trie updated
	matches := b.Trie.Match("north/st1/temp", protocol.G2)
	if len(matches) != 1 || matches[subSession] != protocol.G2 {
		t.Fatalf("expected trie match for subscriber")
	}

	// 3. UNSUBSCRIBE frame
	unsubMsg := protocol.Unsubscribe{
		Filter: "north/*",
	}
	if err := protocol.WriteFrame(clientConn, unsubMsg); err != nil {
		t.Fatalf("failed to send UNSUBSCRIBE: %v", err)
	}

	time.Sleep(20 * time.Millisecond)

	// Verify Trie updated
	matchesAfterUnsub := b.Trie.Match("north/st1/temp", protocol.G2)
	if len(matchesAfterUnsub) != 0 {
		t.Fatalf("expected 0 matches after unsubscribe, got %d", len(matchesAfterUnsub))
	}

	// 4. BYE frame
	if err := protocol.WriteFrame(clientConn, protocol.Bye{}); err != nil {
		t.Fatalf("failed to send BYE: %v", err)
	}

	time.Sleep(30 * time.Millisecond)

	b.Mu.RLock()
	_, stillSubbed := b.Subscribers["sub1"]
	b.Mu.RUnlock()
	if stillSubbed {
		t.Fatalf("expected subscriber to be removed from map after BYE")
	}
}

// TestHandleClient_InvalidFirstFrame ensures invalid first frame causes immediate termination.
func TestHandleClient_InvalidFirstFrame(t *testing.T) {
	b := createTestBroker()
	clientConn, serverConn := loopbackTCPPair(t)
	defer clientConn.Close()

	go b.HandleClient(serverConn)

	// Sending SUBSCRIBE before HELLO is invalid protocol behavior
	if err := protocol.WriteFrame(clientConn, protocol.Subscribe{Filter: "test/*", QoS: protocol.G1}); err != nil {
		t.Fatalf("failed to send invalid frame: %v", err)
	}

	time.Sleep(30 * time.Millisecond)

	b.Mu.RLock()
	numSubs := len(b.Subscribers)
	numPubs := len(b.PubSessions)
	b.Mu.RUnlock()

	if numSubs != 0 || numPubs != 0 {
		t.Fatalf("expected 0 sessions registered on invalid first frame")
	}
}

// TestHandleClient_UnexpectedDisconnect ensures defer cleans up on abrupt TCP drop.
func TestHandleClient_UnexpectedDisconnect(t *testing.T) {
	b := createTestBroker()
	clientConn, serverConn := loopbackTCPPair(t)

	go b.HandleClient(serverConn)

	// Send HELLO
	_ = protocol.WriteFrame(clientConn, protocol.Hello{
		Role:    protocol.RoleSubscriber,
		UDPPort: 8005,
		ID:      "abruptSub",
	})

	// Read HELLO_OK
	_, _ = protocol.ReadFrame(clientConn)

	time.Sleep(20 * time.Millisecond)

	// Abruptly close connection without BYE
	clientConn.Close()

	time.Sleep(30 * time.Millisecond)

	b.Mu.RLock()
	_, stillExists := b.Subscribers["abruptSub"]
	b.Mu.RUnlock()

	if stillExists {
		t.Fatalf("expected subscriber to be cleanly removed after abrupt TCP close")
	}
}

// openSession completes a HELLO exchange with testBroker and returns the client end.
func openSession(t *testing.T, testBroker *broker.Broker, role protocol.Role, udpPort uint16, id string) net.Conn {
	t.Helper()
	clientConn, serverConn := loopbackTCPPair(t)
	go testBroker.HandleClient(serverConn)

	if err := protocol.WriteFrame(clientConn, protocol.Hello{Role: role, UDPPort: udpPort, ID: id}); err != nil {
		t.Fatalf("failed to send HELLO: %v", err)
	}
	if _, err := protocol.ReadFrame(clientConn); err != nil {
		t.Fatalf("failed to read HELLO_OK: %v", err)
	}
	time.Sleep(20 * time.Millisecond)
	return clientConn
}

// TestHandleClient_ReusedIDTakesOverSession proves the newest session with an id closes the older one and stays registered after it ends.
func TestHandleClient_ReusedIDTakesOverSession(t *testing.T) {
	testCases := []struct {
		name       string
		role       protocol.Role
		registered func(testBroker *broker.Broker) bool
	}{
		{"subscriber", protocol.RoleSubscriber, func(testBroker *broker.Broker) bool {
			_, exists := testBroker.Subscribers["sameId"]
			return exists
		}},
		{"publisher", protocol.RolePublisher, func(testBroker *broker.Broker) bool {
			_, exists := testBroker.PubSessions["sameId"]
			return exists
		}},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			testBroker := createTestBroker()
			firstClient := openSession(t, testBroker, testCase.role, 8101, "sameId")
			secondClient := openSession(t, testBroker, testCase.role, 8102, "sameId")

			oneByte := make([]byte, 1)
			firstClient.SetReadDeadline(time.Now().Add(300 * time.Millisecond))
			if _, err := firstClient.Read(oneByte); err == nil || errors.Is(err, os.ErrDeadlineExceeded) {
				t.Fatalf("first session read = %v, want it closed by the takeover", err)
			}
			firstClient.Close()
			time.Sleep(30 * time.Millisecond)

			testBroker.Mu.RLock()
			stillRegistered := testCase.registered(testBroker)
			testBroker.Mu.RUnlock()
			if !stillRegistered {
				t.Fatal("second session was removed by the first one's cleanup")
			}

			secondClient.SetReadDeadline(time.Now().Add(30 * time.Millisecond))
			if _, err := secondClient.Read(oneByte); !errors.Is(err, os.ErrDeadlineExceeded) {
				t.Fatalf("second session read = %v, want it still open", err)
			}
		})
	}
}

// TestHandleClient_PublisherRegisteredBeforeHelloOK proves DATA sent right after HELLO_OK is accepted, and that the source address compares equal to what Serve reports.
func TestHandleClient_PublisherRegisteredBeforeHelloOK(t *testing.T) {
	testBroker := createTestBroker()
	clientConn, serverConn := loopbackTCPPair(t)
	go testBroker.HandleClient(serverConn)

	if err := protocol.WriteFrame(clientConn, protocol.Hello{Role: protocol.RolePublisher, UDPPort: 7000, ID: "pub1"}); err != nil {
		t.Fatalf("failed to send HELLO: %v", err)
	}
	if _, err := protocol.ReadFrame(clientConn); err != nil {
		t.Fatalf("failed to read HELLO_OK: %v", err)
	}

	testBroker.Mu.RLock()
	publisher, registered := testBroker.PubSessions["pub1"]
	testBroker.Mu.RUnlock()
	if !registered {
		t.Fatal("publisher not registered when HELLO_OK arrived")
	}
	if want := netip.MustParseAddrPort("127.0.0.1:7000"); publisher.DataAddr != want {
		t.Fatalf("DataAddr = %v, want %v", publisher.DataAddr, want)
	}
}
