package tests

import (
	"errors"
	"net"
	"net/netip"
	"testing"
	"time"

	"cc/broker"
	"cc/protocol"
)

// TestBroker_Deliver verifies fan-out delivery, effective QoS, and MsgID preservation.
func TestBroker_Deliver(t *testing.T) {
	b := createTestBroker()
	registerTestPublisher(b)

	// Create 2 subscribers: sub1 with G2 on north/*, sub2 with G1 on north/st1/temp
	c1, c2 := net.Pipe()
	defer c1.Close()
	defer c2.Close()
	addr1 := netip.MustParseAddrPort("127.0.0.1:9001")
	sub1 := broker.NewSubscriberSession("sub1", c1, addr1)
	b.Trie.AddSubscription(sub1, "north/*", protocol.G2)

	c3, c4 := net.Pipe()
	defer c3.Close()
	defer c4.Close()
	addr2 := netip.MustParseAddrPort("127.0.0.1:9002")
	sub2 := broker.NewSubscriberSession("sub2", c3, addr2)
	b.Trie.AddSubscription(sub2, "north/st1/temp", protocol.G1)

	// Publisher sends Data with QoS G2
	pubData := protocol.Data{
		QoS:     protocol.G2,
		MsgID:   12345,
		Topic:   "north/st1/temp",
		Payload: []byte("temperature=22.5"),
	}

	fromAddr := netip.MustParseAddrPort("127.0.0.1:7000")
	b.Deliver(fromAddr, pubData)

	// sub1 should receive data with QoS G2
	d1 := dequeueWithin(t, sub1)
	if d1.MsgID != 12345 || d1.QoS != protocol.G2 || string(d1.Payload) != "temperature=22.5" {
		t.Fatalf("unexpected data received by sub1: %+v", d1)
	}

	// sub2 should receive data with QoS G1 (capped by its filter QoS)
	d2 := dequeueWithin(t, sub2)
	if d2.MsgID != 12345 || d2.QoS != protocol.G1 {
		t.Fatalf("unexpected data received by sub2: %+v", d2)
	}
}

// registerTestPublisher registers the publisher at testPublisherAddr, the source Deliver tests use.
func registerTestPublisher(testBroker *broker.Broker) {
	testBroker.PubSessions["testPublisher"] = broker.NewPublisherSession("testPublisher", nil, netip.MustParseAddrPort("127.0.0.1:7000"))
}

// TestBroker_Deliver_IgnoresNonPublisherSource proves DATA from an address that is not a publisher reaches no subscriber.
func TestBroker_Deliver_IgnoresNonPublisherSource(t *testing.T) {
	testBroker := createTestBroker()
	registerTestPublisher(testBroker)

	sessionEnd, peerEnd := net.Pipe()
	defer sessionEnd.Close()
	defer peerEnd.Close()
	subscriberAddress := netip.MustParseAddrPort("127.0.0.1:9001")
	subscriber := broker.NewSubscriberSession("sub1", sessionEnd, subscriberAddress)
	testBroker.Trie.AddSubscription(subscriber, "north/*", protocol.G1)

	testBroker.Deliver(subscriberAddress, protocol.Data{QoS: protocol.G1, MsgID: 99, Topic: "north/st1/temp"})

	// The next publication out must be this marker, proving nothing was queued before it
	subscriber.Enqueue(protocol.Data{MsgID: 1})
	if next := dequeueWithin(t, subscriber); next.MsgID != 1 {
		t.Fatalf("subscriber received DATA from a non-publisher: %+v", next)
	}
}

// TestBroker_Deliver_NoMatches verifies silent drop when no subscriber matches topic.
func TestBroker_Deliver_NoMatches(t *testing.T) {
	b := createTestBroker()
	registerTestPublisher(b)

	c1, c2 := net.Pipe()
	defer c1.Close()
	defer c2.Close()
	addr1 := netip.MustParseAddrPort("127.0.0.1:9001")
	sub1 := broker.NewSubscriberSession("sub1", c1, addr1)
	b.Trie.AddSubscription(sub1, "north/*", protocol.G2)

	// Publication on south/st1/temp matches nothing
	pubData := protocol.Data{
		QoS:   protocol.G1,
		MsgID: 99,
		Topic: "south/st1/temp",
	}

	b.Deliver(netip.MustParseAddrPort("127.0.0.1:7000"), pubData)

	// The next publication out must be this marker, proving nothing was queued before it
	sub1.Enqueue(protocol.Data{MsgID: 1})
	if next := dequeueWithin(t, sub1); next.MsgID != 1 {
		t.Fatalf("sub1 should not have received message for south topic: %+v", next)
	}
}

// TestBroker_Deliver_SlowSubscriberNonBlocking verifies that a slow or frozen subscriber
// neither blocks Deliver nor loses the publication.
func TestBroker_Deliver_SlowSubscriberNonBlocking(t *testing.T) {
	b := createTestBroker()
	registerTestPublisher(b)

	c1, c2 := net.Pipe()
	defer c1.Close()
	defer c2.Close()
	addr := netip.MustParseAddrPort("127.0.0.1:9001")
	sub := broker.NewSubscriberSession("subSlow", c1, addr)
	b.Trie.AddSubscription(sub, "north/*", protocol.G1)

	// No sender is running, so these stay queued as for a frozen subscriber
	sub.Enqueue(protocol.Data{MsgID: 1})
	sub.Enqueue(protocol.Data{MsgID: 2})

	// Deliver 3rd message: MUST return immediately without blocking!
	done := make(chan struct{})
	go func() {
		b.Deliver(netip.MustParseAddrPort("127.0.0.1:7000"), protocol.Data{
			MsgID: 3,
			Topic: "north/temp",
		})
		close(done)
	}()

	select {
	case <-done:
		// success: Deliver did not block
	case <-time.After(100 * time.Millisecond):
		t.Fatalf("Deliver blocked on a slow subscriber!")
	}

	for _, expected := range []uint32{1, 2, 3} {
		if next := dequeueWithin(t, sub); next.MsgID != expected {
			t.Fatalf("expected MsgID %d, got %d", expected, next.MsgID)
		}
	}
}

// TestBroker_SubscriberSender verifies that the dedicated worker goroutine
// drains the subscriber's queue and transmits over transport.
func TestBroker_SubscriberSender(t *testing.T) {
	b := createTestBroker()

	c1, c2 := net.Pipe()
	defer c1.Close()
	defer c2.Close()
	addr := netip.MustParseAddrPort("127.0.0.1:9001")
	sub := broker.NewSubscriberSession("subSenderTest", c1, addr)

	b.Trie.AddSubscription(sub, "test/*", protocol.G1)

	// Start subscriber sender worker
	go b.SubscriberSender(sub)

	// Enqueue message
	msg := protocol.Data{QoS: protocol.G1, MsgID: 777, Topic: "test/metric"}
	sub.Enqueue(msg)

	// Wait briefly for worker to send to transport
	time.Sleep(30 * time.Millisecond)

	sent := b.Transport.(*fakeTransport).SentData()
	if len(sent) != 1 || sent[0].MsgID != 777 {
		t.Fatalf("expected 1 sent datagram with MsgID 777, got %+v", sent)
	}

	// Close session: worker should exit cleanly
	sub.Close()
}

// TestBroker_SubscriberSender_DiscardsQueueOnClose verifies that an evicted
// subscriber's queue is discarded instead of being sent.
func TestBroker_SubscriberSender_DiscardsQueueOnClose(t *testing.T) {
	b := createTestBroker()

	c1, c2 := net.Pipe()
	defer c2.Close()
	sub := broker.NewSubscriberSession("sub1", c1, netip.MustParseAddrPort("127.0.0.1:9001"))
	b.Trie.AddSubscription(sub, "north/*", protocol.G1)

	for i := 0; i < 20; i++ {
		sub.Enqueue(protocol.Data{QoS: protocol.G1, MsgID: uint32(i), Topic: "north/st1/temp"})
	}
	sub.Close()

	b.SubscriberSender(sub)

	if sent := b.Transport.(*fakeTransport).SentData(); len(sent) != 0 {
		t.Fatalf("expected nothing sent after Close, got %d datagrams", len(sent))
	}
}

// TestBroker_SubscriberSender_SkipsCancelledFilter verifies that publications
// queued before an UNSUBSCRIBE are not sent after it.
func TestBroker_SubscriberSender_SkipsCancelledFilter(t *testing.T) {
	b := createTestBroker()

	c1, c2 := net.Pipe()
	defer c1.Close()
	defer c2.Close()
	sub := broker.NewSubscriberSession("sub1", c1, netip.MustParseAddrPort("127.0.0.1:9001"))
	b.Trie.AddSubscription(sub, "north/*", protocol.G1)
	b.Trie.AddSubscription(sub, "south/*", protocol.G1)

	sub.Enqueue(protocol.Data{QoS: protocol.G1, MsgID: 1, Topic: "north/st1/temp"})
	sub.Enqueue(protocol.Data{QoS: protocol.G1, MsgID: 2, Topic: "south/st1/temp"})
	b.Trie.RemoveSubscription(sub, "north/*")

	go b.SubscriberSender(sub)
	time.Sleep(30 * time.Millisecond)
	sub.Close()

	sent := b.Transport.(*fakeTransport).SentData()
	if len(sent) != 1 || sent[0].MsgID != 2 {
		t.Fatalf("expected only MsgID 2 to be sent, got %+v", sent)
	}
}

// TestBroker_SubscriberSender_SkipsFilterCancelledDuringWindowWait proves an UNSUBSCRIBE that lands while the sender waits for the window still stops the send.
func TestBroker_SubscriberSender_SkipsFilterCancelledDuringWindowWait(t *testing.T) {
	testBroker := createTestBroker()
	fake := testBroker.Transport.(*fakeTransport)

	sessionEnd, peerEnd := net.Pipe()
	defer sessionEnd.Close()
	defer peerEnd.Close()
	subscriber := broker.NewSubscriberSession("sub1", sessionEnd, netip.MustParseAddrPort("127.0.0.1:9001"))
	defer subscriber.Close()
	testBroker.Trie.AddSubscription(subscriber, "north/*", protocol.G1)

	reached, release := fake.HoldNextWindowWait()
	subscriber.Enqueue(protocol.Data{QoS: protocol.G1, MsgID: 1, Topic: "north/st1/temp"})
	go testBroker.SubscriberSender(subscriber)

	select {
	case <-reached:
	case <-time.After(300 * time.Millisecond):
		close(release)
		t.Fatalf("sender did not wait for the window before checking the filter, sent %+v", fake.SentData())
	}

	testBroker.Trie.RemoveSubscription(subscriber, "north/*")
	close(release)
	time.Sleep(30 * time.Millisecond)

	if sent := fake.SentData(); len(sent) != 0 {
		t.Fatalf("expected nothing sent after UNSUBSCRIBE, got %+v", sent)
	}
}

// TestBroker_RunUntil proves the broker stops at the deadline without error and stops at once with the error if the read loop fails.
func TestBroker_RunUntil(t *testing.T) {
	readFailure := errors.New("read failed")

	t.Run("deadline", func(t *testing.T) {
		testBroker := createTestBroker()
		if err := testBroker.RunUntil(5*time.Millisecond, make(chan error)); err != nil {
			t.Fatalf("RunUntil = %v, want nil", err)
		}
		<-testBroker.Done
	})

	t.Run("read loop failure", func(t *testing.T) {
		testBroker := createTestBroker()
		serveFailure := make(chan error, 1)
		serveFailure <- readFailure

		finished := make(chan error, 1)
		go func() { finished <- testBroker.RunUntil(time.Hour, serveFailure) }()

		select {
		case err := <-finished:
			if !errors.Is(err, readFailure) {
				t.Fatalf("RunUntil = %v, want the read failure", err)
			}
		case <-time.After(time.Second):
			t.Fatal("RunUntil kept running after the read loop failed")
		}
		<-testBroker.Done
	})
}

// TestBroker_CheckEvictions verifies that unresponsive subscribers with pending
// unacknowledged packets are evicted, while responsive ones are kept.
func TestBroker_CheckEvictions(t *testing.T) {
	b := createTestBroker()
	b.Cfg.EvictAfter = 200 * time.Millisecond

	// subEvict: has unacked datagrams and expired ACK
	c1, c2 := net.Pipe()
	defer c1.Close()
	defer c2.Close()
	addr1 := netip.MustParseAddrPort("127.0.0.1:9001")
	subEvict := broker.NewSubscriberSession("subEvict", c1, addr1)

	// subKeepNoPending: has 0 unacked datagrams
	c3, c4 := net.Pipe()
	defer c3.Close()
	defer c4.Close()
	addr2 := netip.MustParseAddrPort("127.0.0.1:9002")
	subKeepNoPending := broker.NewSubscriberSession("subKeepNoPending", c3, addr2)

	// subKeepRecentAck: has unacked datagrams but received an ACK 10ms ago
	c5, c6 := net.Pipe()
	defer c5.Close()
	defer c6.Close()
	addr3 := netip.MustParseAddrPort("127.0.0.1:9003")
	subKeepRecentAck := broker.NewSubscriberSession("subKeepRecentAck", c5, addr3)

	b.Subscribers["subEvict"] = subEvict
	b.Subscribers["subKeepNoPending"] = subKeepNoPending
	b.Subscribers["subKeepRecentAck"] = subKeepRecentAck

	// Configure transport unacked states
	b.Transport.(*fakeTransport).SetUnacked(addr1, 3, time.Now().Add(-300*time.Millisecond)) // > 200ms -> EVICT
	b.Transport.(*fakeTransport).SetUnacked(addr2, 0, time.Time{})                           // 0 unacked -> KEEP
	b.Transport.(*fakeTransport).SetUnacked(addr3, 2, time.Now().Add(-10*time.Millisecond))  // recent ACK -> KEEP

	// Run eviction check
	b.CheckEvictions()

	// Check subEvict: TCP connection should be closed
	oneByte := make([]byte, 1)
	_, err := c2.Read(oneByte)
	if err == nil {
		t.Fatalf("expected subEvict connection to be closed by eviction")
	}

	// Check subKeepNoPending: should not be closed
	if !subKeepNoPending.Enqueue(protocol.Data{MsgID: 1}) {
		t.Fatalf("expected subKeepNoPending to remain active")
	}

	// Check subKeepRecentAck: should not be closed
	if !subKeepRecentAck.Enqueue(protocol.Data{MsgID: 2}) {
		t.Fatalf("expected subKeepRecentAck to remain active")
	}
}

// TestBroker_CloseShutdown verifies clean resource shutdown.
func TestBroker_CloseShutdown(t *testing.T) {
	b := createTestBroker()

	c1, c2 := net.Pipe()
	defer c2.Close()
	sub := broker.NewSubscriberSession("sub1", c1, netip.MustParseAddrPort("127.0.0.1:9001"))
	b.Subscribers["sub1"] = sub

	b.Close()

	// Done channel must be closed
	select {
	case <-b.Done:
		// success
	default:
		t.Fatalf("Done channel not closed on Close()")
	}

	// Subscriber session must be closed
	if sub.Enqueue(protocol.Data{}) {
		t.Fatalf("expected subscriber session to be closed")
	}
}
