package broker

import (
	"net"
	"net/netip"
	"slices"
	"testing"
	"time"

	"cc/protocol"
)

// dequeueWithin fails the test if no publication is queued shortly.
func dequeueWithin(t *testing.T, sub *SubscriberSession) protocol.Data {
	t.Helper()

	dequeued := make(chan protocol.Data, 1)
	go func() {
		if publication, ok := sub.Dequeue(); ok {
			dequeued <- publication
		}
	}()

	select {
	case publication := <-dequeued:
		return publication
	case <-time.After(100 * time.Millisecond):
		t.Fatalf("timed out waiting for queued message")
		return protocol.Data{}
	}
}

// TestSubscriberSession_EnqueueKeepsEveryPublication verifies that a burst is
// never dropped and comes back in publication order.
func TestSubscriberSession_EnqueueKeepsEveryPublication(t *testing.T) {
	c1, c2 := net.Pipe()
	defer c1.Close()
	defer c2.Close()

	addr := netip.MustParseAddrPort("127.0.0.1:9001")
	sub := NewSubscriberSession("sub1", c1, addr)

	const burstSize = 1000
	for i := 0; i < burstSize; i++ {
		if !sub.Enqueue(protocol.Data{MsgID: uint32(i)}) {
			t.Fatalf("expected enqueue %d to succeed", i)
		}
	}

	for i := 0; i < burstSize; i++ {
		if received := dequeueWithin(t, sub); received.MsgID != uint32(i) {
			t.Fatalf("expected MsgID %d, got %d", i, received.MsgID)
		}
	}
}

// TestSubscriberSession_CloseWakesDequeue verifies that a sender waiting on an
// empty queue stops when the session closes.
func TestSubscriberSession_CloseWakesDequeue(t *testing.T) {
	c1, c2 := net.Pipe()
	defer c2.Close()

	sub := NewSubscriberSession("sub1", c1, netip.MustParseAddrPort("127.0.0.1:9001"))

	stopped := make(chan struct{})
	go func() {
		sub.Dequeue()
		close(stopped)
	}()

	time.Sleep(10 * time.Millisecond)
	sub.Close()

	select {
	case <-stopped:
	case <-time.After(100 * time.Millisecond):
		t.Fatalf("Dequeue did not return after Close")
	}
}

// TestSubscriberSession_CloseIdempotence verifies multiple Close calls are safe.
func TestSubscriberSession_CloseIdempotence(t *testing.T) {
	c1, c2 := net.Pipe()
	defer c1.Close()
	defer c2.Close()

	addr := netip.MustParseAddrPort("127.0.0.1:9001")
	sub := NewSubscriberSession("sub1", c1, addr)

	// Multiple closes must not panic or error
	for i := 0; i < 3; i++ {
		if err := sub.Close(); err != nil {
			t.Fatalf("unexpected error on Close call %d: %v", i, err)
		}
	}
}

// TestSubscriberSession_FillBundleStopsAtMaxBundleLength fills a BUNDLE from the queue in order and leaves what does not fit queued.
func TestSubscriberSession_FillBundleStopsAtMaxBundleLength(t *testing.T) {
	sessionEnd, peerEnd := net.Pipe()
	defer sessionEnd.Close()
	defer peerEnd.Close()
	subscriber := NewSubscriberSession("sub1", sessionEnd, netip.MustParseAddrPort("127.0.0.1:9001"))

	// 8 + 2 (topic table) + 2*608 = 1226 bytes fit in MaxBundleLength, a third 608-byte record does not
	payload := make([]byte, 600)
	for msgID := uint32(1); msgID <= 4; msgID++ {
		subscriber.Enqueue(protocol.Data{QoS: protocol.G1, MsgID: msgID, Topic: "t", Payload: payload})
	}

	msgIDs := func(publications []protocol.Data) []uint32 {
		var ids []uint32
		for _, publication := range publications {
			ids = append(ids, publication.MsgID)
		}
		return ids
	}

	first, _ := subscriber.Dequeue()
	if got := msgIDs(subscriber.FillBundle(first)); !slices.Equal(got, []uint32{1, 2}) {
		t.Fatalf("first bundle has msg_ids %v, want [1 2]", got)
	}
	next, _ := subscriber.Dequeue()
	if got := msgIDs(subscriber.FillBundle(next)); !slices.Equal(got, []uint32{3, 4}) {
		t.Fatalf("second bundle has msg_ids %v, want [3 4]", got)
	}
}
