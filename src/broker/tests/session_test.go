package tests

import (
	"net"
	"net/netip"
	"testing"
	"time"

	"cc/broker"
	"cc/protocol"
)

// dequeueWithin fails the test if no publication is queued shortly.
func dequeueWithin(t *testing.T, sub *broker.SubscriberSession) protocol.Data {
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
	sub := broker.NewSubscriberSession("sub1", c1, addr)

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

	sub := broker.NewSubscriberSession("sub1", c1, netip.MustParseAddrPort("127.0.0.1:9001"))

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
	sub := broker.NewSubscriberSession("sub1", c1, addr)

	// Multiple closes must not panic or error
	for i := 0; i < 3; i++ {
		if err := sub.Close(); err != nil {
			t.Fatalf("unexpected error on Close call %d: %v", i, err)
		}
	}
}

// TestSubscriberSession_DrainQueue verifies that DrainQueue gathers only items that fit within maxBytes.
func TestSubscriberSession_DrainQueue(t *testing.T) {
	c1, c2 := net.Pipe()
	defer c1.Close()
	defer c2.Close()

	sub := broker.NewSubscriberSession("subDrain", c1, netip.MustParseAddrPort("127.0.0.1:9001"))

	// Create 5 items with known byte sizes:
	// item size = 8 + len(Topic) + len(Payload)
	// topic "t" (1 byte), payload "12345" (5 bytes) => 8 + 1 + 5 = 14 bytes per item.
	// bundleHeaderLength = 7.
	// So first item alone in bundle: 7 + 14 = 21 bytes.
	// 2 items: 7 + 14 + 14 = 35 bytes.
	// 3 items: 7 + 14*3 = 49 bytes.
	for i := uint32(0); i < 5; i++ {
		sub.Enqueue(protocol.Data{MsgID: i, Topic: "t", Payload: []byte("12345")})
	}

	first, ok := sub.Dequeue()
	if !ok || first.MsgID != 0 {
		t.Fatalf("unexpected first dequeue: ok=%v, msgID=%d", ok, first.MsgID)
	}

	// DrainQueue with maxBytes = 40 bytes: fits first (21) + 1 item (35 bytes).
	// Item 2 would need 49 > 40 bytes, so it should not be included.
	batch1 := sub.DrainQueue(first, 40)
	if len(batch1) != 2 {
		t.Fatalf("batch1 len = %d, want 2", len(batch1))
	}
	if batch1[0].MsgID != 0 || batch1[1].MsgID != 1 {
		t.Fatalf("batch1 items: %v, want MsgID 0 and 1", batch1)
	}

	// Next Dequeue gets item 2
	second, ok := sub.Dequeue()
	if !ok || second.MsgID != 2 {
		t.Fatalf("unexpected second dequeue: ok=%v, msgID=%d", ok, second.MsgID)
	}

	// Drain remaining with large maxBytes
	batch2 := sub.DrainQueue(second, 1000)
	if len(batch2) != 3 {
		t.Fatalf("batch2 len = %d, want 3", len(batch2))
	}
	if batch2[0].MsgID != 2 || batch2[1].MsgID != 3 || batch2[2].MsgID != 4 {
		t.Fatalf("batch2 items: %v, want MsgID 2, 3, 4", batch2)
	}
}

// TestSubscriberSession_DequeueBatch verifies DequeueBatch blocks on empty and bounds batch size.
func TestSubscriberSession_DequeueBatch(t *testing.T) {
	c1, c2 := net.Pipe()
	defer c1.Close()
	defer c2.Close()

	sub := broker.NewSubscriberSession("subBatch", c1, netip.MustParseAddrPort("127.0.0.1:9001"))

	for i := uint32(0); i < 6; i++ {
		sub.Enqueue(protocol.Data{MsgID: i, Topic: "t", Payload: []byte("12345")})
	}

	// Each item is 14 bytes. Header is 7 bytes.
	// maxBytes = 36 fits 2 items (7 + 14 + 14 = 35 <= 36).
	batch, ok := sub.DequeueBatch(36)
	if !ok || len(batch) != 2 {
		t.Fatalf("DequeueBatch ok=%v, len=%d (want 2)", ok, len(batch))
	}
	if batch[0].MsgID != 0 || batch[1].MsgID != 1 {
		t.Fatalf("unexpected batch items: %+v", batch)
	}

	// Drain remaining 4 items with maxBytes = 1000
	remaining, ok := sub.DequeueBatch(1000)
	if !ok || len(remaining) != 4 {
		t.Fatalf("DequeueBatch remaining ok=%v, len=%d (want 4)", ok, len(remaining))
	}

	// DequeueBatch on empty queue: Close wakes it up and returns false
	stopped := make(chan struct{})
	go func() {
		_, ok := sub.DequeueBatch(1000)
		if !ok {
			close(stopped)
		}
	}()

	time.Sleep(10 * time.Millisecond)
	sub.Close()

	select {
	case <-stopped:
	case <-time.After(100 * time.Millisecond):
		t.Fatal("DequeueBatch did not wake on Close")
	}
}
