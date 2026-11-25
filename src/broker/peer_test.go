package broker

import (
	"net"
	"net/netip"
	"testing"
	"time"

	"cc/protocol"
)

// TestBroker_PeerDeliverAndSplitHorizon verifies that messages from a peer are delivered
// to matching local subscribers and other peers, but NEVER echoed back to the sender peer.
func TestBroker_PeerDeliverAndSplitHorizon(t *testing.T) {
	b := createTestBroker()

	// Peer 1 (Sender peer)
	c1Server, c1Client := net.Pipe()
	defer c1Server.Close()
	defer c1Client.Close()
	addrPeer1 := netip.MustParseAddrPort("127.0.0.1:8001")
	peer1 := NewPeerSession("peer1", c1Server, addrPeer1)
	b.peers["peer1"] = peer1
	b.trie.AddSubscription(peer1.subSession, "north/*", protocol.G2)

	// Peer 2 (Neighbor peer)
	c2Server, c2Client := net.Pipe()
	defer c2Server.Close()
	defer c2Client.Close()
	addrPeer2 := netip.MustParseAddrPort("127.0.0.1:8002")
	peer2 := NewPeerSession("peer2", c2Server, addrPeer2)
	b.peers["peer2"] = peer2
	b.trie.AddSubscription(peer2.subSession, "north/*", protocol.G2)

	// Local subscriber
	c3Server, c3Client := net.Pipe()
	defer c3Server.Close()
	defer c3Client.Close()
	addrSub := netip.MustParseAddrPort("127.0.0.1:9001")
	sub := NewSubscriberSession("sub1", c3Server, addrSub)
	b.subscribers["sub1"] = sub
	b.trie.AddSubscription(sub, "north/*", protocol.G2)

	// Data arrives from Peer 1
	pubData := protocol.Data{
		QoS:     protocol.G2,
		MsgID:   555,
		Topic:   "north/temp",
		Payload: []byte("val=1"),
	}
	b.Deliver(addrPeer1, pubData)

	// Local subscriber must receive it
	dSub := dequeueWithin(t, sub)
	if dSub.MsgID != 555 {
		t.Fatalf("sub1 did not receive publication, got: %+v", dSub)
	}

	// Peer 2 must receive it
	dPeer2 := dequeueWithin(t, peer2.subSession)
	if dPeer2.MsgID != 555 {
		t.Fatalf("peer2 did not receive forwarded publication, got: %+v", dPeer2)
	}

	// Peer 1 must NOT receive it (Split-Horizon!)
	select {
	case <-time.After(50 * time.Millisecond):
		// Success: Peer 1 queue remained empty
	default:
		if len(peer1.subSession.queue) > 0 {
			t.Fatalf("Split-Horizon violated: Peer 1 received its own message!")
		}
	}
}

// TestBroker_SubscriptionPropagation verifies that a neighbour gets SUBSCRIBE when the first local subscriber takes a filter and UNSUBSCRIBE when the last one drops it.
func TestBroker_SubscriptionPropagation(t *testing.T) {
	broker := createTestBroker()

	peerServer, peerClient := net.Pipe()
	defer peerServer.Close()
	defer peerClient.Close()
	peer := NewPeerSession("peer1", peerServer, netip.MustParseAddrPort("127.0.0.1:8001"))
	broker.peers["peer1"] = peer

	subscriber1Pipe, _ := net.Pipe()
	subscriber1 := NewSubscriberSession("sub1", subscriber1Pipe, netip.MustParseAddrPort("127.0.0.1:9001"))
	broker.subscribers["sub1"] = subscriber1
	subscriber2Pipe, _ := net.Pipe()
	subscriber2 := NewSubscriberSession("sub2", subscriber2Pipe, netip.MustParseAddrPort("127.0.0.1:9002"))
	broker.subscribers["sub2"] = subscriber2

	go broker.Subscribe(subscriber1, "north/*", protocol.G1)
	frame, err := protocol.ReadFrame(peerClient)
	if err != nil {
		t.Fatalf("failed to read frame from peer: %v", err)
	}
	if subscribe, ok := frame.(protocol.Subscribe); !ok || subscribe.Filter != "north/*" {
		t.Fatalf("expected Subscribe for north/*, got: %+v", frame)
	}

	broker.Subscribe(subscriber2, "north/*", protocol.G2)
	broker.Unsubscribe(subscriber1, "north/*")

	go broker.Unsubscribe(subscriber2, "north/*")
	frame, err = protocol.ReadFrame(peerClient)
	if err != nil {
		t.Fatalf("failed to read unsubscribe frame from peer: %v", err)
	}
	if unsubscribe, ok := frame.(protocol.Unsubscribe); !ok || unsubscribe.Filter != "north/*" {
		t.Fatalf("expected Unsubscribe for north/*, got: %+v", frame)
	}
}

// TestBroker_SyncPeer verifies that a newly connected neighbour immediately receives the active subscriptions.
func TestBroker_SyncPeer(t *testing.T) {
	broker := createTestBroker()

	subscriberPipe, _ := net.Pipe()
	subscriber := NewSubscriberSession("sub1", subscriberPipe, netip.MustParseAddrPort("127.0.0.1:9001"))
	broker.subscribers["sub1"] = subscriber
	broker.Subscribe(subscriber, "sensors/temp", protocol.G2)

	peerServer, peerClient := net.Pipe()
	defer peerServer.Close()
	defer peerClient.Close()
	peer := NewPeerSession("peer1", peerServer, netip.MustParseAddrPort("127.0.0.1:8001"))
	broker.peers["peer1"] = peer
	go broker.SyncPeer(peer)

	frame, err := protocol.ReadFrame(peerClient)
	if err != nil {
		t.Fatalf("failed to read sync frame: %v", err)
	}
	if subscribe, ok := frame.(protocol.Subscribe); !ok || subscribe.Filter != "sensors/temp" {
		t.Fatalf("expected synced Subscribe for sensors/temp, got: %+v", frame)
	}
}
