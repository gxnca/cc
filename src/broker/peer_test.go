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

// TestBroker_SubscriptionPropagation verifies reference counting and propagation of SUBSCRIBE / UNSUBSCRIBE to peers.
func TestBroker_SubscriptionPropagation(t *testing.T) {
	b := createTestBroker()

	cServer, cClient := net.Pipe()
	defer cServer.Close()
	defer cClient.Close()

	peerAddr := netip.MustParseAddrPort("127.0.0.1:8001")
	peer := NewPeerSession("peer1", cServer, peerAddr)
	b.peers["peer1"] = peer

	sub1Pipe, _ := net.Pipe()
	sub1 := NewSubscriberSession("sub1", sub1Pipe, netip.MustParseAddrPort("127.0.0.1:9001"))
	sub2Pipe, _ := net.Pipe()
	sub2 := NewSubscriberSession("sub2", sub2Pipe, netip.MustParseAddrPort("127.0.0.1:9002"))

	// sub1 subscribes to north/*
	go b.AddLocalSubscription(sub1, "north/*", protocol.G1)

	// Peer should receive SUBSCRIBE frame
	frame1, err := protocol.ReadFrame(cClient)
	if err != nil {
		t.Fatalf("failed to read frame from peer: %v", err)
	}
	subMsg, ok := frame1.(protocol.Subscribe)
	if !ok || subMsg.Filter != "north/*" {
		t.Fatalf("expected Subscribe for north/*, got: %+v", frame1)
	}

	// sub2 subscribes to same filter north/* -> should NOT trigger another SUBSCRIBE to peer
	b.AddLocalSubscription(sub2, "north/*", protocol.G2)

	// sub1 unsubscribes -> count goes to 1 -> should NOT trigger UNSUBSCRIBE to peer
	b.RemoveLocalSubscription(sub1, "north/*")

	// sub2 unsubscribes -> count goes to 0 -> should trigger UNSUBSCRIBE to peer
	go b.RemoveLocalSubscription(sub2, "north/*")

	frame2, err := protocol.ReadFrame(cClient)
	if err != nil {
		t.Fatalf("failed to read unsubscribe frame from peer: %v", err)
	}
	unsubMsg, ok := frame2.(protocol.Unsubscribe)
	if !ok || unsubMsg.Filter != "north/*" {
		t.Fatalf("expected Unsubscribe for north/*, got: %+v", frame2)
	}
}

// TestBroker_SyncSubscriptionsToPeer verifies that a newly connecting peer immediately receives active subscriptions.
func TestBroker_SyncSubscriptionsToPeer(t *testing.T) {
	b := createTestBroker()

	subPipe, _ := net.Pipe()
	sub := NewSubscriberSession("sub1", subPipe, netip.MustParseAddrPort("127.0.0.1:9001"))
	b.AddLocalSubscription(sub, "sensors/temp", protocol.G2)

	cServer, cClient := net.Pipe()
	defer cServer.Close()
	defer cClient.Close()

	peer := NewPeerSession("peer1", cServer, netip.MustParseAddrPort("127.0.0.1:8001"))
	go b.SyncSubscriptionsToPeer(peer)

	frame, err := protocol.ReadFrame(cClient)
	if err != nil {
		t.Fatalf("failed to read sync frame: %v", err)
	}
	syncSub, ok := frame.(protocol.Subscribe)
	if !ok || syncSub.Filter != "sensors/temp" {
		t.Fatalf("expected synced Subscribe for sensors/temp, got: %+v", frame)
	}
}
