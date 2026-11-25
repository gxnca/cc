package broker

import (
	"fmt"
	"net"
	"net/netip"
	"os"
	"sync"
	"time"

	"cc/common"
	"cc/protocol"
	"cc/transport"
)

// EventTransport is the part of transport.Conn the broker uses, so tests can fake it.
type EventTransport interface {
	AddPeer(peer netip.AddrPort)
	RemovePeer(peer netip.AddrPort)
	WaitForWindow(peer netip.AddrPort) error
	SendBatch(peer netip.AddrPort, batch []protocol.Data) error
	Unacked(peer netip.AddrPort) (int, time.Time)
	Close() error
}

// Broker holds the sessions, the subscription trie and the sockets of the broker role.
type Broker struct {
	id          string
	cfg         common.Config
	trie        *Trie
	subscribers map[string]*SubscriberSession
	publishers  map[string]*PublisherSession
	peers       map[string]*PeerSession
	subCounts   map[string]int
	mu          sync.RWMutex
	transport   EventTransport
	tcpListener net.Listener
	done        chan struct{}
}

// NewBroker returns a Broker with empty tables; Run sets its transport and listener.
func NewBroker(cfg common.Config) *Broker {
	return &Broker{
		cfg:         cfg,
		trie:        NewTrie(),
		subscribers: make(map[string]*SubscriberSession),
		publishers:  make(map[string]*PublisherSession),
		peers:       make(map[string]*PeerSession),
		subCounts:   make(map[string]int),
		done:        make(chan struct{}),
	}
}

// Run serves SubControl and EventCast until duration has passed since process start.
func Run(id, configPath string) error {
	start := time.Now()

	cfg, err := common.LoadConfig(configPath)
	if err != nil {
		return fmt.Errorf("broker %s load config: %w", id, err)
	}

	broker := NewBroker(cfg)
	broker.id = id

	udpAddr := fmt.Sprintf("%s:%d", cfg.Bind, cfg.DataPort)
	udpConn, err := net.ListenPacket("udp", udpAddr)
	if err != nil {
		return fmt.Errorf("broker %s listen udp %s: %w", id, udpAddr, err)
	}

	connection := transport.New(udpConn)
	broker.transport = connection

	serveFailure := make(chan error, 1)
	go func() {
		if err := connection.Serve(broker.Deliver); err != nil {
			serveFailure <- err
		}
	}()

	tcpAddr := fmt.Sprintf("%s:%d", cfg.Bind, cfg.ControlPort)
	listener, err := net.Listen("tcp", tcpAddr)
	if err != nil {
		_ = broker.transport.Close()
		return fmt.Errorf("broker %s listen tcp %s: %w", id, tcpAddr, err)
	}
	broker.tcpListener = listener

	go broker.AcceptTCP()
	go broker.EvictionLoop()
	go broker.ConnectPeers()

	fmt.Fprintf(os.Stderr, "broker %s started (control: %s, data: %s)\n", id, tcpAddr, udpAddr)

	return broker.RunUntil(cfg.Duration-time.Since(start), serveFailure)
}

// RunUntil waits for remaining to pass and closes the broker, or closes it early and returns the error if the event read loop fails.
func (broker *Broker) RunUntil(remaining time.Duration, serveFailure <-chan error) error {
	defer broker.Close()

	select {
	case <-time.After(remaining):
		return nil
	case err := <-serveFailure:
		return fmt.Errorf("event read loop: %w", err)
	}
}

// Close ends every session and closes the sockets; later calls do nothing.
func (broker *Broker) Close() {
	select {
	case <-broker.done:
		return
	default:
		close(broker.done)
	}

	if broker.tcpListener != nil {
		_ = broker.tcpListener.Close()
	}

	broker.mu.Lock()
	for _, subscriber := range broker.subscribers {
		_ = subscriber.Close()
	}
	for _, publisher := range broker.publishers {
		if publisher.tcpConn != nil {
			_ = publisher.tcpConn.Close()
		}
	}
	for _, peer := range broker.peers {
		_ = peer.Close()
	}
	broker.mu.Unlock()

	if broker.transport != nil {
		_ = broker.transport.Close()
	}
}

// Deliver is the transport.Serve callback: it ignores DATA not sent by a publisher or peer,
// queues one copy per matching subscriber/peer (with split-horizon), and never blocks.
func (broker *Broker) Deliver(from netip.AddrPort, publication protocol.Data) {
	if !broker.isAllowedSource(from) {
		return
	}

	for subscriber, effectiveQoS := range broker.trie.Match(publication.Topic, publication.QoS) {
		// Split-Horizon: do not return a publication to the peer that sent it
		if subscriber.dataAddr == from {
			continue
		}
		delivery := publication
		delivery.QoS = effectiveQoS
		subscriber.Enqueue(delivery)
	}
}

// isAllowedSource reports whether address belongs to a publisher or peer session.
func (broker *Broker) isAllowedSource(address netip.AddrPort) bool {
	broker.mu.RLock()
	defer broker.mu.RUnlock()

	for _, publisher := range broker.publishers {
		if publisher.dataAddr == address {
			return true
		}
	}
	for _, peer := range broker.peers {
		if peer.dataAddr == address {
			return true
		}
	}
	return false
}

// SubscriberSender sends one subscriber's queued publications until its session closes; the filter check comes after the window wait, so an UNSUBSCRIBE during the wait counts.
func (broker *Broker) SubscriberSender(subscriber *SubscriberSession) {
	linkBusy := func() bool {
		inFlight, _ := broker.transport.Unacked(subscriber.dataAddr)
		return inFlight > 0
	}
	for {
		if !subscriber.WaitForBundle(linkBusy) {
			return
		}
		publication, ok := subscriber.Dequeue()
		if !ok {
			return
		}

		if err := broker.transport.WaitForWindow(subscriber.dataAddr); err != nil {
			return
		}

		var stillSubscribed []protocol.Data
		for _, queued := range subscriber.FillBundle(publication) {
			if broker.trie.IsSubscribed(subscriber, queued.Topic) {
				stillSubscribed = append(stillSubscribed, queued)
			}
		}
		if len(stillSubscribed) == 0 {
			continue
		}

		if err := broker.transport.SendBatch(subscriber.dataAddr, stillSubscribed); err != nil {
			return
		}
	}
}

// EvictionLoop runs CheckEvictions every 100 ms until Close.
func (broker *Broker) EvictionLoop() {
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-broker.done:
			return
		case <-ticker.C:
			broker.CheckEvictions()
		}
	}
}

// CheckEvictions closes the session of every subscriber or peer silent for evict_after while datagrams wait for its ACK.
func (broker *Broker) CheckEvictions() {
	broker.mu.RLock()
	subscribers := make([]*SubscriberSession, 0, len(broker.subscribers))
	for _, subscriber := range broker.subscribers {
		subscribers = append(subscribers, subscriber)
	}
	peers := make([]*PeerSession, 0, len(broker.peers))
	for _, peer := range broker.peers {
		peers = append(peers, peer)
	}
	broker.mu.RUnlock()

	now := time.Now()
	for _, subscriber := range subscribers {
		waiting, silentSince := broker.transport.Unacked(subscriber.dataAddr)
		if waiting > 0 && now.Sub(silentSince) >= broker.cfg.EvictAfter {
			_ = subscriber.Close()
		}
	}
	for _, peer := range peers {
		waiting, silentSince := broker.transport.Unacked(peer.dataAddr)
		if waiting > 0 && now.Sub(silentSince) >= broker.cfg.EvictAfter {
			_ = peer.Close()
		}
	}
}

// announcedQoS is the qos of every SUBSCRIBE sent to a neighbour, so the link keeps each publication's own qos and only the subscriber's broker caps it.
const announcedQoS = protocol.G2

// BroadcastToPeers sends a SubControl message (e.g. SUBSCRIBE, UNSUBSCRIBE) to all connected peers except exceptAddr.
func (broker *Broker) BroadcastToPeers(msg protocol.Control, exceptAddr netip.AddrPort) {
	broker.mu.RLock()
	peers := make([]*PeerSession, 0, len(broker.peers))
	for _, peer := range broker.peers {
		if peer.dataAddr != exceptAddr {
			peers = append(peers, peer)
		}
	}
	broker.mu.RUnlock()

	for _, peer := range peers {
		_ = peer.SendControl(msg)
	}
}

// SyncSubscriptionsToPeer sends all currently active subscriptions (local and from other peers) to a newly connected peer.
func (broker *Broker) SyncSubscriptionsToPeer(peer *PeerSession) {
	broker.mu.RLock()
	active := make(map[string]struct{})

	// 1. Local subscriptions (from subCounts and local subscribers)
	for filter, count := range broker.subCounts {
		if count > 0 {
			active[filter] = struct{}{}
		}
	}
	for _, subscriber := range broker.subscribers {
		for _, filter := range subscriber.Filters() {
			active[filter] = struct{}{}
		}
	}

	// 2. Other peers (Split-Horizon: exclude subscriptions learned from this peer itself!)
	for _, otherPeer := range broker.peers {
		if otherPeer.dataAddr != peer.dataAddr {
			for _, filter := range otherPeer.subSession.Filters() {
				active[filter] = struct{}{}
			}
		}
	}
	broker.mu.RUnlock()

	for filter := range active {
		_ = peer.SendControl(protocol.Subscribe{Filter: filter, QoS: announcedQoS})
	}
}

// AddLocalSubscription adds a subscription from a local subscriber and propagates to peers on the first subscriber.
func (broker *Broker) AddLocalSubscription(subscriber *SubscriberSession, filter string, qos protocol.QoS) {
	broker.trie.AddSubscription(subscriber, filter, qos)

	broker.mu.Lock()
	broker.subCounts[filter]++
	isFirst := broker.subCounts[filter] == 1
	broker.mu.Unlock()

	if isFirst {
		broker.BroadcastToPeers(protocol.Subscribe{Filter: filter, QoS: announcedQoS}, netip.AddrPort{})
	}
}

// decrementFilter decreases the active subscriber count for filter and broadcasts UNSUBSCRIBE when it reaches 0.
func (broker *Broker) decrementFilter(filter string) {
	broker.mu.Lock()
	if broker.subCounts[filter] > 0 {
		broker.subCounts[filter]--
	}
	isLast := broker.subCounts[filter] == 0
	broker.mu.Unlock()

	if isLast {
		broker.BroadcastToPeers(protocol.Unsubscribe{Filter: filter}, netip.AddrPort{})
	}
}

// RemoveLocalSubscription removes a subscription from a local subscriber and propagates UNSUBSCRIBE when the last subscriber leaves.
func (broker *Broker) RemoveLocalSubscription(subscriber *SubscriberSession, filter string) {
	broker.trie.RemoveSubscription(subscriber, filter)
	broker.decrementFilter(filter)
}

// RemoveLocalSubscriber removes all filters of a local subscriber on session end and notifies peers if filters became empty.
func (broker *Broker) RemoveLocalSubscriber(subscriber *SubscriberSession) {
	nodes := subscriber.DrainNodes()
	if len(nodes) == 0 {
		return
	}

	broker.trie.mu.Lock()
	for _, node := range nodes {
		delete(node.subs, subscriber)
	}
	broker.trie.mu.Unlock()

	for filter := range nodes {
		broker.decrementFilter(filter)
	}
}

