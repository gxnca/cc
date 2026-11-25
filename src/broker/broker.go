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
	cfg         common.Config
	trie        *Trie
	subscribers map[string]*SubscriberSession
	publishers  map[string]*PublisherSession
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

	udpAddr := fmt.Sprintf("%s:%d", cfg.Bind, cfg.DataPort)
	udpConn, err := net.ListenPacket("udp", udpAddr)
	if err != nil {
		return fmt.Errorf("broker %s listen udp %s: %w", id, udpAddr, err)
	}

	connection := transport.New(udpConn, transport.Config{
		MaxRetries: transport.UnlimitedRetries,
	})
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
	broker.mu.Unlock()

	if broker.transport != nil {
		_ = broker.transport.Close()
	}
}

// Deliver is the transport.Serve callback: it ignores DATA not sent by a publisher, queues one copy per matching subscriber, with its effective qos, and never blocks.
func (broker *Broker) Deliver(from netip.AddrPort, publication protocol.Data) {
	if !broker.isPublisher(from) {
		return
	}

	for subscriber, effectiveQoS := range broker.trie.Match(publication.Topic, publication.QoS) {
		delivery := publication
		delivery.QoS = effectiveQoS
		subscriber.Enqueue(delivery)
	}
}

// isPublisher reports whether address belongs to a publisher session.
func (broker *Broker) isPublisher(address netip.AddrPort) bool {
	broker.mu.RLock()
	defer broker.mu.RUnlock()

	for _, publisher := range broker.publishers {
		if publisher.dataAddr == address {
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

// CheckEvictions closes the session of every subscriber silent for evict_after while datagrams wait for its ACK.
func (broker *Broker) CheckEvictions() {
	broker.mu.RLock()
	subscribers := make([]*SubscriberSession, 0, len(broker.subscribers))
	for _, subscriber := range broker.subscribers {
		subscribers = append(subscribers, subscriber)
	}
	broker.mu.RUnlock()

	now := time.Now()
	for _, subscriber := range subscribers {
		waiting, silentSince := broker.transport.Unacked(subscriber.dataAddr)
		if waiting > 0 && now.Sub(silentSince) >= broker.cfg.EvictAfter {
			_ = subscriber.Close()
		}
	}
}
