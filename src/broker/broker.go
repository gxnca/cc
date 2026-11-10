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
	Send(peer netip.AddrPort, data protocol.Data) error
	SendBatch(peer netip.AddrPort, batch []protocol.Data) error
	Unacked(peer netip.AddrPort) (int, time.Time)
	Close() error
}

// Broker holds the sessions, the subscription trie and the sockets of the broker role.
type Broker struct {
	Cfg         common.Config
	Trie        *Trie
	Subscribers map[string]*SubscriberSession
	PubSessions map[string]*PublisherSession
	Mu          sync.RWMutex
	Transport   EventTransport
	TCPListener net.Listener
	Done        chan struct{}
}

// NewBroker returns a Broker with empty tables; Run sets its transport and listener.
func NewBroker(cfg common.Config) *Broker {
	return &Broker{
		Cfg:         cfg,
		Trie:        NewTrie(),
		Subscribers: make(map[string]*SubscriberSession),
		PubSessions: make(map[string]*PublisherSession),
		Done:        make(chan struct{}),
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
	broker.Transport = connection

	serveFailure := make(chan error, 1)
	go func() {
		if err := connection.Serve(broker.Deliver); err != nil {
			serveFailure <- err
		}
	}()

	tcpAddr := fmt.Sprintf("%s:%d", cfg.Bind, cfg.ControlPort)
	listener, err := net.Listen("tcp", tcpAddr)
	if err != nil {
		_ = broker.Transport.Close()
		return fmt.Errorf("broker %s listen tcp %s: %w", id, tcpAddr, err)
	}
	broker.TCPListener = listener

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
	case <-broker.Done:
		return
	default:
		close(broker.Done)
	}

	if broker.TCPListener != nil {
		_ = broker.TCPListener.Close()
	}

	broker.Mu.Lock()
	for _, subscriber := range broker.Subscribers {
		_ = subscriber.Close()
	}
	for _, publisher := range broker.PubSessions {
		if publisher.TCPConn != nil {
			_ = publisher.TCPConn.Close()
		}
	}
	broker.Mu.Unlock()

	if broker.Transport != nil {
		_ = broker.Transport.Close()
	}
}

// Deliver is the transport.Serve callback: it ignores DATA not sent by a publisher, queues one copy per matching subscriber, with its effective qos, and never blocks.
func (broker *Broker) Deliver(from netip.AddrPort, publication protocol.Data) {
	if !broker.isPublisher(from) {
		return
	}

	for subscriber, effectiveQoS := range broker.Trie.Match(publication.Topic, publication.QoS) {
		delivery := publication
		delivery.QoS = effectiveQoS
		subscriber.Enqueue(delivery)
	}
}

// isPublisher reports whether address belongs to a publisher session.
func (broker *Broker) isPublisher(address netip.AddrPort) bool {
	broker.Mu.RLock()
	defer broker.Mu.RUnlock()

	for _, publisher := range broker.PubSessions {
		if publisher.DataAddr == address {
			return true
		}
	}
	return false
}

// SubscriberSender sends one subscriber's queued publications until its session closes; the filter check comes after the window wait, so an UNSUBSCRIBE during the wait counts.
func (broker *Broker) SubscriberSender(subscriber *SubscriberSession) {
	for {
		publication, ok := subscriber.Dequeue()
		if !ok {
			return
		}

		if err := broker.Transport.WaitForWindow(subscriber.DataAddr); err != nil {
			return
		}

		batch := subscriber.DrainQueue(publication, 1350)

		var active []protocol.Data
		for _, item := range batch {
			if broker.Trie.IsSubscribed(subscriber, item.Topic) {
				active = append(active, item)
			}
		}
		if len(active) == 0 {
			continue
		}

		if err := broker.Transport.SendBatch(subscriber.DataAddr, active); err != nil {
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
		case <-broker.Done:
			return
		case <-ticker.C:
			broker.CheckEvictions()
		}
	}
}

// CheckEvictions closes the session of every subscriber silent for evict_after while datagrams wait for its ACK.
func (broker *Broker) CheckEvictions() {
	broker.Mu.RLock()
	subscribers := make([]*SubscriberSession, 0, len(broker.Subscribers))
	for _, subscriber := range broker.Subscribers {
		subscribers = append(subscribers, subscriber)
	}
	broker.Mu.RUnlock()

	now := time.Now()
	for _, subscriber := range subscribers {
		waiting, silentSince := broker.Transport.Unacked(subscriber.DataAddr)
		if waiting > 0 && now.Sub(silentSince) >= broker.Cfg.EvictAfter {
			_ = subscriber.Close()
		}
	}
}
