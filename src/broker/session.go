package broker

import (
	"net"
	"net/netip"
	"sync"
	"time"

	"cc/common"
	"cc/protocol"
)

// PublisherSession is a publisher's SubControl session; publishers get no publications, so it has no queue.
type PublisherSession struct {
	id       string
	tcpConn  net.Conn
	dataAddr netip.AddrPort // TCP remote IP + UDP port from HELLO
}

// NewPublisherSession returns the session of a publisher that sent HELLO.
func NewPublisherSession(id string, conn net.Conn, addr netip.AddrPort) *PublisherSession {
	return &PublisherSession{
		id:       id,
		tcpConn:  conn,
		dataAddr: addr,
	}
}

// SubscriberSession is a subscriber's SubControl session with its own outgoing queue, so a frozen subscriber delays only itself.
type SubscriberSession struct {
	id       string
	tcpConn  net.Conn
	dataAddr netip.AddrPort // TCP remote IP + UDP port from HELLO

	mu     sync.Mutex // guards closed, queue and nodes
	closed bool

	// queue has no size limit: dropping would lose a publication already ACKed to its publisher; eviction bounds it.
	queue    []protocol.Data
	queuedAt []time.Time // when each queued publication was enqueued

	queueChanged *sync.Cond    // wakes Dequeue and WaitForBundle on Enqueue and Close
	hold         time.Duration // see WaitForBundle; common.BundleHold outside tests

	// nodes maps each filter of this subscriber to its trie node, for removal without a walk.
	nodes map[string]*TrieNode
}

// NewSubscriberSession returns the session of a subscriber that sent HELLO, with an empty queue.
func NewSubscriberSession(id string, conn net.Conn, addr netip.AddrPort) *SubscriberSession {
	session := &SubscriberSession{
		id:       id,
		tcpConn:  conn,
		dataAddr: addr,
		nodes:    make(map[string]*TrieNode),
		hold:     common.BundleHold,
	}
	session.queueChanged = sync.NewCond(&session.mu)
	return session
}

// Enqueue queues a publication without waiting; it returns false if the session is closed.
func (s *SubscriberSession) Enqueue(d protocol.Data) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return false
	}

	s.queue = append(s.queue, d)
	s.queuedAt = append(s.queuedAt, time.Now())
	s.queueChanged.Signal()
	return true
}

// WaitForBundle blocks until a publication is queued; then, if linkBusy, until the oldest has waited hold, more than one BUNDLE is queued or the session closes. False once the session is closed.
func (s *SubscriberSession) WaitForBundle(linkBusy func() bool) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	for len(s.queue) == 0 && !s.closed {
		s.queueChanged.Wait()
	}
	if s.closed {
		return false
	}
	// An idle link sends at once; a busy one would get a lone publication now and a full BUNDLE an RTT later, so it waits briefly to fill this one
	if linkBusy() {
		common.WaitUntil(s.queueChanged, s.queuedAt[0].Add(s.hold), func() bool {
			return s.closed || 1+protocol.BundleFit(s.queue[0], s.queue[1:]) < len(s.queue)
		})
	}
	return !s.closed
}

// Dequeue blocks until a publication is queued and returns the oldest; it returns false once the session is closed.
func (s *SubscriberSession) Dequeue() (protocol.Data, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	for len(s.queue) == 0 && !s.closed {
		s.queueChanged.Wait()
	}
	if s.closed {
		return protocol.Data{}, false
	}

	next := s.queue[0]
	s.queue[0] = protocol.Data{} // lets the payload be freed while the queue lives on
	s.queue = s.queue[1:]
	s.queuedAt = s.queuedAt[1:]
	return next, true
}

// FillBundle returns first followed by the oldest queued publications that fit in one BUNDLE with it, removing them from the queue.
func (s *SubscriberSession) FillBundle(first protocol.Data) []protocol.Data {
	s.mu.Lock()
	defer s.mu.Unlock()

	fitting := protocol.BundleFit(first, s.queue)
	bundle := append([]protocol.Data{first}, s.queue[:fitting]...)
	clear(s.queue[:fitting]) // lets the payloads be freed while the queue lives on
	s.queue = s.queue[fitting:]
	s.queuedAt = s.queuedAt[fitting:]
	return bundle
}

// Close closes the TCP connection and discards the queue; later calls do nothing.
func (s *SubscriberSession) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return nil
	}
	s.closed = true

	var err error
	if s.tcpConn != nil {
		err = s.tcpConn.Close()
	}

	s.queue = nil
	s.queuedAt = nil
	s.queueChanged.Broadcast()
	return err
}

// AddNode records the trie node that holds filter.
func (s *SubscriberSession) AddNode(filter string, node *TrieNode) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.nodes[filter] = node
}

// PopNode removes and returns the trie node of filter, or nil if the subscriber does not have it.
func (s *SubscriberSession) PopNode(filter string) *TrieNode {
	s.mu.Lock()
	defer s.mu.Unlock()

	node, exists := s.nodes[filter]
	if exists {
		delete(s.nodes, filter)
		return node
	}
	return nil
}

// DrainNodes removes and returns every recorded trie node.
func (s *SubscriberSession) DrainNodes() map[string]*TrieNode {
	s.mu.Lock()
	defer s.mu.Unlock()

	nodes := s.nodes
	s.nodes = make(map[string]*TrieNode)
	return nodes
}

// Filters returns a copy of all active filters for this subscriber session.
func (s *SubscriberSession) Filters() []string {
	s.mu.Lock()
	defer s.mu.Unlock()

	res := make([]string, 0, len(s.nodes))
	for f := range s.nodes {
		res = append(res, f)
	}
	return res
}

// HasFilter reports whether this session holds filter.
func (s *SubscriberSession) HasFilter(filter string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, held := s.nodes[filter]
	return held
}
