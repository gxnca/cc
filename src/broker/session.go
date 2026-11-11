package broker

import (
	"net"
	"net/netip"
	"sync"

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
	queue []protocol.Data

	queueChanged *sync.Cond // wakes Dequeue on Enqueue and Close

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
	s.queueChanged.Signal()
	return true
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
	return next, true
}

// DrainQueue takes 'first' and appends any subsequent queued publications that fit within maxBytes.
func (s *SubscriberSession) DrainQueue(first protocol.Data, maxBytes int) []protocol.Data {
	s.mu.Lock()
	defer s.mu.Unlock()

	totalBytes := 7 + 8 + len(first.Topic) + len(first.Payload)
	batch := []protocol.Data{first}

	var count int
	for _, item := range s.queue {
		itemBytes := 8 + len(item.Topic) + len(item.Payload)
		if totalBytes+itemBytes > maxBytes {
			break
		}
		totalBytes += itemBytes
		count++
	}

	if count > 0 {
		batch = append(batch, s.queue[:count]...)
		for i := 0; i < count; i++ {
			s.queue[i] = protocol.Data{} // lets the payload be freed while the queue lives on
		}
		s.queue = s.queue[count:]
	}

	return batch
}

// DequeueBatch blocks until at least one publication is queued, then returns
// as many queued publications as fit within maxBytes (preserving order).
// It returns false once the session is closed.
func (s *SubscriberSession) DequeueBatch(maxBytes int) ([]protocol.Data, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	for len(s.queue) == 0 && !s.closed {
		s.queueChanged.Wait()
	}
	if s.closed {
		return nil, false
	}

	totalBytes := 7 // bundle header
	var count int
	for _, item := range s.queue {
		itemBytes := 8 + len(item.Topic) + len(item.Payload)
		if count > 0 && totalBytes+itemBytes > maxBytes {
			break
		}
		totalBytes += itemBytes
		count++
	}

	batch := make([]protocol.Data, count)
	copy(batch, s.queue[:count])
	for i := 0; i < count; i++ {
		s.queue[i] = protocol.Data{}
	}
	s.queue = s.queue[count:]
	return batch, true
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
