package broker

import (
	"net"
	"net/netip"
	"sync"

	"cc/protocol"
)

// PeerSession represents an inter-broker SubControl and EventCast session with a neighbor broker.
type PeerSession struct {
	id         string
	tcpConn    net.Conn
	dataAddr   netip.AddrPort
	subSession *SubscriberSession // manages the outbound UDP data queue and presence in Trie
	announced  map[string]bool    // filters sent to this neighbour in a SUBSCRIBE and not withdrawn since; guarded by Broker.announceMu
	dialedByUs bool               // this broker dialed the session, rather than the neighbour
	ended      chan struct{}      // closed once the session has left Broker.peers

	writeMu sync.Mutex // serializes writes on tcpConn
}

// NewPeerSession instantiates a peer session, wrapping a SubscriberSession for its data plane.
func NewPeerSession(id string, conn net.Conn, dataAddr netip.AddrPort) *PeerSession {
	return &PeerSession{
		id:         id,
		tcpConn:    conn,
		dataAddr:   dataAddr,
		subSession: NewSubscriberSession(id, conn, dataAddr),
		announced:  make(map[string]bool),
		ended:      make(chan struct{}),
	}
}

// SendControl sends a SubControl message (SUBSCRIBE, UNSUBSCRIBE, BYE) to the neighbor broker.
func (p *PeerSession) SendControl(msg protocol.Control) error {
	p.writeMu.Lock()
	defer p.writeMu.Unlock()
	return protocol.WriteFrame(p.tcpConn, msg)
}

// Close closes the underlying TCP connection and releases the outbound UDP queue.
func (p *PeerSession) Close() error {
	return p.subSession.Close()
}
