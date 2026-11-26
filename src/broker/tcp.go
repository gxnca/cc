package broker

import (
	"net"
	"net/netip"
	"time"

	"cc/protocol"
	"cc/transport"
)

// AcceptTCP runs HandleClient on its own goroutine for each SubControl connection until the listener closes.
func (broker *Broker) AcceptTCP() {
	for {
		conn, err := broker.tcpListener.Accept()
		if err != nil {
			return
		}
		go broker.HandleClient(conn)
	}
}

// HandleClient expects HELLO as the first frame, accepts the client's UDP address and runs the session of its role.
func (broker *Broker) HandleClient(conn net.Conn) {
	defer conn.Close()

	tcpAddr, ok := conn.RemoteAddr().(*net.TCPAddr)
	if !ok {
		return
	}

	frame, err := protocol.ReadFrame(conn)
	if err != nil {
		return
	}

	hello, ok := frame.(protocol.Hello)
	if !ok {
		return
	}

	// Unmap so the address compares equal to the source addresses Serve reports.
	clientUDPAddr := netip.AddrPortFrom(tcpAddr.AddrPort().Addr().Unmap(), hello.UDPPort)

	switch hello.Role {
	case protocol.RolePublisher:
		broker.transport.AddPeer(clientUDPAddr)
		defer broker.transport.RemovePeer(clientUDPAddr)
		broker.HandlePublisher(conn, hello.ID, clientUDPAddr)
	case protocol.RoleSubscriber:
		broker.transport.AddPeer(clientUDPAddr)
		defer broker.transport.RemovePeer(clientUDPAddr)
		broker.HandleSubscriber(conn, hello.ID, clientUDPAddr)
	case protocol.RoleBroker:
		broker.HandleIncomingPeer(conn, hello.ID, clientUDPAddr)
	}
}

// writeHelloOK accepts the session; a client's comes after registration because the client may send DATA as soon as it reads this, and transport ACKs before Deliver (a neighbour's comes first, see HandleIncomingPeer).
func (broker *Broker) writeHelloOK(conn net.Conn) error {
	return protocol.WriteFrame(conn, protocol.HelloOK{DataPort: uint16(broker.cfg.DataPort)})
}

// HandlePublisher keeps a publisher registered until BYE or the connection closes; a new session with the same id closes this one.
func (broker *Broker) HandlePublisher(conn net.Conn, id string, addr netip.AddrPort) {
	publisher := NewPublisherSession(id, conn, addr)

	broker.mu.Lock()
	replaced := broker.publishers[id]
	broker.publishers[id] = publisher
	broker.mu.Unlock()

	if replaced != nil {
		_ = replaced.tcpConn.Close()
	}

	defer func() {
		broker.mu.Lock()
		if broker.publishers[id] == publisher {
			delete(broker.publishers, id)
		}
		broker.mu.Unlock()
	}()

	if err := broker.writeHelloOK(conn); err != nil {
		return
	}

	for {
		frame, err := protocol.ReadFrame(conn)
		if err != nil {
			return
		}
		if _, ok := frame.(protocol.Bye); ok {
			return
		}
	}
}

// HandleSubscriber starts the subscriber's sender and applies SUBSCRIBE and UNSUBSCRIBE in arrival order until BYE, close or eviction; a new session with the same id closes this one.
func (broker *Broker) HandleSubscriber(conn net.Conn, id string, addr netip.AddrPort) {
	subscriber := NewSubscriberSession(id, conn, addr)

	broker.mu.Lock()
	replaced := broker.subscribers[id]
	broker.subscribers[id] = subscriber
	broker.mu.Unlock()

	if replaced != nil {
		_ = replaced.Close()
	}

	defer func() {
		broker.mu.Lock()
		if broker.subscribers[id] == subscriber {
			delete(broker.subscribers, id)
		}
		broker.mu.Unlock()

		broker.RemoveSubscriptions(subscriber)
		subscriber.Close()
	}()

	go broker.SubscriberSender(subscriber)

	if err := broker.writeHelloOK(conn); err != nil {
		return
	}

	for {
		frame, err := protocol.ReadFrame(conn)
		if err != nil {
			return
		}

		switch message := frame.(type) {
		case protocol.Subscribe:
			broker.Subscribe(subscriber, message.Filter, message.QoS)
		case protocol.Unsubscribe:
			broker.Unsubscribe(subscriber, message.Filter)
		case protocol.Bye:
			return
		}
	}
}

// HandleIncomingPeer answers HELLO_OK before servePeerSession's tie-break: a rejected dialer needs our data address to see it already has a session with us and wait instead of redialing, and no DATA crosses a neighbour session before a SUBSCRIBE does, which each side sends and reads only after registering.
func (broker *Broker) HandleIncomingPeer(conn net.Conn, id string, addr netip.AddrPort) {
	if err := broker.writeHelloOK(conn); err != nil {
		return
	}
	broker.servePeerSession(conn, id, addr, false)
}

// servePeerSession manages an active inter-broker connection (incoming or outgoing).
func (broker *Broker) servePeerSession(conn net.Conn, id string, addr netip.AddrPort, isOutgoing bool) {
	peerKey := addr.String()

	// Our address as the neighbour sees it, taken from the connection like addr rather than from bind, so both sides compare the same two addresses
	localIP := conn.LocalAddr().(*net.TCPAddr).AddrPort().Addr().Unmap()
	localVsPeer := netip.AddrPortFrom(localIP, uint16(broker.cfg.DataPort)).Compare(addr)

	broker.mu.Lock()
	existing := broker.peers[peerKey]
	if existing != nil {
		// Dialed by opposite sides, the lower address's dial wins; by the same side, the newest wins, since a broker dials only while it has no session with that neighbour
		dialedByLoser := (isOutgoing && localVsPeer > 0) || (!isOutgoing && localVsPeer < 0)
		if existing.dialedByUs != isOutgoing && dialedByLoser {
			broker.mu.Unlock()
			return
		}
		_ = existing.Close()
	}

	peer := NewPeerSession(id, conn, addr)
	peer.dialedByUs = isOutgoing
	broker.peers[peerKey] = peer
	broker.transport.AddPeer(addr)
	broker.mu.Unlock()

	defer func() {
		broker.mu.Lock()
		if broker.peers[peerKey] == peer {
			delete(broker.peers, peerKey)
			broker.transport.RemovePeer(addr)
		}
		broker.mu.Unlock()
		close(peer.ended)

		broker.RemoveSubscriptions(peer.subSession)
		peer.Close()
	}()

	go broker.SubscriberSender(peer.subSession)

	broker.SyncPeer(peer)

	for {
		frame, err := protocol.ReadFrame(conn)
		if err != nil {
			return
		}

		switch message := frame.(type) {
		case protocol.Subscribe:
			broker.Subscribe(peer.subSession, message.Filter, message.QoS)
		case protocol.Unsubscribe:
			broker.Unsubscribe(peer.subSession, message.Filter)
		case protocol.Bye:
			return
		}
	}
}

// ConnectPeers dials each peer configured in broker.cfg.Peers.
func (broker *Broker) ConnectPeers() {
	for _, peerControl := range broker.cfg.Peers {
		go broker.connectPeer(peerControl)
	}
}

// peerRedialDelay is the pause before each new dial to a neighbour.
const peerRedialDelay = 200 * time.Millisecond

// connectPeer keeps a session with the neighbour at peerControl, redialing whenever the dial or handshake fails or no session with it is left, until the broker closes.
func (broker *Broker) connectPeer(peerControl string) {
	for {
		if peerDataAddr, err := broker.dialPeer(peerControl); err == nil && !broker.waitForNoPeerSession(peerDataAddr) {
			return
		}
		if !broker.waitUnlessClosed(peerRedialDelay) {
			return
		}
	}
}

// dialPeer dials the neighbour at peerControl and serves the session until it ends or loses the tie-break, returning the neighbour's data address.
func (broker *Broker) dialPeer(peerControl string) (netip.AddrPort, error) {
	conn, err := net.DialTimeout("tcp", peerControl, 5*time.Second)
	if err != nil {
		return netip.AddrPort{}, err
	}
	defer conn.Close()

	peerDataAddr, err := transport.Handshake(conn, protocol.RoleBroker, broker.id, uint16(broker.cfg.DataPort))
	if err != nil {
		return netip.AddrPort{}, err
	}
	broker.servePeerSession(conn, peerControl, peerDataAddr, true)
	return peerDataAddr, nil
}

// waitForNoPeerSession waits until the broker has no session with the neighbour at dataAddr, such as the one that won the tie-break, and reports false if the broker closed first.
func (broker *Broker) waitForNoPeerSession(dataAddr netip.AddrPort) bool {
	for {
		broker.mu.RLock()
		peer := broker.peers[dataAddr.String()]
		broker.mu.RUnlock()
		if peer == nil {
			return true
		}
		select {
		case <-broker.done:
			return false
		case <-peer.ended:
		}
	}
}

// waitUnlessClosed waits for delay and reports false if the broker closed first.
func (broker *Broker) waitUnlessClosed(delay time.Duration) bool {
	select {
	case <-broker.done:
		return false
	case <-time.After(delay):
		return true
	}
}
