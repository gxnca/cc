package broker

import (
	"net"
	"net/netip"
	"time"

	"cc/protocol"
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

// writeHelloOK accepts the session; it comes after registration because the client may send DATA as soon as it reads this, and transport ACKs before Deliver.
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

		broker.RemoveLocalSubscriber(subscriber)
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
			broker.AddLocalSubscription(subscriber, message.Filter, message.QoS)
		case protocol.Unsubscribe:
			broker.RemoveLocalSubscription(subscriber, message.Filter)
		case protocol.Bye:
			return
		}
	}
}

// HandleIncomingPeer serves a peer session initiated by a neighbor broker connecting to us.
func (broker *Broker) HandleIncomingPeer(conn net.Conn, id string, addr netip.AddrPort) {
	if err := broker.writeHelloOK(conn); err != nil {
		return
	}
	broker.servePeerSession(conn, id, addr, false)
}

// servePeerSession manages an active inter-broker connection (incoming or outgoing).
func (broker *Broker) servePeerSession(conn net.Conn, id string, addr netip.AddrPort, isOutgoing bool) {
	peerKey := addr.String()

	var localAddr netip.AddrPort
	if bindIP, err := netip.ParseAddr(broker.cfg.Bind); err == nil {
		localAddr = netip.AddrPortFrom(bindIP.Unmap(), uint16(broker.cfg.DataPort))
	} else {
		localAddr = netip.AddrPortFrom(netip.IPv4Unspecified(), uint16(broker.cfg.DataPort))
	}
	localVsPeer := localAddr.Compare(addr)

	broker.mu.Lock()
	existing := broker.peers[peerKey]
	if existing != nil {
		// Tie-breaking for simultaneous connect: connection initiated by lower AddrPort wins.
		// If outgoing and local > peer, we shouldn't have initiated; reject this outgoing connection.
		// If incoming and peer > local, the peer shouldn't have initiated; reject this incoming connection.
		if (isOutgoing && localVsPeer > 0) || (!isOutgoing && localVsPeer < 0) {
			broker.mu.Unlock()
			return
		}
		_ = existing.Close()
	}

	peer := NewPeerSession(id, conn, addr)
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

		broker.trie.RemoveSubscriber(peer.subSession)
		peer.Close()
	}()

	go broker.SubscriberSender(peer.subSession)

	broker.SyncSubscriptionsToPeer(peer)

	for {
		frame, err := protocol.ReadFrame(conn)
		if err != nil {
			return
		}

		switch message := frame.(type) {
		case protocol.Subscribe:
			broker.trie.AddSubscription(peer.subSession, message.Filter, message.QoS)
			broker.BroadcastToPeers(protocol.Subscribe{Filter: message.Filter, QoS: announcedQoS}, addr)
		case protocol.Unsubscribe:
			broker.trie.RemoveSubscription(peer.subSession, message.Filter)
			broker.BroadcastToPeers(message, addr)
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

func (broker *Broker) connectPeer(peerControl string) {
	for {
		select {
		case <-broker.done:
			return
		default:
		}

		conn, err := net.DialTimeout("tcp", peerControl, 5*time.Second)
		if err != nil {
			select {
			case <-broker.done:
				return
			case <-time.After(200 * time.Millisecond):
				continue
			}
		}

		hello := protocol.Hello{
			Role:    protocol.RoleBroker,
			UDPPort: uint16(broker.cfg.DataPort),
			ID:      broker.id,
		}
		if err := protocol.WriteFrame(conn, hello); err != nil {
			conn.Close()
			time.Sleep(200 * time.Millisecond)
			continue
		}

		frame, err := protocol.ReadFrame(conn)
		if err != nil {
			conn.Close()
			time.Sleep(200 * time.Millisecond)
			continue
		}

		helloOK, ok := frame.(protocol.HelloOK)
		if !ok {
			conn.Close()
			time.Sleep(200 * time.Millisecond)
			continue
		}

		tcpRemote, ok := conn.RemoteAddr().(*net.TCPAddr)
		if !ok {
			conn.Close()
			return
		}

		peerDataAddr := netip.AddrPortFrom(tcpRemote.AddrPort().Addr().Unmap(), helloOK.DataPort)

		broker.servePeerSession(conn, peerControl, peerDataAddr, true)
		conn.Close()

		// If a peer session with this data address is currently active, wait until it drops before reconnecting
		broker.mu.RLock()
		active := broker.peers[peerDataAddr.String()] != nil
		broker.mu.RUnlock()
		if active {
			for {
				select {
				case <-broker.done:
					return
				case <-time.After(500 * time.Millisecond):
				}
				broker.mu.RLock()
				stillActive := broker.peers[peerDataAddr.String()] != nil
				broker.mu.RUnlock()
				if !stillActive {
					break
				}
			}
		}

		select {
		case <-broker.done:
			return
		case <-time.After(200 * time.Millisecond):
		}
	}
}
