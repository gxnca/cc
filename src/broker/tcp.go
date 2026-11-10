package broker

import (
	"net"
	"net/netip"

	"cc/protocol"
)

// AcceptTCP runs HandleClient on its own goroutine for each SubControl connection until the listener closes.
func (broker *Broker) AcceptTCP() {
	for {
		conn, err := broker.TCPListener.Accept()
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

	broker.Transport.AddPeer(clientUDPAddr)
	defer broker.Transport.RemovePeer(clientUDPAddr)

	switch hello.Role {
	case protocol.RolePublisher:
		broker.HandlePublisher(conn, hello.ID, clientUDPAddr)
	case protocol.RoleSubscriber:
		broker.HandleSubscriber(conn, hello.ID, clientUDPAddr)
	case protocol.RoleBroker:
		// TODO(broker): phase 4 peer session
		_ = broker.writeHelloOK(conn)
	}
}

// writeHelloOK accepts the session; it comes after registration because the client may send DATA as soon as it reads this, and transport ACKs before Deliver.
func (broker *Broker) writeHelloOK(conn net.Conn) error {
	return protocol.WriteFrame(conn, protocol.HelloOK{DataPort: uint16(broker.Cfg.DataPort)})
}

// HandlePublisher keeps a publisher registered until BYE or the connection closes; a new session with the same id closes this one.
func (broker *Broker) HandlePublisher(conn net.Conn, id string, addr netip.AddrPort) {
	publisher := NewPublisherSession(id, conn, addr)

	broker.Mu.Lock()
	replaced := broker.PubSessions[id]
	broker.PubSessions[id] = publisher
	broker.Mu.Unlock()

	if replaced != nil {
		_ = replaced.TCPConn.Close()
	}

	defer func() {
		broker.Mu.Lock()
		if broker.PubSessions[id] == publisher {
			delete(broker.PubSessions, id)
		}
		broker.Mu.Unlock()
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

	broker.Mu.Lock()
	replaced := broker.Subscribers[id]
	broker.Subscribers[id] = subscriber
	broker.Mu.Unlock()

	if replaced != nil {
		_ = replaced.Close()
	}

	defer func() {
		broker.Mu.Lock()
		if broker.Subscribers[id] == subscriber {
			delete(broker.Subscribers, id)
		}
		broker.Mu.Unlock()

		broker.Trie.RemoveSubscriber(subscriber)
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
			broker.Trie.AddSubscription(subscriber, message.Filter, message.QoS)
		case protocol.Unsubscribe:
			broker.Trie.RemoveSubscription(subscriber, message.Filter)
		case protocol.Bye:
			return
		}
	}
}
