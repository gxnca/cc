package transport

import (
	"errors"
	"fmt"
	"net"
	"net/netip"
	"sync"
	"time"

	"cc/protocol"
)

// Config sets the reliability parameters of a Conn.
type Config struct {
	MaxRetries int // retransmissions before giving up on a datagram, or UnlimitedRetries
}

// UnlimitedRetries keeps retransmitting a datagram until its ACK arrives or its peer is removed.
const UnlimitedRetries = -1

const (
	minRTO            = 1 * time.Millisecond
	maxRTO            = 2500 * time.Millisecond
	defaultInitialRTO = 100 * time.Millisecond
)

// Conn wraps the one UDP socket of a process.
type Conn struct {
	pc  net.PacketConn
	cfg Config

	mu     sync.Mutex
	peers  map[netip.AddrPort]*peer
	closed bool
}

type peer struct {
	next    uint32
	pending map[uint32]*pending
	lastAck time.Time
	cond    *sync.Cond // wakes goroutines waiting for this specific peer's window

	// Dynamic RTO (Jacobson RFC 6298 adapted):
	srtt         time.Duration
	rttvar       time.Duration
	rto          time.Duration
	hasRTTSample bool

	// Dynamic Congestion Window (QUIC RFC 9002 style):
	cwnd      int
	delivered int
}

type pending struct {
	encoded  []byte
	sentAt   time.Time // first send; retransmissions keep it
	lastSent time.Time // last send/retransmit timestamp for anti-storm RTT limiting
	timeouts int
	timer    *time.Timer
}

func (destination *peer) stop() {
	for _, waitingDatagram := range destination.pending {
		waitingDatagram.timer.Stop()
	}
	clear(destination.pending)
}

// norm unmaps ::ffff:a.b.c.d so a dual-stack socket's source addresses match
// the IPv4 addresses passed to AddPeer.
func norm(address netip.AddrPort) netip.AddrPort {
	return netip.AddrPortFrom(address.Addr().Unmap(), address.Port())
}

// New takes over pc, the process's UDP socket; taking a PacketConn lets tests inject loss.
func New(pc net.PacketConn, cfg Config) *Conn {
	return &Conn{pc: pc, cfg: cfg, peers: map[netip.AddrPort]*peer{}}
}

// LocalPort returns the UDP port announced in HELLO.
func (connection *Conn) LocalPort() uint16 {
	return uint16(connection.pc.LocalAddr().(*net.UDPAddr).Port)
}

// Close stops retransmissions, unblocks Send and makes Serve return.
func (connection *Conn) Close() error {
	connection.mu.Lock()
	connection.closed = true
	for _, destination := range connection.peers {
		destination.stop()
		destination.cond.Broadcast()
	}
	connection.mu.Unlock()
	return connection.pc.Close()
}

// AddPeer accepts DATA/ACK from address. Adding a known peer keeps its state.
func (connection *Conn) AddPeer(address netip.AddrPort) {
	connection.mu.Lock()
	defer connection.mu.Unlock()
	address = norm(address)
	if connection.peers[address] == nil {
		connection.peers[address] = &peer{
			pending: map[uint32]*pending{},
			cond:    sync.NewCond(&connection.mu),
			rto:     defaultInitialRTO,
			rttvar:  defaultInitialRTO / 2,
			cwnd:    initialWindow,
		}
	}
}

// RemovePeer drops address's pending datagrams and seq state; a Send blocked on
// address returns an error.
func (connection *Conn) RemovePeer(address netip.AddrPort) {
	connection.mu.Lock()
	defer connection.mu.Unlock()
	address = norm(address)
	if removed := connection.peers[address]; removed != nil {
		removed.stop()
		delete(connection.peers, address)
		removed.cond.Broadcast()
	}
}

// waitForSlot blocks until to has room in its window and returns its peer state; the caller holds connection.mu.
func (connection *Conn) waitForSlot(to netip.AddrPort) (*peer, error) {
	for {
		if connection.closed {
			return nil, net.ErrClosed
		}
		destination := connection.peers[to]
		if destination == nil {
			return nil, fmt.Errorf("transport: unknown peer %v", to)
		}
		if len(destination.pending) < destination.effectiveWindow() {
			return destination, nil
		}
		destination.cond.Wait()
	}
}

// WaitForWindow blocks until address has room in its window; it fails if the peer is removed or the Conn closes.
func (connection *Conn) WaitForWindow(address netip.AddrPort) error {
	connection.mu.Lock()
	defer connection.mu.Unlock()
	_, err := connection.waitForSlot(norm(address))
	return err
}

// Send sets publication.Seq to the next seq for to, blocks while to already has cwnd
// unacked datagrams, sends and returns. The datagram is resent with the same
// seq every RTO until its ACK arrives, its peer is removed or MaxRetries
// retransmissions time out; then it is dropped from pending (it no longer
// counts in Unacked). A failed write is retried the same way, so it is not an error.
func (connection *Conn) Send(to netip.AddrPort, publication protocol.Data) error {
	to = norm(to)
	connection.mu.Lock()
	defer connection.mu.Unlock()
	destination, err := connection.waitForSlot(to)
	if err != nil {
		return err
	}
	publication.Seq = destination.next
	encoded, err := publication.Encode()
	if err != nil {
		return err
	}
	destination.next++
	seq := publication.Seq
	now := time.Now()
	waitingDatagram := &pending{encoded: encoded, sentAt: now, lastSent: now}
	currentRTO := destination.rto
	if currentRTO < minRTO {
		currentRTO = minRTO
	}
	waitingDatagram.timer = time.AfterFunc(currentRTO, func() { connection.timeout(to, destination, seq) })
	destination.pending[seq] = waitingDatagram
	// A failed write stays pending: the retransmission timer retries it.
	connection.pc.WriteTo(encoded, net.UDPAddrFromAddrPort(to))
	return nil
}

// SendBatch sends multiple publications to 'to'. If len(batch) == 1, it sends a single DATA datagram.
// If len(batch) > 1, it bundles them into a single BUNDLE datagram with a single Seq.
func (connection *Conn) SendBatch(to netip.AddrPort, batch []protocol.Data) error {
	if len(batch) == 0 {
		return nil
	}
	if len(batch) == 1 {
		return connection.Send(to, batch[0])
	}

	to = norm(to)
	connection.mu.Lock()
	defer connection.mu.Unlock()
	destination, err := connection.waitForSlot(to)
	if err != nil {
		return err
	}
	seq := destination.next
	bundle := protocol.Bundle{
		Seq:   seq,
		Items: batch,
	}
	encoded, err := bundle.Encode()
	if err != nil {
		return err
	}
	destination.next++
	now := time.Now()
	waitingDatagram := &pending{encoded: encoded, sentAt: now, lastSent: now}
	currentRTO := destination.rto
	if currentRTO < minRTO {
		currentRTO = minRTO
	}
	waitingDatagram.timer = time.AfterFunc(currentRTO, func() { connection.timeout(to, destination, seq) })
	destination.pending[seq] = waitingDatagram
	connection.pc.WriteTo(encoded, net.UDPAddrFromAddrPort(to))
	return nil
}

func (connection *Conn) timeout(to netip.AddrPort, destination *peer, seq uint32) {
	connection.mu.Lock()
	defer connection.mu.Unlock()
	waitingDatagram := destination.pending[seq]
	if waitingDatagram == nil { // acked, peer removed or conn closed meanwhile
		return
	}
	waitingDatagram.timeouts++
	if connection.cfg.MaxRetries != UnlimitedRetries && waitingDatagram.timeouts > connection.cfg.MaxRetries {
		delete(destination.pending, seq)
		destination.cond.Signal()
		return
	}
	destination.onTimeout()
	waitingDatagram.lastSent = time.Now()
	connection.pc.WriteTo(waitingDatagram.encoded, net.UDPAddrFromAddrPort(to)) // on error the next timeout retries
	backoffMultiplier := time.Duration(1 << min(waitingDatagram.timeouts, 6))
	backoffRTO := destination.rto * backoffMultiplier
	if backoffRTO > maxRTO {
		backoffRTO = maxRTO
	}
	waitingDatagram.timer.Reset(backoffRTO)
}

// Unacked returns how many datagrams to address wait for an ACK and when that
// peer's silence began: the later of its last ACK and the first send of its
// oldest waiting datagram, so idle time never counts. Zero values when nothing waits.
func (connection *Conn) Unacked(address netip.AddrPort) (waiting int, silentSince time.Time) {
	connection.mu.Lock()
	defer connection.mu.Unlock()
	silentPeer := connection.peers[norm(address)]
	if silentPeer == nil || len(silentPeer.pending) == 0 {
		return 0, time.Time{}
	}
	silentSince = time.Now()
	for _, datagram := range silentPeer.pending {
		if datagram.sentAt.Before(silentSince) {
			silentSince = datagram.sentAt
		}
	}
	if silentPeer.lastAck.After(silentSince) {
		silentSince = silentPeer.lastAck
	}
	return len(silentPeer.pending), silentSince
}

func (connection *Conn) ack(from netip.AddrPort, seq uint32) {
	connection.mu.Lock()
	defer connection.mu.Unlock()
	sender := connection.peers[from]
	if sender == nil {
		return
	}
	sender.lastAck = time.Now()
	if acked := sender.pending[seq]; acked != nil {
		acked.timer.Stop()
		// Karn's Algorithm: do not compute RTT on retransmitted datagrams
		if acked.timeouts == 0 {
			sample := time.Since(acked.sentAt)
			if sender.onAckSuccess(sample) {
				sender.cond.Signal()
			}
		}
		delete(sender.pending, seq)
		sender.cond.Signal()
	}
	connection.checkFastRetransmit(sender, from, seq)
}

func (connection *Conn) known(address netip.AddrPort) bool {
	connection.mu.Lock()
	defer connection.mu.Unlock()
	return connection.peers[address] != nil
}

// Serve is the read loop; it returns nil when the Conn is closed. Malformed datagrams
// and datagrams from unknown peers are dropped. Every DATA is ACKed,
// duplicates included, then passed to deliver. deliver runs on the read loop
// and must not block.
func (connection *Conn) Serve(deliver func(from netip.AddrPort, publication protocol.Data)) error {
	buffer := make([]byte, 64*1024) // Go silently truncates datagrams bigger than the buffer
	for {
		length, source, err := connection.pc.ReadFrom(buffer)
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				return nil
			}
			return err
		}
		udpSource, isUDP := source.(*net.UDPAddr)
		if !isUDP {
			continue
		}
		from := norm(udpSource.AddrPort())
		event, err := protocol.DecodeEvent(buffer[:length])
		if err != nil {
			continue
		}
		switch event := event.(type) {
		case protocol.Ack:
			connection.ack(from, event.Seq)
		case protocol.Data:
			if !connection.known(from) {
				continue
			}
			connection.pc.WriteTo(protocol.Ack{Seq: event.Seq}.Encode(), source) // a lost ACK is retransmitted by the sender
			deliver(from, event)
		case protocol.Bundle:
			if !connection.known(from) {
				continue
			}
			connection.pc.WriteTo(protocol.Ack{Seq: event.Seq}.Encode(), source)
			for _, item := range event.Items {
				deliver(from, item)
			}
		}
	}
}

// run.sh starts all roles at once, so Dial retries a refused connect every dialRetry for up to dialFor.
const (
	dialRetry        = 200 * time.Millisecond
	dialFor          = 10 * time.Second
	handshakeTimeout = 10 * time.Second
)

// Dial connects TCP to brokerControl, sends HELLO with c.LocalPort(), waits
// for HELLO_OK and calls AddPeer(broker IP + HELLO_OK.DataPort). It returns
// only after HELLO_OK, so no datagram leaves before it.
func Dial(brokerControl string, role protocol.Role, id string, c *Conn) (ctrl net.Conn, brokerData netip.AddrPort, err error) {
	deadline := time.Now().Add(dialFor)
	for {
		ctrl, err = net.DialTimeout("tcp", brokerControl, dialFor)
		if err == nil || time.Now().After(deadline) {
			break
		}
		time.Sleep(dialRetry)
	}
	if err != nil {
		return nil, netip.AddrPort{}, err
	}
	brokerData, err = handshake(ctrl, role, id, c.LocalPort())
	if err != nil {
		ctrl.Close()
		return nil, netip.AddrPort{}, err
	}
	c.AddPeer(brokerData)
	return ctrl, brokerData, nil
}

func handshake(ctrl net.Conn, role protocol.Role, id string, udpPort uint16) (netip.AddrPort, error) {
	ctrl.SetDeadline(time.Now().Add(handshakeTimeout))
	if err := protocol.WriteFrame(ctrl, protocol.Hello{Role: role, UDPPort: udpPort, ID: id}); err != nil {
		return netip.AddrPort{}, err
	}
	m, err := protocol.ReadFrame(ctrl)
	if err != nil {
		return netip.AddrPort{}, err
	}
	ok, isOK := m.(protocol.HelloOK)
	if !isOK {
		return netip.AddrPort{}, fmt.Errorf("transport: expected HELLO_OK, got %T", m)
	}
	ctrl.SetDeadline(time.Time{})
	ip := ctrl.RemoteAddr().(*net.TCPAddr).AddrPort().Addr().Unmap()
	return netip.AddrPortFrom(ip, ok.DataPort), nil
}
