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

// receivedHistory is how many seqs back from the highest received a peer's recentlySeen remembers.
const receivedHistory = 64

// window is the fixed number of unacked datagrams per peer; it does not shrink on loss, since loss here is random rather than congestion.
const window = 8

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

	// seqs received from this peer, for the bitmap in our ACKs
	hasReceived     bool
	highestReceived uint32
	recentlySeen    uint64 // bit j set: received highestReceived-j, for j < receivedHistory

	srtt         time.Duration
	rttvar       time.Duration
	rto          time.Duration
	hasRTTSample bool
}

type pending struct {
	encoded         []byte
	sentAt          time.Time     // first send; retransmissions keep it
	lastSent        time.Time     // last send, retransmissions included
	retransmissions int           // timer expiries and fast retransmits
	interval        time.Duration // timer delay, doubled on each expiry up to maxRTO
	timer           *time.Timer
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

// AddPeer accepts DATA/ACK from address. Adding a known peer keeps its send
// state but forgets the seqs received from it.
func (connection *Conn) AddPeer(address netip.AddrPort) {
	connection.mu.Lock()
	defer connection.mu.Unlock()
	address = norm(address)
	if known := connection.peers[address]; known != nil {
		// A new session from the same address numbers from 0 again: an old seq left in the history would ACK one it never got
		known.hasReceived, known.highestReceived, known.recentlySeen = false, 0, 0
		return
	}
	connection.peers[address] = &peer{
		pending: map[uint32]*pending{},
		cond:    sync.NewCond(&connection.mu),
		rto:     initialRTO,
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
		if len(destination.pending) < window {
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

// Send sets publication.Seq to the next seq for to, blocks while to already has window
// unacked datagrams, sends and returns. The datagram is resent with the same
// seq, waiting the peer's RTO and then double each time, until its ACK arrives, its peer is removed or MaxRetries
// retransmissions time out; then it is dropped from pending (it no longer
// counts in Unacked). A failed write is retried the same way, so it is not an error.
func (connection *Conn) Send(to netip.AddrPort, publication protocol.Data) error {
	return connection.send(to, func(seq uint32) ([]byte, error) {
		publication.Seq = seq
		return publication.Encode()
	})
}

// SendBatch is Send for several publications at once: one goes as DATA, more as one BUNDLE with a single seq.
func (connection *Conn) SendBatch(to netip.AddrPort, publications []protocol.Data) error {
	switch len(publications) {
	case 0:
		return nil
	case 1:
		return connection.Send(to, publications[0])
	}
	return connection.send(to, func(seq uint32) ([]byte, error) {
		return protocol.Bundle{Seq: seq, Items: publications}.Encode()
	})
}

// send waits for a window slot, encodes the datagram with the peer's next seq, sends it and starts its retransmission timer.
func (connection *Conn) send(to netip.AddrPort, encode func(seq uint32) ([]byte, error)) error {
	to = norm(to)
	connection.mu.Lock()
	defer connection.mu.Unlock()
	destination, err := connection.waitForSlot(to)
	if err != nil {
		return err
	}
	seq := destination.next
	encoded, err := encode(seq)
	if err != nil {
		return err
	}
	destination.next++
	now := time.Now()
	waitingDatagram := &pending{encoded: encoded, sentAt: now, lastSent: now, interval: destination.rto}
	waitingDatagram.timer = time.AfterFunc(waitingDatagram.interval, func() { connection.timeout(to, destination, seq) })
	destination.pending[seq] = waitingDatagram
	// A failed write stays pending: the retransmission timer retries it.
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
	waitingDatagram.retransmissions++
	if connection.cfg.MaxRetries != UnlimitedRetries && waitingDatagram.retransmissions > connection.cfg.MaxRetries {
		delete(destination.pending, seq)
		destination.cond.Signal()
		return
	}
	waitingDatagram.lastSent = time.Now()
	connection.pc.WriteTo(waitingDatagram.encoded, net.UDPAddrFromAddrPort(to)) // on error the next timeout retries
	waitingDatagram.interval = min(2*waitingDatagram.interval, maxRTO)
	waitingDatagram.timer.Reset(waitingDatagram.interval)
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

func (connection *Conn) ack(from netip.AddrPort, seq uint32, received uint8) {
	connection.mu.Lock()
	defer connection.mu.Unlock()
	sender := connection.peers[from]
	if sender == nil {
		return
	}
	sender.lastAck = time.Now()
	for bit := range protocol.AckBitmapSeqs {
		earlierSeq := seq - 1 - uint32(bit)
		// Its own ACK was lost or is still coming; no RTT sample, since it arrived some time before this ACK left
		if alsoAcked := sender.pending[earlierSeq]; received&(1<<bit) != 0 && alsoAcked != nil {
			alsoAcked.timer.Stop()
			delete(sender.pending, earlierSeq)
			sender.cond.Signal()
		}
	}
	if acked := sender.pending[seq]; acked != nil {
		acked.timer.Stop()
		// Karn: the ACK of a retransmitted datagram is ambiguous, so it gives no sample
		if acked.retransmissions == 0 {
			sender.updateRTT(time.Since(acked.sentAt))
		}
		delete(sender.pending, seq)
		sender.cond.Signal()
	}
	connection.checkFastRetransmit(sender, from, seq)
}

// recordReceived notes seq as received from address and returns the bitmap for its ACK; known is false for a peer never added.
func (connection *Conn) recordReceived(address netip.AddrPort, seq uint32) (received uint8, known bool) {
	connection.mu.Lock()
	defer connection.mu.Unlock()
	source := connection.peers[address]
	if source == nil {
		return 0, false
	}
	ahead := int32(seq - source.highestReceived)
	switch {
	case !source.hasReceived || ahead >= receivedHistory:
		source.hasReceived, source.highestReceived, source.recentlySeen = true, seq, 1
	case ahead > 0:
		source.highestReceived = seq
		source.recentlySeen = source.recentlySeen<<ahead | 1
	case ahead > -receivedHistory:
		source.recentlySeen |= 1 << -ahead
	}
	// seqs older than the history read as not received: the sender then waits for their own ACK
	for bit := range protocol.AckBitmapSeqs {
		behindHighest := int32(source.highestReceived - (seq - 1 - uint32(bit)))
		if behindHighest >= 0 && behindHighest < receivedHistory && source.recentlySeen&(1<<behindHighest) != 0 {
			received |= 1 << bit
		}
	}
	return received, true
}

// Serve is the read loop; it returns nil when the Conn is closed. Malformed datagrams
// and datagrams from unknown peers are dropped. Every DATA is ACKed,
// duplicates included, with the bitmap of the 8 seqs before it, then passed
// to deliver. deliver runs on the read loop and must not block.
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
			connection.ack(from, event.Seq, event.Received)
		case protocol.Data:
			received, known := connection.recordReceived(from, event.Seq)
			if !known {
				continue
			}
			// a lost ACK is covered by a later ACK's bitmap, or else the sender retransmits
			connection.pc.WriteTo(protocol.Ack{Seq: event.Seq, Received: received}.Encode(), source)
			deliver(from, event)
		case protocol.Bundle:
			received, known := connection.recordReceived(from, event.Seq)
			if !known {
				continue
			}
			connection.pc.WriteTo(protocol.Ack{Seq: event.Seq, Received: received}.Encode(), source)
			for _, publication := range event.Items {
				deliver(from, publication)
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
