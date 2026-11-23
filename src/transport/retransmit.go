package transport

import (
	"net"
	"net/netip"
	"time"
)

const (
	initialRTO = time.Second

	// RTTs are ~1 ms here; a 1 ms floor caused spurious retransmissions on loopback.
	minRTO = 20 * time.Millisecond

	// A subscriber that resumes after a freeze is retried within 1 s, well inside evict_after.
	maxRTO = time.Second

	lossGranularity = time.Millisecond
)

// updateRTT folds an RTT sample into srtt, rttvar and rto (Jacobson/Karels, as in TCP).
func (destination *peer) updateRTT(sample time.Duration) {
	if !destination.hasRTTSample {
		destination.srtt = sample
		destination.rttvar = sample / 2
		destination.hasRTTSample = true
	} else {
		deviation := destination.srtt - sample
		if deviation < 0 {
			deviation = -deviation
		}
		destination.rttvar = destination.rttvar*3/4 + deviation/4
		destination.srtt = destination.srtt*7/8 + sample/8
	}
	destination.rto = min(max(destination.srtt+4*destination.rttvar, minRTO), maxRTO)
}

// lossDelay returns how long after its last send a datagram older than an ACKed one counts as lost: the RTO estimate without the
// minRTO floor and backoff, so a datagram only delayed by jitter (and passed by a later one) is not taken for lost.
func (destination *peer) lossDelay() time.Duration {
	return max(destination.srtt+4*destination.rttvar, lossGranularity)
}

// checkFastRetransmit resends, without waiting for their timers, the datagrams sent before ackedSeq whose lossDelay has passed.
func (connection *Conn) checkFastRetransmit(destination *peer, from netip.AddrPort, ackedSeq uint32) {
	lossDelay := destination.lossDelay()
	now := time.Now()

	for seq, datagram := range destination.pending {
		if int32(ackedSeq-seq) <= 0 || now.Sub(datagram.lastSent) < lossDelay {
			continue
		}
		datagram.retransmissions++
		if connection.cfg.MaxRetries != UnlimitedRetries && datagram.retransmissions > connection.cfg.MaxRetries {
			delete(destination.pending, seq)
			destination.cond.Signal()
			continue
		}
		datagram.lastSent = now
		connection.pc.WriteTo(datagram.encoded, net.UDPAddrFromAddrPort(from))
		datagram.timer.Reset(datagram.interval)
	}
}
