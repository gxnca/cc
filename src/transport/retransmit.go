package transport

import (
	"net"
	"net/netip"
	"time"
)

const (
	minWindow     = 1
	initialWindow = 2
	maxWindow     = 8
)

// effectiveWindow returns the maximum allowed in-flight datagrams for destination (bounded between minWindow and maxWindow).
func (destination *peer) effectiveWindow() int {
	if destination.cwnd < minWindow {
		return minWindow
	}
	if destination.cwnd > maxWindow {
		return maxWindow
	}
	return destination.cwnd
}

// updateRTT updates srtt and rttvar using EWMA with agile coefficients (alpha=0.25, beta=0.5, K=3).
func (destination *peer) updateRTT(sample time.Duration) {
	if !destination.hasRTTSample {
		destination.srtt = sample
		destination.rttvar = sample / 2
		destination.hasRTTSample = true
	} else {
		diff := destination.srtt - sample
		if diff < 0 {
			diff = -diff
		}
		// beta = 0.5: rttvar = (rttvar + diff) / 2
		destination.rttvar = (destination.rttvar + diff) / 2
		// alpha = 0.25: srtt = (3*srtt + sample) / 4
		destination.srtt = (destination.srtt*3 + sample) / 4
	}
	rto := destination.srtt + 3*destination.rttvar
	if rto < minRTO {
		rto = minRTO
	}
	if rto > maxRTO {
		rto = maxRTO
	}
	destination.rto = rto
}

// onAckSuccess updates RTT and handles cwnd growth (QUIC RFC 9002 style).
// When a full window of datagrams is acknowledged without loss, cwnd grows by 1 up to maxWindow.
// Returns true if cwnd increased.
func (destination *peer) onAckSuccess(sample time.Duration) bool {
	destination.updateRTT(sample)
	destination.delivered++
	if destination.delivered >= destination.cwnd {
		destination.delivered = 0
		if destination.cwnd < maxWindow {
			destination.cwnd++
			return true
		}
	}
	return false
}

// onLoss reduces cwnd upon detecting a packet loss (QUIC RFC 9002: cwnd = max(minWindow, floor(cwnd * 0.7))).
func (destination *peer) onLoss() {
	destination.delivered = 0
	destination.cwnd = int(float64(destination.cwnd) * 0.7)
	if destination.cwnd < minWindow {
		destination.cwnd = minWindow
	}
}

// onTimeout collapses cwnd to minWindow (1) following a full retransmission timeout.
func (destination *peer) onTimeout() {
	destination.delivered = 0
	destination.cwnd = minWindow
}

// checkFastRetransmit inspects destination.pending for unacknowledged datagrams sent before ackedSeq.
// If a datagram was sent earlier than the time-threshold (QUIC RFC 9002: 9/8 * SRTT) and has not been
// retransmitted within the last RTT (anti-storm rate limiting), it is declared lost and immediately resent.
func (connection *Conn) checkFastRetransmit(destination *peer, from netip.AddrPort, ackedSeq uint32) {
	timeThreshold := destination.srtt * 9 / 8
	if timeThreshold < minRTO {
		timeThreshold = minRTO
	}

	now := time.Now()
	lossDetected := false

	for seq, datagram := range destination.pending {
		// Signed modulo-32 comparison safely handles sequence number wrap-around:
		// int32(ackedSeq - seq) > 0 means seq was sent before ackedSeq.
		if int32(ackedSeq-seq) > 0 {
			// Anti-storm: must have elapsed at least timeThreshold since its last physical transmission
			if now.Sub(datagram.lastSent) >= timeThreshold {
				datagram.timeouts++
				if connection.cfg.MaxRetries != UnlimitedRetries && datagram.timeouts > connection.cfg.MaxRetries {
					delete(destination.pending, seq)
					destination.cond.Signal()
					continue
				}

				// Fast Retransmit immediately to the network
				connection.pc.WriteTo(datagram.encoded, net.UDPAddrFromAddrPort(from))
				datagram.lastSent = now
				lossDetected = true

				// Reset datagram timer with exponential backoff
				backoffMultiplier := time.Duration(1 << min(datagram.timeouts, 6))
				backoffRTO := min(destination.rto*backoffMultiplier, maxRTO)
				datagram.timer.Reset(backoffRTO)
			}
		}
	}

	if lossDetected {
		destination.onLoss()
	}
}
