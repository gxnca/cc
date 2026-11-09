// Package transport runs EventCast over UDP with ACKs and retransmission, and
// opens the client side of a SubControl session. A Conn wraps the one UDP
// socket of a process.
//
// # Reliability
//
// Send gives each DATA the next seq of its peer and blocks while the peer has
// Window datagrams waiting for an ACK. A datagram is resent with the same seq
// every RTO until its ACK arrives; after MaxRetries retransmissions it is
// dropped and no longer counts in Unacked. With UnlimitedRetries it is resent
// until its peer is removed.
//
// Serve accepts datagrams only from peers added with AddPeer, drops malformed
// ones, and ACKs every DATA, duplicates included, before passing it on.
//
// # Session
//
// Dial retries a refused connect every 200 ms for up to 10 s, sends HELLO with
// the Conn's UDP port and returns only after HELLO_OK, with the broker's data
// address already added as a peer.
package transport

// TODO(report): timers table: RTO, max retries, window, with values and what happens on expiry
