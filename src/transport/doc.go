// Package transport runs EventCast over UDP with ACKs and retransmission, and
// opens the client side of a SubControl session. A Conn wraps the one UDP
// socket of a process.
//
// # Reliability
//
// Send and SendBatch give each datagram the next seq of its peer and block
// while the peer has 8 datagrams waiting for an ACK. SendBatch packs several
// publications into one BUNDLE, sent, ACKed and retransmitted as one datagram.
// What goes in a BUNDLE is decided by the sender roles; see common.BundleHold.
//
// Each ACK also reports which of the 8 seqs before its own the receiver has,
// so a datagram whose ACK was lost is confirmed by a later ACK instead of
// being resent.
//
// A datagram is resent with the same seq when its timer expires: first after
// the peer's RTO (from measured RTTs), then doubling up to 1 s. It is also
// resent early once a later datagram is ACKed and it has waited a bit longer
// than the RTT. There is no retry limit: a datagram is resent until its ACK
// arrives or its peer is removed (the broker evicts a silent subscriber; the
// publisher closes its Conn at the end of drain).
//
// Serve accepts datagrams only from peers added with AddPeer, drops malformed
// ones, and ACKs every DATA and BUNDLE, duplicates included, before passing
// on its publications. Adding a peer again forgets the seqs received from it,
// since a new session numbers from 0 again.
//
// # Session
//
// Dial retries a refused connect every 200 ms for up to 10 s, sends HELLO with
// the Conn's UDP port and returns only after HELLO_OK, with the broker's data
// address already added as a peer. Handshake is that HELLO -> HELLO_OK step
// alone, with the same 10 s timeout, for a broker dialing a neighbour: it
// redials on its own and adds the peer only after its tie-break.
package transport

// TODO(report): timers table: RTO, max retries, window, with values and what happens on expiry
