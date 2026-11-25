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
// A datagram is resent with the same seq when its timer expires: first after
// the peer's RTO (from measured RTTs), then doubling up to 1 s. It is also
// resent early once a later datagram is ACKed and it has waited a bit longer
// than the RTT. After MaxRetries retransmissions it is dropped and no longer
// counts in Unacked. With UnlimitedRetries it is resent until its peer is
// removed.
//
// Serve accepts datagrams only from peers added with AddPeer, drops malformed
// ones, and ACKs every DATA and BUNDLE, duplicates included, before passing
// on its publications.
//
// # Session
//
// Dial retries a refused connect every 200 ms for up to 10 s, sends HELLO with
// the Conn's UDP port and returns only after HELLO_OK, with the broker's data
// address already added as a peer.
package transport

// TODO(report): timers table: RTO, max retries, window, with values and what happens on expiry
