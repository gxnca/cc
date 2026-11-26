// Package broker runs the broker role: it accepts SubControl sessions from
// clients and neighbour brokers, keeps each session's filters and forwards
// every publication to each subscriber and neighbour with a matching filter.
//
// # Sessions
//
// Each TCP connection must start with HELLO. For a publisher or subscriber the
// broker adds the client's UDP address (TCP remote IP + the HELLO port) as a
// transport peer, registers the session and only then answers HELLO_OK with
// its data port. A session ends on BYE, on TCP close, when the broker evicts
// the subscriber, or when a new session arrives with the same id.
//
// # Neighbours
//
// The broker dials every configured peer as role broker, redialing while it
// has no session with it, and accepts neighbours that dial it. A neighbour
// that dials gets HELLO_OK before its session is registered (see
// HandleIncomingPeer). Of two sessions with one neighbour, the one dialed by
// the lower data address wins if opposite sides dialed them, the newest if the
// same side did. A neighbour's data plane is a SubscriberSession: its own
// queue, sender and filters, learned from its SUBSCRIBE and UNSUBSCRIBE. A
// neighbour is sent SUBSCRIBE (always G2) for a filter while a local
// subscriber or another neighbour holds it, and UNSUBSCRIBE once none does.
//
// # Delivery
//
// DATA from an address that is not a publisher or neighbour session is
// ignored; transport has already ACKed it. For each other DATA, the trie
// returns every subscriber and neighbour with a matching filter once, with the
// strongest matching qos capped at the publication's, and the neighbour it
// came from is skipped (split horizon). Each subscriber and neighbour has its
// own unbounded queue and sender goroutine, so a frozen one delays only
// itself. Before each send the sender checks the filter is still there, after
// waiting for its window, so nothing queued is sent after UNSUBSCRIBE. A
// datagram already sent keeps being retransmitted. The broker does not drop
// duplicates.
//
// # Eviction
//
// Every 100 ms, a subscriber silent for evict_after has its TCP connection
// closed; its session, filters and queue are removed. Silence counts only
// while a datagram waits for its ACK, from the later of the last ACK and that
// datagram's first send, so an idle subscriber is never evicted. The broker
// retransmits without limit, so eviction is what ends retries to a silent
// subscriber and one frozen for less than evict_after loses nothing. A
// neighbour is never evicted: only a TCP close or error ends its session, so
// the subscribers behind a frozen one lose nothing either.
//
// # Concurrency
//
// Trie.mu and SubscriberSession.mu are never held together. Broker.announceMu
// is taken before Broker.mu, a session's mu or a neighbour's writeMu, never
// while holding one of them.
package broker

// TODO(report): justify the topic trie over scanning each subscriber's filters
// TODO(test): two subscribers, SIGSTOP one: the other keeps receiving; the stopped one is evicted after evict_after (TCP FIN in the capture)
// TODO(test): unsubscribe mid-run: capture shows no new DATA for that filter after the UNSUBSCRIBE segment
