// Package broker runs the broker role: it accepts SubControl sessions, keeps
// each subscriber's filters and forwards every publication to each subscriber
// with a matching filter.
//
// # Sessions
//
// Each TCP connection must start with HELLO. The broker adds the client's UDP
// address (TCP remote IP + the HELLO port) as a transport peer and answers
// HELLO_OK with its data port. A session ends on BYE, on TCP close, or when
// the broker evicts the subscriber.
//
// # Delivery
//
// For each DATA, the trie returns every subscriber with a matching filter
// once, with the strongest matching qos capped at the publication's. Each
// subscriber has its own unbounded queue and sender goroutine, so a frozen
// subscriber delays only itself. Before each send the sender checks the
// filter is still there, so nothing queued is sent after UNSUBSCRIBE. The
// broker does not drop duplicates.
//
// # Eviction
//
// Every 100 ms, a subscriber silent for evict_after has its TCP connection
// closed; its session, filters and queue are removed. Silence counts only
// while a datagram waits for its ACK, from the later of the last ACK and that
// datagram's first send, so an idle subscriber is never evicted. The broker
// retransmits without limit, so eviction is what ends retries to a silent
// subscriber and one frozen for less than evict_after loses nothing.
//
// # Concurrency
//
// Trie.mu and SubscriberSession.mu are never held together.
package broker

// TODO(broker): SubscriberSender exits on any Send error and leaves the session registered
// TODO(broker): a second session with the same id replaces the first, and the first one's cleanup then deletes it
// TODO(broker): Deliver does not check that the sender is a publisher
// TODO(broker): phase 4: Dial each peer as role broker and forward between brokers
// TODO(report): justify the topic trie over scanning each subscriber's filters
// TODO(test): two subscribers, SIGSTOP one: the other keeps receiving; the stopped one is evicted after evict_after (TCP FIN in the capture)
// TODO(test): unsubscribe mid-run: capture shows no new DATA for that filter after the UNSUBSCRIBE segment
