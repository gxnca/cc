package broker

import (
	"strings"
	"sync"

	"cc/protocol"
)

// TrieNode is one topic level; its Subs hold "region/*" at depth 1, "region/station/*" at depth 2 and exact topics at depth 3.
type TrieNode struct {
	Children map[string]*TrieNode
	Subs     map[*SubscriberSession]protocol.QoS
}

// NewTrieNode returns a node with no children and no subscribers.
func NewTrieNode() *TrieNode {
	return &TrieNode{
		Children: make(map[string]*TrieNode),
		Subs:     make(map[*SubscriberSession]protocol.QoS),
	}
}

// Trie is the subscription tree; Match takes a read lock, so matches never wait for each other.
type Trie struct {
	root *TrieNode
	mu   sync.RWMutex
}

// NewTrie returns an empty trie.
func NewTrie() *Trie {
	return &Trie{
		root: NewTrieNode(),
	}
}

// AddSubscription puts sub on the node of filter without its "/*"; t.mu is released before sub.AddNode, so the two locks never nest.
func (t *Trie) AddSubscription(sub *SubscriberSession, filter string, qos protocol.QoS) {
	cleanPath := strings.TrimSuffix(filter, "/*")
	parts := strings.Split(cleanPath, "/")

	t.mu.Lock()
	current := t.root

	for _, part := range parts {
		child, exists := current.Children[part]
		if !exists {
			child = NewTrieNode()
			current.Children[part] = child
		}
		current = child
	}

	current.Subs[sub] = qos
	targetNode := current
	t.mu.Unlock()

	sub.AddNode(filter, targetNode)
}

// RemoveSubscription removes one filter of sub; PopNode releases sub.mu before t.mu is taken.
func (t *Trie) RemoveSubscription(sub *SubscriberSession, filter string) {
	node := sub.PopNode(filter)
	if node == nil {
		return
	}

	t.mu.Lock()
	delete(node.Subs, sub)
	t.mu.Unlock()
}

// RemoveSubscriber removes every filter of sub, when its session ends.
func (t *Trie) RemoveSubscriber(sub *SubscriberSession) {
	nodes := sub.DrainNodes()
	if len(nodes) == 0 {
		return
	}

	t.mu.Lock()
	for _, node := range nodes {
		delete(node.Subs, sub)
	}
	t.mu.Unlock()
}

// Match returns each subscriber with a filter matching topic once, with the strongest matching qos capped at pubQoS.
func (t *Trie) Match(topic string, pubQoS protocol.QoS) map[*SubscriberSession]protocol.QoS {
	t.mu.RLock()
	defer t.mu.RUnlock()

	matches := make(map[*SubscriberSession]protocol.QoS)
	current := t.root
	remaining := topic

	for remaining != "" {
		part := remaining
		if idx := strings.IndexByte(remaining, '/'); idx >= 0 {
			part = remaining[:idx]
			remaining = remaining[idx+1:]
		} else {
			remaining = ""
		}

		child, ok := current.Children[part]
		if !ok {
			break
		}
		current = child

		for sub, qos := range current.Subs {
			effQoS := qos
			if pubQoS < effQoS {
				effQoS = pubQoS
			}
			if currentQoS, exists := matches[sub]; !exists || effQoS > currentQoS {
				matches[sub] = effQoS
			}
		}
	}

	return matches
}

// IsSubscribed reports whether sub has at least one active filter matching topic, without allocating a map.
func (t *Trie) IsSubscribed(sub *SubscriberSession, topic string) bool {
	t.mu.RLock()
	defer t.mu.RUnlock()

	current := t.root
	remaining := topic

	for remaining != "" {
		part := remaining
		if idx := strings.IndexByte(remaining, '/'); idx >= 0 {
			part = remaining[:idx]
			remaining = remaining[idx+1:]
		} else {
			remaining = ""
		}

		child, ok := current.Children[part]
		if !ok {
			return false
		}
		current = child

		if _, exists := current.Subs[sub]; exists {
			return true
		}
	}

	return false
}
