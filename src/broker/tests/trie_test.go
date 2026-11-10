package tests

import (
	"fmt"
	"net"
	"net/netip"
	"sync"
	"testing"

	"cc/broker"
	"cc/protocol"
)

// helper to create a dummy subscriber session for trie tests
func createDummySub(id string) (*broker.SubscriberSession, func()) {
	c1, c2 := net.Pipe()
	addr := netip.MustParseAddrPort("127.0.0.1:9000")
	sub := broker.NewSubscriberSession(id, c1, addr)
	cleanup := func() {
		c1.Close()
		c2.Close()
	}
	return sub, cleanup
}

// TestTrie_ExactMatch verifies exact topic matching.
func TestTrie_ExactMatch(t *testing.T) {
	trie := broker.NewTrie()
	sub, cleanup := createDummySub("sub1")
	defer cleanup()

	trie.AddSubscription(sub, "north/station1/temp", protocol.G1)

	// Matching exact topic
	matches := trie.Match("north/station1/temp", protocol.G1)
	if len(matches) != 1 {
		t.Fatalf("expected 1 match, got %d", len(matches))
	}
	if matches[sub] != protocol.G1 {
		t.Fatalf("expected QoS G1, got %v", matches[sub])
	}

	// Non-matching topic
	noMatches := trie.Match("north/station1/hum", protocol.G1)
	if len(noMatches) != 0 {
		t.Fatalf("expected 0 matches, got %d", len(noMatches))
	}
}

// TestTrie_Wildcards verifies 2nd level (station/*) and 1st level (region/*) wildcards.
func TestTrie_Wildcards(t *testing.T) {
	trie := broker.NewTrie()
	subStation, clean1 := createDummySub("subStation")
	defer clean1()
	subRegion, clean2 := createDummySub("subRegion")
	defer clean2()

	trie.AddSubscription(subStation, "north/station1/*", protocol.G2)
	trie.AddSubscription(subRegion, "north/*", protocol.G1)

	// Publication to north/station1/temp: should match BOTH subStation and subRegion
	matches := trie.Match("north/station1/temp", protocol.G2)
	if len(matches) != 2 {
		t.Fatalf("expected 2 matches, got %d", len(matches))
	}
	if matches[subStation] != protocol.G2 {
		t.Fatalf("expected subStation QoS G2, got %v", matches[subStation])
	}
	if matches[subRegion] != protocol.G1 {
		t.Fatalf("expected subRegion QoS G1, got %v", matches[subRegion])
	}

	// Publication to north/station2/temp: should ONLY match subRegion
	matches2 := trie.Match("north/station2/temp", protocol.G2)
	if len(matches2) != 1 || matches2[subRegion] != protocol.G1 {
		t.Fatalf("expected only subRegion to match north/station2/temp")
	}

	// Publication to south/station1/temp: matches neither
	matches3 := trie.Match("south/station1/temp", protocol.G2)
	if len(matches3) != 0 {
		t.Fatalf("expected 0 matches for south, got %d", len(matches3))
	}
}

// TestTrie_OverlappingFiltersDeduplication tests that overlapping filters
// on the SAME subscriber yield exactly ONE delivery.
func TestTrie_OverlappingFiltersDeduplication(t *testing.T) {
	trie := broker.NewTrie()
	sub, cleanup := createDummySub("sub1")
	defer cleanup()

	// Subscribed to 3 overlapping filters
	trie.AddSubscription(sub, "north/*", protocol.G1)
	trie.AddSubscription(sub, "north/station1/*", protocol.G1)
	trie.AddSubscription(sub, "north/station1/temp", protocol.G2)

	// A publication to north/station1/temp matches all 3 filters
	matches := trie.Match("north/station1/temp", protocol.G2)

	// Deduplication: MUST return exactly ONE entry for sub
	if len(matches) != 1 {
		t.Fatalf("expected exactly 1 match (deduplicated), got %d", len(matches))
	}

	// Strongest QoS resolution: G2 from exact topic vs G1 from wildcards
	if matches[sub] != protocol.G2 {
		t.Fatalf("expected effective QoS G2, got %v", matches[sub])
	}
}

// TestTrie_EffectiveQoSResolution verifies QoS calculation:
// effQoS = min(max(subMatchingQoS), pubQoS)
func TestTrie_EffectiveQoSResolution(t *testing.T) {
	trie := broker.NewTrie()
	sub, cleanup := createDummySub("sub1")
	defer cleanup()

	trie.AddSubscription(sub, "north/station1/temp", protocol.G2)

	// Case 1: sub has G2, publisher sends with G1 -> effective QoS MUST be G1 (capped by pub)
	m1 := trie.Match("north/station1/temp", protocol.G1)
	if m1[sub] != protocol.G1 {
		t.Fatalf("expected QoS capped at G1, got %v", m1[sub])
	}

	// Case 2: sub has G2, publisher sends with G2 -> effective QoS G2
	m2 := trie.Match("north/station1/temp", protocol.G2)
	if m2[sub] != protocol.G2 {
		t.Fatalf("expected QoS G2, got %v", m2[sub])
	}
}

// TestTrie_RemoveSubscription verifies removal of a single filter.
func TestTrie_RemoveSubscription(t *testing.T) {
	trie := broker.NewTrie()
	sub, cleanup := createDummySub("sub1")
	defer cleanup()

	trie.AddSubscription(sub, "north/*", protocol.G1)
	trie.AddSubscription(sub, "north/station1/temp", protocol.G2)

	// Remove specific filter
	trie.RemoveSubscription(sub, "north/station1/temp")

	// Matching exact topic: should still match "north/*" with QoS G1
	matches := trie.Match("north/station1/temp", protocol.G2)
	if len(matches) != 1 || matches[sub] != protocol.G1 {
		t.Fatalf("expected match on remaining north/* with QoS G1, got %+v", matches)
	}

	// Remove "north/*"
	trie.RemoveSubscription(sub, "north/*")
	matchesEmpty := trie.Match("north/station1/temp", protocol.G2)
	if len(matchesEmpty) != 0 {
		t.Fatalf("expected 0 matches after removing all subscriptions, got %d", len(matchesEmpty))
	}

	// Cancelling a filter the subscriber no longer has must do nothing
	trie.RemoveSubscription(sub, "north/*")
}

// TestTrie_RemoveSubscriber verifies clean complete subscriber removal in O(1).
func TestTrie_RemoveSubscriber(t *testing.T) {
	trie := broker.NewTrie()
	sub, cleanup := createDummySub("sub1")
	defer cleanup()

	trie.AddSubscription(sub, "north/*", protocol.G1)
	trie.AddSubscription(sub, "north/station1/*", protocol.G2)
	trie.AddSubscription(sub, "north/station2/temp", protocol.G1)

	// Complete subscriber disconnect / eviction
	trie.RemoveSubscriber(sub)

	// None of the previous filters should match
	if len(trie.Match("north/station1/temp", protocol.G2)) != 0 {
		t.Fatalf("expected 0 matches after RemoveSubscriber")
	}
	if len(trie.Match("north/station2/temp", protocol.G2)) != 0 {
		t.Fatalf("expected 0 matches after RemoveSubscriber")
	}
}

// TestTrie_Concurrency verifies thread safety under parallel writes and reads.
func TestTrie_Concurrency(t *testing.T) {
	trie := broker.NewTrie()
	var wg sync.WaitGroup

	numSubs := 20
	subs := make([]*broker.SubscriberSession, numSubs)
	for i := 0; i < numSubs; i++ {
		sub, clean := createDummySub(fmt.Sprintf("sub%d", i))
		defer clean()
		subs[i] = sub
	}

	// Concurrent subscription updates
	for i := 0; i < numSubs; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			filter := fmt.Sprintf("region%d/*", idx%3)
			trie.AddSubscription(subs[idx], filter, protocol.G1)
		}(i)
	}

	// Concurrent topic matches
	for i := 0; i < numSubs; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			topic := fmt.Sprintf("region%d/st1/temp", idx%3)
			_ = trie.Match(topic, protocol.G2)
		}(i)
	}

	wg.Wait()
}

// TestTrie_IsSubscribed verifies fast boolean subscription check.
func TestTrie_IsSubscribed(t *testing.T) {
	trie := broker.NewTrie()
	sub1, clean1 := createDummySub("sub1")
	defer clean1()
	sub2, clean2 := createDummySub("sub2")
	defer clean2()

	trie.AddSubscription(sub1, "north/*", protocol.G1)
	trie.AddSubscription(sub2, "north/station1/temp", protocol.G2)

	// sub1 matches via wildcard
	if !trie.IsSubscribed(sub1, "north/station1/temp") {
		t.Fatalf("expected sub1 to be subscribed via wildcard")
	}
	if !trie.IsSubscribed(sub1, "north/station2/humidity") {
		t.Fatalf("expected sub1 to be subscribed to station2 via wildcard")
	}
	if trie.IsSubscribed(sub1, "south/station1/temp") {
		t.Fatalf("expected sub1 to NOT be subscribed to south")
	}

	// sub2 matches exact only
	if !trie.IsSubscribed(sub2, "north/station1/temp") {
		t.Fatalf("expected sub2 to be subscribed to exact topic")
	}
	if trie.IsSubscribed(sub2, "north/station1/humidity") {
		t.Fatalf("expected sub2 to NOT be subscribed to humidity")
	}

	// After removing sub2
	trie.RemoveSubscription(sub2, "north/station1/temp")
	if trie.IsSubscribed(sub2, "north/station1/temp") {
		t.Fatalf("expected sub2 to NOT be subscribed after removal")
	}
}
