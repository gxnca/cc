package broker

import (
	"errors"
	"net/netip"
	"slices"
	"sync"
	"time"

	"cc/protocol"
)

// fakeTransport records sent datagrams and reports unacked state set by the test.
type fakeTransport struct {
	mutex   sync.Mutex
	batches [][]protocol.Data
	unacked map[netip.AddrPort]unackedState
	closed  bool

	windowReached chan struct{} // closed when the next WaitForWindow starts
	windowRelease chan struct{} // closing it ends that WaitForWindow
}

type unackedState struct {
	count       int
	silentSince time.Time
}

func newFakeTransport() *fakeTransport {
	return &fakeTransport{unacked: map[netip.AddrPort]unackedState{}}
}

func (fake *fakeTransport) AddPeer(peer netip.AddrPort)    {}
func (fake *fakeTransport) RemovePeer(peer netip.AddrPort) {}

// SendBatch encodes like the real transport, so invalid datagrams fail here too, and records the batch.
func (fake *fakeTransport) SendBatch(peer netip.AddrPort, batch []protocol.Data) error {
	for _, publication := range batch {
		if _, err := publication.Encode(); err != nil {
			return err
		}
	}
	fake.mutex.Lock()
	defer fake.mutex.Unlock()
	if fake.closed {
		return errors.New("transport closed")
	}
	fake.batches = append(fake.batches, append([]protocol.Data(nil), batch...))
	return nil
}

// HoldNextWindowWait makes the next WaitForWindow block; it returns the channels described on the struct.
func (fake *fakeTransport) HoldNextWindowWait() (reached, release chan struct{}) {
	fake.mutex.Lock()
	defer fake.mutex.Unlock()
	fake.windowReached = make(chan struct{})
	fake.windowRelease = make(chan struct{})
	return fake.windowReached, fake.windowRelease
}

func (fake *fakeTransport) WaitForWindow(peer netip.AddrPort) error {
	fake.mutex.Lock()
	reached, release := fake.windowReached, fake.windowRelease
	fake.windowReached, fake.windowRelease = nil, nil
	fake.mutex.Unlock()

	if reached != nil {
		close(reached)
		<-release
	}
	return nil
}

func (fake *fakeTransport) Unacked(peer netip.AddrPort) (int, time.Time) {
	fake.mutex.Lock()
	defer fake.mutex.Unlock()
	state := fake.unacked[peer]
	return state.count, state.silentSince
}

func (fake *fakeTransport) Close() error {
	fake.mutex.Lock()
	defer fake.mutex.Unlock()
	fake.closed = true
	return nil
}

// SentData returns every publication sent so far, in order.
func (fake *fakeTransport) SentData() []protocol.Data {
	return slices.Concat(fake.SentBatches()...)
}

// SentBatches returns a copy of every batch sent so far.
func (fake *fakeTransport) SentBatches() [][]protocol.Data {
	fake.mutex.Lock()
	defer fake.mutex.Unlock()
	return slices.Clone(fake.batches)
}

// SetUnacked sets what Unacked reports for peer.
func (fake *fakeTransport) SetUnacked(peer netip.AddrPort, count int, silentSince time.Time) {
	fake.mutex.Lock()
	defer fake.mutex.Unlock()
	fake.unacked[peer] = unackedState{count, silentSince}
}
