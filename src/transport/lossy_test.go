package transport

import (
	"bytes"
	"math/rand/v2"
	"net"
	"sync"
	"time"
)

const reorderDelay = 5 * time.Millisecond

// lossySocket drops, duplicates or reorders (delays by reorderDelay) outgoing datagrams with the given probabilities.
type lossySocket struct {
	net.PacketConn
	drop, duplicate, reorder float64

	mutex  sync.Mutex // rand.Rand is not safe for concurrent use
	random *rand.Rand
}

func (socket *lossySocket) WriteTo(datagram []byte, address net.Addr) (int, error) {
	socket.mutex.Lock()
	drop := socket.random.Float64() < socket.drop
	duplicate := socket.random.Float64() < socket.duplicate
	reorder := socket.random.Float64() < socket.reorder
	socket.mutex.Unlock()

	switch {
	case drop:
		return len(datagram), nil
	case reorder:
		late := bytes.Clone(datagram) // the caller may reuse datagram
		time.AfterFunc(reorderDelay, func() { socket.PacketConn.WriteTo(late, address) })
		return len(datagram), nil
	}
	written, err := socket.PacketConn.WriteTo(datagram, address)
	if duplicate && err == nil {
		socket.PacketConn.WriteTo(datagram, address)
	}
	return written, err
}
