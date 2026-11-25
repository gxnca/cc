package common

import (
	"sync"
	"time"
)

// BundleHold is how long a sender whose link already has datagrams in flight waits for more publications, so they leave as one BUNDLE.
const BundleHold = 2 * time.Millisecond

// WaitUntil waits on cond, whose lock the caller holds, until ready reports true or deadline passes.
func WaitUntil(cond *sync.Cond, deadline time.Time, ready func() bool) {
	// sync.Cond has no timeout, so a timer wakes the wait at the deadline
	wake := time.AfterFunc(time.Until(deadline), func() {
		cond.L.Lock()
		cond.Broadcast()
		cond.L.Unlock()
	})
	defer wake.Stop()

	for !ready() && time.Now().Before(deadline) {
		cond.Wait()
	}
}
