package subscriber

import (
	"cmp"
	"io"
	"slices"
	"time"

	"cc/common"
	"cc/protocol"
)

// runTimedActions sends each at entry at start + After, in After order with file order on ties, until stop closes or a write fails.
func runTimedActions(control io.Writer, start time.Time, actions []common.At, stop <-chan struct{}) {
	ordered := slices.Clone(actions)
	slices.SortStableFunc(ordered, func(first, second common.At) int { return cmp.Compare(first.After, second.After) })

	for _, action := range ordered {
		timer := time.NewTimer(time.Until(start.Add(action.After)))
		select {
		case <-stop:
			timer.Stop()
			return
		case <-timer.C:
		}

		var frame protocol.Control = protocol.Subscribe{Filter: action.Filter, QoS: action.QoS}
		if action.Unsubscribe {
			frame = protocol.Unsubscribe{Filter: action.Filter}
		}
		if err := protocol.WriteFrame(control, frame); err != nil {
			return
		}
	}
}
