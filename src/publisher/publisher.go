package publisher

import (
	"errors"
	"fmt"
	"net"
	"net/netip"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"cc/common"
	"cc/protocol"
	"cc/transport"
)

const confirmationPollInterval = 20 * time.Millisecond

// eventSender is the part of transport.Conn this package uses, so tests can fake it.
type eventSender interface {
	SendBatch(peer netip.AddrPort, batch []protocol.Data) error
	WaitForWindow(peer netip.AddrPort) error
	Unacked(peer netip.AddrPort) (int, time.Time)
}

// flowPublisher publishes flows to the broker, sharing one msg_id counter between them.
type flowPublisher struct {
	sender         eventSender
	brokerData     netip.AddrPort
	publicationLog *common.Log
	lastMsgID      atomic.Uint32
	outbox         *publisherOutbox
}

// publisherOutbox queues publications between the flows and the dispatcher, so publications waiting for the window or the hold go out together as one BUNDLE.
type publisherOutbox struct {
	mutex        sync.Mutex
	queue        []protocol.Data
	queuedAt     []time.Time // when each queued publication was enqueued
	queueChanged *sync.Cond
	closed       bool
	err          error         // first send failure; once set, the queue is dropped and Enqueue fails
	hold         time.Duration // see WaitForBundle; common.BundleHold outside tests
}

func newPublisherOutbox() *publisherOutbox {
	outbox := &publisherOutbox{hold: common.BundleHold}
	outbox.queueChanged = sync.NewCond(&outbox.mutex)
	return outbox
}

func (outbox *publisherOutbox) Enqueue(publication protocol.Data) error {
	outbox.mutex.Lock()
	defer outbox.mutex.Unlock()
	if outbox.err != nil {
		return outbox.err
	}
	if outbox.closed {
		return errors.New("outbox closed")
	}
	outbox.queue = append(outbox.queue, publication)
	outbox.queuedAt = append(outbox.queuedAt, time.Now())
	outbox.queueChanged.Signal()
	return nil
}

// WaitForBundle blocks until something is queued; then, if linkBusy, until the oldest queued publication has waited hold, more than one BUNDLE is queued or the outbox closes. False once closed and empty, or after a send failure.
func (outbox *publisherOutbox) WaitForBundle(linkBusy func() bool) bool {
	outbox.mutex.Lock()
	defer outbox.mutex.Unlock()

	for len(outbox.queue) == 0 && !outbox.closed && outbox.err == nil {
		outbox.queueChanged.Wait()
	}
	if outbox.err != nil || len(outbox.queue) == 0 {
		return false
	}
	// An idle link sends at once; a busy one would get a lone publication now and a full BUNDLE an RTT later, so it waits briefly to fill this one
	if linkBusy() {
		common.WaitUntil(outbox.queueChanged, outbox.queuedAt[0].Add(outbox.hold), func() bool {
			return outbox.err != nil || outbox.closed || 1+protocol.BundleFit(outbox.queue[0], outbox.queue[1:]) < len(outbox.queue)
		})
	}
	return outbox.err == nil
}

// DequeueBundle blocks until something is queued and returns the oldest publications that fit in one BUNDLE; false once closed and empty, or after a send failure.
func (outbox *publisherOutbox) DequeueBundle() ([]protocol.Data, bool) {
	outbox.mutex.Lock()
	defer outbox.mutex.Unlock()

	for len(outbox.queue) == 0 && !outbox.closed && outbox.err == nil {
		outbox.queueChanged.Wait()
	}
	if outbox.err != nil || len(outbox.queue) == 0 {
		return nil, false
	}

	fitting := 1 + protocol.BundleFit(outbox.queue[0], outbox.queue[1:])
	bundle := slices.Clone(outbox.queue[:fitting])
	clear(outbox.queue[:fitting]) // lets the payloads be freed while the queue lives on
	outbox.queue = outbox.queue[fitting:]
	outbox.queuedAt = outbox.queuedAt[fitting:]
	return bundle, true
}

func (outbox *publisherOutbox) Close() {
	outbox.mutex.Lock()
	defer outbox.mutex.Unlock()
	outbox.closed = true
	outbox.queueChanged.Broadcast()
}

func (outbox *publisherOutbox) SetError(err error) {
	outbox.mutex.Lock()
	defer outbox.mutex.Unlock()
	if outbox.err == nil {
		outbox.err = err
		outbox.queue = nil
		outbox.queuedAt = nil
		outbox.queueChanged.Broadcast()
	}
}

func (outbox *publisherOutbox) Err() error {
	outbox.mutex.Lock()
	defer outbox.mutex.Unlock()
	return outbox.err
}

// Run opens a session with the broker, publishes every flow and waits for the confirmations.
func Run(id, configPath string) error {
	config, err := common.LoadConfig(configPath)
	if err != nil {
		return err
	}

	publicationLog, err := common.OpenLog(config.Log, id)
	if err != nil {
		return err
	}
	defer publicationLog.Close()

	socket, err := net.ListenPacket("udp4", ":0")
	if err != nil {
		return err
	}

	// Retransmissions run autonomously until ACK arrives or drain deadline passes
	connection := transport.New(socket, transport.Config{
		MaxRetries: transport.UnlimitedRetries,
	})
	defer connection.Close()

	serveFailure := make(chan error, 1)
	go func() {
		// Failure first, then Close: a Send unblocked by Close must find the real cause
		if err := connection.Serve(func(netip.AddrPort, protocol.Data) {}); err != nil {
			serveFailure <- err
			connection.Close()
		}
	}()

	control, brokerData, err := transport.Dial(config.BrokerControl, protocol.RolePublisher, id, connection)
	if err != nil {
		return err
	}
	defer control.Close()

	time.Sleep(config.StartAfter)

	flows := flowPublisher{sender: connection, brokerData: brokerData, publicationLog: publicationLog}
	if err := flows.publishAndConfirm(config, serveFailure); err != nil {
		return err
	}

	// Everything is already published, and the session ends with the process anyway
	_ = protocol.WriteFrame(control, protocol.Bye{})
	return nil
}

// publishAndConfirm publishes every flow and waits for the confirmations; a failed event read loop outranks any other error, since it is the cause.
func (flows *flowPublisher) publishAndConfirm(config common.Config, serveFailure <-chan error) error {
	publishError := flows.publishAll(config.Publish, config.Drain)

	select {
	case err := <-serveFailure:
		return fmt.Errorf("event read loop: %w", err)
	default:
		return publishError
	}
}

// publishAll runs every flow at the same time, then waits at most drain from the last publication for the queued ones to be sent and confirmed.
// A silent broker keeps the dispatcher blocked on a full window, so it is not awaited past drain; closing the transport unblocks it.
func (flows *flowPublisher) publishAll(configuredFlows []common.Flow, drain time.Duration) error {
	outbox := newPublisherOutbox()
	flows.outbox = outbox

	dispatcherDone := make(chan error, 1)
	go func() {
		dispatcherDone <- flows.runDispatcher(outbox)
	}()

	flowErrors := make([]error, len(configuredFlows))

	var running sync.WaitGroup
	for index, flow := range configuredFlows {
		running.Go(func() {
			flowErrors[index] = flows.publishFlow(flow)
		})
	}
	running.Wait()

	outbox.Close()
	drainDeadline := time.Now().Add(drain)

	var dispatchErr error
	select {
	case dispatchErr = <-dispatcherDone:
	case <-time.After(drain):
	}

	var allErrors []error
	for _, err := range flowErrors {
		if err != nil {
			allErrors = append(allErrors, err)
		}
	}
	if len(allErrors) == 0 && dispatchErr != nil {
		allErrors = append(allErrors, dispatchErr)
	}
	if len(allErrors) > 0 {
		return errors.Join(allErrors...)
	}

	waitForConfirmation(flows.sender, flows.brokerData, time.Until(drainDeadline))
	return nil
}

// runDispatcher sends what the outbox holds, one BUNDLE at a time, until it is closed and empty; it takes the BUNDLE only after the window wait, so what queues meanwhile goes in it.
func (flows *flowPublisher) runDispatcher(outbox *publisherOutbox) error {
	linkBusy := func() bool {
		inFlight, _ := flows.sender.Unacked(flows.brokerData)
		return inFlight > 0
	}
	for {
		if !outbox.WaitForBundle(linkBusy) {
			return nil
		}
		if err := flows.sender.WaitForWindow(flows.brokerData); err != nil {
			outbox.SetError(err)
			return err
		}
		bundle, ok := outbox.DequeueBundle()
		if !ok {
			return nil
		}
		if err := flows.sender.SendBatch(flows.brokerData, bundle); err != nil {
			outbox.SetError(err)
			return err
		}
	}
}

// publishFlow publishes count messages of one flow, one every 1/rate seconds.
func (flows *flowPublisher) publishFlow(flow common.Flow) error {
	ticker := time.NewTicker(time.Duration(float64(time.Second) / flow.Rate))
	defer ticker.Stop()

	for published := range flow.Count {
		if published > 0 {
			<-ticker.C
		}
		if err := flows.publish(flow); err != nil {
			return err
		}
	}
	return nil
}

// publish logs one message before queueing it, so the log line exists before any copy can reach a subscriber.
func (flows *flowPublisher) publish(flow common.Flow) error {
	if err := flows.outbox.Err(); err != nil {
		return err
	}

	msgID := flows.lastMsgID.Add(1)

	if err := flows.publicationLog.Write(flow.Topic, msgID); err != nil {
		return err
	}

	return flows.outbox.Enqueue(protocol.Data{
		QoS:     flow.QoS,
		MsgID:   msgID,
		Topic:   flow.Topic,
		Payload: syntheticPayload(msgID),
	})
}

// syntheticPayload builds a small reading, so every datagram stays far below one MTU.
func syntheticPayload(msgID uint32) []byte {
	return fmt.Appendf(nil, "reading=%d", msgID)
}

// waitForConfirmation returns once nothing is pending or drain has passed.
func waitForConfirmation(sender eventSender, brokerData netip.AddrPort, drain time.Duration) {
	deadline := time.Now().Add(drain)
	for time.Now().Before(deadline) {
		if pending, _ := sender.Unacked(brokerData); pending == 0 {
			return
		}
		time.Sleep(confirmationPollInterval)
	}
}
