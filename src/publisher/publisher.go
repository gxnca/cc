package publisher

import (
	"errors"
	"fmt"
	"net"
	"net/netip"
	"sync"
	"sync/atomic"
	"time"

	"cc/common"
	"cc/protocol"
	"cc/transport"
)

const (
	confirmationPollInterval = 20 * time.Millisecond
)

// eventSender is the part of transport.Conn this package uses, so tests can fake it.
type eventSender interface {
	Send(peer netip.AddrPort, data protocol.Data) error
	SendBatch(peer netip.AddrPort, batch []protocol.Data) error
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

type logEntry struct {
	topic string
	msgID uint32
}

// publisherOutbox is an unbounded thread-safe FIFO queue for outgoing publications.
type publisherOutbox struct {
	mu           sync.Mutex
	items        []protocol.Data
	queueChanged *sync.Cond
	closed       bool
	err          error
}

func newPublisherOutbox() *publisherOutbox {
	o := &publisherOutbox{}
	o.queueChanged = sync.NewCond(&o.mu)
	return o
}

func (o *publisherOutbox) Enqueue(data protocol.Data) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.err != nil {
		return o.err
	}
	if o.closed {
		return errors.New("outbox closed")
	}
	o.items = append(o.items, data)
	o.queueChanged.Signal()
	return nil
}

func (o *publisherOutbox) DequeueBatch(maxBytes int) ([]protocol.Data, bool) {
	o.mu.Lock()
	defer o.mu.Unlock()

	for len(o.items) == 0 && !o.closed && o.err == nil {
		o.queueChanged.Wait()
	}
	if o.err != nil {
		return nil, false
	}
	if len(o.items) == 0 && o.closed {
		return nil, false
	}

	totalBytes := 7 // bundle header length
	var count int
	for _, item := range o.items {
		itemBytes := 8 + len(item.Topic) + len(item.Payload)
		if count > 0 && totalBytes+itemBytes > maxBytes {
			break
		}
		totalBytes += itemBytes
		count++
	}

	batch := make([]protocol.Data, count)
	for i := 0; i < count; i++ {
		batch[i] = o.items[i]
		o.items[i] = protocol.Data{} // clear reference for GC
	}
	o.items = o.items[count:]
	return batch, true
}

func (o *publisherOutbox) Close() {
	o.mu.Lock()
	defer o.mu.Unlock()
	if !o.closed {
		o.closed = true
		o.queueChanged.Broadcast()
	}
}

func (o *publisherOutbox) SetError(err error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.err == nil {
		o.err = err
		o.items = nil
		o.queueChanged.Broadcast()
	}
}

func (o *publisherOutbox) Err() error {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.err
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
	publishError := flows.publishAll(config.Publish)
	if publishError == nil {
		waitForConfirmation(flows.sender, flows.brokerData, config.Drain)
	}

	select {
	case err := <-serveFailure:
		return fmt.Errorf("event read loop: %w", err)
	default:
		return publishError
	}
}

// publishAll runs every flow at the same time and returns once all have finished.
func (flows *flowPublisher) publishAll(configuredFlows []common.Flow) error {
	outbox := newPublisherOutbox()
	flows.outbox = outbox

	logChan := make(chan logEntry, 5000)
	var loggerGroup sync.WaitGroup
	loggerGroup.Add(1)
	go func() {
		defer loggerGroup.Done()
		for entry := range logChan {
			_ = flows.publicationLog.Write(entry.topic, entry.msgID)
		}
	}()

	dispatcherDone := make(chan error, 1)
	go func() {
		dispatcherDone <- flows.runDispatcher(outbox, logChan)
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
	dispatchErr := <-dispatcherDone

	close(logChan)
	loggerGroup.Wait()

	var allErrors []error
	for _, err := range flowErrors {
		if err != nil {
			allErrors = append(allErrors, err)
		}
	}
	if len(allErrors) == 0 && dispatchErr != nil {
		allErrors = append(allErrors, dispatchErr)
	}
	return errors.Join(allErrors...)
}

// runDispatcher drains publications from outbox in opportunistic batches, sends them via transport,
// and passes sent items to the dedicated logger goroutine.
func (flows *flowPublisher) runDispatcher(outbox *publisherOutbox, logChan chan<- logEntry) error {
	for {
		batch, ok := outbox.DequeueBatch(1350)
		if !ok {
			return nil
		}
		err := flows.sender.SendBatch(flows.brokerData, batch)
		if err != nil {
			outbox.SetError(err)
			return err
		}
		for _, item := range batch {
			logChan <- logEntry{topic: item.Topic, msgID: item.MsgID}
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

// publish queues one message in the outbox, which bundles and sends opportunistically.
func (flows *flowPublisher) publish(flow common.Flow) error {
	if flows.outbox == nil {
		flows.outbox = newPublisherOutbox()
	}
	if err := flows.outbox.Err(); err != nil {
		return err
	}

	msgID := flows.lastMsgID.Add(1)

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
