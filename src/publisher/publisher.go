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
	retransmissionTimeout    = 200 * time.Millisecond
	confirmationPollInterval = 20 * time.Millisecond
)

// eventSender is the part of transport.Conn this package uses, so tests can fake it.
type eventSender interface {
	Send(peer netip.AddrPort, data protocol.Data) error
	Unacked(peer netip.AddrPort) (int, time.Time)
}

// flowPublisher publishes flows to the broker, sharing one msg_id counter between them.
type flowPublisher struct {
	sender         eventSender
	brokerData     netip.AddrPort
	publicationLog *common.Log
	lastMsgID      atomic.Uint32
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

	// Retries last as long as drain, the time the assignment gives to retransmit
	connection := transport.New(socket, transport.Config{
		Window:     1,
		RTO:        retransmissionTimeout,
		MaxRetries: int(config.Drain / retransmissionTimeout),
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
	flowErrors := make([]error, len(configuredFlows))

	var running sync.WaitGroup
	for index, flow := range configuredFlows {
		running.Go(func() {
			flowErrors[index] = flows.publishFlow(flow)
		})
	}
	running.Wait()

	return errors.Join(flowErrors...)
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

// publish logs one message and hands it to transport, which retransmits it until confirmed.
func (flows *flowPublisher) publish(flow common.Flow) error {
	msgID := flows.lastMsgID.Add(1)

	if err := flows.publicationLog.Write(flow.Topic, msgID); err != nil {
		return err
	}

	return flows.sender.Send(flows.brokerData, protocol.Data{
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
