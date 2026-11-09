package subscriber

import (
	"fmt"
	"net"
	"net/netip"
	"sync"
	"time"

	"cc/common"
	"cc/protocol"
	"cc/transport"
)

// Run opens a session with the broker, subscribes, runs the at actions, logs every delivery until duration has passed since process start, then sends BYE.
func Run(id, configPath string) error {
	start := time.Now()

	config, err := common.LoadConfig(configPath)
	if err != nil {
		return err
	}

	deliveryLog, err := common.OpenLog(config.Log, id)
	if err != nil {
		return err
	}
	defer deliveryLog.Close()

	socket, err := net.ListenPacket("udp4", ":0")
	if err != nil {
		return err
	}

	// The subscriber never sends DATA, so window and retransmission settings are unused
	connection := transport.New(socket, transport.Config{})
	defer connection.Close()

	failure := make(chan error, 1)
	reportFailure := func(err error) {
		select {
		case failure <- err:
		default:
		}
	}

	recorder := newDeliveryRecorder(deliveryLog)
	go func() {
		err := connection.Serve(func(_ netip.AddrPort, publication protocol.Data) {
			if err := recorder.deliver(publication); err != nil {
				reportFailure(fmt.Errorf("delivery log: %w", err))
			}
		})
		if err != nil {
			reportFailure(fmt.Errorf("event read loop: %w", err))
		}
	}()

	control, _, err := transport.Dial(config.BrokerControl, protocol.RoleSubscriber, id, connection)
	if err != nil {
		return err
	}
	defer control.Close()
	brokerEndedSession := watchSessionEnd(control)

	for _, subscription := range config.Subscribe {
		if err := protocol.WriteFrame(control, protocol.Subscribe{Filter: subscription.Filter, QoS: subscription.QoS}); err != nil {
			return err
		}
	}

	stop := make(chan struct{})
	actionsFinished := make(chan struct{})
	go func() {
		defer close(actionsFinished)
		runTimedActions(control, start, config.At, stop)
	}()
	// Stops the scheduler and waits for it, so no SUBSCRIBE can follow BYE
	stopActions := sync.OnceFunc(func() {
		close(stop)
		<-actionsFinished
	})
	defer stopActions()

	durationEnd := time.After(config.Duration - time.Since(start))
	select {
	case <-durationEnd:
	case err := <-failure:
		return err
	case <-brokerEndedSession:
		// Nothing published after the session closed may be logged, but the process still ends at duration
		connection.Close()
		stopActions()
		<-durationEnd
		return nil
	}

	stopActions()
	// The session ends with the process anyway
	_ = protocol.WriteFrame(control, protocol.Bye{})
	return nil
}

// watchSessionEnd returns a channel closed when the broker ends the session: eviction, shutdown or its own BYE.
func watchSessionEnd(control net.Conn) <-chan struct{} {
	ended := make(chan struct{})
	go func() {
		defer close(ended)
		for {
			frame, err := protocol.ReadFrame(control)
			if err != nil {
				return
			}
			if _, isBye := frame.(protocol.Bye); isBye {
				return
			}
		}
	}()
	return ended
}
