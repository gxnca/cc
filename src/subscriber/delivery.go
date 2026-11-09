package subscriber

import (
	"cc/common"
	"cc/protocol"
)

// publicationKey identifies one publication end to end; msg_id alone is not enough because each publisher counts from 1.
type publicationKey struct {
	topic string
	msgID uint32
}

// deliveryRecorder writes delivered publications to the log; only the Serve goroutine uses it, so it needs no lock.
type deliveryRecorder struct {
	deliveryLog *common.Log
	seenG2      map[publicationKey]struct{}
}

// newDeliveryRecorder returns a recorder that has seen nothing yet.
func newDeliveryRecorder(deliveryLog *common.Log) *deliveryRecorder {
	return &deliveryRecorder{deliveryLog: deliveryLog, seenG2: make(map[publicationKey]struct{})}
}

// deliver logs publication, except a G2 publication already seen; G1 keeps no state, so a G1 duplicate is logged again.
func (recorder *deliveryRecorder) deliver(publication protocol.Data) error {
	if publication.QoS == protocol.G2 {
		key := publicationKey{topic: publication.Topic, msgID: publication.MsgID}
		if _, alreadySeen := recorder.seenG2[key]; alreadySeen {
			return nil
		}
		recorder.seenG2[key] = struct{}{}
	}

	return recorder.deliveryLog.Write(publication.Topic, publication.MsgID)
}
