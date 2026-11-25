package protocol

import (
	"bytes"
	"encoding/binary"
	"fmt"
)

// EventCast message types, 1..15; they are wire values, so never renumber them.
const (
	typeData   uint8 = 1
	typeAck    uint8 = 2
	typeBundle uint8 = 3
)

const (
	dataHeaderLength         = 10
	ackLength                = 6
	bundleHeaderLength       = 8 // type(1) seq(4) count(2) topic_count(1)
	bundleRecordHeaderLength = 8 // qos(1) msg_id(4) topic_index(1) payload_len(2)

	// MaxBundleLength keeps a BUNDLE well under the 1472 bytes of UDP payload a 1500-byte MTU allows, so it is never fragmented.
	MaxBundleLength = 1350

	// maxDatagramLength is the largest UDP payload over IPv4 (65535 - 20 IP - 8 UDP).
	maxDatagramLength = 65507
)

// Event is Data, Ack or Bundle; the unexported method seals it.
type Event interface {
	isEvent()
}

// Data carries one publication; Seq is per hop, MsgID is end to end.
type Data struct {
	QoS     QoS
	Seq     uint32
	MsgID   uint32
	Topic   string
	Payload []byte
}

// AckBitmapSeqs is how many seqs before an ACK's Seq its Received bitmap reports.
const AckBitmapSeqs = 8

// Ack confirms the Data or Bundle with the same Seq; bit i of Received is set when the receiver also has Seq-1-i, so a lost ACK is covered by a later one.
type Ack struct {
	Seq      uint32
	Received uint8
}

// Bundle carries several publications in one datagram, with one Seq for all of them; each topic goes once in a table and records refer to it by index.
type Bundle struct {
	Seq   uint32
	Items []Data
}

// BundleFit returns how many of next, in order, fit in one BUNDLE after first without passing MaxBundleLength.
func BundleFit(first Data, next []Data) int {
	tableTopics := map[string]bool{first.Topic: true}
	bundleLength := bundleHeaderLength + bundleRecordLength(first, true)
	for fitting, publication := range next {
		newTopic := !tableTopics[publication.Topic]
		tableTopics[publication.Topic] = true
		bundleLength += bundleRecordLength(publication, newTopic)
		if bundleLength > MaxBundleLength {
			return fitting
		}
	}
	return len(next)
}

// bundleRecordLength is what a record adds to a BUNDLE: its own bytes, plus its topic's table entry when the topic is new to the bundle.
func bundleRecordLength(data Data, newTopic bool) int {
	recordLength := bundleRecordHeaderLength + len(data.Payload)
	if newTopic {
		recordLength += 1 + len(data.Topic)
	}
	return recordLength
}

func (Data) isEvent()   {}
func (Ack) isEvent()    {}
func (Bundle) isEvent() {}

// Encode builds the DATA datagram; it fails for an invalid QoS, a topic over 255 bytes or a datagram too big for UDP.
func (data Data) Encode() ([]byte, error) {
	if !data.QoS.valid() {
		return nil, fmt.Errorf("protocol: DATA with qos %d", data.QoS)
	}

	if len(data.Topic) > 255 {
		return nil, fmt.Errorf("protocol: topic of %d bytes, max 255", len(data.Topic))
	}

	datagramLength := dataHeaderLength + len(data.Topic) + len(data.Payload)
	if datagramLength > maxDatagramLength {
		return nil, fmt.Errorf("protocol: DATA of %d bytes, max %d", datagramLength, maxDatagramLength)
	}

	datagram := make([]byte, 0, datagramLength)
	datagram = append(datagram, packTypeByte(typeData, noRole, data.QoS))
	datagram = binary.BigEndian.AppendUint32(datagram, data.Seq)
	datagram = binary.BigEndian.AppendUint32(datagram, data.MsgID)
	datagram = append(datagram, byte(len(data.Topic)))
	datagram = append(datagram, data.Topic...)

	return append(datagram, data.Payload...), nil
}

// Encode builds the 6-byte ACK datagram.
func (ack Ack) Encode() []byte {
	datagram := make([]byte, 0, ackLength)
	datagram = append(datagram, packTypeByte(typeAck, noRole, noQoS))
	datagram = binary.BigEndian.AppendUint32(datagram, ack.Seq)

	return append(datagram, ack.Received)
}

// Encode builds the BUNDLE datagram, numbering topics in order of first use; it fails for an invalid QoS, a topic over 255 bytes, over 255 distinct topics or a datagram too big for UDP.
func (bundle Bundle) Encode() ([]byte, error) {
	if len(bundle.Items) > 65535 {
		return nil, fmt.Errorf("protocol: BUNDLE has %d items, max 65535", len(bundle.Items))
	}
	topicIndex := map[string]int{}
	var topics []string
	datagramLength := bundleHeaderLength
	for _, item := range bundle.Items {
		if !item.QoS.valid() {
			return nil, fmt.Errorf("protocol: BUNDLE item with invalid qos %d", item.QoS)
		}
		if len(item.Topic) > 255 {
			return nil, fmt.Errorf("protocol: BUNDLE item topic length %d, max 255", len(item.Topic))
		}
		if len(item.Payload) > 65535 {
			return nil, fmt.Errorf("protocol: BUNDLE item payload length %d, max 65535", len(item.Payload))
		}
		_, known := topicIndex[item.Topic]
		if !known {
			topicIndex[item.Topic] = len(topics)
			topics = append(topics, item.Topic)
		}
		datagramLength += bundleRecordLength(item, !known)
	}
	if len(topics) > 255 {
		return nil, fmt.Errorf("protocol: BUNDLE has %d distinct topics, max 255", len(topics))
	}
	if datagramLength > maxDatagramLength {
		return nil, fmt.Errorf("protocol: BUNDLE of %d bytes, max %d", datagramLength, maxDatagramLength)
	}

	datagram := make([]byte, 0, datagramLength)
	datagram = append(datagram, packTypeByte(typeBundle, noRole, noQoS))
	datagram = binary.BigEndian.AppendUint32(datagram, bundle.Seq)
	datagram = binary.BigEndian.AppendUint16(datagram, uint16(len(bundle.Items)))
	datagram = append(datagram, byte(len(topics)))

	for _, topic := range topics {
		datagram = append(datagram, byte(len(topic)))
		datagram = append(datagram, topic...)
	}
	for _, item := range bundle.Items {
		datagram = append(datagram, byte(item.QoS))
		datagram = binary.BigEndian.AppendUint32(datagram, item.MsgID)
		datagram = append(datagram, byte(topicIndex[item.Topic]))
		datagram = binary.BigEndian.AppendUint16(datagram, uint16(len(item.Payload)))
		datagram = append(datagram, item.Payload...)
	}

	return datagram, nil
}

// DecodeEvent parses one datagram into Data, Ack or Bundle, copying out of datagram so the caller can reuse it.
func DecodeEvent(datagram []byte) (Event, error) {
	if len(datagram) == 0 {
		return nil, malformed("empty datagram")
	}

	messageType, _, qos := unpackTypeByte(datagram[0])
	switch messageType {
	case typeData:
		return decodeData(qos, datagram)
	case typeAck:
		if len(datagram) != ackLength {
			return nil, malformed("ACK of %d bytes, want %d", len(datagram), ackLength)
		}

		return Ack{Seq: binary.BigEndian.Uint32(datagram[1:5]), Received: datagram[5]}, nil
	case typeBundle:
		return decodeBundle(datagram)
	default:
		return nil, malformed("unknown EventCast type %d", messageType)
	}
}

// decodeData reads the header and topic; the payload is the rest of the datagram, since UDP keeps datagram boundaries.
func decodeData(qos QoS, datagram []byte) (Event, error) {
	if len(datagram) < dataHeaderLength {
		return nil, malformed("DATA of %d bytes, need at least %d", len(datagram), dataHeaderLength)
	}

	topicEnd := dataHeaderLength + int(datagram[9])
	if len(datagram) < topicEnd {
		return nil, malformed("DATA topic ends at byte %d of %d", topicEnd, len(datagram))
	}

	return Data{
		QoS:     qos,
		Seq:     binary.BigEndian.Uint32(datagram[1:5]),
		MsgID:   binary.BigEndian.Uint32(datagram[5:9]),
		Topic:   string(datagram[dataHeaderLength:topicEnd]),
		Payload: bytes.Clone(datagram[topicEnd:]),
	}, nil
}

// decodeBundle parses a BUNDLE; every record gets the BUNDLE's seq.
func decodeBundle(datagram []byte) (Event, error) {
	if len(datagram) < bundleHeaderLength {
		return nil, malformed("BUNDLE of %d bytes, need at least %d", len(datagram), bundleHeaderLength)
	}

	seq := binary.BigEndian.Uint32(datagram[1:5])
	count := int(binary.BigEndian.Uint16(datagram[5:7]))
	topicCount := int(datagram[7])

	offset := bundleHeaderLength
	topics := make([]string, 0, topicCount)
	for entry := range topicCount {
		if offset >= len(datagram) {
			return nil, malformed("BUNDLE topic %d starts beyond datagram end at offset %d of %d", entry, offset, len(datagram))
		}
		topicEnd := offset + 1 + int(datagram[offset])
		if topicEnd > len(datagram) {
			return nil, malformed("BUNDLE topic %d ends at %d of %d", entry, topicEnd, len(datagram))
		}
		topics = append(topics, string(datagram[offset+1:topicEnd]))
		offset = topicEnd
	}

	// count comes from the datagram: check it against the bytes left before sizing a slice by it
	if maxRecords := (len(datagram) - offset) / bundleRecordHeaderLength; count > maxRecords {
		return nil, malformed("BUNDLE claims %d records, its %d bytes after the topic table hold at most %d", count, len(datagram)-offset, maxRecords)
	}

	items := make([]Data, 0, count)
	for record := range count {
		if offset+bundleRecordHeaderLength > len(datagram) {
			return nil, malformed("BUNDLE record %d header ends beyond datagram end at offset %d of %d", record, offset, len(datagram))
		}

		qos := QoS(datagram[offset])
		if !qos.valid() {
			return nil, malformed("BUNDLE record %d invalid qos %d", record, qos)
		}
		msgID := binary.BigEndian.Uint32(datagram[offset+1 : offset+5])
		topicIndex := int(datagram[offset+5])
		if topicIndex >= len(topics) {
			return nil, malformed("BUNDLE record %d topic index %d, table has %d", record, topicIndex, len(topics))
		}
		payloadLen := int(binary.BigEndian.Uint16(datagram[offset+6 : offset+8]))
		offset += bundleRecordHeaderLength

		if offset+payloadLen > len(datagram) {
			return nil, malformed("BUNDLE record %d payload ends at %d of %d", record, offset+payloadLen, len(datagram))
		}
		payload := bytes.Clone(datagram[offset : offset+payloadLen])
		offset += payloadLen

		items = append(items, Data{
			QoS:     qos,
			Seq:     seq,
			MsgID:   msgID,
			Topic:   topics[topicIndex],
			Payload: payload,
		})
	}

	if offset != len(datagram) {
		return nil, malformed("BUNDLE has %d trailing bytes after %d records", len(datagram)-offset, count)
	}

	return Bundle{
		Seq:   seq,
		Items: items,
	}, nil
}
