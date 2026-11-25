package protocol

import (
	"bytes"
	"errors"
	"fmt"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"testing"
)

// eventCases holds valid datagrams worked out by hand; the first is pub1 sending msg_id 7 with seq 3.
var eventCases = []struct {
	name    string
	event   Event
	encoded []byte
}{
	{"DATA G2", Data{QoS: G2, Seq: 3, MsgID: 7, Topic: "north/station7/humidity", Payload: []byte("42.5")},
		append(append([]byte{0x11, 0, 0, 0, 3, 0, 0, 0, 7, 23}, "north/station7/humidity"...), "42.5"...)},
	{"DATA G1 empty payload highest seq", Data{QoS: G1, Seq: 0xFFFFFFFF, MsgID: 1, Topic: "a/b/c", Payload: []byte{}},
		append([]byte{0x10, 0xFF, 0xFF, 0xFF, 0xFF, 0, 0, 0, 1, 5}, "a/b/c"...)},
	{"ACK", Ack{Seq: 3}, []byte{0x20, 0, 0, 0, 3, 0}},
	{"ACK highest seq, also has seq-1 and seq-8", Ack{Seq: 0xFFFFFFFF, Received: 0b1000_0001}, []byte{0x20, 0xFF, 0xFF, 0xFF, 0xFF, 0x81}},
	{"BUNDLE G1 and G2", Bundle{Seq: 4, Items: []Data{
		{QoS: G1, Seq: 4, MsgID: 8, Topic: "a/b/c", Payload: []byte("1")},
		{QoS: G2, Seq: 4, MsgID: 9, Topic: "x/y/z", Payload: []byte{}},
	}}, slices.Concat(
		[]byte{0x30, 0, 0, 0, 4, 0, 2, 2},
		[]byte{5}, []byte("a/b/c"), []byte{5}, []byte("x/y/z"),
		[]byte{0x00, 0, 0, 0, 8, 1}, []byte("1"),
		[]byte{0x81, 0, 0, 0, 9, 0},
	)},
	{"BUNDLE topic reused after another", Bundle{Seq: 5, Items: []Data{
		{QoS: G1, Seq: 5, MsgID: 1, Topic: "a/b/c", Payload: []byte("1")},
		{QoS: G2, Seq: 5, MsgID: 2, Topic: "x/y/z", Payload: []byte("2")},
		{QoS: G1, Seq: 5, MsgID: 3, Topic: "a/b/c", Payload: []byte("3")},
	}}, slices.Concat(
		[]byte{0x30, 0, 0, 0, 5, 0, 3, 2},
		[]byte{5}, []byte("a/b/c"), []byte{5}, []byte("x/y/z"),
		[]byte{0x00, 0, 0, 0, 1, 1}, []byte("1"),
		[]byte{0x81, 0, 0, 0, 2, 1}, []byte("2"),
		[]byte{0x00, 0, 0, 0, 3, 1}, []byte("3"),
	)},
	// 127 is the largest payload_len in one varint byte; 128 = 0b1_0000000 takes two, low 7 bits first with the continuation bit set
	{"BUNDLE payload_len 127 and 128", Bundle{Seq: 6, Items: []Data{
		{QoS: G1, Seq: 6, MsgID: 1, Topic: "a/b/c", Payload: bytes.Repeat([]byte("x"), 127)},
		{QoS: G1, Seq: 6, MsgID: 2, Topic: "a/b/c", Payload: bytes.Repeat([]byte("y"), 128)},
	}}, slices.Concat(
		[]byte{0x30, 0, 0, 0, 6, 0, 2, 1},
		[]byte{5}, []byte("a/b/c"),
		[]byte{0x00, 0, 0, 0, 1, 0x7F}, bytes.Repeat([]byte("x"), 127),
		[]byte{0x00, 0, 0, 0, 2, 0x80, 0x01}, bytes.Repeat([]byte("y"), 128),
	)},
}

// encodeEvent calls the Encode of whichever event it gets.
func encodeEvent(event Event) ([]byte, error) {
	switch event := event.(type) {
	case Data:
		return event.Encode()
	case Ack:
		return event.Encode(), nil
	case Bundle:
		return event.Encode()
	}
	return nil, fmt.Errorf("unknown event %T", event)
}

func TestEventEncode(t *testing.T) {
	for _, testCase := range eventCases {
		t.Run(testCase.name, func(t *testing.T) {
			got, err := encodeEvent(testCase.event)
			if err != nil {
				t.Fatalf("Encode: %v", err)
			}
			if !bytes.Equal(got, testCase.encoded) {
				t.Errorf("got % x, want % x", got, testCase.encoded)
			}
		})
	}
}

func TestEventDecode(t *testing.T) {
	for _, testCase := range eventCases {
		t.Run(testCase.name, func(t *testing.T) {
			got, err := DecodeEvent(testCase.encoded)
			if err != nil {
				t.Fatalf("DecodeEvent: %v", err)
			}
			if !reflect.DeepEqual(got, testCase.event) {
				t.Errorf("got %#v, want %#v", got, testCase.event)
			}
		})
	}
}

// TestEventDecodeIgnoresUnusedFlags checks that flag bits a message does not use are ignored on read.
func TestEventDecodeIgnoresUnusedFlags(t *testing.T) {
	for _, testCase := range eventCases {
		unusedFlags := byte(0b1111)
		if _, isData := testCase.event.(Data); isData {
			unusedFlags = 0b1110
		}
		t.Run(testCase.name, func(t *testing.T) {
			encoded := bytes.Clone(testCase.encoded)
			encoded[0] |= unusedFlags
			got, err := DecodeEvent(encoded)
			if err != nil || !reflect.DeepEqual(got, testCase.event) {
				t.Errorf("got (%#v, %v), want (%#v, nil)", got, err, testCase.event)
			}
		})
	}
}

// TestDecodeEventCopiesOutOfDatagram checks that reusing the read buffer does not change a decoded Data.
func TestDecodeEventCopiesOutOfDatagram(t *testing.T) {
	want := eventCases[0].event
	readBuffer := bytes.Clone(eventCases[0].encoded)
	got, err := DecodeEvent(readBuffer)
	if err != nil {
		t.Fatalf("DecodeEvent: %v", err)
	}
	for index := range readBuffer {
		readBuffer[index] = 0xFF
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("after reusing the buffer got %#v, want %#v", got, want)
	}
}

func TestEventDecodeMalformed(t *testing.T) {
	workedExample := eventCases[0].encoded
	withByte := func(index int, value byte) []byte {
		changed := bytes.Clone(workedExample)
		changed[index] = value
		return changed
	}
	malformedDatagrams := map[string][]byte{
		"unknown type 0":               {0x00},
		"unknown type 4, ACK-sized":    {0x40, 0, 0, 0, 3, 0},
		"highest type 15":              {0xF0, 0, 0, 0, 3},
		"topic_len past the end":       withByte(9, 28),
		"topic_len claims 255":         {0x10, 0, 0, 0, 1, 0, 0, 0, 1, 0xFF},
		"BUNDLE topic index 1 of 1":    {0x30, 0, 0, 0, 1, 0, 1, 1, 1, 't', 0x01, 0, 0, 0, 1, 0},
		"BUNDLE G2 topic index 1 of 1": {0x30, 0, 0, 0, 1, 0, 1, 1, 1, 't', 0x81, 0, 0, 0, 1, 0},
		"BUNDLE record, no table":      {0x30, 0, 0, 0, 1, 0, 1, 0, 0x00, 0, 0, 0, 1, 0},
		// 129 empty topics and no records: only the table size is wrong
		"BUNDLE table of 129 topics":      append([]byte{0x30, 0, 0, 0, 1, 0, 0, 129}, make([]byte, 129)...),
		"BUNDLE count 65535, empty":       {0x30, 0, 0, 0, 1, 0xFF, 0xFF, 0},
		"BUNDLE count 2, 11 bytes":        {0x30, 0, 0, 0, 1, 0, 2, 1, 1, 't', 0x00, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0},
		"BUNDLE payload_len unterminated": {0x30, 0, 0, 0, 1, 0, 1, 1, 1, 't', 0x00, 0, 0, 0, 1, 0x80},
		"BUNDLE payload_len 0 in 2 bytes": {0x30, 0, 0, 0, 1, 0, 1, 1, 1, 't', 0x00, 0, 0, 0, 1, 0x80, 0x00},
		"BUNDLE payload_len 1 in 2 bytes": {0x30, 0, 0, 0, 1, 0, 1, 1, 1, 't', 0x00, 0, 0, 0, 1, 0x81, 0x00, 'x'},
		"BUNDLE payload_len 2^63":         {0x30, 0, 0, 0, 1, 0, 1, 1, 1, 't', 0x00, 0, 0, 0, 1, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x01},
		"BUNDLE payload_len over 64 bits": {0x30, 0, 0, 0, 1, 0, 1, 1, 1, 't', 0x00, 0, 0, 0, 1, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x02},
	}
	for _, testCase := range eventCases {
		shortestValid := len(testCase.encoded)
		if data, isData := testCase.event.(Data); isData {
			shortestValid = 10 + len(data.Topic)
		} else {
			malformedDatagrams[testCase.name+" plus one byte"] = append(bytes.Clone(testCase.encoded), 0x00)
		}
		for length := 0; length < shortestValid; length++ {
			malformedDatagrams[fmt.Sprintf("%s cut to %d bytes", testCase.name, length)] = testCase.encoded[:length]
		}
	}

	for name, datagram := range malformedDatagrams {
		t.Run(name, func(t *testing.T) {
			event, err := DecodeEvent(datagram)
			if !errors.Is(err, ErrMalformed) {
				t.Errorf("DecodeEvent(% x) = (%#v, %v), want ErrMalformed", datagram, event, err)
			}
		})
	}
}

// TestDecodeBundleChecksCountBeforeAllocating: an 8-byte BUNDLE claiming 65535 records must fail without allocating room for them (~3.7 MB).
func TestDecodeBundleChecksCountBeforeAllocating(t *testing.T) {
	datagram := []byte{0x30, 0, 0, 0, 1, 0xFF, 0xFF, 0}
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	_, err := DecodeEvent(datagram)
	runtime.ReadMemStats(&after)
	if !errors.Is(err, ErrMalformed) {
		t.Fatalf("DecodeEvent = %v, want ErrMalformed", err)
	}
	if allocated := after.TotalAlloc - before.TotalAlloc; allocated > 64*1024 {
		t.Errorf("decoding an 8-byte datagram allocated %d bytes", allocated)
	}
}

// TestDecodeDataPayloadIsRestOfDatagram shows the cost of having no payload_len: a wrong payload size goes undetected.
func TestDecodeDataPayloadIsRestOfDatagram(t *testing.T) {
	workedExample := eventCases[0].encoded
	testCases := map[string]struct {
		datagram    []byte
		wantPayload string
	}{
		"one byte more":          {append(bytes.Clone(workedExample), '!'), "42.5!"},
		"cut inside the payload": {workedExample[:len(workedExample)-2], "42"},
	}
	for name, testCase := range testCases {
		t.Run(name, func(t *testing.T) {
			event, err := DecodeEvent(testCase.datagram)
			if err != nil {
				t.Fatalf("DecodeEvent: %v", err)
			}
			if got := string(event.(Data).Payload); got != testCase.wantPayload {
				t.Errorf("payload %q, want %q", got, testCase.wantPayload)
			}
		})
	}
}

func TestDataEncodeLimits(t *testing.T) {
	topic := "a/b/c"
	largestPayload := make([]byte, maxDatagramLength-dataHeaderLength-len(topic))
	if _, err := (Data{QoS: G1, Topic: topic, Payload: largestPayload}).Encode(); err != nil {
		t.Errorf("largest datagram: unexpected error %v", err)
	}

	invalidData := map[string]Data{
		"qos left at zero":      {Topic: topic},
		"256-byte topic":        {QoS: G1, Topic: strings.Repeat("a", 256)},
		"one byte over UDP max": {QoS: G1, Topic: topic, Payload: append(largestPayload, 0)},
	}
	for name, data := range invalidData {
		t.Run(name, func(t *testing.T) {
			if encoded, err := data.Encode(); err == nil {
				t.Errorf("Encode = %d bytes, want an error", len(encoded))
			}
		})
	}
}

func TestBundleEncodeLimits(t *testing.T) {
	var distinctTopics []Data
	for index := range 129 {
		distinctTopics = append(distinctTopics, Data{QoS: G1, Topic: fmt.Sprintf("t/%d", index)})
	}
	if _, err := (Bundle{Items: distinctTopics[:128]}).Encode(); err != nil {
		t.Errorf("128 distinct topics: unexpected error %v", err)
	}

	invalidBundles := map[string]Bundle{
		"record qos left at zero": {Items: []Data{{Topic: "a/b/c"}}},
		"256-byte topic":          {Items: []Data{{QoS: G1, Topic: strings.Repeat("a", 256)}}},
		"129 distinct topics":     {Items: distinctTopics},
	}
	for name, bundle := range invalidBundles {
		t.Run(name, func(t *testing.T) {
			if encoded, err := bundle.Encode(); err == nil {
				t.Errorf("Encode = %d bytes, want an error", len(encoded))
			}
		})
	}
}

// TestBundleFitStopsAt128Topics: with 2-byte topics and empty payloads 129 records would fit in MaxBundleLength (8 + 129*9 bytes), so the topic limit must stop BundleFit.
func TestBundleFitStopsAt128Topics(t *testing.T) {
	var queue []Data
	for index := range 200 {
		queue = append(queue, Data{QoS: G2, MsgID: uint32(index), Topic: string([]byte{byte('a' + index/26), byte('a' + index%26)})})
	}
	if fitting := 1 + BundleFit(queue[0], queue[1:]); fitting != 128 {
		t.Fatalf("BundleFit lets %d distinct topics in, want 128", fitting)
	}
	if _, err := (Bundle{Items: queue[:128]}).Encode(); err != nil {
		t.Fatalf("128 distinct topics: %v", err)
	}

	// a topic already in the table still fits after the 128th
	queue[128].Topic = queue[0].Topic
	if fitting := 1 + BundleFit(queue[0], queue[1:]); fitting != 129 {
		t.Fatalf("BundleFit lets %d records in, want 129: the 129th reuses topic 0", fitting)
	}
}

// TestBundleFitMatchesEncode checks that what BundleFit lets in encodes within MaxBundleLength and one more record would not, with topics written once.
func TestBundleFitMatchesEncode(t *testing.T) {
	queues := map[string][]string{
		"one topic":          {"north/station7/temperature"},
		"interleaved topics": {"north/station7/temperature", "north/station7/temperature", "north/station7/humidity"},
	}
	for name, topicCycle := range queues {
		t.Run(name, func(t *testing.T) {
			var queue []Data
			for msgID := uint32(100); msgID < 300; msgID++ {
				topic := topicCycle[int(msgID)%len(topicCycle)]
				queue = append(queue, Data{QoS: G1, MsgID: msgID, Topic: topic, Payload: fmt.Appendf(nil, "reading=%d", msgID)})
			}

			fitting := 1 + BundleFit(queue[0], queue[1:])
			encoded, err := Bundle{Items: queue[:fitting]}.Encode()
			if err != nil || len(encoded) > MaxBundleLength {
				t.Fatalf("%d fitting records encode to (%d bytes, %v), want at most %d", fitting, len(encoded), err, MaxBundleLength)
			}
			oneMore, _ := Bundle{Items: queue[:fitting+1]}.Encode()
			if len(oneMore) <= MaxBundleLength {
				t.Errorf("%d records still fit in %d bytes, BundleFit stopped at %d", fitting+1, len(oneMore), fitting)
			}
		})
	}
}
