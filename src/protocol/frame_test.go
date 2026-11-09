package protocol

import (
	"bytes"
	"errors"
	"io"
	"strings"
	"testing"
	"testing/iotest"
)

// recordingWriter keeps each Write call separately, to check how a frame was written.
type recordingWriter struct {
	writes [][]byte
}

func (writer *recordingWriter) Write(data []byte) (int, error) {
	writer.writes = append(writer.writes, bytes.Clone(data))
	return len(data), nil
}

// oversizedControl encodes to one byte more than a frame can hold; only tests can implement Control.
type oversizedControl struct{}

func (oversizedControl) appendControl(buffer []byte) ([]byte, error) {
	return append(buffer, make([]byte, maxFrameLength+1)...), nil
}

func TestWriteFrameKnownBytes(t *testing.T) {
	testCases := []struct {
		name    string
		message Control
		want    []byte
	}{
		{"BYE", Bye{}, []byte{0x00, 0x01, 0x50}},
		{"HELLO", Hello{Role: RoleSubscriber, UDPPort: 40000, ID: "sub1"},
			[]byte{0x00, 0x08, 0x14, 0x9C, 0x40, 0x04, 's', 'u', 'b', '1'}},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			writer := &recordingWriter{}
			if err := WriteFrame(writer, testCase.message); err != nil {
				t.Fatalf("WriteFrame: %v", err)
			}
			if len(writer.writes) != 1 {
				t.Fatalf("frame written in %d Write calls, want 1", len(writer.writes))
			}
			if !bytes.Equal(writer.writes[0], testCase.want) {
				t.Errorf("got % x, want % x", writer.writes[0], testCase.want)
			}
		})
	}
}

func TestWriteFrameRejectsBeforeWriting(t *testing.T) {
	invalidMessages := map[string]Control{
		"256-byte filter":  Subscribe{Filter: strings.Repeat("a", 256), QoS: G1},
		"frame over 65535": oversizedControl{},
	}
	for name, message := range invalidMessages {
		t.Run(name, func(t *testing.T) {
			writer := &recordingWriter{}
			if err := WriteFrame(writer, message); err == nil {
				t.Error("WriteFrame succeeded, want an error")
			}
			if len(writer.writes) != 0 {
				t.Errorf("wrote % x, want nothing", writer.writes)
			}
		})
	}
}

// TestReadFrameStream reads back-to-back frames, as TCP delivers them, whole and one byte at a time.
func TestReadFrameStream(t *testing.T) {
	var stream bytes.Buffer
	for _, testCase := range controlCases {
		if err := WriteFrame(&stream, testCase.message); err != nil {
			t.Fatalf("WriteFrame(%s): %v", testCase.name, err)
		}
	}
	readers := map[string]func() io.Reader{
		"whole":           func() io.Reader { return bytes.NewReader(stream.Bytes()) },
		"one byte a time": func() io.Reader { return iotest.OneByteReader(bytes.NewReader(stream.Bytes())) },
	}
	for name, newReader := range readers {
		t.Run(name, func(t *testing.T) {
			reader := newReader()
			for _, testCase := range controlCases {
				got, err := ReadFrame(reader)
				if err != nil || got != testCase.message {
					t.Fatalf("got (%#v, %v), want (%#v, nil)", got, err, testCase.message)
				}
			}
			if _, err := ReadFrame(reader); !errors.Is(err, io.EOF) {
				t.Errorf("after the last frame got %v, want io.EOF", err)
			}
		})
	}
}

func TestReadFrameErrors(t *testing.T) {
	testCases := []struct {
		name   string
		stream []byte
		want   error
	}{
		{"closed between frames", []byte{}, io.EOF},
		{"closed inside the length prefix", []byte{0x00}, io.ErrUnexpectedEOF},
		{"closed right after the length prefix", []byte{0x00, 0x08}, io.ErrUnexpectedEOF},
		{"closed inside the frame", []byte{0x00, 0x08, 0x14, 0x9C, 0x40}, io.ErrUnexpectedEOF},
		{"length 0", []byte{0x00, 0x00}, ErrMalformed},
		{"unknown type", []byte{0x00, 0x01, 0x00}, ErrMalformed},
		{"length shorter than the fields", []byte{0x00, 0x01, 0x14, 0x9C, 0x40}, ErrMalformed},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			message, err := ReadFrame(bytes.NewReader(testCase.stream))
			if !errors.Is(err, testCase.want) {
				t.Errorf("got (%#v, %v), want %v", message, err, testCase.want)
			}
		})
	}
}
