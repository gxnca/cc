// Package protocol encodes and decodes SubControl (TCP) and EventCast (UDP)
// messages, and reads and writes SubControl frames on an io.Reader/io.Writer.
//
// # Type byte
//
// Every message of both protocols starts with one type byte. Integers are
// big-endian; strings carry a 1-byte length prefix (max 255 bytes).
//
//	bits 7..4  message type (1..15)
//	bit  3     reserved, written 0
//	bits 2..1  role, HELLO only: 1 publisher, 2 subscriber, 3 broker
//	bit  0     qos, SUBSCRIBE and DATA only: 0 = G1, 1 = G2
//
// # SubControl
//
// Each frame is [length: 2][type byte: 1][body], where length counts the type
// byte and the body.
//
//	1 HELLO        client -> broker  udp_port(2) id(string)
//	2 HELLO_OK     broker -> client  data_port(2)
//	3 SUBSCRIBE    sub -> broker     filter(string)
//	4 UNSUBSCRIBE  sub -> broker     filter(string)
//	5 BYE          either way        no body
//
// ReadFrame returns io.EOF on a clean close between frames,
// io.ErrUnexpectedEOF on a close inside one, and ErrMalformed for length 0,
// an unknown type, or a body shorter than its fields or with bytes left over.
//
// # EventCast
//
//	1 DATA    type(1) seq(4) msg_id(4) topic_len(1) topic payload
//	2 ACK     type(1) seq(4) received(1)
//	3 BUNDLE  type(1) seq(4) count(2) topic_count(1),
//	          then topic_count topics of topic_len(1) topic,
//	          then count records of qos_topic(1) msg_id(4) payload_len(1..) payload
//
// The DATA payload is the rest of the datagram. Bit i of an ACK's received
// byte is set when the receiver also has seq-1-i. A BUNDLE has one seq and one
// ACK for all its records; its type byte has no flags, each record carries its
// own qos. Each topic is written once, numbered from 0 in order of first use;
// bit 7 of a record's qos_topic is its qos (1 = G2) and bits 6..0 pick its
// topic, so a BUNDLE holds at most 128 topics. payload_len is a varint, as
// MQTT's remaining length: 7 bits per byte, lowest first, the top bit set on
// every byte but the last, so 1 byte up to 127 and 2 up to 16383, always in
// the fewest bytes. DecodeEvent returns ErrMalformed for a datagram shorter
// than its header, an unknown type, an ACK that is not 6 bytes, a topic or
// payload past the end, a BUNDLE table of more than 128 topics, a count larger
// than its bytes can hold (6 per record at least), a topic index outside the
// table, a payload_len unterminated or in more bytes than it needs, or bytes
// left after the last record.
package protocol

// TODO(report): SubControl and EventCast field tables (name, bytes, meaning); justify the 2-byte length prefix
