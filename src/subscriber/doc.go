// Package subscriber runs the subscriber (operations centre) role.
//
// Run opens a session with the broker, sends a SUBSCRIBE for each subscribe
// key and logs every delivery. A G1 delivery is always logged; a G2 delivery
// only the first time its (topic, msg_id) is seen. At duration from process
// start it sends BYE and returns. A failed log write or UDP read loop ends
// Run with an error.
package subscriber

// TODO(subscriber): `at` scheduler: one goroutine, entries sorted by After with file order on ties, relative to process start
// TODO(subscriber): on TCP close (eviction or broker shutdown), close the UDP socket and wait out duration
// TODO(test): under loss, G1 logs show some duplicate (topic, msg_id) lines and G2 logs show none
