// Package subscriber runs the subscriber (operations centre) role.
//
// Run opens a session with the broker, sends a SUBSCRIBE for each subscribe
// key, sends each at action at its time from process start (in time order,
// file order on ties) and logs every delivery. A G1 delivery is always
// logged; a G2 delivery only the first time its (topic, msg_id) is seen. At
// duration from process start it stops the at actions, sends BYE and
// returns. If the broker ends the session first (eviction, shutdown or its
// own BYE), Run closes the UDP socket at once, so nothing published later is
// logged, and still returns only at duration. A failed log write or UDP read
// loop ends Run with an error.
package subscriber

// TODO(test): under loss, G1 logs show some duplicate (topic, msg_id) lines and G2 logs show none
