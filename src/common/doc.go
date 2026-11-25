// Package common reads the configuration file, writes the publication and
// delivery logs, and holds the bundle hold the sender roles share.
//
// # Configuration
//
// Each line is `key = value`, and `#` starts a comment. A value is a first
// term followed by `name=value` options:
//
//	publish   = <topic> qos=<1|2> count=<n> rate=<per second>
//	subscribe = <filter> qos=<1|2>
//	at        = <seconds> subscribe=<filter> qos=<1|2>
//	at        = <seconds> unsubscribe=<filter>
//
// The content is trusted to be valid, so LoadConfig fails only on I/O; seconds
// become time.Duration.
//
// # Log
//
// Each line is `<unix_ms> <id> <topic> <msg_id>`, written in one write, so it
// survives SIGKILL and lines from several goroutines never mix. OpenLog
// replaces a log left by an earlier run.
//
// # Bundle hold
//
// The publisher and the broker's per-subscriber senders share one rule for
// when queued publications leave: at once if the link has nothing in flight;
// otherwise once the oldest has waited BundleHold (2 ms), more than one
// BUNDLE is queued or the queue closes. WaitUntil is the timed wait both use.
package common
