# Tests for phases 1 to 4

Each folder in `scenarios/` is one test run: the configs for the brokers, pub1
and one or more subscribers (with the CORE addresses), and a `scenario.env`
with a short description, the phase it tests (`phase`, 1 to 4: `all` runs every
folder in phase order) and, for some, a role to freeze or extra checks. A
frozen role (`freeze_role`) is stopped once `freeze_trigger`'s log (by default
its own) has `freeze_after_lines` lines; a broker writes no log, so freezing
one names another role as the trigger.

Phases 1 and 2:

- `first-publication`: one message from pub1 to sub1
- `burst`: 1500 messages in about 2 seconds
- `loss`: the rates from the assignment example, meant to run with packet loss (publishing waits 10 s, so every session is up first even when TCP loses its SYNs)
- `short-freeze`: sub1 is stopped for 3 s, so it should not be evicted or lose anything
- `long-freeze`: sub1 is stopped for 8 s, so it should be evicted and log nothing published after that

Phase 3:

- `fan-out`: four subscribers with different filters, each gets only what it asked for (sub4 gets nothing)
- `overlapping-filters`: sub1 has three filters that overlap and should get one copy of each message
- `independence`: sub1 is stopped and evicted while sub2 and sub3 keep getting everything within 500 ms
- `g2-loss`: G1 and G2 together, meant to run with packet loss; G2 logs can't have duplicates (publishing waits 10 s, as in `loss`)
- `fan-out-loss`: six subscribers with mixed filters and qos (one with overlapping filters, one that matches nothing), meant to run with packet loss; publishing waits 10 s

Phase 4 (Multi-broker federation):

- `multi-broker-line`: three brokers in a line (`broker1 <-> broker2 <-> broker3`); pub1 on broker1 delivers to sub1 on broker3 (2 hops away), sub2 on broker2 (1 hop away), and filters out unwanted topics for sub3
- `multi-broker-burst`: 1500 messages at high rate through the 3-broker chain, testing throughput and queue bundling
- `multi-broker-freeze`: sub1 on broker3 is frozen for 3 s; recovers without eviction and receives everything while sub2 on broker2 keeps receiving uninterrupted
- `multi-broker-late-join`: dynamic subscription added during execution (`at`) on broker3 propagates upstream across the 3 brokers before publications begin
- `multi-broker-unsubscribe`: before publishing starts, sub1 on broker3 cancels `north/*` (`at`) while sub2 on broker2 keeps it, and sub3 on broker2 cancels `south/*` while sub1 keeps it (sub3 keeps only `east/*`, so no other filter hides a lost route); each keeps getting exactly what it still holds
- `multi-broker-mid-run`: while pub1 on broker1 publishes, sub1 on broker3 (2 hops away) subscribes to `south/station2/pressure` (`at` 9 s) and cancels `north/*` (`at` 11 s), which sub2 on broker2 keeps; each gets a filter's publications only while it holds it
- `multi-broker-loss`: the three brokers in a line, subscribers 1 and 2 hops from the publisher, meant to run with packet loss; publishing waits 10 s so every session and route is up first
- `broker-short-freeze`: broker2, in the middle of the line, is stopped for 3 s (less than evict_after); sub1 on broker3 and sub2 on broker2 lose nothing
- `broker-long-freeze`: the same for 7 s (more than evict_after); a neighbour is never evicted, so they still lose nothing

## Running locally

The scenarios are run and checked by a small Go program in `scenario/` (its own
module, standard library only, so nothing in `src/` or the delivery changes).
From the repository root:

```sh
go -C test run ./scenario all
go -C test run ./scenario fan-out independence
go -C test test ./...        # the checker's own tests
```

Scenarios run at the same time, so `all` takes about as long as the longest
one (about a minute) instead of the sum; `-parallel 1` runs them one after
another, which is what to use for latency numbers in the report, since
parallel runs share the CPU. Each scenario gets its own loopback address
(127.0.1.1, 127.0.2.1, ... in the configs instead of the CORE ones, same ports)
and its own copy of `run.sh` and `src/` in its output folder, so they never
share a port or a binary, and the repository's own `bin/` is left alone.

For each scenario it starts every role at the same time through that copy's
`run.sh` from another folder, with no binary yet, and waits for them to finish. Then it checks that
the code was built only once, that everyone exited with 0, that the brokers and
the subscribers did not exit before their duration, and compares each
subscriber's log with the publisher's: nothing missing, nothing it did not
subscribe to, no G2 duplicates, and every line in the format of the brief. It
reads each subscriber's filters from its config, so it knows what that
subscriber should get and which topics are G2 for it. An `at` action limits its
filter to a time window, counted from the subscriber's start; publications
within 1.5 s of a window's bound may or may not be logged, since the
subscriber's start is only known to about a second (it waits for the build).
Output goes to `/tmp/cc-tp2-test/<scenario>/` (`-out` to change it). A second
run refuses to start while one is going, since it would use the same addresses
and output folders.

## Output

The output has three sections:

```
PROGRESS
  [1/4]    0%  first-publication  PASS     8.2 s
  ...
RESULTS
    loss  scenario           result  subs  expected  received  missing  g1_dups  g2_dups   p50   p95   max  drained  pub_time  notes
      0%  first-publication    PASS     1         1         1        0        0        0  1 ms  1 ms  1 ms     1 ms     2.0 s
  ...
FAILURES: 1 run(s)
   30%  g2-loss            details in /tmp/cc-tp2-test/loss-30/g2-loss/details.txt
          sub1: publications are missing

4 runs: 3 passed, 1 failed, 0 skipped. Tables in /tmp/cc-tp2-test (summary.txt, summary.csv, topics.csv)
```

PROGRESS has one line per run as it ends (runs end in any order, since they
run at the same time). RESULTS has one row per run, in phase order, with the
totals of its subscribers: expected (what their filters ask for), received (how
many of those they logged), missing, G1 and G2 duplicate lines, p50, p95 and
max time from publication to the first logged copy, how long after the last
publication everything expected had arrived (`drained`, "-" when something is
missing), the publisher's run time and notes such as an evicted subscriber.
FAILURES lists each failed run, where its details are, and its reasons.

Each run's details are saved in its folder as `details.txt` (`-v` also prints
them as runs end): the load (each flow's topic, qos, count and rate), the
network, each role's exit code and run time next to its configured duration,
and for each subscriber its filters and `at` actions, then one row per topic:

```
topic                       qos  expected  received  missing  dups   p50   p95     max
north/station7/humidity      G2        75        75        0     0  1 ms  3 ms    9 ms
north/station7/temperature   G1       150       150        0     4  1 ms  3 ms  212 ms
all                                   225       225        0     4  1 ms  3 ms  212 ms
last delivery 14 ms after the last publication
```

`dups` are extra lines, allowed in G1 and a FAIL in G2. Then the lines it
should not have logged, and every FAIL with its reason.

RESULTS and FAILURES are also saved as `summary.txt` in the output folder, with
`summary.csv` (one row per run) and `topics.csv` (one row per topic of each
subscriber of each run), times in ms, ready for tables and charts in the report.

## Packet loss

`-loss` runs each scenario at each loss rate on `lo` (the rates one after
another, since netem applies to all of `lo`; the scenarios of a rate at the same
time) and prints one table: per
subscriber and rate, whether it passed, expected, missing, G1 and G2
duplicates, slowest delivery and the publisher's run time (one that reaches
its full `drain` stopped before everything was ACKed), then the reason for
each FAIL. A FAIL at some rate is where a mechanism breaks:

```sh
go -C test run ./scenario -loss 0,5,10,20,30,40,50 g2-loss
```

It needs sudo for `tc` (asked once at the start; a long sweep may ask again),
refuses to start if `lo` already has netem, and removes the loss when it ends,
also on Ctrl-C. Each run's folder is `/tmp/cc-tp2-test/loss-<rate>/<scenario>/`,
and the tables cover every rate. Loss on `lo` hits every hop and the TCP sessions at the same
rate; in CORE the loss is on one link.

Sweep the scenarios meant for loss (`loss`, `g2-loss`, `fan-out-loss`,
`multi-broker-loss`). The others start publishing 1 or 2 s after the
sessions, and from about 20% loss a subscriber's TCP setup (a lost SYN waits
1, 2, 4 s) can finish after publishing began, so it misses what came before
its subscription: correct behaviour, reported as missing.

If it says netem is not available after a kernel upgrade, the running kernel
has lost its modules: reboot, or load `sch_netem.ko` from the old kernel
package in `/var/cache/pacman/pkg/`.

A scenario with `no_duplicates` or `max_delay_ms` (`overlapping-filters`,
`independence`) only holds without loss, where G1 duplicates and slow
deliveries are normal, so with loss on `lo` it is reported as SKIP.

## Running in CORE

Use the same configs. Open a shell on each broker, pub1 and each subscriber,
run `mkdir -p /tmp/tp2` on each, and start them at about the same time:

```sh
./run.sh broker     --id broker1 --config <repo>/test/scenarios/<scenario>/broker1.conf
./run.sh publisher  --id pub1    --config <repo>/test/scenarios/<scenario>/pub1.conf
./run.sh subscriber --id sub1    --config <repo>/test/scenarios/<scenario>/sub1.conf
```

The node of each role is in the first line of its config (sub1 on 10.0.2.31,
sub2 on 10.0.2.32, ...). For the freeze tests, use `kill -STOP <pid>` and
`kill -CONT <pid>` on the frozen role (a subscriber, or broker2 for the broker
freezes) from another shell. Packet loss is set on the L1 link, and captures
are taken on L1 from r1.

When it ends, check each subscriber's log, passing its filters and its G2
topics, with absolute paths:

```sh
go -C test run ./scenario check -filter 'north/*' -g2 north/station7/humidity /tmp/tp2/pub1.log /tmp/tp2/sub2.log
```

For a filter held only part of the time (an `at` action), pass
`-window <filter>,<from_ms>,<until_ms>` instead of `-filter`, with `-` for an
open bound, and `-edge <ms>` for how close to a bound a publication may go
either way. For a subscriber that was evicted, also pass `-cutoff <ms>`: the
time of the SIGSTOP in milliseconds plus `evict_after` plus one second.
`go -C test run ./scenario check -h` lists every option.
