# Tests for phases 1 to 4

Each folder in `scenarios/` is one test run: the configs for the brokers, pub1
and one or more subscribers (with the CORE addresses), and a `scenario.env`
with a short description and, for some, a role to freeze or extra checks. A
frozen role (`freeze_role`) is stopped once `freeze_trigger`'s log (by default
its own) has `freeze_after_lines` lines; a broker writes no log, so freezing
one names another role as the trigger.

Phases 1 and 2:

- `first-publication`: one message from pub1 to sub1
- `burst`: 1500 messages in about 2 seconds
- `loss`: the rates from the assignment example, meant to run with packet loss
- `short-freeze`: sub1 is stopped for 3 s, so it should not be evicted or lose anything
- `long-freeze`: sub1 is stopped for 8 s, so it should be evicted and log nothing published after that

Phase 3:

- `fan-out`: four subscribers with different filters, each gets only what it asked for (sub4 gets nothing)
- `overlapping-filters`: sub1 has three filters that overlap and should get one copy of each message
- `independence`: sub1 is stopped and evicted while sub2 and sub3 keep getting everything within 500 ms
- `g2-loss`: G1 and G2 together, meant to run with packet loss; G2 logs can't have duplicates

Phase 4 (Multi-broker federation):

- `multi-broker-line`: three brokers in a line (`broker1 <-> broker2 <-> broker3`); pub1 on broker1 delivers to sub1 on broker3 (2 hops away), sub2 on broker2 (1 hop away), and filters out unwanted topics for sub3
- `multi-broker-burst`: 1500 messages at high rate through the 3-broker chain, testing throughput and queue bundling
- `multi-broker-freeze`: sub1 on broker3 is frozen for 3 s; recovers without eviction and receives everything while sub2 on broker2 keeps receiving uninterrupted
- `multi-broker-late-join`: dynamic subscription added during execution (`at`) on broker3 propagates upstream across the 3 brokers before publications begin
- `multi-broker-unsubscribe`: before publishing starts, sub1 on broker3 cancels `north/*` (`at`) while sub2 on broker2 keeps it, and sub3 on broker2 cancels `south/*` while sub1 keeps it (sub3 keeps only `east/*`, so no other filter hides a lost route); each keeps getting exactly what it still holds
- `multi-broker-mid-run`: while pub1 on broker1 publishes, sub1 on broker3 (2 hops away) subscribes to `south/station2/pressure` (`at` 9 s) and cancels `north/*` (`at` 11 s), which sub2 on broker2 keeps; each gets a filter's publications only while it holds it
- `broker-short-freeze`: broker2, in the middle of the line, is stopped for 3 s (less than evict_after); sub1 on broker3 and sub2 on broker2 lose nothing
- `broker-long-freeze`: the same for 7 s (more than evict_after); a neighbour is never evicted, so they still lose nothing

## Running locally

```sh
test/run_scenario.sh all
test/run_scenario.sh fan-out independence
```

The script deletes `bin/`, starts every role at the same time through `run.sh`
from another folder, and waits for them to finish. Then it checks that the code
was built only once, that everyone exited with 0, that the broker and the
subscribers did not exit before their duration, and runs `check_logs.sh` for
each subscriber. It reads each subscriber's filters from its config, so it
knows what that subscriber should get and which topics are G2 for it. An `at`
action limits its filter to a time window, counted from the subscriber's start;
publications within 1.5 s of a window's bound may or may not be logged, since
the subscriber's start is only known to about a second (it waits for the build).
Output goes to `/tmp/cc-tp2-test/<scenario>/`.

To test with loss on your machine (needs sudo, and affects all local traffic
while it is on):

```sh
sudo tc qdisc add dev lo root netem loss 10%
test/run_scenario.sh loss g2-loss
sudo tc qdisc del dev lo root
```

`overlapping-filters` and `independence` expect no loss: with loss, G1
duplicates and slower deliveries are normal.

## Running in CORE

Use the same configs. Open a shell on broker1, pub1 and each subscriber, run
`mkdir -p /tmp/tp2` on each, and start them at about the same time:

```sh
./run.sh broker     --id broker1 --config <repo>/test/scenarios/<scenario>/broker1.conf
./run.sh publisher  --id pub1    --config <repo>/test/scenarios/<scenario>/pub1.conf
./run.sh subscriber --id sub1    --config <repo>/test/scenarios/<scenario>/sub1.conf
```

The subscriber addresses are in the first line of each config (sub1 on
10.0.2.31, sub2 on 10.0.2.32, ...). For the freeze tests, use `kill -STOP <pid>`
and `kill -CONT <pid>` on the frozen role (a subscriber, or broker2 for the
broker freezes) from another shell. Packet loss is set on the L1 link, and
captures are taken on L1 from r1.

When it ends, check each subscriber's log, passing its filters and its G2 topics:

```sh
test/check_logs.sh --filter 'north/*' --g2 north/station7/humidity /tmp/tp2/pub1.log /tmp/tp2/sub2.log
```

For a filter a subscriber held only part of the time (an `at` action), pass
`--window <filter> <from_ms> <until_ms>` instead of `--filter`, with `-` for an
open bound, and `--edge <ms>` for how close to a bound a publication may go
either way. For a subscriber that was evicted, also pass `--cutoff <ms>`: the time of the
SIGSTOP in milliseconds plus `evict_after` plus one second. Run
`test/check_logs.sh` with no arguments to see all the options.
