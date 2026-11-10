# Tests for phases 1 and 2

Each folder in `scenarios/` is one test run: the configs for broker1, pub1 and
sub1 (with the CORE addresses) and a `scenario.env` saying which topics are G2
and whether sub1 gets frozen.

- `first-publication`: one message from pub1 to sub1
- `burst`: 1500 messages in about 2 seconds
- `loss`: the rates from the assignment example, meant to run with packet loss
- `short-freeze`: sub1 is stopped for 3 s, so it should not be evicted or lose anything
- `long-freeze`: sub1 is stopped for 8 s, so it should be evicted and log nothing published after that

## Running locally

```sh
test/run_scenario.sh all
test/run_scenario.sh burst long-freeze
```

The script deletes `bin/`, starts the three roles at the same time through
`run.sh` from another folder, and waits for them to finish. Then it checks that
the code was built only once, that everyone exited with 0, that broker1 and sub1
did not exit before their duration, and runs `check_logs.sh` on the logs.
Output goes to `/tmp/cc-tp2-test/<scenario>/`.

To test with loss on your machine (needs sudo, and affects all local traffic
while it is on):

```sh
sudo tc qdisc add dev lo root netem loss 10%
test/run_scenario.sh loss
sudo tc qdisc del dev lo root
```

## Running in CORE

Use the same configs. Open a shell on broker1, pub1 and sub1, run
`mkdir -p /tmp/tp2` on each, and start them at about the same time:

```sh
./run.sh broker     --id broker1 --config <repo>/test/scenarios/<scenario>/broker1.conf
./run.sh publisher  --id pub1    --config <repo>/test/scenarios/<scenario>/pub1.conf
./run.sh subscriber --id sub1    --config <repo>/test/scenarios/<scenario>/sub1.conf
```

For the freeze tests, use `kill -STOP <pid>` and `kill -CONT <pid>` on sub1
from another shell. Packet loss is set on the L1 link, and captures are taken
on L1 from r1.

When it ends, check the logs:

```sh
test/check_logs.sh --g2 north/station7/humidity /tmp/tp2/pub1.log /tmp/tp2/sub1.log
```

For `long-freeze`, also pass `--cutoff <ms>`: the time of the SIGSTOP in
milliseconds plus `evict_after` plus one second.
