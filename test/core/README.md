# CORE topology and test runner for TP2

These files rebuild the network of section 5.1 of the assignment in CORE and run the test scenarios on it.

| File | Purpose |
|---|---|
| `tp2.xml` | The saved CORE session: 4 routers in a ring, 5 switches, pub1-3, sub1-6, broker1-3, with all addresses. Open it in core-gui. |
| `topology.py` | Builds the same session from a script, for people who prefer the command line. |
| `verify.sh` | Pings across the LANs and traces the route from pub1 to broker1. |
| `run_core.sh` | Runs every scenario of `test/scenarios` inside the CORE nodes and checks the logs. |

Tested with CORE 9.2 on Xubuntu in VirtualBox.

## Open the topology

1. Start the daemon if it is not running: `sudo systemctl start core-daemon`.
2. Start `core-gui`.
3. Choose File, Open, and select `tp2.xml`.
4. Press the green Start button and wait about 15 seconds for OSPF to converge.

The node names must stay exactly `r1` to `r4`, `sw1` to `sw5`, `pub1` to `pub3`, `sub1` to `sub6` and `broker1` to `broker3`. The scripts find the nodes by name.

## Check the network

In a normal terminal:

```sh
sudo ./verify.sh
```

Every ping must report 0 % loss. The traceroute from pub1 to broker1 must show `10.0.1.1`, `10.0.11.2`, `10.0.3.20`.

## Run the scenarios

The code must be built first, because Go is usually not on the PATH inside CORE nodes:

```sh
cd /home/core/cc/src && go build -o ../bin/cc .
```

Then, from a normal terminal:

```sh
sudo ./run_core.sh all | tee results.txt
```

The last line must read `SUMMARY: 9/9 passed`. Logs of each scenario are kept in `/tmp/tp2-out/<scenario>`. Copy them before restarting the machine, because `/tmp` is erased.

`REPO` sets the location of the code (default `/home/core/cc`) and `LOSS` overrides the packet loss on link L1 (default 10 % for the `loss` and `g2-loss` scenarios).
