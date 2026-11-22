#!/usr/bin/env python3
"""Builds the TP2 topology (PDF section 5.1) in CORE 9.x through its gRPC API.

    4 routers in a ring, 5 LANs (one switch each):
      sw1: pub1-3   (10.0.1.0/24)  -- r1
      sw2: sub1-6   (10.0.2.0/24)  -- r1
      sw3: broker1  (10.0.3.0/24)  -- r2
      sw4: broker2  (10.0.4.0/24)  -- r3
      sw5: broker3  (10.0.5.0/24)  -- r4
      L1 r1-r2 10.0.11.0/24, L2 r2-r3 10.0.12.0/24,
      L3 r3-r4 10.0.13.0/24, L4 r4-r1 10.0.14.0/24   (a = .1, b = .2)

Usage (inside the VM, core-daemon running):
    python3 topology.py            # build and start the session
    python3 topology.py --xml out.xml   # also save it as a CORE XML file

Routers use CORE's default router services (zebra + OSPFv2/v3 + IPForward);
hosts are default PC nodes whose DefaultRoute service points at the .1 of
their LAN, which is exactly the router address in the spec.
"""
import argparse
import sys

from core.api.grpc import client
from core.api.grpc.wrappers import Interface, NodeType, Position

# --- the spec, as data -------------------------------------------------------
ROUTERS = {"r1": (400, 100), "r2": (800, 100), "r3": (800, 500), "r4": (400, 500)}

# switch -> (x, y, router, router address on that LAN, [(host, address), ...])
LANS = {
    "sw1": (150, 40, "r1", "10.0.1.1",
            [("pub1", "10.0.1.10"), ("pub2", "10.0.1.11"), ("pub3", "10.0.1.12")]),
    "sw2": (150, 200, "r1", "10.0.2.1",
            [(f"sub{i}", f"10.0.2.{30 + i}") for i in range(1, 7)]),
    "sw3": (1050, 100, "r2", "10.0.3.1", [("broker1", "10.0.3.20")]),
    "sw4": (1050, 500, "r3", "10.0.4.1", [("broker2", "10.0.4.20")]),
    "sw5": (150, 500, "r4", "10.0.5.1", [("broker3", "10.0.5.20")]),
}

# link -> (router a, router b, network prefix "10.0.N")
LINKS = {
    "L1": ("r1", "r2", "10.0.11"),
    "L2": ("r2", "r3", "10.0.12"),
    "L3": ("r3", "r4", "10.0.13"),
    "L4": ("r4", "r1", "10.0.14"),
}
MASK = 24


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--xml", help="also save the session to this XML file")
    ap.add_argument("--no-start", action="store_true", help="build but do not start")
    args = ap.parse_args()

    core = client.CoreGrpcClient()
    with core.context_connect():
        session = core.create_session()

        nodes = {}            # name -> node
        next_iface = {}       # name -> next free interface id on that node
        next_id = [1]

        def new_node(name, x, y, **kw):
            node = session.add_node(next_id[0], name=name,
                                    position=Position(x=x, y=y), **kw)
            next_id[0] += 1
            nodes[name] = node
            next_iface[name] = 0
            return node

        def iface(name, ip=None):
            """Next interface of node `name`, with ip/24 (or none, for switches)."""
            i = next_iface[name]
            next_iface[name] += 1
            if ip is None:
                return Interface(id=i)
            return Interface(id=i, ip4=ip, ip4_mask=MASK)

        # routers
        for name, (x, y) in ROUTERS.items():
            new_node(name, x, y, model="router")

        # LANs: switch + router leg + hosts
        for sw, (x, y, router, router_ip, hosts) in LANS.items():
            new_node(sw, x, y, _type=NodeType.SWITCH)
            session.add_link(node1=nodes[router], node2=nodes[sw],
                             iface1=iface(router, router_ip), iface2=iface(sw))
            for k, (host, ip) in enumerate(hosts):
                new_node(host, x + 120 + 70 * (k % 3), y - 40 + 60 * (k // 3))
                session.add_link(node1=nodes[host], node2=nodes[sw],
                                 iface1=iface(host, ip), iface2=iface(sw))

        # router-to-router links: a gets .1, b gets .2
        for name, (a, b, net) in LINKS.items():
            session.add_link(node1=nodes[a], node2=nodes[b],
                             iface1=iface(a, f"{net}.1"),
                             iface2=iface(b, f"{net}.2"))

        if not args.no_start:
            ok, errors = core.start_session(session)
            print(f"session {session.id} started: {ok}")
            for e in errors:
                print("  start error:", e)
            print(f"node dirs in /tmp/pycore.{session.id}/")
            print("OSPF needs a few seconds to converge: run verify.sh after ~15 s.")

        if args.xml:
            core.save_xml(session.id, args.xml)
            print("saved", args.xml)


if __name__ == "__main__":
    try:
        main()
    except Exception as e:  # CORE API details differ slightly between 9.x releases
        print("topology.py failed:", repr(e), file=sys.stderr)
        raise
