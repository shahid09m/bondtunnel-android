#!/usr/bin/env python3
"""Raw UDP path test (no BondTunnel logic): how much UDP can the route carry?

Server (on the VPS, after `sudo systemctl stop bondtunnel`):
    python3 udptest.py server 6001
Client (phone / PC):
    python3 udptest.py client SERVER_IP 6001 [5 10 20]

The server sends paced UDP at each requested rate (Mbit/s) for a few seconds;
the client reports delivered rate, loss and reordering. Works on Python 3.8+.
"""
import socket
import struct
import sys
import time

PKT = 1200
HDR = struct.Struct("!II")        # seq, test id


def serve(port):
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    s.bind(("0.0.0.0", port))
    print("udptest server on UDP %d (Ctrl+C to stop)" % port, flush=True)
    while True:
        data, addr = s.recvfrom(2048)
        if not data.startswith(b"GO "):
            continue
        try:
            _, mbit, secs, tid = data.decode().split()
            mbit, secs, tid = float(mbit), float(secs), int(tid)
        except ValueError:
            continue
        blast(s, addr, mbit, secs, tid)


def blast(s, addr, mbit, secs, tid):
    interval = PKT * 8 / (mbit * 1e6)
    pad = b"x" * (PKT - HDR.size)
    t0 = time.perf_counter()
    n = 0
    total = int(secs / interval)
    while n < total:
        due = int((time.perf_counter() - t0) / interval) + 1
        while n < min(due, total):
            s.sendto(HDR.pack(n, tid) + pad, addr)
            n += 1
        time.sleep(0.0005)
    for _ in range(10):                      # end marker, repeated in case of loss
        s.sendto(b"END %d %d" % (tid, total), addr)
        time.sleep(0.02)


def client(host, port, rates, secs=5.0):
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    s.settimeout(1.0)
    print("%-10s %-14s %-9s %-11s %s" % ("target", "received", "loss", "reordered", "note"))
    for tid, mbit in enumerate(rates, 1):
        got = set()
        top = -1
        reord = 0
        first = last = None
        sent_total = None
        s.settimeout(0.05)
        try:
            while True:
                s.recvfrom(2048)                     # drain leftovers
        except socket.timeout:
            pass
        s.settimeout(1.0)
        s.sendto(b"GO %g %g %d" % (mbit, secs, tid), (host, port))
        deadline = time.time() + secs + 8
        while time.time() < deadline:
            try:
                data, _ = s.recvfrom(2048)
            except socket.timeout:
                if got:
                    break
                continue
            if data.startswith(b"END "):
                try:
                    parts = data.split()
                    if int(parts[1]) != tid:
                        continue                     # stale marker from the previous test
                    sent_total = int(parts[2])
                except (IndexError, ValueError):
                    continue
                break
            if len(data) < HDR.size:
                continue
            seq, t = HDR.unpack_from(data)
            if t != tid:
                continue
            now = time.perf_counter()
            first = first or now
            last = now
            if seq < top:
                reord += 1
            top = max(top, seq)
            got.add(seq)
        sent_total = sent_total or (top + 1)
        if not got or last == first:
            print("%-10s nothing received" % ("%g Mbit/s" % mbit))
            continue
        rate = len(got) * PKT * 8 / (last - first) / 1e6
        loss = 100.0 * (1 - len(got) / max(1, sent_total))
        print("%-10s %-14s %-9s %-11s %s" % (
            "%g Mbit/s" % mbit, "%.1f Mbit/s" % rate, "%.1f %%" % loss,
            "%.1f %%" % (100.0 * reord / len(got)),
            "OK" if loss < 1 else ("lossy" if loss < 5 else "BAD")), flush=True)
        time.sleep(1.5)


if __name__ == "__main__":
    a = sys.argv[1:]
    if len(a) >= 2 and a[0] == "server":
        serve(int(a[1]))
    elif len(a) >= 3 and a[0] == "client":
        client(a[1], int(a[2]), [float(x) for x in a[3:]] or [5, 10, 20])
    else:
        print(__doc__)
