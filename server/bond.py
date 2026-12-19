"""bond.py - core of a tiny Speedify-style link-bonding tunnel.

Idea: a byte stream is cut into numbered chunks. Chunks are sprayed over several
UDP "links" (e.g. WiFi + mobile). The other side puts them back in order.
Each link has its own congestion window, so fast links carry more.
Lost chunks are retransmitted (on whichever link is best), and if a link dies
its in-flight chunks are moved to the surviving links (seamless failover).

Wire format (every UDP datagram):
  | nonce:12 | ChaCha20-Poly1305( type:1 | session:4 | seq:4 | ack:4 | payload ) | tag:16 |
Key = PBKDF2-HMAC-SHA256(passphrase, "bondtunnel-v1", 20000 iters, 32 bytes).
Nonce = role byte ('C' client / 'S' server) + 3 random bytes + 8-byte counter.
"""
import asyncio
import hashlib
import os
import struct
import time
from collections import deque

from cryptography.hazmat.primitives.ciphers.aead import ChaCha20Poly1305

CHUNK = 1200            # payload bytes per packet (stay under typical MTU)
HDR = struct.Struct("!BIII")
NONCE_LEN = 12
OVERHEAD = NONCE_LEN + 16   # nonce + Poly1305 tag
DATA, ACK, PING, PONG = 1, 2, 3, 4
MAX_WINDOW = 2048       # max chunks buffered per session (backpressure limit)
MAX_CWND = 512.0
DEAD_AFTER = 2.0        # seconds of silence before a link is declared dead
PING_EVERY = 0.5
TICK = 0.02
MAX_SACK = 64
IDLE_TIMEOUT = 120.0


def derive_key(passphrase):
    return hashlib.pbkdf2_hmac("sha256", passphrase.encode("utf-8"), b"bondtunnel-v1", 20000, 32)


class Crypto:
    """Authenticated encryption for every packet. role is b"C" (client) or b"S" (server)."""

    def __init__(self, passphrase, role):
        self.aead = ChaCha20Poly1305(derive_key(passphrase))
        self.prefix = role + os.urandom(3)
        self.counter = 0

    def seal(self, plain):
        self.counter += 1
        nonce = self.prefix + struct.pack("!Q", self.counter)
        return nonce + self.aead.encrypt(nonce, plain, None)

    def open(self, data):
        if len(data) < OVERHEAD + HDR.size:
            return None
        try:
            return self.aead.decrypt(data[:NONCE_LEN], data[NONCE_LEN:], None)
        except Exception:
            return None                 # wrong key / tampered / garbage


class Link:
    """One physical path (one UDP socket), shared by all sessions."""

    def __init__(self, idx, name, connected):
        self.idx = idx
        self.name = name
        self.connected = connected      # client sockets are connect()ed to the server
        self.crypto = None              # set by Mux
        self.transport = None
        self.addr = None                # server side: learned from incoming packets
        self.alive = True
        self.last_rx = time.monotonic()
        self.last_ping = 0.0
        self.srtt = None
        self.rttvar = 0.0
        self.bytes_tx = 0
        self.bytes_rx = 0

    def has_peer(self):
        return self.transport is not None and (self.connected or self.addr is not None)

    def send(self, pkt):
        if not self.has_peer():
            return
        pkt = self.crypto.seal(pkt)
        if self.connected:
            self.transport.sendto(pkt)
        else:
            self.transport.sendto(pkt, self.addr)
        self.bytes_tx += len(pkt)

    def rtt_sample(self, r):
        if self.srtt is None:
            self.srtt, self.rttvar = r, r / 2
        else:
            self.rttvar = 0.75 * self.rttvar + 0.25 * abs(self.srtt - r)
            self.srtt = 0.875 * self.srtt + 0.125 * r

    def rto(self):
        if self.srtt is None:
            return 0.6
        return min(3.0, max(0.2, self.srtt + 4 * self.rttvar))


class PathState:
    """Per-session, per-link congestion state (AIMD, like a mini TCP per link)."""
    __slots__ = ("link", "cwnd", "ssthresh", "inflight", "last_cut")

    def __init__(self, link):
        self.link = link
        self.cwnd = 10.0
        self.ssthresh = 1e9
        self.inflight = set()
        self.last_cut = 0.0


class Out:
    __slots__ = ("seq", "data", "sent", "retries", "paths", "in_retx")

    def __init__(self, seq, data):
        self.seq = seq
        self.data = data
        self.sent = 0.0
        self.retries = 0
        self.paths = set()      # link indexes this chunk is currently in flight on
        self.in_retx = False


class Session:
    """A reliable, ordered, bidirectional byte stream bonded over all links."""

    def __init__(self, mux, sid, on_data, on_close=None):
        self.mux, self.sid = mux, sid
        self.on_data, self.on_close = on_data, on_close   # on_data(b"") == peer FIN
        self.paths = [PathState(l) for l in mux.links]
        # sender side
        self.next_seq = 1
        self.base = 1
        self.unacked = {}
        self.retx = deque()
        self.outq = deque()
        self.fin_queued = False
        self.fin_seq = None
        # receiver side
        self.expect = 1
        self.rbuf = {}
        self.fin_rcvd = False
        self.closed = False
        self.space_evt = asyncio.Event()
        self.space_evt.set()
        self.last_activity = time.monotonic()
        mux.sessions[sid] = self

    # ---------------- public API ----------------
    def send(self, data):
        if self.closed or not data:
            return
        for i in range(0, len(data), CHUNK):
            self.outq.append(data[i:i + CHUNK])
        self.pump()
        self._update_space()

    def send_fin(self):
        if self.closed or self.fin_queued:
            return
        self.fin_queued = True
        self.outq.append(b"")
        self.pump()

    async def wait_space(self):
        await self.space_evt.wait()

    def finished(self):
        return (self.fin_seq is not None and self.fin_seq not in self.unacked
                and self.fin_rcvd)

    # ---------------- sending / scheduling ----------------
    def _update_space(self):
        if self.closed or len(self.unacked) + len(self.outq) < MAX_WINDOW:
            self.space_evt.set()
        else:
            self.space_evt.clear()

    def pump(self):
        """Send as much as the per-link congestion windows allow."""
        redundant = self.mux.mode == "redundant"
        now = time.monotonic()
        while self.retx or self.outq:
            alive = [p for p in self.paths if p.link.alive and p.link.has_peer()]
            if not alive:
                break
            if redundant:
                if any(len(p.inflight) >= max(1, int(p.cwnd)) for p in alive):
                    break
                targets = alive
            else:
                cands = [p for p in alive if len(p.inflight) < max(1, int(p.cwnd))]
                if not cands:
                    break
                # min-RTT-first: use the fastest link until its window is full,
                # then spill over to the next one.
                targets = [min(cands, key=lambda p: p.link.srtt or 0.0)]
            o = None
            while self.retx:
                seq = self.retx.popleft()
                o = self.unacked.get(seq)
                if o is not None:
                    o.in_retx = False
                    o.retries += 1
                    break
            if o is None:
                if not self.outq:
                    break
                data = self.outq.popleft()
                o = Out(self.next_seq, data)
                self.next_seq += 1
                self.unacked[o.seq] = o
                if data == b"":
                    self.fin_seq = o.seq
            o.sent = now
            pkt = HDR.pack(DATA, self.sid, o.seq, 0) + o.data
            for p in targets:
                o.paths.add(p.link.idx)
                p.inflight.add(o.seq)
                p.link.send(pkt)

    def tick(self, now):
        for seq, o in list(self.unacked.items()):
            if not o.paths:
                continue
            rto = max(self.mux.links[i].rto() for i in o.paths) * (2 ** min(o.retries, 3))
            if now - o.sent > rto:
                for i in list(o.paths):
                    p = self.paths[i]
                    p.inflight.discard(seq)
                    if now - p.last_cut > (p.link.srtt or 0.3):    # one cut per RTT
                        p.ssthresh = max(2.0, p.cwnd / 2)
                        p.cwnd = p.ssthresh
                        p.last_cut = now
                o.paths.clear()
                if not o.in_retx:
                    o.in_retx = True
                    self.retx.append(seq)
        self.pump()
        self._update_space()

    def link_down(self, idx):
        """Failover: move everything in flight on a dead link to the others."""
        p = self.paths[idx]
        for seq in list(p.inflight):
            o = self.unacked.get(seq)
            if o is None:
                continue
            o.paths.discard(idx)
            if not o.paths and not o.in_retx:
                o.in_retx = True
                self.retx.append(seq)
        p.inflight.clear()
        p.cwnd = 2.0
        self.pump()

    def link_up(self, idx):
        self.paths[idx].cwnd = 2.0
        self.pump()

    # ---------------- receiving ----------------
    def on_packet(self, idx, t, seq, ack, payload, now):
        self.last_activity = now
        link = self.mux.links[idx]
        if t == DATA:
            if self.expect <= seq < self.expect + 2 * MAX_WINDOW and seq not in self.rbuf:
                self.rbuf[seq] = payload
            while self.expect in self.rbuf:
                d = self.rbuf.pop(self.expect)
                self.expect += 1
                if d == b"":
                    self.fin_rcvd = True
                self.on_data(d)
            sack = sorted(self.rbuf)[:MAX_SACK] if self.rbuf else ()
            link.send(HDR.pack(ACK, self.sid, seq, self.expect)
                      + struct.pack("!%dI" % len(sack), *sack))
        elif t == ACK:
            self._on_ack(idx, seq, ack, payload, now)

    def _on_ack(self, idx, echo, cum, payload, now):
        link = self.mux.links[idx]
        o = self.unacked.get(echo)
        if o is not None and o.retries == 0 and idx in o.paths:
            link.rtt_sample(now - o.sent)       # Karn: only sample first transmissions
        cum = min(cum, self.next_seq)
        newly = list(range(self.base, cum)) if cum > self.base else []
        self.base = max(self.base, cum)
        n = len(payload) // 4
        if n:
            newly.extend(struct.unpack("!%dI" % n, payload[:n * 4]))
        newly.append(echo)
        for seq in newly:
            self._ack_one(seq)
        self.pump()
        self._update_space()

    def _ack_one(self, seq):
        o = self.unacked.pop(seq, None)
        if o is None:
            return
        for i in o.paths:
            p = self.paths[i]
            p.inflight.discard(seq)
            if p.cwnd < p.ssthresh:
                p.cwnd = min(MAX_CWND, p.cwnd + 1.0)          # slow start
            else:
                p.cwnd = min(MAX_CWND, p.cwnd + 1.0 / p.cwnd)  # congestion avoidance


class Mux:
    """Owns the links, demultiplexes packets to sessions, runs timers."""

    def __init__(self, links, mode, passphrase, role, on_new_session=None):
        self.links = links
        self.mode = mode                    # "speed" or "redundant"
        self.crypto = Crypto(passphrase, role)
        for l in links:
            l.crypto = self.crypto
        self.sessions = {}
        self.closed = {}                    # tombstones for recently closed sessions
        self.on_new_session = on_new_session   # server side: sid -> Session

    def start(self, stats_every=0):
        asyncio.ensure_future(self._tick_loop())
        if stats_every:
            asyncio.ensure_future(self._stats_loop(stats_every))

    def datagram(self, idx, data, addr):
        body = self.crypto.open(data)
        if body is None:
            return                           # wrong key / garbage: ignore
        link = self.links[idx]
        now = time.monotonic()
        link.bytes_rx += len(data)
        link.last_rx = now
        if not link.connected:
            link.addr = addr
        if not link.alive:
            link.alive = True
            for s in list(self.sessions.values()):
                s.link_up(idx)
        t, sid, seq, ack = HDR.unpack_from(body)
        payload = body[HDR.size:]
        if t == PING:
            link.send(HDR.pack(PONG, 0, 0, 0) + payload)
            return
        if t == PONG:
            if len(payload) >= 8:
                link.rtt_sample(max(0.0001, now - struct.unpack("!d", payload[:8])[0]))
            return
        s = self.sessions.get(sid)
        if s is None:
            if sid in self.closed:
                if t == DATA:               # peer is retransmitting into a finished session
                    link.send(HDR.pack(ACK, sid, seq, seq + 1))
                return
            if t == DATA and self.on_new_session:
                s = self.on_new_session(sid)
            else:
                return
        s.on_packet(idx, t, seq, ack, payload, now)

    def _close(self, s, now):
        s.closed = True
        s.space_evt.set()
        self.sessions.pop(s.sid, None)
        self.closed[s.sid] = now + 30
        if s.on_close:
            s.on_close()

    async def _tick_loop(self):
        while True:
            await asyncio.sleep(TICK)
            now = time.monotonic()
            for l in self.links:
                if l.has_peer() and now - l.last_ping > PING_EVERY:
                    l.last_ping = now
                    l.send(HDR.pack(PING, 0, 0, 0) + struct.pack("!d", now))
                if l.alive and now - l.last_rx > DEAD_AFTER:
                    l.alive = False
                    for s in list(self.sessions.values()):
                        s.link_down(l.idx)
            for s in list(self.sessions.values()):
                s.tick(now)
                if s.finished() or now - s.last_activity > IDLE_TIMEOUT:
                    self._close(s, now)
            if self.closed:
                self.closed = {k: v for k, v in self.closed.items() if v > now}

    async def _stats_loop(self, every):
        last = [(l.bytes_tx, l.bytes_rx) for l in self.links]
        while True:
            await asyncio.sleep(every)
            parts = []
            for i, l in enumerate(self.links):
                tx0, rx0 = last[i]
                last[i] = (l.bytes_tx, l.bytes_rx)
                rtt = "  ?  " if l.srtt is None else "%4.0fms" % (l.srtt * 1000)
                parts.append("%s %s up %5.0f KB/s down %5.0f KB/s rtt %s" % (
                    "\U0001F7E2" if l.alive else "\U0001F534", l.name,
                    (l.bytes_tx - tx0) / every / 1024, (l.bytes_rx - rx0) / every / 1024, rtt))
            print(" | ".join(parts), flush=True)


class LinkProtocol(asyncio.DatagramProtocol):
    def __init__(self, mux, idx):
        self.mux, self.idx = mux, idx

    def connection_made(self, transport):
        self.mux.links[self.idx].transport = transport

    def datagram_received(self, data, addr):
        self.mux.datagram(self.idx, data, addr)

    def error_received(self, exc):
        pass
