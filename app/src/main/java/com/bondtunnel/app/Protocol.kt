package com.bondtunnel.app

import android.util.Log
import java.nio.ByteBuffer
import java.util.ArrayDeque
import java.util.concurrent.ScheduledExecutorService
import java.util.concurrent.TimeUnit
import kotlin.math.max
import kotlin.math.min

/**
 * Kotlin port of bond.py. All protocol state is touched ONLY on the single "core" thread
 * (a ScheduledExecutorService). Other threads must use core.execute { ... }.
 * Only the @Volatile fields are read from other threads (UI stats, proxy back-pressure).
 */
object Wire {
    const val CHUNK = 1200
    const val HDR_LEN = 13          // type:1 session:4 seq:4 ack:4
    const val DATA = 1
    const val ACK = 2
    const val PING = 3
    const val PONG = 4
    const val MAX_WINDOW = 2048
    const val MAX_CWND = 2048.0
    const val DEAD_AFTER = 2.0
    const val PING_EVERY = 0.5
    const val TICK_MS = 20L
    const val MAX_SACK = 64
    const val IDLE_TIMEOUT = 120.0
    val EMPTY = ByteArray(0)

    fun now(): Double = System.nanoTime() / 1e9

    fun pack(t: Int, sid: Long, seq: Long, ack: Long, payload: ByteArray = EMPTY): ByteArray {
        val b = ByteBuffer.allocate(HDR_LEN + payload.size)
        b.put(t.toByte())
        b.putInt(sid.toInt())
        b.putInt(seq.toInt())
        b.putInt(ack.toInt())
        b.put(payload)
        return b.array()
    }
}

/** One physical path (WiFi or mobile). */
class Link(val idx: Int, val name: String) {
    lateinit var crypto: PacketCrypto

    /** Set by NetworkBinder when a socket bound to this network is ready. Called on core thread. */
    @Volatile var sender: ((ByteArray) -> Unit)? = null

    @Volatile var alive = false
    @Volatile var lastRx = 0.0
    var lastPing = 0.0
    @Volatile var srtt = Double.NaN
    var rttvar = 0.0
    @Volatile var minRtt = Double.NaN      // windowed minimum RTT (~ propagation delay)
    var minRttT = 0.0
    @Volatile var bytesTx = 0L
    @Volatile var bytesRx = 0L
    @Volatile var sendErrors = 0L
    @Volatile var lastError: String? = null

    fun hasPeer() = sender != null

    fun send(plain: ByteArray) {
        val s = sender ?: return
        val sealed = crypto.seal(plain)
        s(sealed)
        bytesTx += sealed.size
    }

    /** Estimated queueing delay: smoothed RTT above the minimum. */
    fun qdelay(): Double = if (srtt.isNaN() || minRtt.isNaN()) 0.0 else max(0.0, srtt - minRtt)

    fun rttSample(r: Double, now: Double = Wire.now()) {
        if (minRtt.isNaN() || r <= minRtt || now - minRttT > 10.0) {
            minRtt = r
            minRttT = now
        }
        if (srtt.isNaN()) {
            srtt = r
            rttvar = r / 2
        } else {
            rttvar = 0.75 * rttvar + 0.25 * Math.abs(srtt - r)
            srtt = 0.875 * srtt + 0.125 * r
        }
    }

    fun rto(): Double = if (srtt.isNaN()) 0.6 else min(3.0, max(0.2, srtt + 4 * rttvar))
}

class Sent(val seq: Long, val t: Double)

/**
 * Per-session, per-link congestion state. Delay-based window: it grows while the link's queue
 * is short and backs off when the queue builds. Isolated loss on an uncongested link (typical
 * for radio links) does NOT shrink the window; it is just retransmitted quickly (RACK).
 */
class PathState(val link: Link) {
    var cwnd = 10.0
    var slow = true
    val inflight = HashSet<Long>()
    var lastCut = 0.0
    val order = ArrayDeque<Sent>()   // (seq, send time) in send order on this link
    var rack = 0.0                   // send time of the newest packet acked on this link
    var ackedW = 0
    var lostW = 0
    var wStart = 0.0
}

class Out(val seq: Long, val data: ByteArray) {
    var sent = 0.0
    var retries = 0
    val paths = HashSet<Int>()
    var inRetx = false
}

/** A reliable, ordered, bidirectional byte stream bonded over all links. onData(EMPTY) == peer FIN. */
class Session(
    private val mux: Mux,
    val sid: Long,
    private val onData: (ByteArray) -> Unit,
    private val onClose: () -> Unit
) {
    private val paths = mux.links.map { PathState(it) }
    private var nextSeq = 1L
    private var base = 1L
    private val unacked = LinkedHashMap<Long, Out>()
    private val retx = ArrayDeque<Long>()
    private val outq = ArrayDeque<ByteArray>()
    private var finQueued = false
    private var finSeq = -1L

    private var expect = 1L
    private val rbuf = HashMap<Long, ByteArray>()
    private var finRcvd = false

    @Volatile var closed = false
    /** True while the proxy thread may feed more data (back-pressure). */
    @Volatile var hasSpace = true
    var lastActivity = Wire.now()

    init {
        mux.sessions[sid] = this
    }

    // ---------------- public API (core thread) ----------------
    fun send(data: ByteArray) {
        if (closed || data.isEmpty()) return
        var i = 0
        while (i < data.size) {
            val end = min(i + Wire.CHUNK, data.size)
            outq.add(data.copyOfRange(i, end))
            i = end
        }
        pump()
        updateSpace()
    }

    fun sendFin() {
        if (closed || finQueued) return
        finQueued = true
        outq.add(Wire.EMPTY)
        pump()
    }

    fun finished() = finSeq >= 0 && !unacked.containsKey(finSeq) && finRcvd

    /** Called by Mux when the session is removed. */
    fun close() = onClose()

    private fun updateSpace() {
        hasSpace = closed || (unacked.size + outq.size < Wire.MAX_WINDOW)
    }

    // ---------------- sending / scheduling ----------------
    fun pump() {
        val redundant = mux.mode == "redundant"
        val now = Wire.now()
        while (!retx.isEmpty() || !outq.isEmpty()) {
            val alive = paths.filter { it.link.alive && it.link.hasPeer() }
            if (alive.isEmpty()) break
            val targets: List<PathState>
            if (redundant) {
                if (alive.any { it.inflight.size >= max(1, it.cwnd.toInt()) }) break
                targets = alive
            } else {
                val cands = alive.filter { it.inflight.size < max(1, it.cwnd.toInt()) }
                if (cands.isEmpty()) break
                // min-RTT first: use the fastest link until its window is full, then spill over
                targets = listOf(cands.minByOrNull { if (it.link.srtt.isNaN()) 0.0 else it.link.srtt }!!)
            }
            var o: Out? = null
            while (!retx.isEmpty()) {
                val seq = retx.poll()
                o = unacked[seq]
                if (o != null) {
                    o.inRetx = false
                    o.retries++
                    break
                }
            }
            if (o == null) {
                if (outq.isEmpty()) break
                val data = outq.poll()
                o = Out(nextSeq, data)
                nextSeq++
                unacked[o.seq] = o
                if (data.isEmpty()) finSeq = o.seq
            }
            val cur: Out = o!!
            cur.sent = now
            val pkt = Wire.pack(Wire.DATA, sid, cur.seq, 0, cur.data)
            for (p in targets) {
                cur.paths.add(p.link.idx)
                p.inflight.add(cur.seq)
                p.order.add(Sent(cur.seq, now))
                p.link.send(pkt)
            }
        }
    }

    fun tick(now: Double) {
        for ((seq, o) in unacked.entries.toList()) {
            if (o.paths.isEmpty()) continue
            var rto = 0.0
            for (i in o.paths) rto = max(rto, mux.links[i].rto())
            rto *= (1 shl min(o.retries, 3))
            if (now - o.sent > rto) {
                for (i in o.paths.toList()) {
                    val p = paths[i]
                    p.inflight.remove(seq)
                    onLoss(p, 1, now, true)
                }
                o.paths.clear()
                if (!o.inRetx) {
                    o.inRetx = true
                    retx.add(seq)
                }
            }
        }
        for (p in paths) windowCheck(p, now)
        pump()
        updateSpace()
    }

    /** Failover: move everything in flight on a dead link to the others. */
    fun linkDown(idx: Int) {
        val p = paths[idx]
        for (seq in p.inflight.toList()) {
            val o = unacked[seq] ?: continue
            o.paths.remove(idx)
            if (o.paths.isEmpty() && !o.inRetx) {
                o.inRetx = true
                retx.add(seq)
            }
        }
        p.inflight.clear()
        p.order.clear()
        p.rack = 0.0
        p.cwnd = 4.0
        p.slow = true
        pump()
    }

    fun linkUp(idx: Int) {
        val p = paths[idx]
        p.cwnd = 4.0
        p.slow = true
        pump()
    }

    // ---------------- receiving ----------------
    fun onPacket(idx: Int, t: Int, seq: Long, ack: Long, payload: ByteArray, now: Double) {
        lastActivity = now
        val link = mux.links[idx]
        if (t == Wire.DATA) {
            if (seq >= expect && seq < expect + 2 * Wire.MAX_WINDOW && !rbuf.containsKey(seq)) {
                rbuf[seq] = payload
            }
            while (true) {
                val d = rbuf.remove(expect) ?: break
                expect++
                if (d.isEmpty()) finRcvd = true
                onData(d)
            }
            val sack: List<Long> = if (rbuf.isEmpty()) emptyList<Long>() else rbuf.keys.sorted().take(Wire.MAX_SACK)
            val sb = ByteBuffer.allocate(4 * sack.size)
            for (s in sack) sb.putInt(s.toInt())
            link.send(Wire.pack(Wire.ACK, sid, seq, expect, sb.array()))
        } else if (t == Wire.ACK) {
            onAck(idx, seq, ack, payload, now)
        }
    }

    private fun onAck(idx: Int, echo: Long, cumIn: Long, payload: ByteArray, now: Double) {
        val link = mux.links[idx]
        val o = unacked[echo]
        if (o != null && o.retries == 0 && o.paths.contains(idx)) {
            link.rttSample(now - o.sent, now)  // Karn: only sample first transmissions
        }
        val cum = min(cumIn, nextSeq)
        val newly = ArrayList<Long>()
        var s = base
        while (s < cum) {
            newly.add(s)
            s++
        }
        base = max(base, cum)
        val bb = ByteBuffer.wrap(payload)
        while (bb.remaining() >= 4) newly.add(bb.getInt().toLong() and 0xFFFFFFFFL)
        newly.add(echo)
        for (seq in newly) ackOne(seq, now)
        for (p in paths) if (!p.order.isEmpty()) rackScan(p, now)
        pump()
        updateSpace()
    }

    private fun ackOne(seq: Long, now: Double) {
        val o = unacked.remove(seq) ?: return
        for (i in o.paths) {
            val p = paths[i]
            p.inflight.remove(seq)
            p.ackedW++
            if (o.sent > p.rack) p.rack = o.sent
            grow(p, now)
        }
    }

    // ---------------- congestion control ----------------
    /** Queueing delay above which a link counts as congested (allows for radio jitter). */
    private fun hi(link: Link): Double =
        max(0.030, 0.50 * (if (link.minRtt.isNaN()) 0.05 else link.minRtt)) + 2.0 * link.rttvar

    private fun grow(p: PathState, now: Double) {
        val link = p.link
        val qd = link.qdelay()
        val h = hi(link)
        if (p.slow) {
            if (qd > 0.5 * h) {
                p.slow = false                       // leave slow start when the queue starts to fill
            } else {
                p.cwnd = min(Wire.MAX_CWND, p.cwnd + 1.0)
                return
            }
        }
        if (qd < h) {
            p.cwnd = min(Wire.MAX_CWND, p.cwnd + 0.1)           // about +10% per RTT
        } else if (now - p.lastCut > (if (link.srtt.isNaN()) 0.1 else link.srtt)) {
            p.cwnd = max(4.0, p.cwnd * 0.85)                    // queue too long: back off
            p.lastCut = now
        }
    }

    private fun onLoss(p: PathState, n: Int, now: Double, timeout: Boolean) {
        p.lostW += n
        val link = p.link
        if (now - p.lastCut < (if (link.srtt.isNaN()) 0.3 else link.srtt)) return   // once per RTT
        if (timeout) {
            p.cwnd = max(4.0, p.cwnd * 0.7)                     // silence: strong signal
        } else if (link.qdelay() > 0.6 * hi(link)) {
            p.cwnd = max(4.0, p.cwnd * 0.85)                    // loss while a queue is building
        } else {
            return                                              // radio loss: retransmit, keep the window
        }
        p.slow = false
        p.lastCut = now
    }

    /** If more than ~10% of packets are lost, back off even without a queue signal. */
    private fun windowCheck(p: PathState, now: Double) {
        val w = max(if (p.link.srtt.isNaN()) 0.2 else p.link.srtt, 0.1)
        if (now - p.wStart >= w) {
            val total = p.ackedW + p.lostW
            if (total >= 20 && p.lostW > 0.10 * total && now - p.lastCut > w) {
                p.cwnd = max(4.0, p.cwnd * 0.7)
                p.slow = false
                p.lastCut = now
            }
            p.ackedW = 0
            p.lostW = 0
            p.wStart = now
        }
    }

    /** RACK-style loss detection: lost if a packet sent LATER on the same link was already acked. */
    private fun rackScan(p: PathState, now: Double) {
        val mr = if (p.link.minRtt.isNaN()) 0.05 else p.link.minRtt
        val limit = p.rack - max(0.005, mr * 0.125)
        var lost = 0
        while (true) {
            val e = p.order.peekFirst() ?: break
            val o = unacked[e.seq]
            if (o == null || !p.inflight.contains(e.seq) || o.sent != e.t) {
                p.order.pollFirst()                             // stale entry (acked / resent)
                continue
            }
            if (e.t >= limit) break
            p.order.pollFirst()
            p.inflight.remove(e.seq)
            o.paths.remove(p.link.idx)
            if (o.paths.isEmpty() && !o.inRetx) {
                o.inRetx = true
                retx.add(e.seq)
            }
            lost++
        }
        if (lost > 0) onLoss(p, lost, now, false)
    }
}

class LinkStat(
    val name: String, val alive: Boolean, val hasPeer: Boolean, val bytesTx: Long, val bytesRx: Long,
    val rttMs: Double, val rxAgeSec: Double, val sendErrors: Long, val lastError: String?
)

/** Owns the links, demultiplexes packets to sessions, runs timers. */
class Mux(
    val links: List<Link>,
    var mode: String,
    passphrase: String,
    role: Byte,
    val core: ScheduledExecutorService
) {
    val sessions = HashMap<Long, Session>()
    private val tombs = HashMap<Long, Double>()
    val crypto = PacketCrypto(passphrase, role)

    init {
        for (l in links) l.crypto = crypto
    }

    fun start() {
        core.scheduleWithFixedDelay({
            try {
                tick()
            } catch (e: Throwable) {
                Log.e("Mux", "tick failed", e)
            }
        }, Wire.TICK_MS, Wire.TICK_MS, TimeUnit.MILLISECONDS)
    }

    fun stats(): List<LinkStat> = links.map {
        LinkStat(
            it.name, it.alive, it.hasPeer(), it.bytesTx, it.bytesRx,
            if (it.srtt.isNaN()) -1.0 else it.srtt * 1000,
            if (it.lastRx == 0.0) -1.0 else Wire.now() - it.lastRx,
            it.sendErrors, it.lastError
        )
    }

    /** Core thread: a new session id not in use. */
    fun newSessionId(): Long {
        while (true) {
            val sid = (java.util.concurrent.ThreadLocalRandom.current().nextLong() and 0xFFFFFFFFL)
            if (sid != 0L && !sessions.containsKey(sid)) return sid
        }
    }

    /** Core thread: a datagram arrived on link idx. */
    fun datagram(idx: Int, data: ByteArray, len: Int) {
        val plain = crypto.open(data, len) ?: return
        val link = links[idx]
        val now = Wire.now()
        link.bytesRx += len
        link.lastRx = now
        if (!link.alive) {
            link.alive = true
            for (s in sessions.values.toList()) s.linkUp(idx)
        }
        val bb = ByteBuffer.wrap(plain)
        val t = bb.get().toInt() and 0xFF
        val sid = bb.getInt().toLong() and 0xFFFFFFFFL
        val seq = bb.getInt().toLong() and 0xFFFFFFFFL
        val ack = bb.getInt().toLong() and 0xFFFFFFFFL
        val payload = plain.copyOfRange(Wire.HDR_LEN, plain.size)
        when (t) {
            Wire.PING -> link.send(Wire.pack(Wire.PONG, 0, 0, 0, payload))
            Wire.PONG -> if (payload.size >= 8) {
                val t0 = ByteBuffer.wrap(payload).getDouble()
                link.rttSample(max(0.0001, now - t0))
            }
            else -> {
                val s = sessions[sid]
                if (s == null) {
                    // peer is retransmitting into a session we already finished: ack everything
                    if (tombs.containsKey(sid) && t == Wire.DATA) {
                        link.send(Wire.pack(Wire.ACK, sid, seq, seq + 1))
                    }
                    return
                }
                s.onPacket(idx, t, seq, ack, payload, now)
            }
        }
    }

    /** Core thread: the network behind link idx went away. */
    fun linkLost(idx: Int) {
        val l = links[idx]
        l.alive = false
        for (s in sessions.values.toList()) s.linkDown(idx)
    }

    private fun close(s: Session, now: Double) {
        s.closed = true
        s.hasSpace = true
        sessions.remove(s.sid)
        tombs[s.sid] = now + 30
        s.close()
    }

    private fun tick() {
        val now = Wire.now()
        for (l in links) {
            if (l.hasPeer() && now - l.lastPing > Wire.PING_EVERY) {
                l.lastPing = now
                l.send(Wire.pack(Wire.PING, 0, 0, 0, ByteBuffer.allocate(8).putDouble(now).array()))
            }
            if (l.alive && now - l.lastRx > Wire.DEAD_AFTER) {
                l.alive = false
                for (s in sessions.values.toList()) s.linkDown(l.idx)
            }
        }
        for (s in sessions.values.toList()) {
            s.tick(now)
            if (s.finished() || now - s.lastActivity > Wire.IDLE_TIMEOUT) close(s, now)
        }
        if (tombs.isNotEmpty()) tombs.entries.removeAll { it.value <= now }
    }

    /** Close everything (service stopping). Core thread. */
    fun shutdown() {
        for (s in sessions.values.toList()) close(s, Wire.now())
    }
}
