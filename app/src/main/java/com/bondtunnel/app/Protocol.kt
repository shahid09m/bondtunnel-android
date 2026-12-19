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
    const val MAX_CWND = 512.0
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
    @Volatile var bytesTx = 0L
    @Volatile var bytesRx = 0L

    fun hasPeer() = sender != null

    fun send(plain: ByteArray) {
        val s = sender ?: return
        val sealed = crypto.seal(plain)
        s(sealed)
        bytesTx += sealed.size
    }

    fun rttSample(r: Double) {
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

/** Per-session, per-link congestion state (AIMD). */
class PathState(val link: Link) {
    var cwnd = 10.0
    var ssthresh = 1e9
    val inflight = HashSet<Long>()
    var lastCut = 0.0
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
                    val srtt = if (p.link.srtt.isNaN()) 0.3 else p.link.srtt
                    if (now - p.lastCut > srtt) {          // one cut per RTT
                        p.ssthresh = max(2.0, p.cwnd / 2)
                        p.cwnd = p.ssthresh
                        p.lastCut = now
                    }
                }
                o.paths.clear()
                if (!o.inRetx) {
                    o.inRetx = true
                    retx.add(seq)
                }
            }
        }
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
        p.cwnd = 2.0
        pump()
    }

    fun linkUp(idx: Int) {
        paths[idx].cwnd = 2.0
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
            link.rttSample(now - o.sent)       // Karn: only sample first transmissions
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
        for (seq in newly) ackOne(seq)
        pump()
        updateSpace()
    }

    private fun ackOne(seq: Long) {
        val o = unacked.remove(seq) ?: return
        for (i in o.paths) {
            val p = paths[i]
            p.inflight.remove(seq)
            p.cwnd = if (p.cwnd < p.ssthresh) min(Wire.MAX_CWND, p.cwnd + 1.0)
            else min(Wire.MAX_CWND, p.cwnd + 1.0 / p.cwnd)
        }
    }
}

class LinkStat(val name: String, val alive: Boolean, val hasPeer: Boolean, val bytesTx: Long, val bytesRx: Long, val rttMs: Double)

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
        LinkStat(it.name, it.alive, it.hasPeer(), it.bytesTx, it.bytesRx, if (it.srtt.isNaN()) -1.0 else it.srtt * 1000)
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
