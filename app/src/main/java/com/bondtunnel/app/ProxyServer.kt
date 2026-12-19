package com.bondtunnel.app

import android.util.Log
import java.io.BufferedInputStream
import java.io.ByteArrayOutputStream
import java.io.InputStream
import java.io.OutputStream
import java.net.InetAddress
import java.net.ServerSocket
import java.net.Socket
import java.net.URI
import java.util.concurrent.Callable
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.ScheduledExecutorService
import java.util.concurrent.atomic.AtomicInteger

/**
 * Local proxy on 127.0.0.1:<port>. One port speaks both:
 *  - SOCKS5 (CONNECT)            -> Firefox, Telegram, this app's speed test ...
 *  - HTTP proxy (CONNECT + plain) -> Android "Wi-Fi proxy" settings, Chrome
 * Every connection becomes one bonded Session; the server opens the real connection.
 */
class ProxyServer(
    private val mux: Mux,
    private val core: ScheduledExecutorService,
    private val port: Int
) {
    private val tag = "ProxyServer"
    private var server: ServerSocket? = null
    @Volatile private var running = false

    fun start() {
        running = true
        val ss = ServerSocket(port, 64, InetAddress.getByName("127.0.0.1"))
        ss.reuseAddress = true
        server = ss
        Thread {
            while (running) {
                try {
                    val s = ss.accept()
                    Thread { handle(s) }.apply { isDaemon = true; name = "bond-conn" }.start()
                } catch (e: Exception) {
                    if (running) Log.w(tag, "accept failed", e)
                }
            }
        }.apply { isDaemon = true; name = "bond-accept" }.start()
    }

    fun stop() {
        running = false
        try {
            server?.close()
        } catch (e: Exception) { /* ignore */ }
    }

    private object Close

    private fun handle(sock: Socket) {
        var session: Session? = null
        try {
            sock.tcpNoDelay = true
            val inp = BufferedInputStream(sock.getInputStream(), 65536)
            val out = sock.getOutputStream()
            val first = inp.read()
            if (first < 0) return
            val target: String
            var initial: ByteArray? = null
            if (first == 5) {
                target = socks5(inp, out) ?: return
            } else {
                val r = httpProxy(first, inp, out) ?: return
                target = r.first
                initial = r.second
            }

            // data from the tunnel -> app socket, written by a dedicated thread
            val toApp = LinkedBlockingQueue<Any>()
            val writer = Thread {
                try {
                    while (true) {
                        val item = toApp.take()
                        if (item === Close) break
                        val d = item as ByteArray
                        if (d.isEmpty()) {
                            try { sock.shutdownOutput() } catch (e: Exception) { /* ignore */ }
                        } else {
                            out.write(d)
                            out.flush()
                        }
                    }
                } catch (e: Exception) {
                    // app went away
                } finally {
                    try { sock.close() } catch (e: Exception) { /* ignore */ }
                }
            }.apply { isDaemon = true; name = "bond-write" }
            writer.start()

            val s: Session = core.submit(Callable {
                val ns = Session(mux, mux.newSessionId(), { d -> toApp.put(d) }, { toApp.put(Close) })
                ns.send(target.toByteArray(Charsets.UTF_8))     // first chunk = destination host:port
                initial?.let { ns.send(it) }
                ns
            }).get()
            session = s

            val posted = AtomicInteger(0)
            val buf = ByteArray(Wire.CHUNK * 32)
            while (true) {
                while ((posted.get() > 2 || !s.hasSpace) && !s.closed) Thread.sleep(1)
                if (s.closed) break
                val n = inp.read(buf)
                if (n < 0) break
                val data = buf.copyOf(n)
                posted.incrementAndGet()
                core.execute {
                    try {
                        s.send(data)
                    } finally {
                        posted.decrementAndGet()
                    }
                }
            }
        } catch (e: Exception) {
            // connection error: fall through to cleanup
        } finally {
            val s = session
            if (s != null) {
                core.execute { s.sendFin() }
                // keep the app socket open until the download direction finishes
                var waited = 0
                while (!s.closed && waited < 1200 && running) {   // up to ~2 min
                    try { Thread.sleep(100) } catch (e: InterruptedException) { break }
                    waited++
                }
            } else {
                try { sock.close() } catch (e: Exception) { /* ignore */ }
            }
        }
    }

    private fun readFully(inp: InputStream, n: Int): ByteArray {
        val b = ByteArray(n)
        var off = 0
        while (off < n) {
            val r = inp.read(b, off, n - off)
            if (r < 0) throw java.io.EOFException()
            off += r
        }
        return b
    }

    /** First byte (0x05) already consumed. Returns "host:port" or null. */
    private fun socks5(inp: InputStream, out: OutputStream): String? {
        val nm = inp.read()
        if (nm < 0) return null
        readFully(inp, nm)                                   // offered auth methods (ignored)
        out.write(byteArrayOf(5, 0))                         // no authentication
        out.flush()
        val h = readFully(inp, 4)
        if (h[0].toInt() != 5 || h[1].toInt() != 1) {        // only CONNECT
            out.write(byteArrayOf(5, 7, 0, 1, 0, 0, 0, 0, 0, 0))
            out.flush()
            return null
        }
        val host = when (h[3].toInt()) {
            1 -> InetAddress.getByAddress(readFully(inp, 4)).hostAddress
            3 -> {
                val n = inp.read()
                if (n < 0) return null
                String(readFully(inp, n), Charsets.UTF_8)
            }
            4 -> InetAddress.getByAddress(readFully(inp, 16)).hostAddress
            else -> return null
        }
        val pb = readFully(inp, 2)
        val port = ((pb[0].toInt() and 0xFF) shl 8) or (pb[1].toInt() and 0xFF)
        out.write(byteArrayOf(5, 0, 0, 1, 0, 0, 0, 0, 0, 0)) // success (optimistic)
        out.flush()
        return "$host:$port"
    }

    /**
     * HTTP proxy request. First byte already consumed.
     * CONNECT host:port -> reply 200 and tunnel. Plain "GET http://host/..." -> forward the request as is.
     */
    private fun httpProxy(first: Int, inp: InputStream, out: OutputStream): Pair<String, ByteArray?>? {
        val head = ByteArrayOutputStream()
        head.write(first)
        var tail = first
        while (tail != 0x0D0A0D0A) {
            val b = inp.read()
            if (b < 0) return null
            head.write(b)
            tail = (tail shl 8) or b
            if (head.size() > 32768) return null
        }
        val text = head.toString("ISO-8859-1")
        val parts = text.substringBefore("\r\n").split(" ")
        if (parts.size < 3) return null
        return if (parts[0].equals("CONNECT", ignoreCase = true)) {
            out.write("HTTP/1.1 200 Connection established\r\n\r\n".toByteArray())
            out.flush()
            Pair(parts[1], null)
        } else {
            val uri = URI(parts[1])
            val host = uri.host ?: return null
            val p = if (uri.port > 0) uri.port else 80
            Pair("$host:$p", head.toByteArray())
        }
    }
}
