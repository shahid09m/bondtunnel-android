package com.bondtunnel.app

import android.content.Context
import android.net.ConnectivityManager
import android.net.Network
import android.net.NetworkCapabilities
import android.net.NetworkRequest
import java.net.DatagramPacket
import java.net.DatagramSocket
import java.net.Inet4Address
import java.net.InetSocketAddress
import java.util.concurrent.ScheduledExecutorService

/**
 * Asks Android for BOTH a WiFi network and a mobile-data network at the same time
 * (ConnectivityManager.requestNetwork), and opens one UDP socket bound to each.
 * Link 0 = WiFi -> server port1, link 1 = Mobile -> server port2.
 *
 * Every step is written to EventLog (shown in the app) so problems on a specific phone
 * can be diagnosed. A watchdog re-opens a link's socket if it stays silent.
 */
class NetworkBinder(
    context: Context,
    private val host: String,
    private val ports: List<Int>,
    private val mux: Mux,
    private val core: ScheduledExecutorService
) {
    private val cm = context.getSystemService(Context.CONNECTIVITY_SERVICE) as ConnectivityManager
    private val callbacks = ArrayList<ConnectivityManager.NetworkCallback>()
    private val sockets = arrayOfNulls<DatagramSocket>(2)
    private val current = arrayOfNulls<Network>(2)
    private val names = listOf("WiFi", "Mobile")
    private val lastReopen = DoubleArray(2)
    @Volatile private var running = false

    @Synchronized
    fun start() {
        running = true
        EventLog.add("starting: requesting WiFi and mobile networks")
        request(0, NetworkCapabilities.TRANSPORT_WIFI)
        request(1, NetworkCapabilities.TRANSPORT_CELLULAR)
        startWatchdog()
    }

    @Synchronized
    fun stop() {
        running = false
        for (cb in callbacks) {
            try {
                cm.unregisterNetworkCallback(cb)
            } catch (e: Exception) {
                EventLog.add("unregister failed: $e")
            }
        }
        callbacks.clear()
        for (i in sockets.indices) {
            sockets[i]?.close()
            sockets[i] = null
            current[i] = null
        }
        core.execute { for (l in mux.links) l.sender = null }
        EventLog.add("stopped")
    }

    private fun request(idx: Int, transport: Int) {
        val req = NetworkRequest.Builder()
            .addTransportType(transport)
            .addCapability(NetworkCapabilities.NET_CAPABILITY_INTERNET)
            .build()
        val cb = object : ConnectivityManager.NetworkCallback() {
            override fun onAvailable(network: Network) {
                EventLog.add("${names[idx]}: network available (id $network)")
                attach(idx, network)
            }

            override fun onLost(network: Network) {
                EventLog.add("${names[idx]}: network lost (id $network)")
                detach(idx, network)
            }

            override fun onUnavailable() {
                EventLog.add("${names[idx]}: network unavailable")
            }

            override fun onBlockedStatusChanged(network: Network, blocked: Boolean) {
                EventLog.add("${names[idx]}: blocked by system = $blocked")
            }
        }
        callbacks.add(cb)
        try {
            cm.requestNetwork(req, cb)
        } catch (e: Exception) {
            EventLog.add("${names[idx]}: requestNetwork failed: $e")
        }
    }

    private fun attach(idx: Int, network: Network) {
        synchronized(this) {
            if (!running) return
            current[idx] = network
        }
        Thread { attachLoop(idx, network) }.apply { isDaemon = true; name = "bond-attach-$idx" }.start()
    }

    /** Opens the socket for this network; retries every 2 s on failure while the network is current. */
    private fun attachLoop(idx: Int, network: Network) {
        while (running) {
            synchronized(this) {
                if (current[idx] != network) return
            }
            var sock: DatagramSocket? = null
            try {
                val addrs = network.getAllByName(host)
                val addr = addrs.firstOrNull { it is Inet4Address } ?: addrs.first()
                val s = DatagramSocket()
                sock = s
                network.bindSocket(s)                          // force this socket onto this network
                s.connect(InetSocketAddress(addr, ports[idx]))
                try {
                    s.receiveBufferSize = 1 shl 20
                    s.sendBufferSize = 1 shl 20
                } catch (e: Exception) { /* best effort */ }
                synchronized(this) {
                    if (!running || current[idx] != network) {
                        s.close()
                        return
                    }
                    sockets[idx]?.close()
                    sockets[idx] = s
                }
                val link = mux.links[idx]
                core.execute {
                    link.lastRx = Wire.now()
                    link.sender = { b ->
                        try {
                            s.send(DatagramPacket(b, b.size))
                        } catch (e: Exception) {
                            noteSendError(link, e)
                        }
                    }
                }
                EventLog.add("${names[idx]}: socket ready -> $addr:${ports[idx]}")
                readLoop(idx, s)
                val replaced = synchronized(this) { sockets[idx] !== s }
                if (replaced || !running) return
                EventLog.add("${names[idx]}: receive failed, retrying")
            } catch (e: Exception) {
                EventLog.add("${names[idx]}: socket setup failed: $e")
                try { sock?.close() } catch (x: Exception) { /* ignore */ }
            }
            try {
                Thread.sleep(2000)
            } catch (e: InterruptedException) {
                return
            }
        }
    }

    private fun noteSendError(link: Link, e: Exception) {
        link.sendErrors++
        link.lastError = e.toString()
    }

    private fun readLoop(idx: Int, sock: DatagramSocket) {
        val buf = ByteArray(2048)
        val pkt = DatagramPacket(buf, buf.size)
        try {
            while (!sock.isClosed) {
                pkt.length = buf.size
                sock.receive(pkt)
                val copy = pkt.data.copyOf(pkt.length)
                core.execute {
                    try {
                        mux.datagram(idx, copy, copy.size)
                    } catch (e: Throwable) {
                        EventLog.add("datagram error: $e")
                    }
                }
            }
        } catch (e: Exception) {
            // socket closed or network gone
        }
    }

    private fun detach(idx: Int, network: Network) {
        synchronized(this) {
            if (current[idx] != network) return          // a newer network already replaced it
            sockets[idx]?.close()
            sockets[idx] = null
            current[idx] = null
        }
        core.execute {
            mux.links[idx].sender = null
            mux.linkLost(idx)
        }
    }

    /** If a link has a socket but hears nothing for a while, open a fresh socket on the same network. */
    private fun startWatchdog() {
        Thread {
            while (running) {
                try {
                    Thread.sleep(1000)
                } catch (e: InterruptedException) {
                    break
                }
                for (idx in 0..1) {
                    var net: Network? = null
                    var hasSock = false
                    synchronized(this) {
                        net = current[idx]
                        hasSock = sockets[idx] != null
                    }
                    val n = net ?: continue
                    if (!hasSock) continue
                    val link = mux.links[idx]
                    val now = Wire.now()
                    val silent = now - link.lastRx
                    if (silent > 8.0 && now - lastReopen[idx] > 8.0) {
                        lastReopen[idx] = now
                        EventLog.add("${names[idx]}: silent for ${silent.toInt()} s, reopening socket")
                        attach(idx, n)
                    }
                }
            }
        }.apply { isDaemon = true; name = "bond-watchdog" }.start()
    }
}
