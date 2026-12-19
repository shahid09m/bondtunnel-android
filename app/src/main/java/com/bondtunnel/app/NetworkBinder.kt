package com.bondtunnel.app

import android.content.Context
import android.net.ConnectivityManager
import android.net.Network
import android.net.NetworkCapabilities
import android.net.NetworkRequest
import android.util.Log
import java.net.DatagramPacket
import java.net.DatagramSocket
import java.net.Inet4Address
import java.net.InetSocketAddress
import java.util.concurrent.ScheduledExecutorService

/**
 * Asks Android for BOTH a WiFi network and a mobile-data network at the same time
 * (ConnectivityManager.requestNetwork), and opens one UDP socket bound to each.
 * Link 0 = WiFi -> server port1, link 1 = Mobile -> server port2.
 */
class NetworkBinder(
    context: Context,
    private val host: String,
    private val ports: List<Int>,
    private val mux: Mux,
    private val core: ScheduledExecutorService
) {
    private val tag = "NetworkBinder"
    private val cm = context.getSystemService(Context.CONNECTIVITY_SERVICE) as ConnectivityManager
    private val callbacks = ArrayList<ConnectivityManager.NetworkCallback>()
    private val sockets = arrayOfNulls<DatagramSocket>(2)
    private val current = arrayOfNulls<Network>(2)
    @Volatile private var running = false

    @Synchronized
    fun start() {
        running = true
        request(0, NetworkCapabilities.TRANSPORT_WIFI)
        request(1, NetworkCapabilities.TRANSPORT_CELLULAR)
    }

    @Synchronized
    fun stop() {
        running = false
        for (cb in callbacks) {
            try {
                cm.unregisterNetworkCallback(cb)
            } catch (e: Exception) {
                Log.w(tag, "unregister failed", e)
            }
        }
        callbacks.clear()
        for (i in sockets.indices) {
            sockets[i]?.close()
            sockets[i] = null
            current[i] = null
        }
        core.execute { for (l in mux.links) l.sender = null }
    }

    private fun request(idx: Int, transport: Int) {
        val req = NetworkRequest.Builder()
            .addTransportType(transport)
            .addCapability(NetworkCapabilities.NET_CAPABILITY_INTERNET)
            .build()
        val cb = object : ConnectivityManager.NetworkCallback() {
            override fun onAvailable(network: Network) {
                attach(idx, network)
            }

            override fun onLost(network: Network) {
                detach(idx, network)
            }
        }
        callbacks.add(cb)
        cm.requestNetwork(req, cb)
    }

    private fun attach(idx: Int, network: Network) {
        Thread {
            try {
                val addrs = network.getAllByName(host)
                val addr = addrs.firstOrNull { it is Inet4Address } ?: addrs.first()
                val sock = DatagramSocket()
                network.bindSocket(sock)                       // force this socket onto this network
                sock.connect(InetSocketAddress(addr, ports[idx]))
                try {
                    sock.receiveBufferSize = 1 shl 20
                    sock.sendBufferSize = 1 shl 20
                } catch (e: Exception) { /* best effort */ }
                synchronized(this) {
                    if (!running) {
                        sock.close()
                        return@Thread
                    }
                    sockets[idx]?.close()
                    sockets[idx] = sock
                    current[idx] = network
                }
                core.execute {
                    val link = mux.links[idx]
                    link.lastRx = Wire.now()
                    link.sender = { b ->
                        try {
                            sock.send(DatagramPacket(b, b.size))
                        } catch (e: Exception) { /* link will be declared dead by silence */ }
                    }
                }
                Log.i(tag, "link $idx up via $addr:${ports[idx]}")
                readLoop(idx, sock)
            } catch (e: Exception) {
                Log.w(tag, "attach link $idx failed", e)
            }
        }.apply { isDaemon = true; name = "bond-attach-$idx" }.start()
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
                        Log.e(tag, "datagram failed", e)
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
        Log.i(tag, "link $idx lost")
    }
}
