package com.bondtunnel.app

import android.app.Notification
import android.app.NotificationChannel
import android.app.NotificationManager
import android.app.PendingIntent
import android.app.Service
import android.content.Context
import android.content.Intent
import android.content.pm.ServiceInfo
import android.os.Build
import android.os.IBinder
import android.os.PowerManager
import android.util.Log
import java.util.concurrent.Executors
import java.util.concurrent.ScheduledExecutorService
import java.util.concurrent.TimeUnit

/** Shared state the UI reads. */
object BondState {
    @Volatile var mux: Mux? = null
    @Volatile var running = false
    @Volatile var lastError: String? = null
    @Volatile var proxyPort = 1080
}

/**
 * Foreground service: keeps the tunnel alive when the screen is off.
 * Starts: protocol thread -> network binder (WiFi + mobile) -> local proxy.
 */
class BondService : Service() {
    companion object {
        const val ACTION_START = "com.bondtunnel.app.START"
        const val ACTION_STOP = "com.bondtunnel.app.STOP"
        const val EXTRA_HOST = "host"
        const val EXTRA_PORT1 = "port1"
        const val EXTRA_PORT2 = "port2"
        const val EXTRA_KEY = "key"
        const val EXTRA_MODE = "mode"
        const val EXTRA_PROXY_PORT = "proxyPort"
        private const val CHANNEL = "bondtunnel"
        private const val NOTIF_ID = 1
        private const val TAG = "BondService"
    }

    private var core: ScheduledExecutorService? = null
    private var binder: NetworkBinder? = null
    private var proxy: ProxyServer? = null
    private var wakeLock: PowerManager.WakeLock? = null

    override fun onBind(intent: Intent?): IBinder? = null

    override fun onStartCommand(intent: Intent?, flags: Int, startId: Int): Int {
        when (intent?.action) {
            ACTION_START -> startTunnel(intent)
            ACTION_STOP -> {
                stopTunnel()
                stopForeground(true)
                stopSelf()
            }
        }
        return START_NOT_STICKY
    }

    private fun startTunnel(intent: Intent) {
        showNotification("Starting...")       // must call startForeground quickly, even if already running
        if (BondState.running) return
        val host = intent.getStringExtra(EXTRA_HOST) ?: ""
        val p1 = intent.getIntExtra(EXTRA_PORT1, 6001)
        val p2 = intent.getIntExtra(EXTRA_PORT2, 6002)
        val key = intent.getStringExtra(EXTRA_KEY) ?: ""
        val mode = intent.getStringExtra(EXTRA_MODE) ?: "speed"
        val proxyPort = intent.getIntExtra(EXTRA_PROXY_PORT, 1080)
        try {
            val pm = getSystemService(Context.POWER_SERVICE) as PowerManager
            wakeLock = pm.newWakeLock(PowerManager.PARTIAL_WAKE_LOCK, "bondtunnel:tunnel").apply {
                setReferenceCounted(false)
                acquire()
            }
            val executor = Executors.newSingleThreadScheduledExecutor { r -> Thread(r, "bond-core").apply { isDaemon = true } }
            core = executor
            val links = listOf(Link(0, "WiFi"), Link(1, "Mobile"))
            val mux = Mux(links, mode, key, 'C'.code.toByte(), executor)
            mux.start()
            val nb = NetworkBinder(this, host, listOf(p1, p2), mux, executor)
            val ps = ProxyServer(mux, executor, proxyPort)
            ps.start()
            nb.start()
            binder = nb
            proxy = ps
            BondState.mux = mux
            BondState.proxyPort = proxyPort
            BondState.lastError = null
            BondState.running = true
            showNotification("Bonding WiFi + mobile - proxy 127.0.0.1:$proxyPort")
        } catch (e: Exception) {
            Log.e(TAG, "start failed", e)
            BondState.lastError = e.message ?: e.toString()
            stopTunnel()
            stopForeground(true)
            stopSelf()
        }
    }

    private fun stopTunnel() {
        BondState.running = false
        try { proxy?.stop() } catch (e: Exception) { Log.w(TAG, "proxy stop", e) }
        try { binder?.stop() } catch (e: Exception) { Log.w(TAG, "binder stop", e) }
        val ex = core
        val mux = BondState.mux
        if (ex != null) {
            try {
                if (mux != null) ex.execute { mux.shutdown() }
                ex.shutdown()
                ex.awaitTermination(500, TimeUnit.MILLISECONDS)
            } catch (e: Exception) { /* ignore */ }
        }
        proxy = null
        binder = null
        core = null
        BondState.mux = null
        try { wakeLock?.release() } catch (e: Exception) { /* ignore */ }
        wakeLock = null
    }

    override fun onDestroy() {
        stopTunnel()
        super.onDestroy()
    }

    private fun showNotification(text: String) {
        val nm = getSystemService(Context.NOTIFICATION_SERVICE) as NotificationManager
        if (Build.VERSION.SDK_INT >= 26) {
            nm.createNotificationChannel(NotificationChannel(CHANNEL, "BondTunnel", NotificationManager.IMPORTANCE_LOW))
        }
        val open = PendingIntent.getActivity(
            this, 0, Intent(this, MainActivity::class.java),
            PendingIntent.FLAG_IMMUTABLE or PendingIntent.FLAG_UPDATE_CURRENT
        )
        val n: Notification = Notification.Builder(this, CHANNEL)
            .setContentTitle("BondTunnel")
            .setContentText(text)
            .setSmallIcon(android.R.drawable.stat_notify_sync)
            .setContentIntent(open)
            .setOngoing(true)
            .build()
        if (Build.VERSION.SDK_INT >= 34) {
            startForeground(NOTIF_ID, n, ServiceInfo.FOREGROUND_SERVICE_TYPE_SPECIAL_USE)
        } else {
            startForeground(NOTIF_ID, n)
        }
    }
}
