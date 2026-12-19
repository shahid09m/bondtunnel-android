package com.bondtunnel.app

import android.Manifest
import android.app.Activity
import android.content.Intent
import android.content.SharedPreferences
import android.content.pm.PackageManager
import android.graphics.Typeface
import android.os.Build
import android.os.Bundle
import android.os.Handler
import android.os.Looper
import android.text.InputType
import android.view.Gravity
import android.view.View
import android.widget.Button
import android.widget.EditText
import android.widget.LinearLayout
import android.widget.ScrollView
import android.widget.Switch
import android.widget.TextView
import java.net.HttpURLConnection
import java.net.InetSocketAddress
import java.net.Proxy
import java.net.URL
import java.util.Locale

class MainActivity : Activity() {
    private lateinit var prefs: SharedPreferences
    private lateinit var host: EditText
    private lateinit var port1: EditText
    private lateinit var port2: EditText
    private lateinit var key: EditText
    private lateinit var proxyPort: EditText
    private lateinit var redundant: Switch
    private lateinit var toggle: Button
    private lateinit var speedBtn: Button
    private lateinit var status: TextView
    private lateinit var speedView: TextView
    private lateinit var events: TextView

    private val ui = Handler(Looper.getMainLooper())
    private var lastStats: List<LinkStat>? = null
    private var lastTime = 0L

    private val refresh = object : Runnable {
        override fun run() {
            updateStatus()
            ui.postDelayed(this, 1000)
        }
    }

    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)
        prefs = getSharedPreferences("cfg", MODE_PRIVATE)
        buildUi()
    }

    override fun onResume() {
        super.onResume()
        ui.post(refresh)
    }

    override fun onPause() {
        ui.removeCallbacks(refresh)
        super.onPause()
    }

    private fun dp(v: Int) = (v * resources.displayMetrics.density).toInt()

    private fun label(text: String, size: Float = 14f, bold: Boolean = false): TextView {
        val t = TextView(this)
        t.text = text
        t.textSize = size
        if (bold) t.setTypeface(null, Typeface.BOLD)
        t.setPadding(0, dp(10), 0, dp(2))
        return t
    }

    private fun field(hint: String, value: String, password: Boolean = false, number: Boolean = false): EditText {
        val e = EditText(this)
        e.hint = hint
        e.setText(value)
        e.setSingleLine(true)
        if (password) e.inputType = InputType.TYPE_CLASS_TEXT or InputType.TYPE_TEXT_VARIATION_PASSWORD
        else if (number) e.inputType = InputType.TYPE_CLASS_NUMBER
        else e.inputType = InputType.TYPE_CLASS_TEXT or InputType.TYPE_TEXT_VARIATION_URI
        return e
    }

    private fun buildUi() {
        val root = LinearLayout(this)
        root.orientation = LinearLayout.VERTICAL
        root.setPadding(dp(20), dp(20), dp(20), dp(20))

        root.addView(label("BondTunnel", 26f, true))
        root.addView(label("Bonds WiFi + mobile data into one faster, safer connection."))

        root.addView(label("Server address", 13f, true))
        host = field("your-server.example.com or IP", prefs.getString("host", "") ?: "")
        root.addView(host)

        val ports = LinearLayout(this)
        ports.orientation = LinearLayout.HORIZONTAL
        port1 = field("WiFi port", prefs.getString("port1", "6001") ?: "6001", number = true)
        port2 = field("Mobile port", prefs.getString("port2", "6002") ?: "6002", number = true)
        ports.addView(port1, LinearLayout.LayoutParams(0, LinearLayout.LayoutParams.WRAP_CONTENT, 1f))
        ports.addView(port2, LinearLayout.LayoutParams(0, LinearLayout.LayoutParams.WRAP_CONTENT, 1f))
        root.addView(label("Server UDP ports (one per link)", 13f, true))
        root.addView(ports)

        root.addView(label("Shared key (same as server)", 13f, true))
        key = field("long random passphrase", prefs.getString("key", "") ?: "", password = true)
        root.addView(key)

        root.addView(label("Local proxy port", 13f, true))
        proxyPort = field("1080", prefs.getString("proxyPort", "1080") ?: "1080", number = true)
        root.addView(proxyPort)

        redundant = Switch(this)
        redundant.text = "Redundant mode (send everything on both links)"
        redundant.isChecked = prefs.getString("mode", "speed") == "redundant"
        redundant.setPadding(0, dp(12), 0, dp(4))
        root.addView(redundant)

        toggle = Button(this)
        toggle.text = "Start"
        toggle.setOnClickListener { if (BondState.running) stopTunnel() else startTunnel() }
        root.addView(toggle)

        speedBtn = Button(this)
        speedBtn.text = "Speed test: direct vs bonded"
        speedBtn.setOnClickListener { runSpeedTest() }
        root.addView(speedBtn)

        status = TextView(this)
        status.typeface = Typeface.MONOSPACE
        status.textSize = 13f
        status.setPadding(0, dp(12), 0, dp(4))
        root.addView(status)

        speedView = TextView(this)
        speedView.typeface = Typeface.MONOSPACE
        speedView.textSize = 13f
        root.addView(speedView)

        events = TextView(this)
        events.typeface = Typeface.MONOSPACE
        events.textSize = 11f
        events.setPadding(0, dp(12), 0, dp(4))
        root.addView(events)

        val help = label(
            "How to use it:\n" +
                    "1. Run the BondTunnel server on your VPS.\n" +
                    "2. Tap Start. Both WiFi and mobile data must be on.\n" +
                    "3. Point apps at the proxy 127.0.0.1:<port>:\n" +
                    "   - Chrome and most apps: Settings > WiFi > your network > Proxy > Manual (host 127.0.0.1)\n" +
                    "   - Firefox / Telegram: SOCKS5 proxy 127.0.0.1\n" +
                    "Only traffic sent through the proxy is bonded.", 12f
        )
        help.gravity = Gravity.START
        root.addView(help)

        val scroll = ScrollView(this)
        scroll.addView(root)
        setContentView(scroll)
    }

    private fun startTunnel() {
        val h = host.text.toString().trim()
        val k = key.text.toString()
        val p1 = port1.text.toString().toIntOrNull()
        val p2 = port2.text.toString().toIntOrNull()
        val pp = proxyPort.text.toString().toIntOrNull()
        if (h.isEmpty() || k.length < 8 || p1 == null || p2 == null || pp == null) {
            status.text = "Fill in the server address, both ports, the proxy port and a key of at least 8 characters."
            return
        }
        val mode = if (redundant.isChecked) "redundant" else "speed"
        prefs.edit()
            .putString("host", h).putString("port1", p1.toString()).putString("port2", p2.toString())
            .putString("key", k).putString("proxyPort", pp.toString()).putString("mode", mode)
            .apply()
        if (Build.VERSION.SDK_INT >= 33 &&
            checkSelfPermission(Manifest.permission.POST_NOTIFICATIONS) != PackageManager.PERMISSION_GRANTED
        ) {
            requestPermissions(arrayOf(Manifest.permission.POST_NOTIFICATIONS), 1)
        }
        val i = Intent(this, BondService::class.java)
            .setAction(BondService.ACTION_START)
            .putExtra(BondService.EXTRA_HOST, h)
            .putExtra(BondService.EXTRA_PORT1, p1)
            .putExtra(BondService.EXTRA_PORT2, p2)
            .putExtra(BondService.EXTRA_KEY, k)
            .putExtra(BondService.EXTRA_MODE, mode)
            .putExtra(BondService.EXTRA_PROXY_PORT, pp)
        EventLog.clear()
        startForegroundService(i)
        status.text = "Starting..."
    }

    private fun stopTunnel() {
        startService(Intent(this, BondService::class.java).setAction(BondService.ACTION_STOP))
        status.text = "Stopping..."
    }

    private fun updateStatus() {
        val mux = BondState.mux
        if (!BondState.running || mux == null) {
            toggle.text = "Start"
            lastStats = null
            val err = BondState.lastError
            status.text = if (err != null) "Stopped. Last error: $err" else "Stopped."
            showEvents()
            return
        }
        toggle.text = "Stop"
        val now = System.nanoTime()
        val stats = mux.stats()
        val prev = lastStats
        val dt = if (prev == null) 0.0 else (now - lastTime) / 1e9
        val sb = StringBuilder()
        sb.append("Running - proxy 127.0.0.1:${BondState.proxyPort}\n\n")
        for ((i, s) in stats.withIndex()) {
            val up = if (prev != null && dt > 0) (s.bytesTx - prev[i].bytesTx) / dt / 1024 else 0.0
            val down = if (prev != null && dt > 0) (s.bytesRx - prev[i].bytesRx) / dt / 1024 else 0.0
            val state = when {
                !s.hasPeer -> "no network"
                s.alive -> "online"
                else -> "waiting"
            }
            val rtt = if (s.rttMs < 0) "  -  " else String.format(Locale.US, "%.0fms", s.rttMs)
            sb.append(String.format(Locale.US, "%-7s %-10s up %6.0f KB/s  down %6.0f KB/s  rtt %s\n", s.name, state, up, down, rtt))
            val age = if (s.rxAgeSec < 0) "never" else String.format(Locale.US, "%.0fs ago", s.rxAgeSec)
            sb.append(String.format(Locale.US, "        sent %.0f KB, received %.0f KB, last reply %s\n",
                s.bytesTx / 1024.0, s.bytesRx / 1024.0, age))
            if (s.sendErrors > 0) sb.append("        send errors: ${s.sendErrors} (${s.lastError})\n")
        }
        status.text = sb.toString()
        lastStats = stats
        lastTime = now
        showEvents()
    }

    private fun showEvents() {
        val lines = EventLog.snapshot(14)
        events.text = if (lines.isEmpty()) "" else "Events:\n" + lines.joinToString("\n")
    }

    // ---------------- speed test ----------------
    private fun runSpeedTest() {
        speedBtn.isEnabled = false
        speedView.text = "Testing direct connection..."
        Thread {
            val direct = measure(Proxy.NO_PROXY)
            show("Direct (no bonding): ${fmt(direct)}\nTesting bonded...")
            val bonded = if (BondState.running) {
                measure(Proxy(Proxy.Type.SOCKS, InetSocketAddress("127.0.0.1", BondState.proxyPort)))
            } else null
            val b = if (bonded == null) "start the tunnel first" else fmt(bonded)
            show("Direct (no bonding): ${fmt(direct)}\nBonded:               $b")
            ui.post { speedBtn.isEnabled = true }
        }.apply { isDaemon = true }.start()
    }

    private fun show(text: String) {
        ui.post { speedView.text = text }
    }

    private fun fmt(r: Result<Double>): String =
        r.fold({ String.format(Locale.US, "%.1f Mbit/s", it) }, { "failed (${it.javaClass.simpleName}: ${it.message})" })

    private fun measure(proxy: Proxy): Result<Double> = runCatching {
        val conn = URL("https://speed.cloudflare.com/__down?bytes=30000000").openConnection(proxy) as HttpURLConnection
        conn.connectTimeout = 10000
        conn.readTimeout = 15000
        conn.setRequestProperty("User-Agent", "BondTunnel")
        val t0 = System.nanoTime()
        var total = 0L
        conn.inputStream.use { ins ->
            val buf = ByteArray(65536)
            while (true) {
                val n = ins.read(buf)
                if (n < 0) break
                total += n
                if ((System.nanoTime() - t0) / 1e9 > 12) break      // cap each test at 12 s
            }
        }
        conn.disconnect()
        val secs = (System.nanoTime() - t0) / 1e9
        total * 8 / secs / 1e6
    }
}
