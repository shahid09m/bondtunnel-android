package com.bondtunnel.app

import android.util.Log
import java.text.SimpleDateFormat
import java.util.Date
import java.util.Locale

/** Small in-memory event log shown in the app, to see what Android does with each network. */
object EventLog {
    private val lines = ArrayDeque<String>()
    private val fmt = SimpleDateFormat("HH:mm:ss", Locale.US)

    @Synchronized
    fun add(msg: String) {
        lines.addLast(fmt.format(Date()) + " " + msg)
        while (lines.size > 60) lines.removeFirst()
        Log.i("BondEvent", msg)
    }

    @Synchronized
    fun snapshot(last: Int): List<String> = lines.toList().takeLast(last)

    @Synchronized
    fun clear() {
        lines.clear()
    }
}
