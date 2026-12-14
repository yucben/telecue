package com.telecue.app.audio

import android.Manifest
import android.app.Notification
import android.app.NotificationChannel
import android.app.NotificationManager
import android.app.PendingIntent
import android.content.Context
import android.content.Intent
import android.content.pm.PackageManager
import android.os.Build
import androidx.core.content.ContextCompat
import com.telecue.app.MainActivity
import com.telecue.app.R
import java.util.concurrent.atomic.AtomicInteger

/**
 * Posts high-priority Android Heads-Up Banner Notifications (V2 1A) when Telecue's Second Brain
 * proactively surfaces an insight, voice-query answer, or rescue cue while the Owner is in another app
 * (e.g., watching Douyin, reading notes, or taking a meeting).
 */
object TelecueNotificationHelper {
    const val INSIGHT_CHANNEL_ID = "telecue_second_brain_heads_up"
    private const val MAX_TRACKED_SESSIONS = 64
    private val nextNotificationId = AtomicInteger(2100)
    private val sessionNotificationIds = object : LinkedHashMap<String, MutableSet<Int>>(32, 0.75f, true) {
        override fun removeEldestEntry(eldest: MutableMap.MutableEntry<String, MutableSet<Int>>?): Boolean =
            size > MAX_TRACKED_SESSIONS
    }

    private fun tagForSession(sessionId: String?): String =
        if (sessionId.isNullOrBlank()) "telecue_global" else "telecue_sess_$sessionId"

    fun ensureHeadsUpChannel(context: Context) {
        val manager = context.getSystemService(Context.NOTIFICATION_SERVICE) as? NotificationManager ?: return
        if (manager.getNotificationChannel(INSIGHT_CHANNEL_ID) == null) {
            val channel = NotificationChannel(
                INSIGHT_CHANNEL_ID,
                "Telecue 第二大脑主动提示",
                NotificationManager.IMPORTANCE_HIGH,
            ).apply {
                description = "在刷视频或后台常驻监听时弹出第二大脑洞察与救场卡片"
                enableVibration(true)
            }
            manager.createNotificationChannel(channel)
        }
    }

    fun postHeadsUpInsight(
        context: Context,
        title: String,
        body: String,
        sessionId: String? = null,
    ): Boolean {
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.TIRAMISU) {
            val granted = ContextCompat.checkSelfPermission(
                context,
                Manifest.permission.POST_NOTIFICATIONS,
            ) == PackageManager.PERMISSION_GRANTED
            if (!granted) return false
        }
        val manager = context.getSystemService(Context.NOTIFICATION_SERVICE) as? NotificationManager ?: return false
        ensureHeadsUpChannel(context)

        val openIntent = Intent(context, MainActivity::class.java).apply {
            flags = Intent.FLAG_ACTIVITY_SINGLE_TOP or Intent.FLAG_ACTIVITY_CLEAR_TOP
        }
        val pendingIntent = PendingIntent.getActivity(
            context,
            0,
            openIntent,
            PendingIntent.FLAG_UPDATE_CURRENT or PendingIntent.FLAG_IMMUTABLE,
        )

        val id = 2100 + (nextNotificationId.incrementAndGet() % 8)
        val notification = Notification.Builder(context, INSIGHT_CHANNEL_ID)
            .setSmallIcon(R.drawable.ic_stat_telecue)
            .setContentTitle(title.take(64))
            .setContentText(body.lineSequence().firstOrNull().orEmpty().take(80))
            .setStyle(Notification.BigTextStyle().bigText(body.take(420)))
            .setContentIntent(pendingIntent)
            .setAutoCancel(true)
            .setCategory(Notification.CATEGORY_MESSAGE)
            .setVisibility(Notification.VISIBILITY_PRIVATE)
            .build()

        val tag = tagForSession(sessionId)
        val posted = runCatching {
            manager.notify(tag, id, notification)
            true
        }.getOrDefault(false)
        if (posted && !sessionId.isNullOrBlank()) {
            synchronized(sessionNotificationIds) {
                sessionNotificationIds.getOrPut(sessionId) { mutableSetOf() }.add(id)
            }
        }
        return posted
    }

    fun cancelSessionNotifications(context: Context, sessionId: String) {
        if (sessionId.isBlank()) return
        val targetTag = tagForSession(sessionId)
        val trackedIds = synchronized(sessionNotificationIds) {
            sessionNotificationIds.remove(sessionId)?.toSet().orEmpty()
        }
        val manager = context.getSystemService(Context.NOTIFICATION_SERVICE) as? NotificationManager ?: return
        trackedIds.forEach { id -> runCatching { manager.cancel(targetTag, id) } }
        runCatching {
            manager.activeNotifications
                ?.filter { it.tag == targetTag }
                ?.forEach { sbn -> manager.cancel(sbn.tag, sbn.id) }
        }
    }
}
