package com.telecue.app.audio

import android.app.Notification
import android.app.NotificationChannel
import android.app.NotificationManager
import android.app.Service
import android.content.Context
import android.content.Intent
import android.content.pm.ServiceInfo
import android.os.Build
import android.os.IBinder

/**
 * Abstraction bridging SessionRuntime lifecycle transitions to the Android foreground service (U2).
 */
interface ListeningServiceController {
    fun startListeningForeground(statusText: String = "手机麦采集进行中 · 返回应用可暂停或急救提词")
    fun updateStatus(statusText: String)
    fun stopListeningForeground()
}

class AndroidListeningServiceController(
    private val context: Context,
) : ListeningServiceController {
    override fun startListeningForeground(statusText: String) {
        TelecueListeningService.startFromVisibleUi(context, statusText)
    }

    override fun updateStatus(statusText: String) {
        TelecueListeningService.updateStatus(context, statusText)
    }

    override fun stopListeningForeground() {
        TelecueListeningService.stop(context)
    }
}

/**
 * Android 14+ foreground microphone service.
 * Must ONLY be started from explicit visible UI actions (ADR-0001).
 */
class TelecueListeningService : Service() {

    override fun onBind(intent: Intent?): IBinder? = null

    override fun onStartCommand(intent: Intent?, flags: Int, startId: Int): Int {
        when (intent?.action) {
            ACTION_STOP -> {
                stopForeground(STOP_FOREGROUND_REMOVE)
                stopSelf()
                return START_NOT_STICKY
            }
            ACTION_UPDATE_STATUS -> {
                ensureChannel()
                val text = intent.getStringExtra(EXTRA_STATUS_TEXT)
                    ?: "Telecue 已暂停 · 等待手动恢复"
                val manager = getSystemService(Context.NOTIFICATION_SERVICE) as NotificationManager
                manager.notify(NOTIFICATION_ID, buildNotification(text))
                return START_NOT_STICKY
            }
            ACTION_START -> {
                ensureChannel()
                val text = intent.getStringExtra(EXTRA_STATUS_TEXT)
                    ?: "手机麦采集进行中 · 返回应用可暂停或急救提词"
                val notification = buildNotification(text)
                if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.Q) {
                    startForeground(
                        NOTIFICATION_ID,
                        notification,
                        ServiceInfo.FOREGROUND_SERVICE_TYPE_MICROPHONE,
                    )
                } else {
                    startForeground(NOTIFICATION_ID, notification)
                }
                return START_STICKY
            }
            else -> return START_NOT_STICKY
        }
    }

    private fun buildNotification(contentText: String): Notification =
        Notification.Builder(this, CHANNEL_ID)
            .setContentTitle("Telecue 监听状态")
            .setContentText(contentText)
            .setSmallIcon(android.R.drawable.ic_btn_speak_now)
            .setOngoing(true)
            .build()

    private fun ensureChannel() {
        val manager = getSystemService(Context.NOTIFICATION_SERVICE) as NotificationManager
        if (manager.getNotificationChannel(CHANNEL_ID) == null) {
            manager.createNotificationChannel(
                NotificationChannel(
                    CHANNEL_ID,
                    "Telecue Live Listening",
                    NotificationManager.IMPORTANCE_LOW,
                ),
            )
        }
    }

    companion object {
        const val CHANNEL_ID = "telecue_listening_channel"
        const val NOTIFICATION_ID = 1042
        const val ACTION_START = "com.telecue.app.action.START_LISTENING"
        const val ACTION_UPDATE_STATUS = "com.telecue.app.action.UPDATE_STATUS"
        const val ACTION_STOP = "com.telecue.app.action.STOP_LISTENING"
        const val EXTRA_STATUS_TEXT = "extra_status_text"

        fun startFromVisibleUi(
            context: Context,
            statusText: String = "手机麦采集进行中 · 返回应用可暂停或急救提词",
        ) {
            val intent = Intent(context, TelecueListeningService::class.java).apply {
                action = ACTION_START
                putExtra(EXTRA_STATUS_TEXT, statusText)
            }
            context.startForegroundService(intent)
        }

        fun updateStatus(context: Context, statusText: String) {
            val intent = Intent(context, TelecueListeningService::class.java).apply {
                action = ACTION_UPDATE_STATUS
                putExtra(EXTRA_STATUS_TEXT, statusText)
            }
            runCatching { context.startService(intent) }
        }

        fun stop(context: Context) {
            val intent = Intent(context, TelecueListeningService::class.java).apply {
                action = ACTION_STOP
            }
            runCatching { context.startService(intent) }
        }
    }
}
