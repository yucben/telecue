package com.telecue.app.audio

import android.app.Activity
import android.app.Notification
import android.app.NotificationChannel
import android.app.NotificationManager
import android.app.PendingIntent
import android.app.Service
import android.content.Context
import android.content.Intent
import android.content.pm.ServiceInfo
import android.graphics.drawable.Icon
import android.media.projection.MediaProjectionManager
import android.os.Build
import android.os.IBinder
import com.telecue.app.MainActivity
import com.telecue.app.R
import com.telecue.app.TelecueApplication

/**
 * Abstraction bridging SessionRuntime lifecycle transitions to the Android foreground service (U2).
 */
interface ListeningServiceController {
    fun startListeningForeground(statusText: String = "手机麦采集进行中 · 返回应用可暂停或急救提词")
    fun updateStatus(statusText: String)
    fun syncNotificationState(statusText: String, ambientMuted: Boolean) = updateStatus(statusText)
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

    override fun syncNotificationState(statusText: String, ambientMuted: Boolean) {
        TelecueListeningService.updateStatus(context, statusText, ambientMuted)
    }

    override fun stopListeningForeground() {
        TelecueListeningService.stop(context)
    }
}

/**
 * Android 14+ foreground microphone service.
 * Must ONLY be started from explicit visible UI actions (ADR-0001).
 * Exposes one-tap notification quick actions: 「暂停监听」 and 「静音 15 分钟 / 恢复思考」 (V2 Slice 3).
 */
class TelecueListeningService : Service() {

    private var lastAmbientMuted: Boolean = false
    private var lastStatusText: String = "手机麦常驻监听中 · 无需点击即可主动思考"

    override fun onBind(intent: Intent?): IBinder? = null

    override fun onStartCommand(intent: Intent?, flags: Int, startId: Int): Int {
        when (intent?.action) {
            ACTION_STOP -> {
                InternalAudioProjectionBridge.stopAndClear()
                stopForeground(STOP_FOREGROUND_REMOVE)
                stopSelf()
                return START_NOT_STICKY
            }
            ACTION_QUICK_PAUSE -> {
                val app = application as? TelecueApplication
                if (app != null) {
                    app.container.handleNotificationQuickPause()
                } else {
                    InternalAudioProjectionBridge.stopAndClear()
                    stopForeground(STOP_FOREGROUND_REMOVE)
                    stopSelf()
                }
                return START_NOT_STICKY
            }
            ACTION_QUICK_SNOOZE_15M -> {
                lastAmbientMuted = true
                lastStatusText = "手机麦监听中 · 常驻思考已静音 15 分钟"
                ensureChannel()
                val manager = getSystemService(Context.NOTIFICATION_SERVICE) as NotificationManager
                manager.notify(NOTIFICATION_ID, buildNotification(lastStatusText, ambientMuted = true))
                (application as? TelecueApplication)?.container?.handleNotificationQuickSnooze15m()
                return START_STICKY
            }
            ACTION_QUICK_UNSNOOZE -> {
                lastAmbientMuted = false
                lastStatusText = "手机麦常驻监听中 · 主动思考已恢复"
                ensureChannel()
                val manager = getSystemService(Context.NOTIFICATION_SERVICE) as NotificationManager
                manager.notify(NOTIFICATION_ID, buildNotification(lastStatusText, ambientMuted = false))
                (application as? TelecueApplication)?.container?.handleNotificationQuickUnsnooze()
                return START_STICKY
            }
            ACTION_DISABLE_PLAYBACK_CAPTURE -> {
                InternalAudioProjectionBridge.stopAndClear()
                ensureChannel()
                lastStatusText = "手机麦采集进行中 · 已关闭耳机内录"
                val manager = getSystemService(Context.NOTIFICATION_SERVICE) as NotificationManager
                manager.notify(NOTIFICATION_ID, buildNotification(lastStatusText, lastAmbientMuted))
                return START_NOT_STICKY
            }
            ACTION_ENABLE_PLAYBACK_CAPTURE -> {
                ensureChannel()
                lastStatusText = "手机麦 + 耳机内录双轨采集中（自动区分你的声音与媒体）"
                val notification = buildNotification(lastStatusText, lastAmbientMuted)
                if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.Q) {
                    startForeground(
                        NOTIFICATION_ID,
                        notification,
                        ServiceInfo.FOREGROUND_SERVICE_TYPE_MICROPHONE or
                            ServiceInfo.FOREGROUND_SERVICE_TYPE_MEDIA_PROJECTION,
                    )
                } else {
                    startForeground(NOTIFICATION_ID, notification)
                }
                val resultCode = intent.getIntExtra(EXTRA_PROJECTION_RESULT_CODE, Activity.RESULT_CANCELED)
                val resultData: Intent? = if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.TIRAMISU) {
                    intent.getParcelableExtra(EXTRA_PROJECTION_DATA, Intent::class.java)
                } else {
                    @Suppress("DEPRECATION")
                    intent.getParcelableExtra(EXTRA_PROJECTION_DATA)
                }
                if (resultCode == Activity.RESULT_OK && resultData != null) {
                    val mpm = getSystemService(Context.MEDIA_PROJECTION_SERVICE) as? MediaProjectionManager
                    val projection = runCatching { mpm?.getMediaProjection(resultCode, resultData) }.getOrNull()
                    if (projection != null) {
                        InternalAudioProjectionBridge.attachProjection(projection)
                    }
                }
                return START_STICKY
            }
            ACTION_UPDATE_STATUS -> {
                ensureChannel()
                if (intent.hasExtra(EXTRA_AMBIENT_MUTED)) {
                    lastAmbientMuted = intent.getBooleanExtra(EXTRA_AMBIENT_MUTED, false)
                } else {
                    val container = (application as? TelecueApplication)?.container
                    if (container != null) {
                        lastAmbientMuted = !container.sessionController.uiState.value.ambientAutoEnabled
                    }
                }
                val text = intent.getStringExtra(EXTRA_STATUS_TEXT)
                    ?: "Telecue 已暂停 · 等待恢复"
                lastStatusText = text
                val manager = getSystemService(Context.NOTIFICATION_SERVICE) as NotificationManager
                manager.notify(NOTIFICATION_ID, buildNotification(text, lastAmbientMuted))
                return START_NOT_STICKY
            }
            ACTION_START -> {
                ensureChannel()
                val container = (application as? TelecueApplication)?.container
                lastAmbientMuted = if (intent.hasExtra(EXTRA_AMBIENT_MUTED)) {
                    intent.getBooleanExtra(EXTRA_AMBIENT_MUTED, false)
                } else if (container != null) {
                    !container.sessionController.uiState.value.ambientAutoEnabled
                } else {
                    false
                }
                val text = if (InternalAudioProjectionBridge.isActive) {
                    "手机麦 + 耳机内录双轨采集中 · 常驻第二大脑已就绪"
                } else {
                    intent.getStringExtra(EXTRA_STATUS_TEXT)
                        ?: "手机麦常驻监听中 · 无需点击即可主动思考"
                }
                lastStatusText = text
                val notification = buildNotification(text, lastAmbientMuted)
                if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.Q) {
                    val fgsType = if (InternalAudioProjectionBridge.isActive) {
                        ServiceInfo.FOREGROUND_SERVICE_TYPE_MICROPHONE or
                            ServiceInfo.FOREGROUND_SERVICE_TYPE_MEDIA_PROJECTION
                    } else {
                        ServiceInfo.FOREGROUND_SERVICE_TYPE_MICROPHONE
                    }
                    startForeground(NOTIFICATION_ID, notification, fgsType)
                } else {
                    startForeground(NOTIFICATION_ID, notification)
                }
                return START_STICKY
            }
            else -> return START_NOT_STICKY
        }
    }

    internal fun buildNotification(
        contentText: String,
        ambientMuted: Boolean = false,
    ): Notification {
        val openAppIntent = Intent(this, MainActivity::class.java).apply {
            flags = Intent.FLAG_ACTIVITY_SINGLE_TOP or Intent.FLAG_ACTIVITY_CLEAR_TOP
        }
        val contentPendingIntent = PendingIntent.getActivity(
            this,
            REQ_OPEN_APP,
            openAppIntent,
            PendingIntent.FLAG_UPDATE_CURRENT or PendingIntent.FLAG_IMMUTABLE,
        )

        val pauseIntent = Intent(this, TelecueListeningService::class.java).apply {
            action = ACTION_QUICK_PAUSE
        }
        val pausePendingIntent = PendingIntent.getService(
            this,
            REQ_QUICK_PAUSE,
            pauseIntent,
            PendingIntent.FLAG_UPDATE_CURRENT or PendingIntent.FLAG_IMMUTABLE,
        )
        val pauseAction = Notification.Action.Builder(
            Icon.createWithResource(this, android.R.drawable.ic_media_pause),
            "暂停监听",
            pausePendingIntent,
        ).build()

        val toggleAction = if (ambientMuted) {
            val unsnoozeIntent = Intent(this, TelecueListeningService::class.java).apply {
                action = ACTION_QUICK_UNSNOOZE
            }
            val unsnoozePi = PendingIntent.getService(
                this,
                REQ_QUICK_UNSNOOZE,
                unsnoozeIntent,
                PendingIntent.FLAG_UPDATE_CURRENT or PendingIntent.FLAG_IMMUTABLE,
            )
            Notification.Action.Builder(
                Icon.createWithResource(this, android.R.drawable.ic_lock_silent_mode_off),
                "恢复思考",
                unsnoozePi,
            ).build()
        } else {
            val snoozeIntent = Intent(this, TelecueListeningService::class.java).apply {
                action = ACTION_QUICK_SNOOZE_15M
            }
            val snoozePi = PendingIntent.getService(
                this,
                REQ_QUICK_SNOOZE,
                snoozeIntent,
                PendingIntent.FLAG_UPDATE_CURRENT or PendingIntent.FLAG_IMMUTABLE,
            )
            Notification.Action.Builder(
                Icon.createWithResource(this, android.R.drawable.ic_lock_silent_mode),
                "静音 15 分钟",
                snoozePi,
            ).build()
        }

        return Notification.Builder(this, CHANNEL_ID)
            .setContentTitle("Telecue 监听状态")
            .setContentText(contentText)
            .setSmallIcon(R.drawable.ic_stat_telecue)
            .setContentIntent(contentPendingIntent)
            .addAction(pauseAction)
            .addAction(toggleAction)
            .setOngoing(true)
            .build()
    }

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
        const val ACTION_ENABLE_PLAYBACK_CAPTURE = "com.telecue.app.action.ENABLE_PLAYBACK_CAPTURE"
        const val ACTION_DISABLE_PLAYBACK_CAPTURE = "com.telecue.app.action.DISABLE_PLAYBACK_CAPTURE"
        const val ACTION_QUICK_PAUSE = "com.telecue.app.action.QUICK_PAUSE"
        const val ACTION_QUICK_SNOOZE_15M = "com.telecue.app.action.QUICK_SNOOZE_15M"
        const val ACTION_QUICK_UNSNOOZE = "com.telecue.app.action.QUICK_UNSNOOZE"
        const val EXTRA_STATUS_TEXT = "extra_status_text"
        const val EXTRA_AMBIENT_MUTED = "extra_ambient_muted"
        const val EXTRA_PROJECTION_RESULT_CODE = "extra_projection_result_code"
        const val EXTRA_PROJECTION_DATA = "extra_projection_data"
        private const val REQ_OPEN_APP = 100
        private const val REQ_QUICK_PAUSE = 101
        private const val REQ_QUICK_SNOOZE = 102
        private const val REQ_QUICK_UNSNOOZE = 103

        fun enablePlaybackCapture(context: Context, resultCode: Int, data: Intent) {
            val intent = Intent(context, TelecueListeningService::class.java).apply {
                action = ACTION_ENABLE_PLAYBACK_CAPTURE
                putExtra(EXTRA_PROJECTION_RESULT_CODE, resultCode)
                putExtra(EXTRA_PROJECTION_DATA, data)
            }
            context.startForegroundService(intent)
        }

        fun disablePlaybackCapture(context: Context) {
            val intent = Intent(context, TelecueListeningService::class.java).apply {
                action = ACTION_DISABLE_PLAYBACK_CAPTURE
            }
            runCatching { context.startService(intent) }
        }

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

        fun updateStatus(
            context: Context,
            statusText: String,
            ambientMuted: Boolean? = null,
        ) {
            val intent = Intent(context, TelecueListeningService::class.java).apply {
                action = ACTION_UPDATE_STATUS
                putExtra(EXTRA_STATUS_TEXT, statusText)
                if (ambientMuted != null) {
                    putExtra(EXTRA_AMBIENT_MUTED, ambientMuted)
                }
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
