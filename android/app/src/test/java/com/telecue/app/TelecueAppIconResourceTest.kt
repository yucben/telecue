package com.telecue.app

import android.Manifest
import android.app.Application
import android.app.NotificationManager
import android.content.Context
import android.content.Intent
import android.graphics.drawable.AdaptiveIconDrawable
import android.os.Build
import androidx.core.content.ContextCompat
import androidx.test.core.app.ApplicationProvider
import com.telecue.app.audio.TelecueListeningService
import com.telecue.app.audio.TelecueNotificationHelper
import org.junit.Assert.assertEquals
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertTrue
import org.junit.Test
import org.junit.runner.RunWith
import org.robolectric.Robolectric
import org.robolectric.RobolectricTestRunner
import org.robolectric.Shadows
import org.robolectric.annotation.Config
import org.xmlpull.v1.XmlPullParser

@RunWith(RobolectricTestRunner::class)
@Config(sdk = [29, 34], application = Application::class)
class TelecueAppIconResourceTest {

    @Test
    fun manifestAndAdaptiveLauncherIconsInflateWithBackgroundForegroundAndMonochrome() {
        val context = ApplicationProvider.getApplicationContext<Context>()
        assertEquals(R.mipmap.ic_launcher, context.applicationInfo.icon)

        val (manifestIconRes, manifestRoundIconRes) = readManifestApplicationIcons(context)
        assertEquals("Manifest android:icon must reference ic_launcher", R.mipmap.ic_launcher, manifestIconRes)
        assertEquals("Manifest android:roundIcon must reference ic_launcher_round", R.mipmap.ic_launcher_round, manifestRoundIconRes)

        for (iconRes in listOf(R.mipmap.ic_launcher, R.mipmap.ic_launcher_round)) {
            val drawable = ContextCompat.getDrawable(context, iconRes)
            assertTrue("Expected AdaptiveIconDrawable for $iconRes", drawable is AdaptiveIconDrawable)
            val adaptive = drawable as AdaptiveIconDrawable
            assertNotNull("Background layer missing for $iconRes", adaptive.background)
            assertNotNull("Foreground layer missing for $iconRes", adaptive.foreground)
            if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.TIRAMISU) {
                assertNotNull("Android 13+ themed icon requires monochrome layer for $iconRes", adaptive.monochrome)
            }
        }

        val statusBarIcon = ContextCompat.getDrawable(context, R.drawable.ic_stat_telecue)
        assertNotNull("ic_stat_telecue should inflate cleanly", statusBarIcon)
    }

    @Test
    fun notificationsUseTelecueMonolithStatusBarSmallIcon() {
        val app = ApplicationProvider.getApplicationContext<Application>()
        Shadows.shadowOf(app).grantPermissions(Manifest.permission.POST_NOTIFICATIONS)
        val nm = app.getSystemService(Context.NOTIFICATION_SERVICE) as NotificationManager
        val shadowNm = Shadows.shadowOf(nm)

        val sessionId = "sess_icon_test"
        val startIntent = Intent(app, TelecueListeningService::class.java).apply {
            action = TelecueListeningService.ACTION_START
        }
        val controller = Robolectric.buildService(TelecueListeningService::class.java, startIntent).create()
        try {
            val posted = TelecueNotificationHelper.postHeadsUpInsight(
                context = app,
                title = "Telecue 测试提示",
                body = "检查状态栏小图标资源绑定",
                sessionId = sessionId,
            )
            assertTrue("Expected heads-up insight notification to be posted", posted)
            val headsUp = shadowNm.allNotifications.firstOrNull {
                it.channelId == TelecueNotificationHelper.INSIGHT_CHANNEL_ID
            }
            assertNotNull("Expected notification on ${TelecueNotificationHelper.INSIGHT_CHANNEL_ID}", headsUp)
            assertEquals(R.drawable.ic_stat_telecue, headsUp!!.smallIcon.resId)

            controller.startCommand(0, 1)
            val fgNotification = Shadows.shadowOf(controller.get()).lastForegroundNotification
            assertNotNull("Expected foreground listening notification", fgNotification)
            assertEquals(R.drawable.ic_stat_telecue, fgNotification!!.smallIcon.resId)
        } finally {
            TelecueNotificationHelper.cancelSessionNotifications(app, sessionId)
            controller.destroy()
        }
    }

    private fun readManifestApplicationIcons(context: Context): Pair<Int, Int> {
        val parser = context.assets.openXmlResourceParser("AndroidManifest.xml")
        try {
            var eventType = parser.eventType
            while (eventType != XmlPullParser.END_DOCUMENT) {
                if (eventType == XmlPullParser.START_TAG && parser.name == "application") {
                    val icon = parser.getAttributeResourceValue(ANDROID_NS, "icon", 0)
                    val roundIcon = parser.getAttributeResourceValue(ANDROID_NS, "roundIcon", 0)
                    return icon to roundIcon
                }
                eventType = parser.next()
            }
            return 0 to 0
        } finally {
            parser.close()
        }
    }

    companion object {
        private const val ANDROID_NS = "http://schemas.android.com/apk/res/android"
    }
}
