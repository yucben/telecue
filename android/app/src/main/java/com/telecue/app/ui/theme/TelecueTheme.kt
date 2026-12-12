package com.telecue.app.ui.theme

import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.darkColorScheme
import androidx.compose.runtime.Composable
import androidx.compose.ui.graphics.Color

val AmoledBlack = Color(0xFF000000)
val SurfaceElevated = Color(0xFF0F141B)
val SurfaceBorder = Color(0xFF232C38)
val AccentCyan = Color(0xFF4CE0D2)
val AccentAmber = Color(0xFFFFB74D)
val DangerRed = Color(0xFFFF6B6B)
val TextPrimary = Color(0xFFF6F8FA)
val TextMuted = Color(0xFF9AA5B1)

private val TelecueAmoledColorScheme = darkColorScheme(
    primary = AccentCyan,
    onPrimary = AmoledBlack,
    secondary = AccentAmber,
    onSecondary = AmoledBlack,
    background = AmoledBlack,
    onBackground = TextPrimary,
    surface = SurfaceElevated,
    onSurface = TextPrimary,
    error = DangerRed,
)

@Composable
fun TelecueTheme(content: @Composable () -> Unit) {
    MaterialTheme(
        colorScheme = TelecueAmoledColorScheme,
        content = content,
    )
}
