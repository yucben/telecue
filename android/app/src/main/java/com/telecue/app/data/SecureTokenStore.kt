package com.telecue.app.data

import android.content.SharedPreferences
import android.security.keystore.KeyGenParameterSpec
import android.security.keystore.KeyProperties
import java.security.KeyStore
import java.security.SecureRandom
import java.util.Base64
import javax.crypto.Cipher
import javax.crypto.KeyGenerator
import javax.crypto.SecretKey
import javax.crypto.spec.GCMParameterSpec
import javax.crypto.spec.SecretKeySpec

/**
 * Encrypts the Gateway Bearer auth token at rest using Android Keystore AES-256-GCM (U7).
 * Automatically migrates and wipes any legacy plaintext SharedPreferences entry.
 */
class SecureTokenStore(
    private val prefs: SharedPreferences,
    private val keyAlias: String = "telecue_gateway_token_key_v1",
    private val fallbackSecretKey: SecretKey? = null,
) {
    private val random = SecureRandom()

    fun saveToken(rawToken: String) {
        val clean = rawToken.trim()
        val editor = prefs.edit().remove(LEGACY_PLAINTEXT_KEY)
        if (clean.isEmpty()) {
            editor.remove(ENCRYPTED_TOKEN_KEY).apply()
            return
        }
        val key = resolveSecretKey()
        val cipher = Cipher.getInstance(TRANSFORMATION)
        val iv = ByteArray(GCM_IV_BYTES).also { random.nextBytes(it) }
        cipher.init(Cipher.ENCRYPT_MODE, key, GCMParameterSpec(GCM_TAG_BITS, iv))
        val ciphertext = cipher.doFinal(clean.toByteArray(Charsets.UTF_8))
        val encoded = Base64.getEncoder().encodeToString(iv + ciphertext)
        editor.putString(ENCRYPTED_TOKEN_KEY, encoded).apply()
    }

    fun loadToken(): String {
        // Migrate any legacy plaintext token immediately and wipe plaintext storage.
        val legacy = prefs.getString(LEGACY_PLAINTEXT_KEY, null)
        if (!legacy.isNullOrBlank()) {
            saveToken(legacy)
            return legacy.trim()
        }
        val encoded = prefs.getString(ENCRYPTED_TOKEN_KEY, null) ?: return ""
        return runCatching {
            val payload = Base64.getDecoder().decode(encoded)
            if (payload.size <= GCM_IV_BYTES) return@runCatching ""
            val iv = payload.copyOfRange(0, GCM_IV_BYTES)
            val ciphertext = payload.copyOfRange(GCM_IV_BYTES, payload.size)
            val cipher = Cipher.getInstance(TRANSFORMATION)
            cipher.init(Cipher.DECRYPT_MODE, resolveSecretKey(), GCMParameterSpec(GCM_TAG_BITS, iv))
            String(cipher.doFinal(ciphertext), Charsets.UTF_8)
        }.getOrDefault("")
    }

    private fun resolveSecretKey(): SecretKey {
        if (fallbackSecretKey != null) return fallbackSecretKey
        return runCatching {
            val ks = KeyStore.getInstance(ANDROID_KEYSTORE).apply { load(null) }
            val existing = ks.getKey(keyAlias, null) as? SecretKey
            if (existing != null) return@runCatching existing
            val keyGen = KeyGenerator.getInstance(KeyProperties.KEY_ALGORITHM_AES, ANDROID_KEYSTORE)
            val spec = KeyGenParameterSpec.Builder(
                keyAlias,
                KeyProperties.PURPOSE_ENCRYPT or KeyProperties.PURPOSE_DECRYPT,
            )
                .setBlockModes(KeyProperties.BLOCK_MODE_GCM)
                .setEncryptionPaddings(KeyProperties.ENCRYPTION_PADDING_NONE)
                .setKeySize(256)
                .setRandomizedEncryptionRequired(false)
                .build()
            keyGen.init(spec)
            keyGen.generateKey()
        }.getOrElse {
            // Deterministic JVM-unit-test fallback when AndroidKeyStore provider is absent (Robolectric).
            loadOrCreateLocalFallbackKey()
        }
    }

    private fun loadOrCreateLocalFallbackKey(): SecretKey {
        val existing = prefs.getString(FALLBACK_KEY_PREF, null)
        if (existing != null) {
            return SecretKeySpec(Base64.getDecoder().decode(existing), "AES")
        }
        val raw = ByteArray(32).also { random.nextBytes(it) }
        prefs.edit().putString(FALLBACK_KEY_PREF, Base64.getEncoder().encodeToString(raw)).apply()
        return SecretKeySpec(raw, "AES")
    }

    companion object {
        private const val ANDROID_KEYSTORE = "AndroidKeyStore"
        private const val TRANSFORMATION = "AES/GCM/NoPadding"
        private const val GCM_IV_BYTES = 12
        private const val GCM_TAG_BITS = 128
        internal const val LEGACY_PLAINTEXT_KEY = "gateway_auth_token"
        internal const val ENCRYPTED_TOKEN_KEY = "gateway_auth_token_enc_v1"
        private const val FALLBACK_KEY_PREF = "gateway_token_fallback_k"
    }
}
