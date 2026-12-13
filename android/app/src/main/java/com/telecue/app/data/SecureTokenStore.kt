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

/**
 * Encrypts the Gateway Bearer auth token at rest using Android Keystore AES-256-GCM (U7 / P0-04).
 * Fail-closed when Android Keystore is unavailable: NEVER writes raw encryption keys or plaintext
 * tokens into SharedPreferences, keeping the token strictly in volatile process memory instead.
 */
class SecureTokenStore(
    private val prefs: SharedPreferences,
    private val keyAlias: String = "telecue_gateway_token_key_v1",
    private val injectedSecretKeyForTests: SecretKey? = null,
) {
    private val random = SecureRandom()

    @Volatile
    private var ephemeralMemoryToken: String = ""

    @Volatile
    var lastPersistUsedHardwareKeystore: Boolean = false
        private set

    fun saveToken(rawToken: String) {
        val clean = rawToken.trim()
        ephemeralMemoryToken = clean
        val editor = prefs.edit()
            .remove(LEGACY_PLAINTEXT_KEY)
            .remove(LEGACY_FALLBACK_KEY_PREF)
        if (clean.isEmpty()) {
            lastPersistUsedHardwareKeystore = false
            editor.remove(ENCRYPTED_TOKEN_KEY).apply()
            return
        }
        val key = resolveSecretKeyOrNull()
        if (key == null) {
            // Fail-closed (P0-04): never write key material or plaintext alongside ciphertext.
            lastPersistUsedHardwareKeystore = false
            editor.remove(ENCRYPTED_TOKEN_KEY).apply()
            return
        }
        val encrypted = runCatching {
            val cipher = Cipher.getInstance(TRANSFORMATION)
            val iv = ByteArray(GCM_IV_BYTES).also { random.nextBytes(it) }
            cipher.init(Cipher.ENCRYPT_MODE, key, GCMParameterSpec(GCM_TAG_BITS, iv))
            val ciphertext = cipher.doFinal(clean.toByteArray(Charsets.UTF_8))
            Base64.getEncoder().encodeToString(iv + ciphertext)
        }.getOrNull()
        if (encrypted == null) {
            lastPersistUsedHardwareKeystore = false
            editor.remove(ENCRYPTED_TOKEN_KEY).apply()
            return
        }
        lastPersistUsedHardwareKeystore = (injectedSecretKeyForTests == null)
        editor.putString(ENCRYPTED_TOKEN_KEY, encrypted).apply()
    }

    fun loadToken(): String {
        // Always wipe any legacy plaintext or insecure fallback key entries.
        val legacy = prefs.getString(LEGACY_PLAINTEXT_KEY, null)
        if (!legacy.isNullOrBlank()) {
            saveToken(legacy)
            return legacy.trim()
        }
        if (prefs.contains(LEGACY_FALLBACK_KEY_PREF)) {
            prefs.edit().remove(LEGACY_FALLBACK_KEY_PREF).apply()
        }
        if (ephemeralMemoryToken.isNotEmpty()) {
            return ephemeralMemoryToken
        }
        val encoded = prefs.getString(ENCRYPTED_TOKEN_KEY, null) ?: return ""
        val key = resolveSecretKeyOrNull() ?: return ""
        val decrypted = runCatching {
            val payload = Base64.getDecoder().decode(encoded)
            if (payload.size <= GCM_IV_BYTES) return@runCatching ""
            val iv = payload.copyOfRange(0, GCM_IV_BYTES)
            val ciphertext = payload.copyOfRange(GCM_IV_BYTES, payload.size)
            val cipher = Cipher.getInstance(TRANSFORMATION)
            cipher.init(Cipher.DECRYPT_MODE, key, GCMParameterSpec(GCM_TAG_BITS, iv))
            String(cipher.doFinal(ciphertext), Charsets.UTF_8)
        }.getOrDefault("")
        ephemeralMemoryToken = decrypted
        return decrypted
    }

    private fun resolveSecretKeyOrNull(): SecretKey? {
        if (injectedSecretKeyForTests != null) return injectedSecretKeyForTests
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
        }.getOrNull()
    }

    companion object {
        private const val ANDROID_KEYSTORE = "AndroidKeyStore"
        private const val TRANSFORMATION = "AES/GCM/NoPadding"
        private const val GCM_IV_BYTES = 12
        private const val GCM_TAG_BITS = 128
        internal const val LEGACY_PLAINTEXT_KEY = "gateway_auth_token"
        internal const val ENCRYPTED_TOKEN_KEY = "gateway_auth_token_enc_v1"
        internal const val LEGACY_FALLBACK_KEY_PREF = "gateway_token_fallback_k"
    }
}
