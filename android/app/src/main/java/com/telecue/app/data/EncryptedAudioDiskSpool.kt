package com.telecue.app.data

import android.security.keystore.KeyGenParameterSpec
import android.security.keystore.KeyProperties
import java.io.File
import java.io.FileOutputStream
import java.io.RandomAccessFile
import java.nio.ByteBuffer
import java.nio.ByteOrder
import java.security.KeyStore
import java.security.SecureRandom
import javax.crypto.Cipher
import javax.crypto.KeyGenerator
import javax.crypto.SecretKey
import javax.crypto.spec.GCMParameterSpec
import javax.crypto.spec.SecretKeySpec

/**
 * Android Keystore AES-256-GCM envelope-encrypted offline audio disk spool (V2 Slice 3 / Issue #26).
 *
 * Security & durability properties:
 * 1. Hardware-backed Keystore KEK (`telecue_offline_spool_kek_v1`) wraps an ephemeral per-spool
 *    256-bit AES-GCM DEK (`spool.kek`). Raw DEK bytes reside strictly in volatile process memory
 *    and are zeroized on `clear()` / `close()`.
 * 2. Fail-closed: if Android Keystore is unavailable or wrap/unwrap verification fails,
 *    `isAvailable` is `false` and ZERO bytes are ever created or written on disk.
 * 3. Strict physical disk bound: total bytes across `spool.kek` + rolling `seg_*.enc` files never
 *    exceed `maxDiskBytes` (default 64 MB = 67,108,864 bytes). Segments are unlinked immediately
 *    once all contained records are consumed or FIFO-evicted.
 * 4. Every encrypted chunk authenticates its sequence, track, timestamps, and epoch metadata as
 *    AES-GCM AAD so any ciphertext tampering or record-swap is rejected cleanly.
 */
class EncryptedAudioDiskSpool(
    private val spoolDir: File,
    val maxDiskBytes: Long = DEFAULT_MAX_DISK_BYTES,
    private val segmentTargetBytes: Int = DEFAULT_SEGMENT_TARGET_BYTES,
    private val keyAlias: String = DEFAULT_KEYSTORE_ALIAS,
    private val injectedKekForTests: SecretKey? = null,
    private val forceKeystoreUnavailableForTests: Boolean = false,
) {
    data class SpoolRecordMeta(
        val audioSeq: Long,
        val trackWireId: Byte,
        val captureStartMs: Long,
        val captureEndMs: Long,
        val topicEpoch: Int,
        val contextVersion: Int,
        val pcmByteSize: Int,
    ) {
        fun toAadBytes(): ByteArray {
            val out = ByteArray(37)
            ByteBuffer.wrap(out).order(ByteOrder.BIG_ENDIAN).apply {
                putLong(audioSeq)
                put(trackWireId)
                putLong(captureStartMs)
                putLong(captureEndMs)
                putInt(topicEpoch)
                putInt(contextVersion)
                putInt(pcmByteSize)
            }
            return out
        }
    }

    data class SpoolRecordHandle(
        val segmentId: Long,
        val offset: Int,
        val wireBytes: Int,
        val meta: SpoolRecordMeta,
    )

    private class SegmentFileState(
        val segmentId: Long,
        val file: File,
        var byteLength: Int = 0,
        var liveRefCount: Int = 0,
    )

    private val random = SecureRandom()
    private val segments = LinkedHashMap<Long, SegmentFileState>()
    private var nextSegmentId: Long = 1L
    private var activeTailSegmentId: Long? = null
    private var activeHeadSegmentId: Long? = null

    private var activeDekBytes: ByteArray? = null
    private var activeDekSpec: SecretKeySpec? = null
    private var wrappedDekBlob: ByteArray? = null
    private var kekFileWritten: Boolean = false

    @Volatile
    var isAvailable: Boolean = false
        private set

    @Volatile
    var physicalDiskBytes: Long = 0L
        private set

    init {
        initializeLocked()
    }

    @Synchronized
    private fun initializeLocked() {
        val kek = resolveHardwareKekOrNull()
        if (kek == null) {
            isAvailable = false
            physicalDiskBytes = 0L
            return
        }
        // Wipe any stale encrypted spool files from a crashed prior process before accepting audio.
        if (spoolDir.exists()) {
            wipeDirectoryFilesLocked()
            val residual = measuredDirectoryBytes()
            if (residual > 0L) {
                // R2-P1-08: Fail closed if stale spool files cannot be deleted so cap accounting stays exact.
                isAvailable = false
                physicalDiskBytes = residual
                return
            }
        }
        isAvailable = rotateDekInMemoryLocked(kek)
        physicalDiskBytes = 0L
    }

    private fun rotateDekInMemoryLocked(kek: SecretKey): Boolean {
        activeDekBytes?.fill(0)
        activeDekBytes = null
        activeDekSpec = null
        wrappedDekBlob = null

        val candidateDek = ByteArray(DEK_KEY_BYTES).also { random.nextBytes(it) }
        val wrapped = runCatching {
            val iv = ByteArray(GCM_IV_BYTES).also { random.nextBytes(it) }
            val enc = Cipher.getInstance(TRANSFORMATION)
            enc.init(Cipher.ENCRYPT_MODE, kek, GCMParameterSpec(GCM_TAG_BITS, iv))
            enc.updateAAD(DEK_WRAP_AAD)
            val ct = enc.doFinal(candidateDek)
            iv + ct
        }.getOrNull()
        if (wrapped == null) {
            candidateDek.fill(0)
            return false
        }

        // Verify hardware Keystore unwrap integrity before marking spool available.
        val unwrappedOk = runCatching {
            val iv = wrapped.copyOfRange(0, GCM_IV_BYTES)
            val ct = wrapped.copyOfRange(GCM_IV_BYTES, wrapped.size)
            val dec = Cipher.getInstance(TRANSFORMATION)
            dec.init(Cipher.DECRYPT_MODE, kek, GCMParameterSpec(GCM_TAG_BITS, iv))
            dec.updateAAD(DEK_WRAP_AAD)
            val recovered = dec.doFinal(ct)
            val ok = recovered.contentEquals(candidateDek)
            recovered.fill(0)
            ok
        }.getOrDefault(false)

        if (!unwrappedOk) {
            candidateDek.fill(0)
            return false
        }
        activeDekBytes = candidateDek
        activeDekSpec = SecretKeySpec(candidateDek, "AES")
        wrappedDekBlob = wrapped
        return true
    }

    @Synchronized
    fun allocatedDirectoryBytes(): Long {
        if (!spoolDir.exists()) return 0L
        return spoolDir.listFiles()?.sumOf { f ->
            if (f.isFile) allocatedBlocksBytes(f.length()) else 0L
        } ?: 0L
    }

    private fun allocatedBlocksBytes(logicalBytes: Long): Long {
        if (logicalBytes <= 0L) return 0L
        return ((logicalBytes + FILESYSTEM_BLOCK_BYTES - 1L) / FILESYSTEM_BLOCK_BYTES) * FILESYSTEM_BLOCK_BYTES
    }

    private fun estimatedAllocatedBytesLocked(
        additionalWireBytes: Int = 0,
        targetExistingSeg: SegmentFileState? = null,
    ): Long {
        val blobSize = wrappedDekBlob?.size?.toLong() ?: 0L
        var totalAlloc = if (kekFileWritten || additionalWireBytes > 0) {
            allocatedBlocksBytes(blobSize)
        } else {
            0L
        }
        for (seg in segments.values) {
            val len = seg.byteLength.toLong() + if (seg === targetExistingSeg) additionalWireBytes.toLong() else 0L
            totalAlloc += allocatedBlocksBytes(len)
        }
        if (additionalWireBytes > 0 && targetExistingSeg == null) {
            totalAlloc += allocatedBlocksBytes(additionalWireBytes.toLong())
        }
        return totalAlloc
    }

    @Synchronized
    fun wouldExceedCap(additionalRecordWireBytes: Int, isPrepend: Boolean = false): Boolean {
        if (!isAvailable || additionalRecordWireBytes <= 0) return true
        val blob = wrappedDekBlob ?: return true
        val kekDelta = if (kekFileWritten) 0L else blob.size.toLong()
        if ((physicalDiskBytes + kekDelta + additionalRecordWireBytes.toLong()) > maxDiskBytes) {
            return true
        }
        val candidateId = if (isPrepend) activeHeadSegmentId else activeTailSegmentId
        val candidateSeg = candidateId?.let { segments[it] }
            ?.takeIf { (it.byteLength + additionalRecordWireBytes) <= segmentTargetBytes }
        return estimatedAllocatedBytesLocked(additionalRecordWireBytes, candidateSeg) > maxDiskBytes
    }

    @Synchronized
    fun writeRecord(
        pcm16: ByteArray,
        meta: SpoolRecordMeta,
        isPrepend: Boolean = false,
    ): SpoolRecordHandle? {
        if (!isAvailable || pcm16.isEmpty()) return null
        val dekSpec = activeDekSpec ?: return null
        val blob = wrappedDekBlob ?: return null
        val expectedWireBytes = pcm16.size + RECORD_OVERHEAD_BYTES
        if (wouldExceedCap(expectedWireBytes, isPrepend)) return null

        val recordBlob = runCatching {
            val iv = ByteArray(GCM_IV_BYTES).also { random.nextBytes(it) }
            val cipher = Cipher.getInstance(TRANSFORMATION)
            cipher.init(Cipher.ENCRYPT_MODE, dekSpec, GCMParameterSpec(GCM_TAG_BITS, iv))
            cipher.updateAAD(meta.toAadBytes())
            val ciphertext = cipher.doFinal(pcm16)
            val out = ByteArray(iv.size + ciphertext.size)
            System.arraycopy(iv, 0, out, 0, iv.size)
            System.arraycopy(ciphertext, 0, out, iv.size, ciphertext.size)
            out
        }.getOrNull() ?: return null

        if (wouldExceedCap(recordBlob.size, isPrepend)) return null

        if (!spoolDir.exists() && !spoolDir.mkdirs() && !spoolDir.exists()) {
            return null
        }
        if (!kekFileWritten) {
            val kekFile = File(spoolDir, KEK_ENVELOPE_FILENAME)
            val wroteKek = runCatching {
                FileOutputStream(kekFile, false).use { fos ->
                    fos.write(blob)
                    fos.flush()
                }
                true
            }.getOrDefault(false)
            if (!wroteKek) {
                runCatching { kekFile.delete() }
                return null
            }
            kekFileWritten = true
            physicalDiskBytes += blob.size.toLong()
        }

        // Keep prepend segments separate from tail-append segments so FIFO head eviction always
        // drains and unlinks oldest 512 KB segment files without cross-pinning.
        if (isPrepend) {
            activeTailSegmentId = null
        } else {
            activeHeadSegmentId = null
        }
        val currentActiveId = if (isPrepend) activeHeadSegmentId else activeTailSegmentId
        val existingSeg = currentActiveId?.let { segments[it] }
        val seg = if (existingSeg != null && (existingSeg.byteLength + recordBlob.size) <= segmentTargetBytes) {
            existingSeg
        } else {
            val newId = nextSegmentId++
            val segFile = File(spoolDir, "seg_%08d.enc".format(newId))
            val created = SegmentFileState(segmentId = newId, file = segFile)
            segments[newId] = created
            if (isPrepend) {
                activeHeadSegmentId = newId
            } else {
                activeTailSegmentId = newId
            }
            created
        }

        val writeOffset = seg.byteLength
        val wroteSeg = runCatching {
            FileOutputStream(seg.file, true).use { fos ->
                fos.write(recordBlob)
                fos.flush()
            }
            true
        }.getOrDefault(false)
        if (!wroteSeg) {
            if (seg.liveRefCount == 0) {
                segments.remove(seg.segmentId)
                if (activeTailSegmentId == seg.segmentId) activeTailSegmentId = null
                if (activeHeadSegmentId == seg.segmentId) activeHeadSegmentId = null
                val deleted = runCatching { !seg.file.exists() || seg.file.delete() }.getOrDefault(false)
                if (!deleted && seg.file.exists()) {
                    failClosedLocked()
                    return null
                }
            } else {
                // R2-P1-08: Truncate partial trailing bytes back to writeOffset; if rollback fails, fail closed
                // so future appends never misalign offsets or exceed the physical disk cap!
                val truncated = runCatching {
                    RandomAccessFile(seg.file, "rw").use { raf ->
                        raf.setLength(writeOffset.toLong())
                    }
                    seg.file.length() == writeOffset.toLong()
                }.getOrDefault(false)
                if (!truncated) {
                    failClosedLocked()
                    return null
                }
            }
            physicalDiskBytes = measuredDirectoryBytes()
            return null
        }

        seg.byteLength += recordBlob.size
        seg.liveRefCount += 1
        physicalDiskBytes += recordBlob.size.toLong()
        return SpoolRecordHandle(
            segmentId = seg.segmentId,
            offset = writeOffset,
            wireBytes = recordBlob.size,
            meta = meta,
        )
    }

    @Synchronized
    fun readRecord(handle: SpoolRecordHandle): ByteArray? {
        if (!isAvailable || handle.wireBytes <= RECORD_OVERHEAD_BYTES) return null
        val dekSpec = activeDekSpec ?: return null
        val seg = segments[handle.segmentId] ?: return null
        if (!seg.file.exists() || (handle.offset.toLong() + handle.wireBytes.toLong()) > seg.file.length()) {
            return null
        }
        return runCatching {
            val raw = ByteArray(handle.wireBytes)
            RandomAccessFile(seg.file, "r").use { raf ->
                raf.seek(handle.offset.toLong())
                raf.readFully(raw)
            }
            val iv = raw.copyOfRange(0, GCM_IV_BYTES)
            val ciphertext = raw.copyOfRange(GCM_IV_BYTES, raw.size)
            val cipher = Cipher.getInstance(TRANSFORMATION)
            cipher.init(Cipher.DECRYPT_MODE, dekSpec, GCMParameterSpec(GCM_TAG_BITS, iv))
            cipher.updateAAD(handle.meta.toAadBytes())
            val plain = cipher.doFinal(ciphertext)
            if (plain.size == handle.meta.pcmByteSize) plain else null
        }.getOrNull()
    }

    @Synchronized
    fun releaseRecord(handle: SpoolRecordHandle) {
        val seg = segments[handle.segmentId] ?: return
        seg.liveRefCount -= 1
        if (seg.liveRefCount <= 0) {
            segments.remove(handle.segmentId)
            if (activeTailSegmentId == handle.segmentId) activeTailSegmentId = null
            if (activeHeadSegmentId == handle.segmentId) activeHeadSegmentId = null
            val deleted = runCatching { seg.file.delete() || !seg.file.exists() }.getOrDefault(false)
            if (deleted) {
                physicalDiskBytes = (physicalDiskBytes - seg.byteLength.toLong()).coerceAtLeast(0L)
            } else {
                physicalDiskBytes = measuredDirectoryBytes()
                failClosedLocked()
                return
            }
            if (segments.isEmpty()) {
                val kekFile = File(spoolDir, KEK_ENVELOPE_FILENAME)
                val kekDeleted = runCatching { kekFile.delete() || !kekFile.exists() }.getOrDefault(false)
                if (kekDeleted) {
                    kekFileWritten = false
                    physicalDiskBytes = 0L
                } else {
                    physicalDiskBytes = measuredDirectoryBytes()
                    failClosedLocked()
                }
            }
        }
    }

    private fun failClosedLocked() {
        activeDekBytes?.fill(0)
        activeDekBytes = null
        activeDekSpec = null
        wrappedDekBlob = null
        isAvailable = false
    }

    @Synchronized
    fun measuredDirectoryBytes(): Long {
        if (!spoolDir.exists()) return 0L
        return spoolDir.listFiles()?.sumOf { if (it.isFile) it.length() else 0L } ?: 0L
    }

    @Synchronized
    fun clear() {
        segments.clear()
        activeTailSegmentId = null
        activeHeadSegmentId = null
        kekFileWritten = false
        physicalDiskBytes = 0L
        if (spoolDir.exists()) {
            wipeDirectoryFilesLocked()
            physicalDiskBytes = measuredDirectoryBytes()
            if (physicalDiskBytes > 0L) {
                failClosedLocked()
                return
            }
        }
        if (isAvailable) {
            val kek = resolveHardwareKekOrNull()
            if (kek == null || !rotateDekInMemoryLocked(kek)) {
                failClosedLocked()
            }
        }
    }

    private fun wipeDirectoryFilesLocked() {
        spoolDir.listFiles()?.forEach { f ->
            runCatching {
                if (f.isDirectory) {
                    f.deleteRecursively()
                } else {
                    f.delete()
                }
            }
        }
    }

    private fun resolveHardwareKekOrNull(): SecretKey? {
        if (forceKeystoreUnavailableForTests) return null
        if (injectedKekForTests != null) return injectedKekForTests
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
        const val DEFAULT_MAX_DISK_BYTES: Long = 64L * 1024L * 1024L
        const val DEFAULT_SEGMENT_TARGET_BYTES: Int = 512 * 1024
        const val DEFAULT_KEYSTORE_ALIAS: String = "telecue_offline_spool_kek_v1"
        const val KEK_ENVELOPE_FILENAME: String = "spool.kek"
        private const val ANDROID_KEYSTORE = "AndroidKeyStore"
        private const val TRANSFORMATION = "AES/GCM/NoPadding"
        private const val DEK_KEY_BYTES = 32
        private const val GCM_IV_BYTES = 12
        private const val GCM_TAG_BITS = 128
        const val RECORD_OVERHEAD_BYTES: Int = GCM_IV_BYTES + (GCM_TAG_BITS / 8)
        private const val FILESYSTEM_BLOCK_BYTES: Long = 4096L
        private val DEK_WRAP_AAD = "telecue_spool_dek_v3".toByteArray(Charsets.UTF_8)
    }
}
