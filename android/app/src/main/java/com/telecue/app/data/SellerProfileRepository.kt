package com.telecue.app.data

import com.telecue.app.data.db.SellerProfileDao
import com.telecue.app.data.db.SellerProfileEntity
import com.telecue.app.domain.CommercialFact
import com.telecue.app.domain.SellerProfile
import kotlinx.serialization.encodeToString
import kotlinx.serialization.json.Json

private val profileJson = Json { ignoreUnknownKeys = true }

fun SellerProfile.toEntity(
    updatedAtMs: Long,
    voiceprintEmbeddingJson: String? = null,
): SellerProfileEntity =
    SellerProfileEntity(
        profileId = "default",
        ownerName = ownerName,
        productSummary = productSummary,
        profileRevision = profileRevision,
        capabilitiesJson = profileJson.encodeToString(capabilities),
        pricingBoundariesJson = profileJson.encodeToString(pricingBoundaries),
        deliveryBoundariesJson = profileJson.encodeToString(deliveryBoundaries),
        knownTopicsJson = profileJson.encodeToString(knownTopics),
        blindSpotsJson = profileJson.encodeToString(blindSpots),
        commercialFactsJson = profileJson.encodeToString(commercialFacts),
        voiceprintEmbeddingJson = voiceprintEmbeddingJson,
        updatedAtMs = updatedAtMs,
    )

fun SellerProfileEntity.toDomain(): SellerProfile =
    SellerProfile(
        ownerName = ownerName,
        productSummary = productSummary,
        profileRevision = profileRevision,
        capabilities = decodeStringList(capabilitiesJson),
        pricingBoundaries = decodeStringList(pricingBoundariesJson),
        deliveryBoundaries = decodeStringList(deliveryBoundariesJson),
        knownTopics = decodeStringList(knownTopicsJson),
        blindSpots = decodeStringList(blindSpotsJson),
        commercialFacts = decodeCommercialFacts(commercialFactsJson),
    )

private fun decodeStringList(raw: String): List<String> =
    runCatching { profileJson.decodeFromString<List<String>>(raw) }.getOrDefault(emptyList())

private fun decodeCommercialFacts(raw: String): List<CommercialFact> =
    runCatching { profileJson.decodeFromString<List<CommercialFact>>(raw) }.getOrDefault(emptyList())

class SellerProfileRepository(private val dao: SellerProfileDao) {
    suspend fun loadOrDefault(): SellerProfile =
        dao.getDefault()?.toDomain() ?: SellerProfile(
            ownerName = "Owner",
            productSummary = "Telecue Seller Co-pilot",
            profileRevision = 1,
            capabilities = listOf("标准云端版本"),
            pricingBoundaries = listOf("仅按标准价目表报价，不口头特批折扣"),
            deliveryBoundaries = listOf("按正式排期交付，不口头承诺加急"),
        )

    suspend fun save(profile: SellerProfile, nowMs: Long = System.currentTimeMillis()): SellerProfile {
        val existing = dao.getDefault()
        val nextRev = maxOf((existing?.profileRevision ?: 0) + 1, profile.profileRevision)
        val versioned = profile.copy(profileRevision = nextRev)
        dao.upsert(
            versioned.toEntity(
                updatedAtMs = nowMs,
                voiceprintEmbeddingJson = existing?.voiceprintEmbeddingJson,
            ),
        )
        return versioned
    }

    suspend fun saveVoiceprintEmbedding(embedding: List<Float>, nowMs: Long = System.currentTimeMillis()) {
        val current = loadOrDefault()
        dao.upsert(
            current.toEntity(
                updatedAtMs = nowMs,
                voiceprintEmbeddingJson = profileJson.encodeToString(embedding),
            ),
        )
    }

    suspend fun loadVoiceprintEmbedding(): List<Float>? {
        val raw = dao.getDefault()?.voiceprintEmbeddingJson ?: return null
        return runCatching { profileJson.decodeFromString<List<Float>>(raw) }.getOrNull()
    }
}
