package com.metrolist.android.subscriptions

import android.content.Context
import android.util.AtomicFile
import androidx.core.content.edit
import com.metrolist.shared.model.isVideoSong
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import kotlinx.serialization.encodeToString
import kotlinx.serialization.json.Json
import timber.log.Timber
import java.io.File
import java.io.FileNotFoundException
import java.security.MessageDigest
import kotlin.time.Clock
import kotlin.time.Duration.Companion.days

internal class SubscriptionsCache(
    context: Context,
) {
    private val directory = File(context.cacheDir, "subscriptions")
    private val preferences = context.getSharedPreferences("subscriptions", Context.MODE_PRIVATE)
    private val audioVersions = context.getSharedPreferences("subscriptions_audio_versions", Context.MODE_PRIVATE)
    private val skipped = context.getSharedPreferences("subscriptions_skipped", Context.MODE_PRIVATE)
    private val json = Json { ignoreUnknownKeys = true }

    var hideListened: Boolean
        get() = preferences.getBoolean(HIDE_LISTENED, false)
        set(value) = preferences.edit { putBoolean(HIDE_LISTENED, value) }

    /** The feed queue that is playing, kept so that it can continue after Android closes the app. */
    var queue: SubscriptionsQueueMarker?
        get() = preferences.getString(QUEUE, null)?.let { runCatching { json.decodeFromString<SubscriptionsQueueMarker>(it) }.getOrNull() }
        set(value) = preferences.edit { putString(QUEUE, value?.let { json.encodeToString(it) }) }

    fun audioVersions(): Map<String, String> =
        audioVersions.all.mapNotNull { (id, audioId) -> (audioId as? String)?.let { id to it } }.toMap()

    fun addAudioVersion(
        videoId: String,
        audioId: String,
    ) = audioVersions.edit { putString(videoId, audioId) }

    fun skippedIds(): Set<String> = skipped.all.keys

    fun addSkipped(ids: Collection<String>) = skipped.edit { ids.forEach { putBoolean(it, true) } }

    suspend fun read(accountKey: String): Map<String, ArtistReleases> =
        withContext(Dispatchers.IO) {
            try {
                json.decodeFromString(file(accountKey).readFully().decodeToString())
            } catch (_: FileNotFoundException) {
                emptyMap()
            } catch (error: Exception) {
                Timber.tag("Subscriptions").w("Cached releases are unreadable type=%s", error::class.simpleName)
                emptyMap()
            }
        }

    suspend fun write(
        accountKey: String,
        artists: Map<String, ArtistReleases>,
    ) = withContext(Dispatchers.IO) {
        try {
            directory.mkdirs()
            val savedSince = Clock.System.now().toEpochMilliseconds() - SAVED_PERIOD
            val bytes = json.encodeToString(artists.mapValues { (_, artist) -> artist.trimmedTo(savedSince) }).encodeToByteArray()
            val file = file(accountKey)
            val stream = file.startWrite()
            try {
                stream.write(bytes)
                file.finishWrite(stream)
            } catch (error: Exception) {
                file.failWrite(stream)
                throw error
            }
        } catch (error: Exception) {
            Timber.tag("Subscriptions").w("Could not cache releases type=%s", error::class.simpleName)
        }
    }

    // Scrolling back years must not make every later start read all of it. Album dates stay, so only the songs load again.
    private fun ArtistReleases.trimmedTo(savedSince: Long): ArtistReleases {
        val (saved, dropped) = releases.partition { it.releasedAt >= savedSince || it.song.isVideoSong }
        if (dropped.isEmpty()) return this
        val droppedAlbums = dropped.mapTo(mutableSetOf()) { it.releaseId }
        return copy(
            releases = saved,
            loadedAlbums = loadedAlbums - droppedAlbums,
            loadedSince = maxOf(loadedSince, savedSince),
            isExhausted = false,
        )
    }

    // The account key can contain an email address, so it stays out of the file name.
    private fun file(accountKey: String): AtomicFile {
        val digest = MessageDigest.getInstance("SHA-256").digest(accountKey.encodeToByteArray())
        return AtomicFile(File(directory, digest.joinToString("") { "%02x".format(it) } + ".json"))
    }

    private companion object {
        const val HIDE_LISTENED = "hideListened"
        const val QUEUE = "queue"
        val SAVED_PERIOD = 90.days.inWholeMilliseconds
    }
}
