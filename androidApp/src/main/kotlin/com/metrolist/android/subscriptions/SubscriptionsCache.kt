package com.metrolist.android.subscriptions

import android.content.Context
import android.util.AtomicFile
import androidx.core.content.edit
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import kotlinx.serialization.encodeToString
import kotlinx.serialization.json.Json
import timber.log.Timber
import java.io.File
import java.io.FileNotFoundException
import java.security.MessageDigest

internal class SubscriptionsCache(
    context: Context,
) {
    private val directory = File(context.cacheDir, "subscriptions")
    private val preferences = context.getSharedPreferences("subscriptions", Context.MODE_PRIVATE)
    private val json = Json { ignoreUnknownKeys = true }

    var hideListened: Boolean
        get() = preferences.getBoolean(HIDE_LISTENED, false)
        set(value) = preferences.edit { putBoolean(HIDE_LISTENED, value) }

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
            val bytes = json.encodeToString(artists).encodeToByteArray()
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

    // The account key can contain an email address, so it stays out of the file name.
    private fun file(accountKey: String): AtomicFile {
        val digest = MessageDigest.getInstance("SHA-256").digest(accountKey.encodeToByteArray())
        return AtomicFile(File(directory, digest.joinToString("") { "%02x".format(it) } + ".json"))
    }

    private companion object {
        const val HIDE_LISTENED = "hideListened"
    }
}
