package com.metrolist.android.subscriptions

import com.metrolist.innertubex.InnerTube
import com.metrolist.innertubex.models.YouTubeClient
import com.metrolist.shared.db.MusicDatabase
import com.metrolist.shared.model.AlbumItem
import com.metrolist.shared.model.ArtistItem
import com.metrolist.shared.model.ArtistPageResult
import com.metrolist.shared.model.isLive
import com.metrolist.shared.model.isOfficialMusicVideo
import com.metrolist.shared.state.GlobalYouTubeRepository
import io.ktor.client.statement.bodyAsText
import io.ktor.http.isSuccess
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.distinctUntilChanged
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.withContext
import kotlinx.datetime.TimeZone
import kotlinx.datetime.toLocalDateTime
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.contentOrNull
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import timber.log.Timber
import kotlin.time.Instant

private const val LOG_TAG = "Subscriptions"

// Artist shelves list the newest releases first, but releases of the same week can be out of order.
private const val OLDER_ALBUMS_BEFORE_STOPPING = 2

internal class SubscriptionsRepository(
    database: MusicDatabase,
    private val innerTube: InnerTube,
    private val feeds: ReleaseFeedClient,
) {
    val artists: Flow<List<SubscribedArtist>> =
        database
            .dao()
            .artistsBookmarkedByCreateDateAsc()
            .map { artists ->
                artists
                    .map { it.artist }
                    .filter { it.id.startsWith("UC") && !it.isPodcastChannel && !it.isLocal }
                    .map { SubscribedArtist(it.id, it.name) }
            }.distinctUntilChanged()

    suspend fun loadReleases(
        artist: SubscribedArtist,
        previous: ArtistReleases?,
        now: Long,
    ): ArtistReleases =
        withContext(Dispatchers.Default) {
            ReleaseLoader(artist, previous ?: ArtistReleases(), now).load()
        }

    private inner class ReleaseLoader(
        private val artist: SubscribedArtist,
        private val previous: ArtistReleases,
        private val now: Long,
    ) {
        private val releasedSince = now - RELEASE_WINDOW.inWholeMilliseconds
        private val olderAlbums = mutableMapOf<String, Long>()
        private var complete = true

        suspend fun load(): ArtistReleases {
            val page = GlobalYouTubeRepository.instance.getArtist(artist.id)
            val tracks = loadAlbumTracks(page)
            var officialChannelId = previous.officialChannelId
            val videos =
                attempt {
                    val channelId = officialChannelId ?: findOfficialChannelId().also { officialChannelId = it }
                    loadVideos(channelId)
                }.orEmpty()
            val releases = tracks + videos
            val songIds = releases.mapTo(mutableSetOf()) { it.song.id }
            val releaseIds = releases.mapTo(mutableSetOf()) { it.releaseId }
            // The channel feed drops older uploads, and a failed request must not remove releases that were already found.
            val retained =
                previous.releases.filter {
                    it.releasedAt >= releasedSince && it.song.id !in songIds && it.releaseId !in releaseIds
                }
            return ArtistReleases(
                releases = releases + retained,
                fetchedAt = now,
                complete = complete,
                officialChannelId = officialChannelId,
                olderAlbums = olderAlbums,
            )
        }

        private suspend fun loadAlbumTracks(page: ArtistPageResult): List<Release> {
            val header = page.sections["header"].orEmpty().filterIsInstance<ArtistItem>()
            val title = header.firstOrNull()?.title ?: artist.name
            val earliestYear =
                Instant
                    .fromEpochMilliseconds(releasedSince)
                    .toLocalDateTime(TimeZone.UTC)
                    .year
            val checkedAlbums = mutableSetOf<String>()
            return page.sections.values.flatMap { items ->
                var consecutiveOlderAlbums = 0
                items
                    .filterIsInstance<AlbumItem>()
                    .filter { album ->
                        val year = album.year?.toIntOrNull()
                        (year == null || year >= earliestYear) &&
                            album.artists.any { it.id == artist.id || it.name == title } &&
                            checkedAlbums.add(album.id)
                    }.flatMap { album ->
                        if (consecutiveOlderAlbums == OLDER_ALBUMS_BEFORE_STOPPING) return@flatMap emptyList()
                        val tracks = attempt { loadRecentAlbumTracks(album) }.orEmpty()
                        if (album.id in olderAlbums) consecutiveOlderAlbums++ else consecutiveOlderAlbums = 0
                        tracks
                    }
            }
        }

        private suspend fun loadRecentAlbumTracks(album: AlbumItem): List<Release> {
            previous.olderAlbums[album.id]?.let {
                olderAlbums[album.id] = it
                return emptyList()
            }
            val youTube = GlobalYouTubeRepository.instance
            val playlistId =
                album.playlistId
                    ?: youTube.getAlbum(album.id, loadAllPages = false)?.album?.playlistId
                    ?: return emptyList()
            val publishedAt = feeds.playlist(playlistId).associate { it.videoId to it.publishedAt }
            // Without a date the album could be years old.
            val releasedAt = publishedAt.values.maxOrNull() ?: return emptyList()
            if (releasedAt < releasedSince) {
                olderAlbums[album.id] = releasedAt
                return emptyList()
            }
            // The feed stops at 15 entries. The dated tracks tell whether the rest belong to a new album or a reissue.
            val mostlyNew = publishedAt.values.count { it >= releasedSince } * 2 >= publishedAt.size
            return checkNotNull(youTube.getAlbum(album.id)) { "Album tracks are unavailable" }
                .songs
                .mapIndexedNotNull { index, song ->
                    val isRecent = publishedAt[song.id]?.let { it >= releasedSince } ?: mostlyNew
                    Release(song, releasedAt, album.id, index).takeIf { isRecent && !song.isUnavailable }
                }
        }

        private suspend fun loadVideos(channelId: String): List<Release> {
            val uploads =
                feeds
                    .channel(channelId)
                    .filter { it.publishedAt >= releasedSince && !it.isShort }
                    .associateBy { it.videoId }
            if (uploads.isEmpty()) return emptyList()
            val songs = GlobalYouTubeRepository.instance.getSongsMetadata(uploads.keys.toList())
            if (songs.isEmpty()) complete = false
            return songs
                .filter { it.isOfficialMusicVideo && !it.isLive && !it.isUnavailable }
                .mapNotNull { song -> uploads[song.id]?.let { Release(song, it.publishedAt, song.id) } }
        }

        // Subscriptions can point at an auto-generated topic channel, whose feed is empty. The page header names the real channel.
        private suspend fun findOfficialChannelId(): String {
            val response = innerTube.browse(YouTubeClient.WEB_REMIX, browseId = artist.id, setLogin = true)
            check(response.status.isSuccess()) { "Artist header request failed: ${response.status.value}" }
            val header = Json.parseToJsonElement(response.bodyAsText()).jsonObject["header"] as? JsonObject
            return header
                ?.values
                ?.firstNotNullOfOrNull { renderer ->
                    renderer
                        .child("subscriptionButton")
                        ?.child("subscribeButtonRenderer")
                        ?.get("channelId")
                        ?.jsonPrimitive
                        ?.contentOrNull
                } ?: artist.id
        }

        private suspend fun <T> attempt(block: suspend () -> T): T? =
            try {
                block()
            } catch (error: Exception) {
                // YouTubeRepository also cancels requests when its session changes, which must not stop this load.
                if (error is CancellationException) currentCoroutineContext().ensureActive()
                Timber.tag(LOG_TAG).w("Release request failed type=%s", error::class.simpleName)
                complete = false
                null
            }
    }
}

private fun JsonElement.child(name: String): JsonObject? = (this as? JsonObject)?.get(name) as? JsonObject
