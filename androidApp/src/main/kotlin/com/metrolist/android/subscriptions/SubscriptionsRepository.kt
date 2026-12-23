package com.metrolist.android.subscriptions

import com.metrolist.innertubex.InnerTube
import com.metrolist.innertubex.models.YouTubeClient
import com.metrolist.shared.db.MusicDatabase
import com.metrolist.shared.model.AlbumItem
import com.metrolist.shared.model.ArtistItem
import com.metrolist.shared.model.ArtistPageResult
import com.metrolist.shared.model.YTItem
import com.metrolist.shared.model.isLive
import com.metrolist.shared.model.isOfficialMusicVideo
import com.metrolist.shared.state.GlobalYouTubeRepository
import io.ktor.client.statement.bodyAsText
import io.ktor.http.isSuccess
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.distinctUntilChanged
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.sync.Semaphore
import kotlinx.coroutines.sync.withPermit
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
import kotlin.time.Duration.Companion.days
import kotlin.time.Instant

private const val LOG_TAG = "Subscriptions"
private const val PARALLEL_REQUESTS = 10

// An album can be listed with its early singles before all of its songs are out.
private val ALBUM_RECHECK_PERIOD = 90.days.inWholeMilliseconds

// Sorts albums without a usable date behind everything else. They stay hidden until a refresh checks them again.
private const val UNDATED = Long.MIN_VALUE

/** [succeeded] is false when every request failed, so nothing is known about the requested period. */
internal data class ArtistLoad(
    val artist: ArtistReleases,
    val succeeded: Boolean,
)

internal class SubscriptionsRepository(
    database: MusicDatabase,
    private val innerTube: InnerTube,
    private val feeds: ReleaseFeedClient,
) {
    private val requests = Semaphore(PARALLEL_REQUESTS)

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

    /** Reloads the artist page, then loads what is missing since [releasedSince]. */
    suspend fun refresh(
        artist: SubscribedArtist,
        previous: ArtistReleases?,
        releasedSince: Long,
        now: Long,
    ): ArtistLoad =
        withContext(Dispatchers.Default.limitedParallelism(1)) {
            ReleaseLoader(artist, previous ?: ArtistReleases(), releasedSince).refresh(now)
        }

    /** Loads older albums and singles, back to [releasedSince]. */
    suspend fun loadOlder(
        artist: SubscribedArtist,
        previous: ArtistReleases,
        releasedSince: Long,
    ): ArtistLoad =
        withContext(Dispatchers.Default.limitedParallelism(1)) {
            ReleaseLoader(artist, previous, releasedSince).loadOlder()
        }

    /** Its requests overlap, so it must run on a dispatcher that executes one coroutine at a time. */
    private inner class ReleaseLoader(
        private val artist: SubscribedArtist,
        private val previous: ArtistReleases,
        private val releasedSince: Long,
    ) {
        private val sinceYear =
            Instant
                .fromEpochMilliseconds(releasedSince)
                .toLocalDateTime(TimeZone.UTC)
                .year
        private val albumDates = previous.albumDates.toMutableMap()
        private val loadedAlbums = previous.loadedAlbums.toMutableSet()
        private val releases = previous.releases.toMutableList()
        private var successes = 0
        private var failures = 0
        private var missingFeeds = 0

        suspend fun refresh(now: Long): ArtistLoad {
            val page = GlobalYouTubeRepository.instance.getArtist(artist.id)
            successes++
            val recentAlbums = albumDates.filterValues { it == UNDATED || it >= now - ALBUM_RECHECK_PERIOD }.keys.toSet()
            albumDates -= recentAlbums
            loadedAlbums -= recentAlbums
            val shelves = page.albumShelves().map { it.load() }
            var officialChannelId = previous.officialChannelId
            var checkedUploads = previous.checkedUploads
            attempt {
                val channelId = officialChannelId ?: findOfficialChannelId().also { officialChannelId = it }
                checkedUploads = loadVideos(channelId)
            }
            return result(
                previous.copy(
                    shelves = shelves,
                    officialChannelId = officialChannelId,
                    checkedUploads = checkedUploads,
                    fetchedAt = now,
                    complete = failures == 0 && missingFeeds == 0,
                ),
            )
        }

        // Previews can leave out releases from between the ones they show, so going back in time starts from the full lists.
        suspend fun loadOlder(): ArtistLoad = result(previous.copy(shelves = previous.shelves.map { it.completed().load() }))

        private fun result(artist: ArtistReleases): ArtistLoad {
            val succeeded = failures == 0 || successes > 0
            val albums = artist.shelves.flatMap { it.albums }
            return ArtistLoad(
                artist.copy(
                    releases = releases.toList(),
                    albumDates = albumDates.toMap(),
                    loadedAlbums = loadedAlbums.toSet(),
                    loadedSince = if (succeeded) minOf(previous.loadedSince, releasedSince) else previous.loadedSince,
                    isExhausted =
                        artist.shelves.all { it.isComplete } &&
                            albums.all { it.id in loadedAlbums || albumDates[it.id] == UNDATED },
                ),
                succeeded,
            )
        }

        private fun ArtistPageResult.albumShelves(): List<AlbumShelf> {
            val header = sections["header"].orEmpty().filterIsInstance<ArtistItem>()
            val title = header.firstOrNull()?.title ?: artist.name
            val seen = mutableSetOf<String>()
            return sections.mapNotNull { (section, items) ->
                val albums = items.albumReferences(title).filter { seen.add(it.id) }
                if (albums.isEmpty()) return@mapNotNull null
                val (browseId, params) = sectionBrowseIds[section] ?: (null to null)
                val known = previous.shelves.firstOrNull { it.browseId != null && it.browseId == browseId && it.params == params }
                AlbumShelf(
                    albums = (albums + known?.albums.orEmpty()).distinctBy { it.id },
                    browseId = browseId,
                    params = params,
                    isComplete = browseId == null || known?.isComplete == true,
                )
            }
        }

        private fun List<YTItem>.albumReferences(artistName: String): List<AlbumReference> =
            filterIsInstance<AlbumItem>()
                .filter { album -> album.artists.isEmpty() || album.artists.any { it.id == artist.id || it.name == artistName } }
                .map { AlbumReference(it.id, it.playlistId, it.year?.toIntOrNull()) }

        private suspend fun AlbumShelf.load(): AlbumShelf {
            val reachedEnd = loadAlbums(albums)
            return if (reachedEnd && !isComplete) completed().also { loadAlbums(it.albums) } else this
        }

        /** Replaces the page's preview with the full list, or keeps the preview when the request fails. */
        private suspend fun AlbumShelf.completed(): AlbumShelf {
            if (isComplete || browseId == null) return this
            val all =
                attempt {
                    // The repository reports a failed request as an empty list.
                    GlobalYouTubeRepository.instance
                        .getBrowseItems(browseId, params)
                        .also { check(it.isNotEmpty()) { "The full release list is unavailable" } }
                } ?: return this
            return copy(albums = (albums + all.albumReferences(artist.name)).distinctBy { it.id }, isComplete = true)
        }

        /**
         * Loads every album since [releasedSince] and returns whether none is older, so that a longer list could have more.
         * Shelves are not fully sorted, so the whole year is checked. Saved dates keep that from happening again.
         */
        private suspend fun loadAlbums(albums: List<AlbumReference>): Boolean {
            val (candidates, olderYears) = albums.partition { (it.year ?: Int.MAX_VALUE) >= sinceYear }
            val results = candidates.loadInParallel()
            return olderYears.isEmpty() && results.none { it == false }
        }

        /** Returns null in place of an album that failed to load. */
        private suspend fun List<AlbumReference>.loadInParallel(): List<Boolean?> =
            coroutineScope {
                map { album -> async { if (album.id in loadedAlbums) true else attempt { loadAlbum(album) } } }.awaitAll()
            }

        /** Returns false for an album that is older than [releasedSince], whose songs are not loaded yet. */
        private suspend fun loadAlbum(album: AlbumReference): Boolean {
            val youTube = GlobalYouTubeRepository.instance
            albumDates[album.id]?.let { if (it < releasedSince) return false }
            val playlistId = album.playlistId ?: youTube.getAlbum(album.id, loadAllPages = false)?.album?.playlistId
            val feed = playlistId?.let { feeds.playlist(it) }
            if (feed == null) missingFeeds++
            val dates = feed.orEmpty().associate { it.videoId to it.releasedAt }
            val releasedAt = dates.values.maxOrNull() ?: UNDATED
            albumDates[album.id] = releasedAt
            if (releasedAt < releasedSince) return false

            // The feed stops at 15 entries, so the other songs share the date that is typical for the album.
            val typicalDate = dates.values.sorted()[dates.size / 2]
            val songs = checkNotNull(youTube.getAlbum(album.id)) { "Album tracks are unavailable" }.songs
            releases.removeAll { it.releaseId == album.id }
            songs.forEachIndexed { index, song ->
                if (song.isUnavailable) return@forEachIndexed
                val songDate = dates[song.id] ?: typicalDate
                // Early singles stay with their album. Old songs on a new edition keep their own date.
                val date = if (releasedAt - songDate <= SAME_ALBUM_CYCLE_MILLIS) releasedAt else songDate
                releases += Release(song, date, album.id, index)
            }
            loadedAlbums += album.id
            return true
        }

        /** Adds new official music videos and returns the uploads that do not need another check. */
        private suspend fun loadVideos(channelId: String): Set<String> {
            val uploads = feeds.channel(channelId).associateBy { it.videoId }
            val unchecked = uploads.values.filter { !it.isShort && it.videoId !in previous.checkedUploads }.map { it.videoId }
            if (unchecked.isNotEmpty()) {
                val songs = GlobalYouTubeRepository.instance.getSongsMetadata(unchecked)
                check(songs.isNotEmpty()) { "Upload details are unavailable" }
                releases +=
                    songs
                        .filter { it.isOfficialMusicVideo && !it.isLive && !it.isUnavailable }
                        .map { Release(it, uploads.getValue(it.id).releasedAt, it.id) }
            }
            return uploads.keys.toSet()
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
                requests.withPermit { block() }.also { successes++ }
            } catch (error: Exception) {
                // YouTubeRepository also cancels requests when its session changes, which must not stop this load.
                if (error is CancellationException) currentCoroutineContext().ensureActive()
                Timber.tag(LOG_TAG).w("Release request failed type=%s", error::class.simpleName)
                failures++
                null
            }
    }
}

private fun JsonElement.child(name: String): JsonObject? = (this as? JsonObject)?.get(name) as? JsonObject
