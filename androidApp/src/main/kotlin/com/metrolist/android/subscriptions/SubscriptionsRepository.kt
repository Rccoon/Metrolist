package com.metrolist.android.subscriptions

import com.metrolist.innertubex.InnerTube
import com.metrolist.innertubex.models.YouTubeClient
import com.metrolist.shared.api.playlistSongs
import com.metrolist.shared.db.MusicDatabase
import com.metrolist.shared.model.AlbumItem
import com.metrolist.shared.model.AlbumTiny
import com.metrolist.shared.model.ArtistItem
import com.metrolist.shared.model.ArtistPageResult
import com.metrolist.shared.model.SongItem
import com.metrolist.shared.model.YTItem
import com.metrolist.shared.model.isLive
import com.metrolist.shared.model.isOfficialMusicVideo
import com.metrolist.shared.state.GlobalYouTubeRepository
import com.metrolist.shared.youtube.playback.PlaybackNetworkStateStore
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
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.contentOrNull
import kotlinx.serialization.json.jsonObject
import timber.log.Timber
import java.io.IOException
import java.util.concurrent.ConcurrentHashMap
import kotlin.time.Duration.Companion.days
import kotlin.time.Duration.Companion.seconds
import kotlin.time.Instant
import kotlin.time.TimeSource

private const val LOG_TAG = "Subscriptions"
private const val PARALLEL_REQUESTS = 10

// An album can be listed with its early singles before all of its songs are out.
private val ALBUM_RECHECK_PERIOD = 90.days.inWholeMilliseconds

private val REJECTION_PERIOD = 30.seconds

// Sorts albums without a usable date behind everything else. They stay hidden until a refresh checks them again.
private const val UNDATED = Long.MIN_VALUE

/**
 * [succeeded] is false when every request failed, so nothing is known about the requested period.
 * [wasInterrupted] is true when the connection was lost, so releases can be missing.
 */
internal data class ArtistLoad(
    val artist: ArtistReleases,
    val succeeded: Boolean,
    val wasInterrupted: Boolean,
)

internal class SubscriptionsRepository(
    database: MusicDatabase,
    private val innerTube: InnerTube,
    private val feeds: ReleaseFeedClient,
) {
    private val requests = Semaphore(PARALLEL_REQUESTS)
    private val rejections = ConcurrentHashMap<String, TimeSource.Monotonic.ValueTimeMark>()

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
        private var wasInterrupted = false
        private var rawPage: JsonObject? = null

        suspend fun refresh(now: Long): ArtistLoad {
            val page = loadPage()
            successes++
            val recentAlbums = albumDates.filterValues { it == UNDATED || it >= now - ALBUM_RECHECK_PERIOD }.keys.toSet()
            albumDates -= recentAlbums
            loadedAlbums -= recentAlbums
            val shelves = page.albumShelves().map { it.withPlaylistIds { rawPage() }.load() }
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
                    // A lost connection is not an answer, so the artist loads again as soon as the screen or the connection returns.
                    fetchedAt = if (wasInterrupted) 0L else now,
                    complete = failures == 0 && missingFeeds == 0 && page.sectionBrowseIds.isNotEmpty(),
                ),
            )
        }

        // Offline and after a failed request, the repository returns a page of locally stored songs instead of an error.
        private suspend fun loadPage(): ArtistPageResult {
            val page = GlobalYouTubeRepository.instance.getArtist(artist.id)
            check(PlaybackNetworkStateStore.current.connected) { "The connection was lost" }
            check("header" in page.sections) { "The artist page is empty" }
            check(page.sectionBrowseIds.isNotEmpty() || previous.shelves.none { it.browseId != null }) { "The artist page is a local copy" }
            return page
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
                    loadedSince = if (succeeded && !wasInterrupted) minOf(previous.loadedSince, releasedSince) else previous.loadedSince,
                    isExhausted =
                        artist.shelves.all { it.isComplete } &&
                            albums.all { it.id in loadedAlbums || albumDates[it.id] == UNDATED },
                ),
                succeeded,
                wasInterrupted,
            )
        }

        private fun ArtistPageResult.albumShelves(): List<AlbumShelf> {
            val header = sections["header"].orEmpty().filterIsInstance<ArtistItem>()
            val title = header.firstOrNull()?.title ?: artist.name
            val seen = mutableSetOf<String>()
            val playlistIds = previous.shelves.flatMap { it.albums }.associate { it.id to it.playlistId }
            return sections.mapNotNull { (section, items) ->
                val albums = items.albumReferences(title).filter { seen.add(it.id) }
                if (albums.isEmpty()) return@mapNotNull null
                val (browseId, params) = sectionBrowseIds[section] ?: (null to null)
                val known = previous.shelves.firstOrNull { it.browseId != null && it.browseId == browseId && it.params == params }
                AlbumShelf(
                    albums =
                        (albums + known?.albums.orEmpty())
                            .distinctBy { it.id }
                            .map { it.copy(playlistId = it.playlistId ?: playlistIds[it.id]) },
                    browseId = browseId,
                    params = params,
                    isComplete = browseId == null || known?.isComplete == true,
                )
            }
        }

        private fun List<YTItem>.albumReferences(artistName: String): List<AlbumReference> =
            filterIsInstance<AlbumItem>()
                .filter { album -> album.artists.isEmpty() || album.artists.any { it.id == artist.id || it.name == artistName } }
                .map { AlbumReference(it.id, it.title, it.playlistId, it.year?.toIntOrNull()) }

        private suspend fun AlbumShelf.load(): AlbumShelf {
            val reachedEnd = loadAlbums(albums)
            return if (reachedEnd && !isComplete) completed().also { loadAlbums(it.albums) } else this
        }

        /** Replaces the page's preview with the full list, or keeps the preview when the request fails. */
        private suspend fun AlbumShelf.completed(): AlbumShelf {
            if (isComplete || browseId == null) return this
            val all =
                attempt {
                    giveUpWhenRejected(
                        browseId + params,
                        {
                            // The repository reports a failed request as an empty list.
                            GlobalYouTubeRepository.instance
                                .getBrowseItems(browseId, params)
                                .also { check(it.isNotEmpty()) { "The full release list is unavailable" } }
                        },
                    ) { emptyList() }
                } ?: return this
            return copy(albums = (albums + all.albumReferences(artist.name)).distinctBy { it.id }, isComplete = true)
                .withPlaylistIds { browseRaw(browseId, params) }
        }

        // The repository leaves out the playlist of an album in a list. One response has them all, so this saves a request per album.
        private suspend fun AlbumShelf.withPlaylistIds(loadPage: suspend () -> JsonObject): AlbumShelf {
            if (albums.none { it.playlistId == null && it.id !in albumDates && (it.year ?: Int.MAX_VALUE) >= sinceYear }) return this
            val playlistIds = attempt { loadPage() }?.albumPlaylistIds() ?: return this
            return copy(albums = albums.map { it.copy(playlistId = it.playlistId ?: playlistIds[it.id]) })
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
                map { album -> async { if (album.id in loadedAlbums) true else attempt { loadAlbumOrGiveUp(album) } } }.awaitAll()
            }

        private suspend fun loadAlbumOrGiveUp(album: AlbumReference): Boolean =
            giveUpWhenRejected(album.id, { loadAlbum(album) }) {
                albumDates[album.id] = UNDATED
                false
            }

        // Something that YouTube keeps rejecting must not block everything that is older. A short server problem passes in time.
        private suspend fun <T> giveUpWhenRejected(
            id: String,
            load: suspend () -> T,
            giveUp: () -> T,
        ): T =
            try {
                load().also { rejections -= id }
            } catch (error: Exception) {
                if (error is CancellationException || error.isConnectionFailure()) throw error
                val firstRejection = rejections.putIfAbsent(id, TimeSource.Monotonic.markNow())
                if (firstRejection == null || firstRejection.elapsedNow() < REJECTION_PERIOD) throw error
                giveUp()
            }

        /** Returns false for an album that is older than [releasedSince], whose songs are not loaded yet. */
        private suspend fun loadAlbum(album: AlbumReference): Boolean {
            albumDates[album.id]?.let { if (it < releasedSince) return false }
            val playlistId = album.playlistId ?: browseRaw(album.id).playlistId()
            val feed = playlistId?.let { feeds.playlist(it) }
            if (playlistId == null || feed == null) {
                missingFeeds++
                albumDates[album.id] = UNDATED
                return false
            }
            val dates = feed.associate { it.videoId to it.releasedAt }
            val releasedAt = dates.values.maxOrNull() ?: UNDATED
            albumDates[album.id] = releasedAt
            if (releasedAt < releasedSince) return false

            // The feed stops at 15 entries, so the other songs share the date that is typical for the album.
            val typicalDate = dates.values.sorted()[dates.size / 2]
            val songs = loadSongs(album, playlistId)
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

        // The album request would also store every song in the user's library database, so it is only the fallback for
        // albums whose playlist comes back empty.
        private suspend fun loadSongs(
            album: AlbumReference,
            playlistId: String,
        ): List<SongItem> {
            val youTube = GlobalYouTubeRepository.instance
            val songs =
                youTube
                    .getPlaylistResult(playlistId, applyContentFilters = false, allowOfflineFallback = false)
                    .getOrThrow()
                    .playlistSongs()
                    .ifEmpty { youTube.getAlbum(album.id, applyContentFilters = false)?.songs.orEmpty() }
            check(songs.isNotEmpty()) { "Album tracks are unavailable" }
            return songs.map { if (it.album == null) it.copy(album = AlbumTiny(album.id, album.title)) else it }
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
            val header = rawPage()["header"] as? JsonObject
            return header
                ?.values
                ?.firstNotNullOfOrNull { renderer ->
                    renderer
                        .child("subscriptionButton")
                        ?.child("subscribeButtonRenderer")
                        ?.text("channelId")
                } ?: artist.id
        }

        private suspend fun rawPage(): JsonObject = rawPage ?: browseRaw(artist.id).also { rawPage = it }

        private suspend fun browseRaw(
            browseId: String,
            params: String? = null,
        ): JsonObject {
            val response = innerTube.browse(YouTubeClient.WEB_REMIX, browseId = browseId, params = params, setLogin = true)
            check(response.status.isSuccess()) { "Browse request failed: ${response.status.value}" }
            return Json.parseToJsonElement(response.bodyAsText()).jsonObject
        }

        private suspend fun <T> attempt(block: suspend () -> T): T? =
            try {
                requests.withPermit { block() }.also { successes++ }
            } catch (error: Exception) {
                // YouTubeRepository also cancels requests when its session changes, which must not stop this load.
                if (error is CancellationException) currentCoroutineContext().ensureActive()
                Timber.tag(LOG_TAG).w("Release request failed type=%s", error::class.simpleName)
                failures++
                if (error.isConnectionFailure()) wasInterrupted = true
                null
            }
    }
}

private fun Exception.isConnectionFailure() = this is IOException || !PlaybackNetworkStateStore.current.connected

private fun JsonObject.albumPlaylistIds(): Map<String, String> =
    findAll("musicTwoRowItemRenderer")
        .filterIsInstance<JsonObject>()
        .mapNotNull { card ->
            val albumId = card.child("navigationEndpoint")?.child("browseEndpoint")?.text("browseId")
            val playlistId = card.findAll("playlistId").firstNotNullOfOrNull { it.albumPlaylistId() }
            if (albumId != null && playlistId != null) albumId to playlistId else null
        }.toMap()

private fun JsonObject.playlistId(): String? =
    child("microformat")
        ?.child("microformatDataRenderer")
        ?.text("urlCanonical")
        ?.substringAfter("list=", "")
        ?.substringBefore('&')
        ?.takeIf { it.isNotEmpty() }

private fun JsonElement.albumPlaylistId(): String? = (this as? JsonPrimitive)?.contentOrNull?.takeIf { it.startsWith("OLAK5uy_") }

private fun JsonElement.findAll(name: String): Sequence<JsonElement> =
    sequence {
        when (val element = this@findAll) {
            is JsonObject -> {
                element.forEach { (key, value) ->
                    if (key == name) yield(value) else yieldAll(value.findAll(name))
                }
            }

            is JsonArray -> {
                element.forEach { yieldAll(it.findAll(name)) }
            }

            else -> {}
        }
    }

private fun JsonObject.text(name: String): String? = (this[name] as? JsonPrimitive)?.contentOrNull

private fun JsonElement.child(name: String): JsonObject? = (this as? JsonObject)?.get(name) as? JsonObject
