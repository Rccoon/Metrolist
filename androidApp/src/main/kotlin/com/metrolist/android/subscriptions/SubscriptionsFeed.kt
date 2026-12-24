package com.metrolist.android.subscriptions

import com.metrolist.shared.db.MusicDatabase
import com.metrolist.shared.db.collectionPlayCounts
import com.metrolist.shared.model.SongItem
import com.metrolist.shared.settings.BlockedContent
import com.metrolist.shared.youtube.playback.PlaybackNetworkStateStore
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.delay
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.SharingStarted
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.combine
import kotlinx.coroutines.flow.conflate
import kotlinx.coroutines.flow.distinctUntilChanged
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.flow.flowOn
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.flow.stateIn
import kotlinx.coroutines.flow.update
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Semaphore
import kotlinx.coroutines.sync.withPermit
import kotlinx.coroutines.withContext
import timber.log.Timber
import kotlin.time.Clock
import kotlin.time.Duration.Companion.days
import kotlin.time.Duration.Companion.hours
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.minutes
import kotlin.time.Instant

private const val PARALLEL_ARTISTS = 6
private const val MINIMUM_NEW_RELEASES = 25
private val INITIAL_PERIOD = 30.days
private val REFRESH_INTERVAL = 6.hours
private val INCOMPLETE_REFRESH_INTERVAL = 30.minutes

// Older than any recording on YouTube Music.
private val EARLIEST_RELEASE = Instant.parse("1850-01-01T00:00:00Z").toEpochMilliseconds()

data class SubscriptionItem(
    val song: SongItem,
    val isListened: Boolean,
    internal val recordingIds: Set<String>,
    internal val position: FeedPosition,
)

data class SubscriptionsState(
    // Null until the account's saved releases are read.
    val items: List<SubscriptionItem>? = null,
    val artistIds: Set<String> = emptySet(),
    val hideListened: Boolean = false,
    val isRefreshing: Boolean = false,
    val refreshFailed: Boolean = false,
    val isLoadingOlder: Boolean = false,
    val loadOlderFailed: Boolean = false,
    val hasOlder: Boolean = false,
    // Changes with every step back, including steps that add nothing visible.
    val releasedSince: Long = 0L,
) {
    val visibleItems: List<SubscriptionItem> =
        items.orEmpty().let { all -> if (hideListened) all.filterNot { it.isListened } else all }
}

private data class LoadState(
    val artists: Map<String, ArtistReleases>? = null,
    val releasedSince: Long = now() - INITIAL_PERIOD.inWholeMilliseconds,
    val isRefreshing: Boolean = false,
    val refreshFailed: Boolean = false,
    val isLoadingOlder: Boolean = false,
    val loadOlderFailed: Boolean = false,
)

/** Releases of subscribed artists, newest first. It outlives the screen so that playback can continue into older releases. */
class SubscriptionsFeed internal constructor(
    private val repository: SubscriptionsRepository,
    private val cache: SubscriptionsCache,
    private val scope: CoroutineScope,
    database: MusicDatabase,
) {
    private val loadState = MutableStateFlow(LoadState())
    private val hideListened = MutableStateFlow(cache.hideListened)
    private val audioVersions = MutableStateFlow(cache.audioVersions())
    private val skippedIds = MutableStateFlow(cache.skippedIds())
    private val merger = ReleaseMerger()
    private var accountKey: String? = null
    private var refreshJob: Job? = null
    private var refreshAgain = false
    private var olderJob: Job? = null

    private val mergedReleases =
        combine(loadState, repository.artists) { load, artists -> load to artists.mapTo(mutableSetOf()) { it.id } }
            .conflate()
            .map { (load, artistIds) ->
                val subscribed = load.artists?.filterKeys { it in artistIds }
                Triple(load, artistIds, subscribed?.let { merger.merge(it, load.releasedSince) })
            }

    // A skipped song is too short to enter the history, but the user has still dealt with it.
    private val listenedIds =
        combine(database.collectionPlayCounts().map { it.keys }.distinctUntilChanged(), skippedIds) { played, skipped -> played + skipped }

    val state: StateFlow<SubscriptionsState> =
        combine(
            mergedReleases,
            listenedIds,
            hideListened,
            audioVersions,
            BlockedContent.version,
        ) { (load, artistIds, songs), playedIds, hideListened, audioVersions, _ ->
            val blocked = BlockedContent.feedSnapshot()
            SubscriptionsState(
                items =
                    songs
                        ?.filterNot { blocked.isBlocked(it.song) }
                        ?.map {
                            SubscriptionItem(
                                it.song,
                                it.recordingIds.any { id ->
                                    id in playedIds || audioVersions[id] in playedIds
                                },
                                it.recordingIds,
                                it.position,
                            )
                        },
                artistIds = artistIds,
                hideListened = hideListened,
                isRefreshing = load.isRefreshing,
                refreshFailed = load.refreshFailed,
                isLoadingOlder = load.isLoadingOlder,
                loadOlderFailed = load.loadOlderFailed,
                hasOlder =
                    load.artists
                        .orEmpty()
                        .filterKeys { it in artistIds }
                        .hasOlderThan(load.releasedSince),
                releasedSince = load.releasedSince,
            )
        }.flowOn(Dispatchers.Default)
            .stateIn(scope, SharingStarted.WhileSubscribed(5_000L), SubscriptionsState(hideListened = cache.hideListened))

    fun setHideListened(hide: Boolean) {
        cache.hideListened = hide
        hideListened.value = hide
    }

    /** The player can replace a music video with its audio version, and then only that version appears in the history. */
    internal fun addAudioVersion(
        videoId: String,
        audioId: String,
    ) {
        if (audioVersions.value[videoId] == audioId) return
        cache.addAudioVersion(videoId, audioId)
        audioVersions.update { it + (videoId to audioId) }
    }

    internal fun markSkipped(ids: List<String>) {
        if (skippedIds.value.containsAll(ids)) return
        cache.addSkipped(ids)
        skippedIds.update { it + ids }
    }

    /** Called once the failure has been shown, so that it is not shown again when the screen reopens. */
    fun clearRefreshFailure() {
        loadState.update { it.copy(refreshFailed = false) }
    }

    /** Shows the account's saved releases and loads artists that are new or out of date. */
    fun open(accountKey: String) {
        if (this.accountKey != accountKey) {
            refreshJob?.cancel()
            olderJob?.cancel()
            refreshJob = null
            olderJob = null
            this.accountKey = accountKey
            loadState.value = LoadState()
        }
        loadState.update { it.copy(loadOlderFailed = false) }
        refresh(force = false)
    }

    fun refresh(force: Boolean = true) {
        val key = accountKey ?: return
        if (refreshJob?.isActive == true) {
            refreshAgain = true
            return
        }
        loadState.update { it.copy(isRefreshing = true, refreshFailed = false) }
        refreshJob =
            scope.launch(Dispatchers.Main.immediate) {
                var failed = false
                try {
                    // Both jobs replace artists, so they must not run at the same time.
                    olderJob?.join()
                    failed = refreshArtists(key, force) == false
                    // An artist can be subscribed to after the list was read.
                    while (refreshAgain) {
                        refreshAgain = false
                        refreshArtists(key, force = false)?.let { failed = !it }
                        if (failed) break
                    }
                } finally {
                    // Saved releases stay useful, so only a requested refresh reports a failure over them.
                    if (accountKey == key) {
                        loadState.update {
                            it.copy(isRefreshing = false, refreshFailed = failed && (force || it.artists.isNullOrEmpty()))
                        }
                    }
                }
            }
    }

    /** Goes further back in time until more releases are found. */
    fun loadOlder(): Job? {
        val key = accountKey ?: return null
        olderJob?.takeIf { it.isActive }?.let { return it }
        if (refreshJob?.isActive == true) return null
        loadState.update { it.copy(isLoadingOlder = true, loadOlderFailed = false) }
        return scope
            .launch(Dispatchers.Main.immediate) {
                var failed = true
                try {
                    failed = !loadOlderArtists(key)
                } finally {
                    if (accountKey == key) loadState.update { it.copy(isLoadingOlder = false, loadOlderFailed = failed) }
                }
            }.also { olderJob = it }
    }

    /**
     * Returns the songs after [position] that are not in [queuedIds], going further back in time when needed.
     * The list is empty when loading failed, and null at the end of the feed or when the account changed.
     */
    internal suspend fun songsAfter(
        accountKey: String,
        position: FeedPosition,
        queuedIds: Set<String>,
        skipListened: Boolean,
    ): List<SubscriptionItem>? {
        while (true) {
            refreshJob?.join()
            olderJob?.join()
            val current = state.first { it.items != null && it.releasedSince == loadState.value.releasedSince }
            if (this.accountKey != accountKey) return null
            val songs =
                current.items.orEmpty().filter { item ->
                    item.position > position && !(skipListened && item.isListened) && item.recordingIds.none(queuedIds::contains)
                }
            if (songs.isNotEmpty()) return songs
            // Without any artists, nothing could be loaded yet.
            if (loadState.value.artists.isNullOrEmpty()) return emptyList()
            if (!current.hasOlder) return null
            loadOlder()?.join()
            if (loadState.value.loadOlderFailed) return emptyList()
        }
    }

    /** Returns whether anything loaded, or null when every artist is up to date. */
    private suspend fun refreshArtists(
        key: String,
        force: Boolean,
    ): Boolean? {
        val releases = (loadState.value.artists ?: cache.read(key)).toMutableMap()
        loadState.update { it.copy(artists = releases.toMap()) }
        if (!PlaybackNetworkStateStore.current.connected) {
            // The pull indicator needs to see the refreshing state before it can close.
            if (force) delay(300.milliseconds)
            return false
        }
        val releasedSince = loadState.value.releasedSince
        val attempted = mutableSetOf<String>()
        var succeeded = false
        try {
            // Library sync can add subscriptions while earlier artists load.
            while (true) {
                val artists = repository.artists.first()
                val due = artists.filter { it.id !in attempted && (force || releases[it.id].needsRefresh(releasedSince)) }
                if (due.isEmpty()) {
                    if (artists.isNotEmpty()) releases.keys.retainAll(artists.mapTo(mutableSetOf()) { it.id })
                    break
                }
                attempted += due.map { it.id }
                due.loadInParallel { artist ->
                    val loaded = load { repository.refresh(artist, releases[artist.id], releasedSince, now()) } ?: return@loadInParallel
                    succeeded = true
                    releases[artist.id] = loaded.artist
                    loadState.update { it.copy(artists = releases.toMap()) }
                }
            }
        } finally {
            if (succeeded) withContext(NonCancellable) { cache.write(key, releases) }
        }
        return if (attempted.isEmpty()) null else succeeded
    }

    private suspend fun loadOlderArtists(key: String): Boolean {
        val releases =
            loadState.value.artists
                .orEmpty()
                .toMutableMap()
        val artists = repository.artists.first().filter { it.id in releases }
        var releasedSince = loadState.value.releasedSince
        val previouslyReleasedSince = releasedSince
        var step = INITIAL_PERIOD.inWholeMilliseconds
        do {
            releasedSince = maxOf(EARLIEST_RELEASE, releasedSince - step)
            step *= 2
            val due = artists.filter { releases.getValue(it.id).run { !isExhausted && loadedSince > releasedSince } }
            if (due.isNotEmpty()) {
                if (!PlaybackNetworkStateStore.current.connected) return false
                var succeeded = false
                var wasInterrupted = false
                due.loadInParallel { artist ->
                    val loaded =
                        load { repository.loadOlder(artist, releases.getValue(artist.id), releasedSince) } ?: return@loadInParallel
                    releases[artist.id] = loaded.artist
                    if (loaded.succeeded) succeeded = true
                    if (loaded.wasInterrupted) wasInterrupted = true
                }
                if (!succeeded || wasInterrupted) {
                    // Showing this step now would put the missing releases behind the listener. The next try loads only those.
                    loadState.update { it.copy(artists = releases.toMap()) }
                    return false
                }
            }
            // Publishing once per step keeps the list in order while artists finish at different times.
            loadState.update { it.copy(artists = releases.toMap(), releasedSince = releasedSince) }
            val found =
                releases.values.sumOf { artist ->
                    artist.releases.count { it.releasedAt in releasedSince..<previouslyReleasedSince }
                }
        } while (found < MINIMUM_NEW_RELEASES && releases.hasOlderThan(releasedSince))
        withContext(NonCancellable) { cache.write(key, releases) }
        return true
    }

    private suspend fun List<SubscribedArtist>.loadInParallel(load: suspend (SubscribedArtist) -> Unit) {
        val semaphore = Semaphore(PARALLEL_ARTISTS)
        coroutineScope { map { artist -> async { semaphore.withPermit { load(artist) } } }.awaitAll() }
    }

    private suspend fun load(block: suspend () -> ArtistLoad): ArtistLoad? =
        try {
            block()
        } catch (error: Exception) {
            // YouTubeRepository also cancels requests when its session changes, which must not stop the other artists.
            if (error is CancellationException) currentCoroutineContext().ensureActive()
            Timber.tag("Subscriptions").w("Artist releases failed type=%s", error::class.simpleName)
            null
        }

    private fun ArtistReleases?.needsRefresh(releasedSince: Long): Boolean {
        if (this == null || (!isExhausted && loadedSince > releasedSince)) return true
        val interval = if (complete) REFRESH_INTERVAL else INCOMPLETE_REFRESH_INTERVAL
        return now() - fetchedAt >= interval.inWholeMilliseconds
    }
}

private fun Map<String, ArtistReleases>.hasOlderThan(releasedSince: Long): Boolean =
    releasedSince > EARLIEST_RELEASE &&
        values.any { artist -> !artist.isExhausted || artist.releases.any { it.releasedAt < releasedSince } }

private fun now(): Long = Clock.System.now().toEpochMilliseconds()
