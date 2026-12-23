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
    private val merger = ReleaseMerger()
    private var accountKey: String? = null
    private var refreshJob: Job? = null
    private var olderJob: Job? = null

    private val mergedReleases =
        combine(loadState, repository.artists) { load, artists -> load to artists.mapTo(mutableSetOf()) { it.id } }
            .conflate()
            .map { (load, artistIds) ->
                val subscribed = load.artists?.filterKeys { it in artistIds }
                Triple(load, artistIds, subscribed?.let { merger.merge(it, load.releasedSince) })
            }

    val state: StateFlow<SubscriptionsState> =
        combine(
            mergedReleases,
            database.collectionPlayCounts().map { it.keys }.distinctUntilChanged(),
            hideListened,
            BlockedContent.version,
        ) { (load, artistIds, songs), playedIds, hideListened, _ ->
            val blocked = BlockedContent.feedSnapshot()
            SubscriptionsState(
                items =
                    songs
                        ?.filterNot { blocked.isBlocked(it.song) }
                        ?.map { SubscriptionItem(it.song, it.recordingIds.any(playedIds::contains), it.recordingIds) },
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
        refresh(force = false)
    }

    fun refresh(force: Boolean = true) {
        val key = accountKey ?: return
        if (refreshJob?.isActive == true) return
        loadState.update { it.copy(isRefreshing = true, refreshFailed = false) }
        refreshJob =
            scope.launch(Dispatchers.Main.immediate) {
                var failed = false
                try {
                    // Both jobs replace artists, so they must not run at the same time.
                    olderJob?.join()
                    failed = !refreshArtists(key, force)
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
     * Returns the songs after the last one in [queuedIds], going further back in time when needed.
     * The list is empty when loading failed, and null at the end of the feed.
     */
    internal suspend fun songsAfter(
        queuedIds: Set<String>,
        skipListened: Boolean,
    ): List<SongItem>? {
        while (true) {
            refreshJob?.join()
            olderJob?.join()
            val releasedSince = loadState.value.releasedSince
            val current = state.first { it.items != null && it.releasedSince == releasedSince }
            val items = current.items.orEmpty()
            val lastQueued = items.indexOfLast { item -> item.recordingIds.any(queuedIds::contains) }
            val songs = items.drop(lastQueued + 1).filterNot { skipListened && it.isListened }.map { it.song }
            if (songs.isNotEmpty()) return songs
            if (!current.hasOlder) return null
            loadOlder()?.join()
            if (loadState.value.loadOlderFailed) return emptyList()
        }
    }

    private suspend fun refreshArtists(
        key: String,
        force: Boolean,
    ): Boolean {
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
        return attempted.isEmpty() || succeeded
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
                due.loadInParallel { artist ->
                    val loaded =
                        load { repository.loadOlder(artist, releases.getValue(artist.id), releasedSince) } ?: return@loadInParallel
                    releases[artist.id] = loaded.artist
                    if (loaded.succeeded) succeeded = true
                }
                if (!succeeded) return false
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
