package com.metrolist.android.subscriptions

import androidx.lifecycle.ViewModel
import androidx.lifecycle.viewModelScope
import com.metrolist.shared.db.MusicDatabase
import com.metrolist.shared.db.collectionPlayCounts
import com.metrolist.shared.model.SongItem
import com.metrolist.shared.settings.BlockedContent
import com.metrolist.shared.youtube.playback.PlaybackNetworkStateStore
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.Job
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.delay
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.SharingStarted
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.combine
import kotlinx.coroutines.flow.conflate
import kotlinx.coroutines.flow.distinctUntilChanged
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.flow.flatMapLatest
import kotlinx.coroutines.flow.flowOf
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
import kotlin.time.Duration.Companion.hours
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.minutes

private const val PARALLEL_ARTISTS = 5
private val REFRESH_INTERVAL = 6.hours
private val INCOMPLETE_REFRESH_INTERVAL = 30.minutes

data class SubscriptionsUiState(
    val songs: List<SongItem> = emptyList(),
    val artistIds: Set<String> = emptySet(),
    val hasReleases: Boolean = false,
    val hideListened: Boolean = false,
    val isLoading: Boolean = true,
    val isRefreshing: Boolean = false,
    val refreshFailed: Boolean = false,
)

private data class LoadState(
    // Null until the account's cached releases are read.
    val artists: Map<String, ArtistReleases>? = null,
    val isRefreshing: Boolean = false,
    val refreshFailed: Boolean = false,
)

private data class SubscriptionFeed(
    val load: LoadState,
    val artistIds: Set<String>,
    val songs: List<SubscriptionSong>,
)

@OptIn(ExperimentalCoroutinesApi::class)
class SubscriptionsViewModel internal constructor(
    private val repository: SubscriptionsRepository,
    private val cache: SubscriptionsCache,
    database: MusicDatabase,
) : ViewModel() {
    private val loadState = MutableStateFlow(LoadState())
    private val hideListened = MutableStateFlow(cache.hideListened)
    private var accountKey: String? = null
    private var refreshJob: Job? = null

    private val feed =
        combine(loadState, repository.artists) { load, artists -> load to artists }
            .conflate()
            .map { (load, artists) ->
                val artistIds = artists.mapTo(mutableSetOf()) { it.id }
                val releases =
                    load.artists
                        .orEmpty()
                        .filterKeys { it in artistIds }
                        .values
                SubscriptionFeed(load, artistIds, mergeReleases(releases, releasedSince = now() - RELEASE_WINDOW.inWholeMilliseconds))
            }.flowOn(Dispatchers.Default)

    // Songs and their play counts travel together, so a new song never flashes before it can be hidden.
    private val feedWithPlays =
        feed.flatMapLatest { feed ->
            val recordingIds = feed.songs.flatMap { it.recordingIds }
            val playedIds =
                if (recordingIds.isEmpty()) {
                    flowOf(emptySet())
                } else {
                    database.collectionPlayCounts(recordingIds).map { it.keys }.distinctUntilChanged()
                }
            playedIds.map { feed to it }
        }

    val uiState: StateFlow<SubscriptionsUiState> =
        combine(feedWithPlays, hideListened, BlockedContent.version) { (feed, playedIds), hideListened, _ ->
            val blocked = BlockedContent.feedSnapshot()
            val songs = feed.songs.filterNot { blocked.isBlocked(it.release.song) }
            SubscriptionsUiState(
                songs =
                    songs
                        .filterNot { song -> hideListened && song.recordingIds.any { it in playedIds } }
                        .map { it.release.song },
                artistIds = feed.artistIds,
                hasReleases = songs.isNotEmpty(),
                hideListened = hideListened,
                isLoading = feed.load.artists == null || (feed.load.isRefreshing && songs.isEmpty()),
                isRefreshing = feed.load.isRefreshing,
                refreshFailed = feed.load.refreshFailed,
            )
        }.flowOn(Dispatchers.Default)
            .stateIn(viewModelScope, SharingStarted.WhileSubscribed(5_000L), SubscriptionsUiState(hideListened = cache.hideListened))

    fun setHideListened(hide: Boolean) {
        cache.hideListened = hide
        hideListened.value = hide
    }

    /** Shows the account's saved releases and loads artists that are new or out of date. */
    fun open(accountKey: String) {
        if (this.accountKey != accountKey) {
            refreshJob?.cancel()
            refreshJob = null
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
            viewModelScope.launch {
                var failed = false
                try {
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
        val attempted = mutableSetOf<String>()
        var succeeded = 0
        try {
            // Library sync can add subscriptions while earlier artists load.
            while (true) {
                val artists = repository.artists.first()
                val due = artists.filter { it.id !in attempted && (force || releases[it.id].isOutdated()) }
                if (due.isEmpty()) {
                    if (artists.isNotEmpty()) releases.keys.retainAll(artists.mapTo(mutableSetOf()) { it.id })
                    break
                }
                attempted += due.map { it.id }
                val semaphore = Semaphore(PARALLEL_ARTISTS)
                coroutineScope {
                    due
                        .map { artist ->
                            async {
                                semaphore.withPermit {
                                    val loaded = loadArtist(artist, releases[artist.id]) ?: return@withPermit
                                    succeeded++
                                    releases[artist.id] = loaded
                                    loadState.update { it.copy(artists = releases.toMap()) }
                                }
                            }
                        }.awaitAll()
                }
            }
        } finally {
            if (succeeded > 0) withContext(NonCancellable) { cache.write(key, releases) }
        }
        return attempted.isEmpty() || succeeded > 0
    }

    private suspend fun loadArtist(
        artist: SubscribedArtist,
        previous: ArtistReleases?,
    ): ArtistReleases? =
        try {
            repository.loadReleases(artist, previous, now())
        } catch (error: Exception) {
            // YouTubeRepository also cancels requests when its session changes, which must not stop the other artists.
            if (error is CancellationException) currentCoroutineContext().ensureActive()
            Timber.tag("Subscriptions").w("Artist releases failed type=%s", error::class.simpleName)
            null
        }

    private fun ArtistReleases?.isOutdated(): Boolean {
        if (this == null) return true
        val interval = if (complete) REFRESH_INTERVAL else INCOMPLETE_REFRESH_INTERVAL
        return now() - fetchedAt >= interval.inWholeMilliseconds
    }

    private fun now(): Long = Clock.System.now().toEpochMilliseconds()
}
