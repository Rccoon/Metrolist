package com.metrolist.android.subscriptions

import android.widget.Toast
import androidx.compose.foundation.background
import androidx.compose.foundation.focusGroup
import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Box
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.PaddingValues
import androidx.compose.foundation.layout.Row
import androidx.compose.foundation.layout.Spacer
import androidx.compose.foundation.layout.fillMaxSize
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.layout.width
import androidx.compose.foundation.lazy.LazyColumn
import androidx.compose.foundation.lazy.LazyListState
import androidx.compose.foundation.lazy.items
import androidx.compose.foundation.lazy.rememberLazyListState
import androidx.compose.material3.Button
import androidx.compose.material3.ButtonDefaults
import androidx.compose.material3.ExperimentalMaterial3Api
import androidx.compose.material3.ExperimentalMaterial3ExpressiveApi
import androidx.compose.material3.Icon
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.Text
import androidx.compose.material3.TextButton
import androidx.compose.material3.pulltorefresh.PullToRefreshBox
import androidx.compose.material3.pulltorefresh.rememberPullToRefreshState
import androidx.compose.runtime.Composable
import androidx.compose.runtime.LaunchedEffect
import androidx.compose.runtime.derivedStateOf
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.remember
import androidx.compose.runtime.setValue
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.draw.clip
import androidx.compose.ui.platform.LocalContext
import androidx.compose.ui.semantics.semantics
import androidx.compose.ui.semantics.stateDescription
import androidx.compose.ui.text.style.TextAlign
import androidx.compose.ui.unit.dp
import androidx.lifecycle.compose.LifecycleStartEffect
import androidx.lifecycle.compose.collectAsStateWithLifecycle
import com.metrolist.android.LocalMiniPlayerBottomInset
import com.metrolist.android.playback.LocalPlayerConnection
import com.metrolist.android.ui.component.SwipeGestureHandler
import com.metrolist.android.ui.component.tabContentTopPadding
import com.metrolist.android.ui.menu.SongMenu
import com.metrolist.shared.db.MusicDatabase
import com.metrolist.shared.generated.resources.Res
import com.metrolist.shared.generated.resources.hide_listened
import com.metrolist.shared.generated.resources.no_subscribed_channels
import com.metrolist.shared.generated.resources.play
import com.metrolist.shared.generated.resources.retry
import com.metrolist.shared.generated.resources.subscriptions
import com.metrolist.shared.generated.resources.subscriptions_all_listened
import com.metrolist.shared.generated.resources.subscriptions_listened
import com.metrolist.shared.generated.resources.subscriptions_load_failed
import com.metrolist.shared.generated.resources.subscriptions_no_releases
import com.metrolist.shared.model.SongItem
import com.metrolist.shared.model.isAvailableOffline
import com.metrolist.shared.settings.Settings
import com.metrolist.shared.state.SongLikeState
import com.metrolist.shared.state.observeDownloadedSongIds
import com.metrolist.shared.ui.LocalIsTv
import com.metrolist.shared.ui.components.CollectionSongsLoadingPlaceholder
import com.metrolist.shared.ui.components.ContainedLoadingIndicator
import com.metrolist.shared.ui.components.ExpressiveFilterChip
import com.metrolist.shared.ui.components.PopupContent
import com.metrolist.shared.ui.components.RefreshIndicator
import com.metrolist.shared.ui.components.SongListItem
import com.metrolist.shared.ui.components.isLikedAsState
import com.metrolist.shared.ui.icons.MetrolistIcons
import com.metrolist.shared.ui.theme.gridCellShape
import com.metrolist.shared.ui.tv.tvFocusHighlight
import com.metrolist.shared.youtube.playback.PlaybackNetworkStateStore
import kotlinx.coroutines.channels.BufferOverflow
import kotlinx.coroutines.flow.MutableSharedFlow
import kotlinx.coroutines.flow.distinctUntilChanged
import kotlinx.coroutines.flow.map
import org.jetbrains.compose.resources.stringResource
import org.koin.compose.koinInject

private const val LOAD_OLDER_THRESHOLD = 20
private const val LISTENED_TINT = 0.24f

/** Sent when the selected Subscriptions tab is tapped again. */
object SubscriptionsScrollToTop {
    internal val events = MutableSharedFlow<Unit>(extraBufferCapacity = 1, onBufferOverflow = BufferOverflow.DROP_OLDEST)

    fun request() {
        events.tryEmit(Unit)
    }
}

@OptIn(ExperimentalMaterial3Api::class)
@Composable
fun SubscriptionsScreen(
    onNavigateToAlbum: (String) -> Unit,
    onNavigateToArtist: (String) -> Unit,
    feed: SubscriptionsFeed = koinInject(),
) {
    val state by feed.state.collectAsStateWithLifecycle()
    val accountKey = subscriptionsAccountKey()
    val network by PlaybackNetworkStateStore.state.collectAsStateWithLifecycle()
    LifecycleStartEffect(feed, accountKey, state.artistIds, network.connected) {
        feed.open(accountKey)
        onStopOrDispose { }
    }

    val context = LocalContext.current
    val loadFailedText = stringResource(Res.string.subscriptions_load_failed)
    LaunchedEffect(state.refreshFailed) {
        if (state.refreshFailed && !state.items.isNullOrEmpty()) {
            Toast.makeText(context, loadFailedText, Toast.LENGTH_SHORT).show()
            feed.clearRefreshFailure()
        }
    }

    val listState = rememberLazyListState()
    LaunchedEffect(listState) {
        SubscriptionsScrollToTop.events.collect { listState.scrollToItem(0) }
    }
    val isNearEnd by remember(listState) {
        derivedStateOf {
            val layout = listState.layoutInfo
            (layout.visibleItemsInfo.lastOrNull()?.index ?: 0) >= layout.totalItemsCount - LOAD_OLDER_THRESHOLD
        }
    }
    val canLoadOlder = state.items != null && state.hasOlder && !state.isRefreshing && !state.isLoadingOlder && !state.loadOlderFailed
    LaunchedEffect(isNearEnd, canLoadOlder, state.releasedSince) {
        if (isNearEnd && canLoadOlder) feed.loadOlder()
    }

    if (LocalIsTv.current) {
        SubscriptionsList(state, feed, listState, onNavigateToAlbum, onNavigateToArtist)
        return
    }
    val pullToRefreshState = rememberPullToRefreshState()
    val showRefreshIndicator = state.isRefreshing && !state.items.isNullOrEmpty()
    PullToRefreshBox(
        isRefreshing = showRefreshIndicator,
        onRefresh = feed::refresh,
        state = pullToRefreshState,
        indicator = {
            RefreshIndicator(
                state = pullToRefreshState,
                isRefreshing = showRefreshIndicator,
                modifier = Modifier.align(Alignment.TopCenter).padding(top = tabContentTopPadding()),
            )
        },
        modifier = Modifier.fillMaxSize(),
    ) {
        SubscriptionsList(state, feed, listState, onNavigateToAlbum, onNavigateToArtist)
    }
}

@Composable
private fun SubscriptionsList(
    state: SubscriptionsState,
    feed: SubscriptionsFeed,
    listState: LazyListState,
    onNavigateToAlbum: (String) -> Unit,
    onNavigateToArtist: (String) -> Unit,
) {
    val playerConnection = LocalPlayerConnection.current
    val currentSong by playerConnection?.currentSong?.collectAsStateWithLifecycle() ?: remember { mutableStateOf(null) }
    val isPlaying by playerConnection?.isPlaying?.collectAsStateWithLifecycle() ?: remember { mutableStateOf(false) }
    val database: MusicDatabase = koinInject()
    val subscriptionsQueue: SubscriptionsQueue = koinInject()
    val downloadedIds by remember(database) {
        database.observeDownloadedSongIds().map { it.toSet() }.distinctUntilChanged()
    }.collectAsStateWithLifecycle(emptySet())
    val cachedIds by remember(database) {
        database
            .dao()
            .cachedAudioIds()
            .map { it.toSet() }
            .distinctUntilChanged()
    }.collectAsStateWithLifecycle(emptySet())
    val network by PlaybackNetworkStateStore.state.collectAsStateWithLifecycle()
    val queueTitle = stringResource(Res.string.subscriptions)
    var menuSong by remember { mutableStateOf<SongItem?>(null) }

    fun isPlayable(song: SongItem) = network.connected || song.isAvailableOffline(cachedIds)

    fun playFrom(song: SongItem?) {
        val songs = state.visibleItems.map { it.song }.filter(::isPlayable)
        if (songs.isEmpty() || playerConnection == null) return
        val startIndex = if (song == null) 0 else songs.indexOfFirst { it.id == song.id }.coerceAtLeast(0)
        subscriptionsQueue.play(playerConnection, songs, startIndex, queueTitle)
    }

    LazyColumn(
        state = listState,
        modifier = Modifier.fillMaxSize().focusGroup(),
        verticalArrangement = Arrangement.spacedBy(2.dp),
        contentPadding =
            PaddingValues(
                start = 8.dp,
                top = tabContentTopPadding(),
                end = 8.dp,
                bottom = LocalMiniPlayerBottomInset.current + 16.dp,
            ),
    ) {
        when {
            state.items == null || (state.items.isEmpty() && (state.isRefreshing || state.isLoadingOlder)) -> {
                item(key = "loading") { CollectionSongsLoadingPlaceholder() }
            }

            state.artistIds.isEmpty() -> {
                item(key = "message") { SubscriptionsMessage(stringResource(Res.string.no_subscribed_channels)) }
            }

            state.items.isEmpty() && (state.refreshFailed || state.loadOlderFailed) -> {
                item(key = "message") {
                    SubscriptionsMessage(
                        stringResource(Res.string.subscriptions_load_failed),
                        onRetry = { if (state.refreshFailed) feed.refresh() else feed.loadOlder() },
                    )
                }
            }

            state.items.isEmpty() -> {
                item(key = "message") { SubscriptionsMessage(stringResource(Res.string.subscriptions_no_releases)) }
            }

            else -> {
                item(key = "actions") {
                    SubscriptionsActions(
                        canPlay = playerConnection != null && state.visibleItems.any { isPlayable(it.song) },
                        hideListened = state.hideListened,
                        onPlay = { playFrom(null) },
                        onHideListenedChange = feed::setHideListened,
                    )
                }
                if (state.visibleItems.isEmpty() && !state.hasOlder) {
                    item(key = "message") { SubscriptionsMessage(stringResource(Res.string.subscriptions_all_listened)) }
                }
                items(state.visibleItems, key = { it.song.id }, contentType = { "song" }) { item ->
                    val song = item.song
                    // Music videos can play as their audio version, which has another ID.
                    val isCurrent = currentSong?.id == song.id || currentSong?.originalQueueItemId == song.id
                    SwipeGestureHandler(
                        onSwipeLeft = { playerConnection?.addToQueue(song) },
                        onSwipeRight = { playerConnection?.addToQueue(song, playNext = true) },
                        enabled = playerConnection != null && Settings.shared.swipeToSong,
                    ) {
                        SongListItem(
                            song = song,
                            modifier = if (item.isListened && !isCurrent) Modifier.listenedHighlight() else Modifier,
                            onClick = { playFrom(song) },
                            onShowMenu = { menuSong = song },
                            isCurrent = isCurrent,
                            isPlaying = isPlaying && isCurrent,
                            isDownloaded = song.id in downloadedIds,
                            clickableMetadata = false,
                            showThumbnail = true,
                            enabled = !song.isUnavailable && isPlayable(song),
                        )
                    }
                }
                if (state.loadOlderFailed) {
                    item(key = "older") {
                        SubscriptionsMessage(stringResource(Res.string.subscriptions_load_failed), onRetry = { feed.loadOlder() })
                    }
                } else if (state.hasOlder) {
                    item(key = "older") {
                        Box(Modifier.fillMaxWidth().padding(24.dp), contentAlignment = Alignment.Center) { ContainedLoadingIndicator() }
                    }
                }
            }
        }
    }

    PopupContent(menuSong) { song ->
        SongMenu(
            song = song,
            isLiked = SongLikeState.isLikedAsState(song.id),
            onDismiss = { menuSong = null },
            onStartRadio = playerConnection?.let { connection -> { connection.startRadio(song) } },
            onPlayNext = { playerConnection?.addToQueue(song, playNext = true) },
            onAddToQueue = { playerConnection?.addToQueue(song) },
            onLike = { SongLikeState.toggleLike(song) },
            onGoToAlbum = song.album?.id?.let { albumId -> { onNavigateToAlbum(albumId) } },
            onGoToArtist = onNavigateToArtist,
        )
    }
}

/**
 * Tints the row with the theme's third accent, because the current song already uses the primary one.
 * Artwork themes can give containers the same brightness in both modes, which would hide the row's text.
 */
@Composable
private fun Modifier.listenedHighlight(): Modifier {
    val listened = stringResource(Res.string.subscriptions_listened)
    return semantics { stateDescription = listened }
        .clip(gridCellShape())
        .background(MaterialTheme.colorScheme.tertiary.copy(alpha = LISTENED_TINT))
}

@OptIn(ExperimentalMaterial3ExpressiveApi::class)
@Composable
private fun SubscriptionsActions(
    canPlay: Boolean,
    hideListened: Boolean,
    onPlay: () -> Unit,
    onHideListenedChange: (Boolean) -> Unit,
) {
    Row(
        modifier = Modifier.fillMaxWidth().padding(horizontal = 8.dp, vertical = 8.dp),
        horizontalArrangement = Arrangement.spacedBy(12.dp),
        verticalAlignment = Alignment.CenterVertically,
    ) {
        Button(
            onClick = onPlay,
            enabled = canPlay,
            modifier = Modifier.weight(1f).tvFocusHighlight(),
            shapes = ButtonDefaults.shapes(),
        ) {
            Icon(MetrolistIcons.Default.PlayArrow, contentDescription = null)
            Spacer(Modifier.width(8.dp))
            Text(stringResource(Res.string.play))
        }
        ExpressiveFilterChip(
            selected = hideListened,
            onClick = { onHideListenedChange(!hideListened) },
            label = { Text(stringResource(Res.string.hide_listened), style = MaterialTheme.typography.labelLarge, maxLines = 1) },
        )
    }
}

@OptIn(ExperimentalMaterial3ExpressiveApi::class)
@Composable
private fun SubscriptionsMessage(
    message: String,
    onRetry: (() -> Unit)? = null,
) {
    Column(
        modifier = Modifier.fillMaxWidth().padding(horizontal = 24.dp, vertical = 48.dp),
        horizontalAlignment = Alignment.CenterHorizontally,
    ) {
        Text(message, color = MaterialTheme.colorScheme.onSurfaceVariant, textAlign = TextAlign.Center)
        onRetry?.let {
            TextButton(onClick = it, shapes = ButtonDefaults.shapes()) { Text(stringResource(Res.string.retry)) }
        }
    }
}
