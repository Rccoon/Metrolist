package com.metrolist.android.subscriptions

import androidx.compose.runtime.Composable
import androidx.compose.runtime.LaunchedEffect
import com.metrolist.android.listentogether.AndroidListenTogetherManager
import com.metrolist.android.playback.PlayerConnection
import com.metrolist.shared.model.SongItem
import com.metrolist.shared.playback.MusicQueueEntry
import com.metrolist.shared.playback.isRecommendationGeneratedQueueSource
import com.metrolist.shared.settings.Settings
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.flow.combine
import kotlinx.coroutines.flow.distinctUntilChanged
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.launch
import kotlinx.coroutines.withTimeoutOrNull
import kotlinx.serialization.Serializable
import org.koin.compose.koinInject
import kotlin.time.Duration.Companion.seconds

private const val UPCOMING_SONGS = 10

@Serializable
internal data class SubscriptionsQueueMarker(
    val title: String,
    val accountKey: String,
    val hideListened: Boolean,
    // The last song that came from the feed. Songs that the user queues must not change where the feed continues.
    val position: FeedPosition,
)

internal fun subscriptionsAccountKey(): String = with(Settings.shared) { "${dataSyncId.ifBlank { accountEmail }}|$innerTubeAuthUser" }

/** Plays the feed and adds older releases before the queue runs out, even while the Subscriptions screen is closed. */
class SubscriptionsQueue internal constructor(
    private val feed: SubscriptionsFeed,
    private val cache: SubscriptionsCache,
    private val scope: CoroutineScope,
) {
    private var followJob: Job? = null

    fun play(
        connection: PlayerConnection,
        items: List<SubscriptionItem>,
        startIndex: Int,
        title: String,
    ) {
        val songs = items.map { it.song }
        val start = songs.getOrNull(startIndex) ?: return
        val marker =
            SubscriptionsQueueMarker(title, subscriptionsAccountKey(), feed.state.value.hideListened, items.last().position)
        connection.playQueue(songs, startIndex, queueTitle = title, finite = true, shuffleModeEnabled = false)
        cache.queue = marker
        follow(connection, marker, songs.mapTo(mutableSetOf()) { it.id }) {
            combine(connection.currentSong, connection.queueTitle) { song, queueTitle ->
                queueTitle == title && song != null && start.id in song.ids()
            }.first { it }
        }
    }

    /** Continues a feed queue that the player restored after Android closed the app. */
    fun resume(connection: PlayerConnection) {
        val marker = cache.queue ?: return
        if (followJob?.isActive == true) return
        follow(connection, marker, mutableSetOf()) {
            connection.queueTitle.first { it == marker.title }
        }
    }

    private fun follow(
        connection: PlayerConnection,
        marker: SubscriptionsQueueMarker,
        queuedIds: MutableSet<String>,
        awaitQueue: suspend () -> Unit,
    ) {
        followJob?.cancel()
        followJob =
            scope.launch(Dispatchers.Main.immediate) {
                connection.queueState.first { it.entries.isNotEmpty() }
                if (withTimeoutOrNull(30.seconds) { awaitQueue() } != null) {
                    val audioVersions =
                        launch {
                            var previous: SongItem? = null
                            connection.currentSong.collect { song ->
                                val videoId = song?.originalQueueItemId
                                if (videoId != null && videoId != song.id) feed.addAudioVersion(videoId, song.id)
                                // The audio version of a video keeps the same queue item, so it is not a skip.
                                val outgoing = previous
                                if (outgoing != null && song != null && outgoing.ids().none(song.ids()::contains) &&
                                    outgoing.isFromFeed() && connection.queueTitle.value == marker.title
                                ) {
                                    feed.markSkipped(outgoing.ids())
                                }
                                previous = song
                            }
                        }
                    extend(connection, marker, queuedIds)
                    connection.queueTitle.first { it != marker.title }
                    audioVersions.cancel()
                }
                cache.queue = null
            }
    }

    /** Returns at the end of the feed, or when another queue replaces this one. */
    private suspend fun extend(
        connection: PlayerConnection,
        marker: SubscriptionsQueueMarker,
        queuedIds: MutableSet<String>,
    ) {
        var position = marker.position
        val upcoming =
            combine(connection.queueState, connection.queueTitle) { queue, queueTitle ->
                if (queueTitle != marker.title) {
                    null
                } else {
                    queue.entries.drop(queue.currentIndex + 1).count { it.isFromFeed() }
                }
            }.distinctUntilChanged()
        while (true) {
            val remaining = upcoming.first { it == null || it < UPCOMING_SONGS } ?: return
            // The host decides what plays, so a guest cannot add songs.
            if (AndroidListenTogetherManager.isGuestPlaybackLocked || subscriptionsAccountKey() != marker.accountKey) return
            feed.open(marker.accountKey)
            connection.queueState.value.entries
                .filter { it.isFromFeed() }
                .forEach { queuedIds += it.song.ids() }
            val older = feed.songsAfter(marker.accountKey, position, queuedIds, marker.hideListened) ?: return
            // The user can start another queue while older releases load.
            if (upcoming.first() == null) return
            if (older.isNotEmpty()) connection.addToQueue(older.map { it.song })
            val hasGrown = older.isNotEmpty() && withTimeoutOrNull(10.seconds) { upcoming.first { it == null || it > remaining } } != null
            if (hasGrown) {
                position = older.last().position
                cache.queue = marker.copy(position = position)
            } else {
                // Loading failed or the player refused the songs, so try again after the next song.
                upcoming.first { it != remaining }
            }
        }
    }

    private fun MusicQueueEntry.isFromFeed() = song.isFromFeed()

    private fun SongItem.isFromFeed() = !queueSourceTitle.isRecommendationGeneratedQueueSource()

    private fun SongItem.ids(): List<String> = listOfNotNull(id, originalQueueItemId)
}

@Composable
fun ResumeSubscriptionsQueue(connection: PlayerConnection) {
    val queue: SubscriptionsQueue = koinInject()
    LaunchedEffect(queue, connection) { queue.resume(connection) }
}
