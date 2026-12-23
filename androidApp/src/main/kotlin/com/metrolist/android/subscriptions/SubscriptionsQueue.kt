package com.metrolist.android.subscriptions

import com.metrolist.android.playback.PlayerConnection
import com.metrolist.shared.model.SongItem
import com.metrolist.shared.playback.isRecommendationGeneratedQueueSource
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.flow.combine
import kotlinx.coroutines.flow.distinctUntilChanged
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.launch
import kotlinx.coroutines.withTimeoutOrNull
import kotlin.time.Duration.Companion.seconds

private const val UPCOMING_SONGS = 10

/** Plays the feed and adds older releases before the queue runs out, even while the Subscriptions screen is closed. */
class SubscriptionsQueue internal constructor(
    private val feed: SubscriptionsFeed,
    private val scope: CoroutineScope,
) {
    private var extendJob: Job? = null

    fun play(
        connection: PlayerConnection,
        songs: List<SongItem>,
        startIndex: Int,
        title: String,
    ) {
        extendJob?.cancel()
        connection.playQueue(songs, startIndex, queueTitle = title, finite = true, shuffleModeEnabled = false)
        val startId = songs.getOrNull(startIndex)?.id ?: return
        val hideListened = feed.state.value.hideListened
        extendJob =
            scope.launch(Dispatchers.Main.immediate) {
                val upcoming =
                    combine(connection.queueState, connection.queueTitle) { queue, queueTitle ->
                        // Another queue replaces the title, which ends this one.
                        if (queueTitle != title) {
                            null
                        } else {
                            queue.entries
                                .drop(queue.currentIndex + 1)
                                .count { !it.song.queueSourceTitle.isRecommendationGeneratedQueueSource() }
                        }
                    }.distinctUntilChanged()
                withTimeoutOrNull(30.seconds) {
                    combine(connection.currentSong, connection.queueTitle) { song, queueTitle ->
                        song?.id == startId && queueTitle == title
                    }.first { it }
                } ?: return@launch
                val queued = songs.mapTo(mutableSetOf()) { it.id }
                while (true) {
                    val remaining = upcoming.first { it == null || it < UPCOMING_SONGS } ?: break
                    val older = feed.songsAfter(queued, hideListened) ?: break
                    if (older.isEmpty()) {
                        // Loading failed, so try again with the next song.
                        upcoming.first { it != remaining }
                        continue
                    }
                    // The user can start another queue while older releases load.
                    if (upcoming.first() == null) break
                    connection.addToQueue(older)
                    queued += older.map { it.id }
                    // Wait for the queue to grow, or the same shortage would be handled twice.
                    withTimeoutOrNull(10.seconds) { upcoming.first { it == null || it > remaining } }
                }
            }
    }
}
