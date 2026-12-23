package com.metrolist.android.subscriptions

import com.metrolist.shared.api.musicvideo.MusicVideoMatcher
import com.metrolist.shared.model.SongItem
import com.metrolist.shared.model.isVideoSong
import kotlinx.serialization.Serializable
import kotlin.math.abs
import kotlin.time.Duration.Companion.days

internal val RELEASE_WINDOW = 30.days

private const val SAME_RECORDING_TOLERANCE_SECONDS = 2L

// Only some uploads of a recording name its soundtrack or guests, and two songs from one soundtrack share the same suffix.
private val TITLE_CREDIT = Regex("""\s*[(\[](?:from|feat|ft|featuring)\b[^)\]]*[)\]]""", RegexOption.IGNORE_CASE)

internal data class SubscribedArtist(
    val id: String,
    val name: String,
)

@Serializable
internal data class Release(
    val song: SongItem,
    val releasedAt: Long,
    // The album that contains the song, or the video itself.
    val releaseId: String,
    val trackIndex: Int = 0,
)

@Serializable
internal data class ArtistReleases(
    val releases: List<Release> = emptyList(),
    val fetchedAt: Long = 0L,
    // False when a feed or album request failed, so the artist is retried sooner.
    val complete: Boolean = false,
    val officialChannelId: String? = null,
    // Dates never change, so albums already known to be older than the window need no further requests.
    val olderAlbums: Map<String, Long> = emptyMap(),
)

internal data class SubscriptionSong(
    val release: Release,
    // Every upload of the recording, so playing a hidden duplicate also marks this one as listened.
    val recordingIds: Set<String>,
)

/** Merges the artists' releases newest first, keeping one entry for each recording. */
internal fun mergeReleases(
    artists: Collection<ArtistReleases>,
    releasedSince: Long,
): List<SubscriptionSong> {
    val (videos, tracks) =
        artists
            .flatMap { it.releases }
            .filter { it.releasedAt >= releasedSince }
            .sortedWith(compareBy({ it.releasedAt }, { it.releaseId }, { it.trackIndex }))
            .distinctBy { it.song.id }
            .partition { it.song.isVideoSong }
    val songs = mutableListOf<SubscriptionSong>()
    val indexesByArtist = mutableMapOf<String, MutableList<Int>>()

    fun add(release: Release) {
        release.song.artistKeys().forEach { indexesByArtist.getOrPut(it) { mutableListOf() } += songs.size }
        songs += SubscriptionSong(release, setOf(release.song.id))
    }

    fun addOrMerge(
        release: Release,
        isSameRecording: (List<SongItem>) -> SongItem?,
    ) {
        val candidates = release.song.artistKeys().flatMapTo(mutableSetOf()) { indexesByArtist[it].orEmpty() }
        val match = isSameRecording(candidates.map { songs[it].release.song.withoutTitleCredits() })
        val index = candidates.firstOrNull { songs[it].release.song.id == match?.id }
        if (index == null) {
            add(release)
        } else {
            songs[index] = songs[index].let { it.copy(recordingIds = it.recordingIds + release.song.id) }
        }
    }

    // A single is often released again on its album.
    tracks.forEach { release ->
        addOrMerge(release) { candidates ->
            MusicVideoMatcher.findBestTrackMatch(
                release.song.withoutTitleCredits(),
                candidates.filter { it.durationMatches(release.song) },
            )
        }
    }
    videos.forEach { release ->
        addOrMerge(release) { candidates ->
            val video = release.song.withoutTitleCredits()
            val audio = candidates.filterNot { it.isVideoSong }
            MusicVideoMatcher.findBestTrackMatch(video, audio)
                ?: audio.firstOrNull { MusicVideoMatcher.findBestMatch(it, listOf(video)) != null }
        }
    }
    return songs.sortedWith(
        compareByDescending<SubscriptionSong> { it.release.releasedAt }
            .thenBy { it.release.releaseId }
            .thenBy { it.release.trackIndex },
    )
}

private fun SongItem.artistKeys(): Set<String> = artists.flatMapTo(mutableSetOf()) { listOfNotNull(it.id, it.name.lowercase()) }

private fun SongItem.withoutTitleCredits(): SongItem = copy(title = title.replace(TITLE_CREDIT, "").ifBlank { title })

private fun SongItem.durationMatches(other: SongItem): Boolean {
    val duration = duration ?: return false
    val otherDuration = other.duration ?: return false
    return abs(duration - otherDuration) <= SAME_RECORDING_TOLERANCE_SECONDS
}
