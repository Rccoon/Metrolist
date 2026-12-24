package com.metrolist.android.subscriptions

import com.metrolist.shared.api.musicvideo.MusicVideoMatcher
import com.metrolist.shared.model.SongItem
import com.metrolist.shared.model.isVideoSong
import kotlinx.serialization.Serializable
import kotlin.math.abs
import kotlin.time.Duration.Companion.days

private const val SAME_RECORDING_TOLERANCE_SECONDS = 2L

// A later compilation or anniversary edition is a release of its own, and so is a new video for an old song.
internal val SAME_ALBUM_CYCLE_MILLIS = 180.days.inWholeMilliseconds
private val SAME_VIDEO_CYCLE_MILLIS = 30.days.inWholeMilliseconds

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

/** A place in the feed. It sorts like the feed, so later places are older. */
@Serializable
data class FeedPosition(
    val releasedAt: Long,
    val releaseId: String,
    val trackIndex: Int,
) : Comparable<FeedPosition> {
    override fun compareTo(other: FeedPosition): Int = compareValuesBy(this, other, { -it.releasedAt }, { it.releaseId }, { it.trackIndex })
}

internal val Release.position get() = FeedPosition(releasedAt, releaseId, trackIndex)

@Serializable
internal data class AlbumReference(
    val id: String,
    val title: String,
    val playlistId: String? = null,
    val year: Int? = null,
)

/** One list of albums or singles on an artist page. The page previews a few and links to the full list. */
@Serializable
internal data class AlbumShelf(
    val albums: List<AlbumReference>,
    val browseId: String? = null,
    val params: String? = null,
    val isComplete: Boolean = false,
)

@Serializable
internal data class ArtistReleases(
    val releases: List<Release> = emptyList(),
    // Every album and single released since this time is in [releases].
    val loadedSince: Long = Long.MAX_VALUE,
    val isExhausted: Boolean = false,
    val shelves: List<AlbumShelf> = emptyList(),
    val albumDates: Map<String, Long> = emptyMap(),
    val loadedAlbums: Set<String> = emptySet(),
    val checkedUploads: Set<String> = emptySet(),
    val officialChannelId: String? = null,
    val fetchedAt: Long = 0L,
    // False when a feed or album request failed, so the artist is retried sooner.
    val complete: Boolean = false,
)

internal data class SubscriptionSong(
    val song: SongItem,
    val position: FeedPosition,
    // Every upload of the recording, so playing a hidden duplicate also marks this one as listened.
    val recordingIds: Set<String>,
)

/** Merges all artists' releases newest first. Artists that did not change since the last call are not matched again. */
internal class ReleaseMerger {
    private val mergedArtists = mutableMapOf<String, Pair<ArtistReleases, List<SubscriptionSong>>>()

    fun merge(
        artists: Map<String, ArtistReleases>,
        releasedSince: Long,
    ): List<SubscriptionSong> {
        mergedArtists.keys.retainAll(artists.keys)
        val songs = LinkedHashMap<String, SubscriptionSong>()
        artists.forEach { (id, releases) ->
            val merged =
                mergedArtists[id]?.takeIf { it.first === releases }?.second
                    ?: mergeArtistReleases(releases.releases).also { mergedArtists[id] = releases to it }
            // Two subscribed artists can share a release.
            merged.forEach { song ->
                val shared = songs[song.song.id]
                songs[song.song.id] = shared?.copy(recordingIds = shared.recordingIds + song.recordingIds) ?: song
            }
        }
        return songs.values.filter { it.position.releasedAt >= releasedSince }.sortedBy { it.position }
    }
}

private class Recording(
    val release: Release,
) {
    val song = release.song.withoutTitleCredits()
    val ids = mutableSetOf(release.song.id)
    val dates = mutableListOf(release.releasedAt)

    fun add(other: Release) {
        ids += other.song.id
        dates += other.releasedAt
    }

    fun wasReleasedWithin(
        period: Long,
        releasedAt: Long,
    ) = dates.any { abs(it - releasedAt) <= period }
}

/** Keeps one entry for each recording: the newest album version, or the audio version of a music video. */
internal fun mergeArtistReleases(releases: List<Release>): List<SubscriptionSong> {
    val (videos, tracks) =
        releases
            .sortedBy { it.position }
            .partition { it.song.isVideoSong }
    val recordings = LinkedHashMap<String, Recording>()

    // A single is often released again on its album. Keeping the newer one means older pages never change newer ones.
    tracks.forEach { release ->
        val known = recordings[release.song.id]
        if (known != null) {
            known.add(release)
            return@forEach
        }
        val candidates =
            recordings.values.filter {
                it.song.durationMatches(release.song) && it.wasReleasedWithin(SAME_ALBUM_CYCLE_MILLIS, release.releasedAt)
            }
        val song = release.song.withoutTitleCredits()
        // The matcher skips remixes and live versions, because search results cannot tell them apart. Equal titles can.
        val match =
            candidates.firstOrNull { it.song.title.equals(song.title, ignoreCase = true) && it.song.sharesArtistWith(song) }?.song
                ?: candidates
                    .takeIf { it.isNotEmpty() }
                    ?.let { MusicVideoMatcher.findBestTrackMatch(song, it.map(Recording::song)) }
        match?.let { recordings.getValue(it.id).add(release) } ?: recordings.put(release.song.id, Recording(release))
    }
    val audio = recordings.values.toList()
    videos.distinctBy { it.song.id }.forEach { release ->
        val video = release.song.withoutTitleCredits()
        val candidates = audio.filter { it.wasReleasedWithin(SAME_VIDEO_CYCLE_MILLIS, release.releasedAt) }.map { it.song }
        val match =
            MusicVideoMatcher.findBestTrackMatch(video, candidates)
                ?: candidates.firstOrNull { MusicVideoMatcher.findBestMatch(it, listOf(video)) != null }
        match?.let { recordings.getValue(it.id).add(release) } ?: recordings.put(release.song.id, Recording(release))
    }
    return recordings.values.map { SubscriptionSong(it.release.song, it.release.position, it.ids) }
}

private fun SongItem.withoutTitleCredits(): SongItem = copy(title = title.replace(TITLE_CREDIT, "").ifBlank { title })

private fun SongItem.sharesArtistWith(other: SongItem): Boolean =
    artists.any { artist -> other.artists.any { it.id == artist.id && it.name == artist.name } }

private fun SongItem.durationMatches(other: SongItem): Boolean {
    val duration = duration ?: return false
    val otherDuration = other.duration ?: return false
    return abs(duration - otherDuration) <= SAME_RECORDING_TOLERANCE_SECONDS
}
