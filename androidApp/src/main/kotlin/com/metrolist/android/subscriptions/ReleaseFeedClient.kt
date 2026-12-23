package com.metrolist.android.subscriptions

import io.ktor.client.HttpClient
import io.ktor.client.request.get
import io.ktor.client.request.parameter
import io.ktor.client.statement.bodyAsText
import io.ktor.http.HttpStatusCode
import io.ktor.http.isSuccess
import org.xmlpull.v1.XmlPullParser
import org.xmlpull.v1.XmlPullParserFactory
import java.io.StringReader
import kotlin.time.Duration.Companion.days
import kotlin.time.Instant

internal data class ReleaseFeedEntry(
    val videoId: String,
    val releasedAt: Long,
    val isShort: Boolean = false,
)

// Labels write this line in English for every auto-generated track description.
private val RELEASED_ON = Regex("""^Released on: (\d{4}-\d{2}-\d{2})\s*$""", RegexOption.MULTILINE)

// Time zones can put the release day one day after the upload.
private val SAME_DAY_TOLERANCE = 2.days

/** Reads YouTube's public feeds, which carry the exact dates that YouTube Music pages omit. */
internal class ReleaseFeedClient(
    private val httpClient: HttpClient,
) {
    suspend fun channel(channelId: String): List<ReleaseFeedEntry> = checkNotNull(fetch("channel_id", channelId)) { "Missing channel feed" }

    /** Returns null when YouTube has no feed for the playlist. */
    suspend fun playlist(playlistId: String): List<ReleaseFeedEntry>? = fetch("playlist_id", playlistId)

    private suspend fun fetch(
        parameterName: String,
        id: String,
    ): List<ReleaseFeedEntry>? {
        val response = httpClient.get(FEED_URL) { parameter(parameterName, id) }
        if (response.status == HttpStatusCode.NotFound) return null
        check(response.status.isSuccess()) { "Release feed request failed: ${response.status.value}" }
        return parseReleaseFeed(response.bodyAsText())
    }

    private companion object {
        const val FEED_URL = "https://www.youtube.com/feeds/videos.xml"
    }
}

internal fun parseReleaseFeed(xml: String): List<ReleaseFeedEntry> {
    val parser = XmlPullParserFactory.newInstance().apply { isNamespaceAware = true }.newPullParser()
    parser.setInput(StringReader(xml))
    val entries = mutableListOf<ReleaseFeedEntry>()
    var insideEntry = false
    var videoId: String? = null
    var publishedAt: Instant? = null
    var releasedOn: Instant? = null
    var isShort = false
    while (parser.next() != XmlPullParser.END_DOCUMENT) {
        when (parser.eventType) {
            XmlPullParser.START_TAG -> {
                when {
                    parser.name == "entry" -> {
                        insideEntry = true
                        videoId = null
                        publishedAt = null
                        releasedOn = null
                        isShort = false
                    }

                    insideEntry && parser.name == "videoId" -> {
                        videoId = parser.nextText().trim()
                    }

                    insideEntry && parser.name == "published" -> {
                        publishedAt = Instant.parseOrNull(parser.nextText().trim())
                    }

                    insideEntry && parser.name == "description" -> {
                        val date = RELEASED_ON.find(parser.nextText())?.groupValues?.get(1)
                        releasedOn = date?.let { Instant.parseOrNull("${it}T00:00:00Z") }
                    }

                    insideEntry && parser.name == "link" -> {
                        isShort = parser.getAttributeValue(null, "href").orEmpty().contains("/shorts/")
                    }
                }
            }

            XmlPullParser.END_TAG -> {
                if (parser.name == "entry") {
                    insideEntry = false
                    val id = videoId
                    val published = publishedAt
                    if (!id.isNullOrEmpty() && published != null) {
                        entries += ReleaseFeedEntry(id, releaseDate(published, releasedOn).toEpochMilliseconds(), isShort)
                    }
                }
            }
        }
    }
    return entries
}

// Labels upload old catalogs years later and new albums days early, so a different release day wins over the upload time.
private fun releaseDate(
    published: Instant,
    releasedOn: Instant?,
): Instant = if (releasedOn == null || (published - releasedOn).absoluteValue <= SAME_DAY_TOLERANCE) published else releasedOn
