package com.metrolist.android.subscriptions

import io.ktor.client.HttpClient
import io.ktor.client.request.get
import io.ktor.client.request.parameter
import io.ktor.client.statement.bodyAsText
import io.ktor.http.isSuccess
import org.xmlpull.v1.XmlPullParser
import org.xmlpull.v1.XmlPullParserFactory
import java.io.StringReader
import kotlin.time.Instant

internal data class ReleaseFeedEntry(
    val videoId: String,
    val publishedAt: Long,
    val isShort: Boolean = false,
)

/** Reads YouTube's public feeds, which carry the exact publication dates that YouTube Music pages omit. */
internal class ReleaseFeedClient(
    private val httpClient: HttpClient,
) {
    suspend fun channel(channelId: String): List<ReleaseFeedEntry> = fetch("channel_id", channelId)

    suspend fun playlist(playlistId: String): List<ReleaseFeedEntry> = fetch("playlist_id", playlistId)

    private suspend fun fetch(
        parameterName: String,
        id: String,
    ): List<ReleaseFeedEntry> {
        val response = httpClient.get(FEED_URL) { parameter(parameterName, id) }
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
    var publishedAt: Long? = null
    var isShort = false
    while (parser.next() != XmlPullParser.END_DOCUMENT) {
        when (parser.eventType) {
            XmlPullParser.START_TAG -> {
                when {
                    parser.name == "entry" -> {
                        insideEntry = true
                        videoId = null
                        publishedAt = null
                        isShort = false
                    }

                    insideEntry && parser.name == "videoId" -> {
                        videoId = parser.nextText().trim()
                    }

                    insideEntry && parser.name == "published" -> {
                        publishedAt = Instant.parseOrNull(parser.nextText().trim())?.toEpochMilliseconds()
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
                    if (!id.isNullOrEmpty() && published != null) entries += ReleaseFeedEntry(id, published, isShort)
                }
            }
        }
    }
    return entries
}
