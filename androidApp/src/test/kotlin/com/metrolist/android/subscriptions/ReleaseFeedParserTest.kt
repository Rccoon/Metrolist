package com.metrolist.android.subscriptions

import org.junit.Assert.assertEquals
import org.junit.Test
import org.junit.runner.RunWith
import org.robolectric.RobolectricTestRunner
import org.robolectric.annotation.Config
import kotlin.time.Instant

@RunWith(RobolectricTestRunner::class)
@Config(manifest = Config.NONE, sdk = [34])
class ReleaseFeedParserTest {
    @Test
    fun readsVideoIdsWithTheirOwnPublicationDatesAndMarksShorts() {
        val entries =
            parseReleaseFeed(
                """
                <?xml version="1.0" encoding="UTF-8"?>
                <feed xmlns:yt="http://www.youtube.com/xml/schemas/2015" xmlns:media="http://search.yahoo.com/mrss/" xmlns="http://www.w3.org/2005/Atom">
                 <yt:playlistId>OLAK5uy_k2KWJ6vWhuSIwUUktVeC941lIl3QWhyrM</yt:playlistId>
                 <title>Album - I Knew It, I Knew You</title>
                 <published>2026-06-02T16:23:32+00:00</published>
                 <entry>
                  <yt:videoId>SzJXikN_4wA</yt:videoId>
                  <title>I Knew It, I Knew You (From &quot;Toy Story 5&quot;)</title>
                  <link rel="alternate" href="https://www.youtube.com/watch?v=SzJXikN_4wA"/>
                  <published>2026-06-05T04:00:37+00:00</published>
                  <updated>2026-11-03T21:05:04+00:00</updated>
                  <media:group><media:title>I Knew It, I Knew You</media:title></media:group>
                 </entry>
                 <entry>
                  <yt:videoId>5_nZIiSZ6RQ</yt:videoId>
                  <link rel="alternate" href="https://www.youtube.com/shorts/5_nZIiSZ6RQ"/>
                  <published>2026-12-17T09:42:09+00:00</published>
                 </entry>
                 <entry>
                  <yt:videoId>undated</yt:videoId>
                 </entry>
                </feed>
                """.trimIndent(),
            )

        assertEquals(
            listOf(
                ReleaseFeedEntry("SzJXikN_4wA", Instant.parse("2026-06-05T04:00:37Z").toEpochMilliseconds()),
                ReleaseFeedEntry("5_nZIiSZ6RQ", Instant.parse("2026-12-17T09:42:09Z").toEpochMilliseconds(), isShort = true),
            ),
            entries,
        )
    }

    @Test
    fun acceptsTopicChannelFeedsWithoutEntries() {
        assertEquals(
            emptyList<ReleaseFeedEntry>(),
            parseReleaseFeed("<feed xmlns=\"http://www.w3.org/2005/Atom\"><published>2013-07-01T20:08:08+00:00</published></feed>"),
        )
    }
}
