package com.metrolist.android.subscriptions

import com.metrolist.shared.state.GlobalYouTube
import kotlinx.coroutines.CoroutineScope
import org.koin.android.ext.koin.androidContext
import org.koin.dsl.module

val subscriptionsModule =
    module {
        single { SubscriptionsCache(androidContext()) }
        single { SubscriptionsRepository(get(), GlobalYouTube.innerTube, ReleaseFeedClient(GlobalYouTube.client)) }
        single { SubscriptionsFeed(get(), get(), get<CoroutineScope>(), get()) }
        single { SubscriptionsQueue(get(), get(), get<CoroutineScope>()) }
    }
