package com.metrolist.android.subscriptions

import com.metrolist.shared.state.GlobalYouTube
import org.koin.android.ext.koin.androidContext
import org.koin.core.module.dsl.viewModel
import org.koin.dsl.module

val subscriptionsModule =
    module {
        single { SubscriptionsCache(androidContext()) }
        single { SubscriptionsRepository(get(), GlobalYouTube.innerTube, ReleaseFeedClient(GlobalYouTube.client)) }
        viewModel { SubscriptionsViewModel(get(), get(), get()) }
    }
