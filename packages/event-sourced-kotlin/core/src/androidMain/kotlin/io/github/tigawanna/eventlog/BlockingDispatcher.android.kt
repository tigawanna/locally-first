package io.github.tigawanna.eventlog

import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.Dispatchers

internal actual val blockingDispatcher: CoroutineDispatcher = Dispatchers.IO
