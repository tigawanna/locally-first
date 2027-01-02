package io.github.tigawanna.eventlog

import kotlin.time.Clock
import kotlin.uuid.ExperimentalUuidApi
import kotlin.uuid.Uuid

/** Ids that sort by time. */
@OptIn(ExperimentalUuidApi::class)
internal fun createId(): String = Uuid.generateV7().toString()

internal fun currentTimeMillis(): Long = Clock.System.now().toEpochMilliseconds()
