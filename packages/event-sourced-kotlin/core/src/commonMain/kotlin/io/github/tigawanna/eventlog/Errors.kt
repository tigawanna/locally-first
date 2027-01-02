package io.github.tigawanna.eventlog

public open class EventLogException(message: String, cause: Throwable? = null) :
    Exception(message, cause)

/** A declared table that events cannot be recorded for, for example one without a single key. */
public class TableSetupException(public val table: String, problem: String) :
    EventLogException("Table \"$table\": $problem")

/** The file was written by another layout of the event log than this version knows. */
public class UnknownLayoutException internal constructor(layoutVersion: Int) :
    EventLogException(
        "This database has event log tables of layout $layoutVersion, and this version needs " +
            "layout $LAYOUT_VERSION. Copy the rows into a new database first.",
    )

/** Another sync of this file is still running, for example in another process. */
public class SyncBusyException internal constructor() :
    EventLogException("Another sync of this database is still running.")

/** This sync stood still for so long that another one took over. Nothing more was stored. */
public class SyncLockLostException internal constructor() :
    EventLogException("Another sync of this database took over.")

/** The server is not the one this device last synced with. Nothing was applied from it. */
public class BackendMismatchException internal constructor(
    public val expected: String,
    public val received: String?,
) : EventLogException(
    "Sync backend changed (was \"$expected\", now \"${received ?: "not reported"}\"). " +
        "Nothing was applied from it, and unsynced changes are still queued.",
)

public class PullPageLimitException internal constructor(public val pages: Int) :
    EventLogException("Pull stopped after $pages pages and the server still reports more.")

/** The event log was closed while this call was waiting for it. */
public class EventLogClosedException internal constructor() :
    EventLogException("The event log is closed.")

/** A request to the server ran into a timeout of its own. */
public class SyncTimeoutException internal constructor(cause: Throwable) :
    EventLogException("The request to the server took too long.", cause)

/**
 * The server answered with an HTTP error. Counts as an attempt for the events of the request, and
 * a 413 makes the event log send smaller requests.
 */
public class HttpStatusException(public val status: Int, message: String = "HTTP $status") :
    EventLogException(message)
