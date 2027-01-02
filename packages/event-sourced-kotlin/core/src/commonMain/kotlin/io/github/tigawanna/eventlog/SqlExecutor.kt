package io.github.tigawanna.eventlog

import androidx.sqlite.SQLITE_DATA_BLOB
import androidx.sqlite.SQLITE_DATA_FLOAT
import androidx.sqlite.SQLITE_DATA_INTEGER
import androidx.sqlite.SQLITE_DATA_NULL
import androidx.sqlite.SQLiteStatement

/** A row of a result. Values are `String`, `Long`, `Double`, `ByteArray` or `null`. */
public class SqlRow internal constructor(
    private val columns: List<String>,
    private val values: Array<Any?>,
) {
    public operator fun get(column: String): Any? {
        val index = columns.indexOf(column)
        require(index >= 0) { "The result has no column \"$column\", only $columns." }
        return values[index]
    }

    public fun text(column: String): String = get(column) as String

    public fun textOrNull(column: String): String? = get(column) as String?

    public fun long(column: String): Long = get(column) as Long

    public fun longOrNull(column: String): Long? = get(column) as Long?

    public fun toMap(): Map<String, Any?> = columns.zip(values).toMap()

    override fun toString(): String = toMap().toString()
}

public interface SqlExecutor {
    /**
     * Runs one statement and returns its rows. Parameters are text, numbers, booleans, byte arrays
     * or `null`.
     */
    public suspend fun execute(sql: String, vararg params: Any?): List<SqlRow>
}

/**
 * What the event log needs from a database. Made by [SqliteDatabase], or by `openWithEventLog` of
 * the Room module.
 */
public interface EventLogDatabase : SqlExecutor {
    /**
     * Runs [work] in one `BEGIN IMMEDIATE` transaction and rolls back when it throws. Inside
     * another transaction of the same coroutine it becomes a part of that one.
     */
    public suspend fun <T> transaction(work: suspend SqlExecutor.() -> T): T

    public suspend fun close()
}

/** Binds [params], runs the statement and reads every row. For your own [EventLogDatabase]. */
public fun SQLiteStatement.runWith(params: Array<out Any?>): List<SqlRow> {
    params.forEachIndexed { position, value -> bindValue(position + 1, value) }
    if (!step()) return emptyList()
    val columns = List(getColumnCount()) { getColumnName(it) }
    return buildList {
        do {
            add(SqlRow(columns, Array(columns.size) { readValue(it) }))
        } while (step())
    }
}

private fun SQLiteStatement.bindValue(index: Int, value: Any?) {
    when (value) {
        null -> bindNull(index)
        is String -> bindText(index, value)
        is Long -> bindLong(index, value)
        is Int -> bindLong(index, value.toLong())
        is Boolean -> bindLong(index, if (value) 1 else 0)
        is Double -> bindDouble(index, value)
        is Float -> bindDouble(index, value.toDouble())
        is ByteArray -> bindBlob(index, value)
        is RowKey -> bindValue(index, value.sqlValue)
        else -> throw IllegalArgumentException("Cannot bind a ${value::class.simpleName}.")
    }
}

private fun SQLiteStatement.readValue(index: Int): Any? = when (getColumnType(index)) {
    SQLITE_DATA_NULL -> null
    SQLITE_DATA_INTEGER -> getLong(index)
    SQLITE_DATA_FLOAT -> getDouble(index)
    SQLITE_DATA_BLOB -> getBlob(index)
    else -> getText(index)
}
